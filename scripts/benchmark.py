#!/usr/bin/env python3
"""
InferMesh scheduling benchmark.

Compares round-robin, least-loaded and llm-aware scheduling under the same
streaming workload, measuring client-observed TTFT, TPOT, throughput, success
rate and worker distribution. Results are written as JSON.

Examples:
  # Compare all strategies on a 3-replica mock deployment, with the last
  # worker made artificially slow so TTFT pressure is visible.
  python scripts/benchmark.py --prepare --model bench-qwen-7b --replicas 3 \
      --requests 48 --concurrency 8 --max-tokens 32 --slow-worker-index 2 --slow-delay-ms 400

  # Measure a real vLLM worker registered as model "qwen-real"
  python scripts/benchmark.py --model qwen-real --strategies llm-aware \
      --requests 16 --concurrency 4 --max-tokens 48
"""

import argparse
import concurrent.futures
import json
import math
import statistics
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from pathlib import Path


def http(method, url, body=None, headers=None, timeout=120):
    hdrs = dict(headers or {})
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()


def jbody(raw):
    try:
        return json.loads(raw.decode("utf-8")) if raw else None
    except Exception:
        return raw.decode("utf-8", errors="replace")


class Client:
    def __init__(self, cp, gw, admin_key, api_key):
        self.cp = cp.rstrip("/")
        self.gw = gw.rstrip("/")
        self.admin_key = admin_key
        self.api_key = api_key

    def admin(self, method, path, body=None, timeout=60):
        status, _, raw = http(method, self.cp + path, body=body,
                              headers={"X-Admin-Key": self.admin_key, "Accept": "application/json"},
                              timeout=timeout)
        return status, jbody(raw)

    def set_strategy(self, strategy):
        status, body = self.admin("POST", f"/admin/gateway/strategy?strategy={strategy}")
        if status != 200:
            raise RuntimeError(f"cannot switch strategy to {strategy}: {status} {body}")

    def stream_chat(self, model, max_tokens, prompt, timeout=120):
        payload = {
            "model": model,
            "stream": True,
            "max_tokens": max_tokens,
            "temperature": 0.2,
            "messages": [{"role": "user", "content": prompt}],
        }
        headers = {"Content-Type": "application/json", "Authorization": "Bearer " + self.api_key}
        req = urllib.request.Request(self.gw + "/v1/chat/completions",
                                     data=json.dumps(payload).encode("utf-8"),
                                     headers=headers, method="POST")
        t0 = time.perf_counter()
        ttft = None
        first_chunk_time = None
        last_chunk_time = None
        content_chunks = 0
        error_code = None
        status = None
        worker = None
        attempt = None
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                status = resp.status
                worker = resp.headers.get("X-InferMesh-Worker")
                attempt = resp.headers.get("X-InferMesh-Attempt")
                for line in resp:
                    text = line.decode("utf-8", errors="replace").strip()
                    if not text.startswith("data:"):
                        continue
                    now = time.perf_counter()
                    if ttft is None:
                        ttft = now - t0
                    data = text[5:].strip()
                    if data == "[DONE]":
                        continue
                    try:
                        obj = json.loads(data)
                    except Exception:
                        continue
                    if "error" in obj:
                        error_code = (obj["error"] or {}).get("code", "error")
                        continue
                    for choice in obj.get("choices", []):
                        delta = choice.get("delta") or {}
                        if delta.get("content"):
                            content_chunks += 1
                            first_chunk_time = first_chunk_time or now
                            last_chunk_time = now
        except urllib.error.HTTPError as e:
            status = e.code
            try:
                err = jbody(e.read())
                error_code = err.get("error", {}).get("code") if isinstance(err, dict) else "http_error"
            except Exception:
                error_code = "http_error"
        except Exception as e:
            status = 0
            error_code = type(e).__name__
        end = time.perf_counter()
        gen_seconds = (last_chunk_time - first_chunk_time) if (first_chunk_time and last_chunk_time) else 0.0
        tpot = (gen_seconds / (content_chunks - 1)) if content_chunks > 1 and gen_seconds > 0 else None
        return {
            "status": status,
            "worker": worker,
            "attempt": attempt,
            "ttft": ttft,
            "elapsed": end - t0,
            "content_chunks": content_chunks,
            "tpot": tpot,
            "error": error_code,
            "ok": status == 200 and error_code is None and content_chunks > 0,
        }


def percentile(values, p):
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return s[0]
    rank = (len(s) - 1) * p
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return s[lo]
    return s[lo] + (s[hi] - s[lo]) * (rank - lo)


def wait_until(predicate, timeout, interval=0.5, desc="condition"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            v = predicate()
            if v:
                return v
        except Exception:
            pass
        time.sleep(interval)
    raise TimeoutError(f"timed out waiting for {desc}")


def prepare_model(client, args):
    model = args.model
    status, _ = client.admin("POST", "/admin/models", {
        "modelId": model, "modelName": "Benchmark model", "version": "v1", "maxModelLen": 4096})
    if status not in (201, 409):
        raise RuntimeError(f"cannot register benchmark model: {status}")
    status, dep = client.admin("POST", f"/admin/models/{model}/deploy", {
        "replicas": args.replicas,
        "ttftMs": args.worker_ttft_ms,
        "tokensPerSecond": args.worker_tps,
        "maxConcurrency": args.worker_max_concurrency,
        "queueCapacity": 16,
        "autoscalingEnabled": False,
        "minReplicas": 1,
        "maxReplicas": max(args.replicas, 5),
    })
    if status != 200:
        raise RuntimeError(f"cannot deploy benchmark model: {status} {dep}")

    def ready():
        st, detail = client.admin("GET", f"/admin/models/{model}")
        if st != 200:
            return None
        d = detail.get("deployment") or {}
        ws = detail.get("workers") or []
        if d.get("readyReplicas") == args.replicas and len(ws) == args.replicas:
            return detail
        return None
    detail = wait_until(ready, 75, 0.6, "benchmark workers to become ready")

    def gateway_ready():
        st, body = client.admin("GET", "/admin/gateway/workers")
        if st != 200:
            return False
        ws = [w for w in body.get("workers", []) if w.get("model") == model and w.get("eligible")]
        return len(ws) == args.replicas and all(w["score"]["staleMetrics"] is False for w in ws)
    wait_until(gateway_ready, 20, 0.5, "gateway to see benchmark workers")
    return detail


def run_strategy(client, args, strategy):
    client.set_strategy(strategy)
    # Warm up the scheduler/metrics path without recording it.
    for i in range(2):
        client.stream_chat(args.model, min(8, args.max_tokens), f"warmup {i}")

    prompts = [
        f"请简要说明分布式推理平台的第 {i} 个调度场景"
        for i in range(args.requests)
    ]
    wall_start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as ex:
        results = list(ex.map(lambda pr: client.stream_chat(args.model, args.max_tokens, pr), prompts))
    wall = time.perf_counter() - wall_start

    ok = [r for r in results if r["ok"]]
    errors = Counter(r["error"] or "ok" for r in results)
    ttfts = [r["ttft"] for r in ok if r["ttft"] is not None]
    tpots = [r["tpot"] for r in ok if r["tpot"] is not None]
    workers = Counter(r["worker"] for r in ok)
    counts = list(workers.values())
    mean = statistics.mean(counts) if counts else 0
    cv = (statistics.pstdev(counts) / mean) if counts and mean > 0 else 0
    total_chunks = sum(r["content_chunks"] for r in ok)
    return {
        "strategy": strategy,
        "requests": args.requests,
        "concurrency": args.concurrency,
        "max_tokens": args.max_tokens,
        "success": len(ok),
        "success_rate": round(len(ok) / args.requests, 4) if args.requests else 0,
        "errors": dict(errors),
        "wall_seconds": round(wall, 3),
        "throughput_requests_per_sec": round(len(ok) / wall, 3) if wall > 0 else 0,
        "throughput_output_chunks_per_sec": round(total_chunks / wall, 2) if wall > 0 else 0,
        "ttft_p50_ms": round(percentile(ttfts, 0.50) * 1000, 2) if ttfts else None,
        "ttft_p95_ms": round(percentile(ttfts, 0.95) * 1000, 2) if ttfts else None,
        "ttft_p99_ms": round(percentile(ttfts, 0.99) * 1000, 2) if ttfts else None,
        "ttft_avg_ms": round(statistics.mean(ttfts) * 1000, 2) if ttfts else None,
        "tpot_p50_ms": round(percentile(tpots, 0.50) * 1000, 2) if tpots else None,
        "tpot_p95_ms": round(percentile(tpots, 0.95) * 1000, 2) if tpots else None,
        "worker_distribution": dict(workers),
        "worker_load_cv": round(cv, 4),
        "retried_requests": sum(1 for r in results if r["attempt"] not in (None, "1")),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--cp", default="http://127.0.0.1:18081")
    parser.add_argument("--gw", default="http://127.0.0.1:18080")
    parser.add_argument("--admin-key", default="infermesh-admin-key")
    parser.add_argument("--api-key", default="infermesh-local-key")
    parser.add_argument("--model", default="bench-qwen-7b")
    parser.add_argument("--prepare", action="store_true",
                        help="register/deploy the model with mock workers before benchmarking")
    parser.add_argument("--replicas", type=int, default=3)
    parser.add_argument("--worker-ttft-ms", type=int, default=80)
    parser.add_argument("--worker-tps", type=float, default=60)
    parser.add_argument("--worker-max-concurrency", type=int, default=8)
    parser.add_argument("--slow-worker-index", type=int, default=-1,
                        help="inject SLOW fault on the Nth ready worker (sorted by id) for all strategies")
    parser.add_argument("--slow-delay-ms", type=int, default=400)
    parser.add_argument("--strategies", default="round-robin,least-loaded,llm-aware")
    parser.add_argument("--requests", type=int, default=48)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--max-tokens", type=int, default=32)
    parser.add_argument("--label", default="")
    parser.add_argument("--output", default="")
    args = parser.parse_args()

    client = Client(args.cp, args.gw, args.admin_key, args.api_key)
    strategies = [s.strip() for s in args.strategies.split(",") if s.strip()]
    fault_endpoint = None

    try:
        if args.prepare:
            detail = prepare_model(client, args)
        else:
            status, detail = client.admin("GET", f"/admin/models/{args.model}")
            if status != 200:
                print(f"model {args.model} not found; pass --prepare for a mock deployment", file=sys.stderr)
                return 2

        if args.slow_worker_index >= 0:
            workers = sorted(detail.get("workers") or [], key=lambda w: w["workerId"])
            if args.slow_worker_index >= len(workers):
                print("slow-worker-index out of range", file=sys.stderr)
                return 2
            fault_endpoint = workers[args.slow_worker_index]["endpoint"]
            st, _, raw = http("POST", fault_endpoint + "/internal/fault",
                              body={"mode": "SLOW", "delayMs": args.slow_delay_ms}, timeout=5)
            print(f"injected SLOW +{args.slow_delay_ms}ms on worker {workers[args.slow_worker_index]['workerId']} ({st})")
            # Let a few requests hit the slow worker so the scheduler observes its TTFT.
            wait_until(lambda: client.admin("GET", "/admin/gateway/workers")[1] is not None, 5, 0.3)
            time.sleep(1.5)

        results = []
        for strategy in strategies:
            print(f"running strategy={strategy} requests={args.requests} concurrency={args.concurrency} ...")
            result = run_strategy(client, args, strategy)
            results.append(result)
            print(json.dumps(result, ensure_ascii=False))
    finally:
        if fault_endpoint:
            try:
                http("POST", fault_endpoint + "/internal/fault", body={"mode": "NORMAL"}, timeout=5)
            except Exception:
                pass
        try:
            client.set_strategy("llm-aware")
        except Exception:
            pass

    report = {
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "label": args.label,
        "model": args.model,
        "environment": "mock-worker" if args.prepare else "registered-worker",
        "slow_worker_index": args.slow_worker_index,
        "slow_delay_ms": args.slow_delay_ms if args.slow_worker_index >= 0 else 0,
        "results": results,
    }
    out_dir = Path(__file__).resolve().parent.parent / "benchmarks" / "results"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = Path(args.output) if args.output else out_dir / f"benchmark-{time.strftime('%Y%m%d-%H%M%S')}.json"
    out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"saved: {out_path}")
    print()
    print(f"{'strategy':<14}{'ok':>5}{'ttft_p50':>10}{'ttft_p95':>10}{'tpot_p50':>10}"
          f"{'req/s':>8}{'chunks/s':>10}{'cv':>7}  workers")
    for r in results:
        print(f"{r['strategy']:<14}{r['success']:>5}{str(r['ttft_p50_ms']):>10}{str(r['ttft_p95_ms']):>10}"
              f"{str(r['tpot_p50_ms']):>10}{str(r['throughput_requests_per_sec']):>8}"
              f"{str(r['throughput_output_chunks_per_sec']):>10}{str(r['worker_load_cv']):>7}  {r['worker_distribution']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
