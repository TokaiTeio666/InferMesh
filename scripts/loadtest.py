#!/usr/bin/env python3
"""
InferMesh load / stress test with persistent HTTP connections and concurrency levels.

Unlike `benchmark.py` (single-level, new connection per request), this tool:
  - keeps one HTTP/1.1 connection per virtual user (keep-alive)
  - runs multiple concurrency levels in one experiment
  - measures client-observed TTFT, TPOT, end-to-end latency, throughput,
    success/error rates, retries and worker distribution
  - supports streaming SSE and non-streaming requests
  - optionally parses usage.completion_tokens via stream_options.include_usage
  - writes a JSON report under benchmarks/results/

Examples:
  python scripts/loadtest.py --model qwen-real --concurrencies 1,2,4,8,16 \
      --requests 32 --max-tokens 64 --include-usage --label real-vllm-baseline

  python scripts/loadtest.py --model qwen-real --stream false \
      --concurrencies 1,4,8 --requests 16 --max-tokens 64 --label real-vllm-nonstream
"""

import argparse
import collections
import http.client
import json
import math
import statistics
import sys
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path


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


def parse_http_url(url):
    parsed = urllib.parse.urlparse(url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    base_path = parsed.path.rstrip("/")
    return parsed.scheme or "http", host, port, base_path


def gateway_admin_get(gw, admin_key, path, timeout=10):
    req = urllib.request.Request(gw.rstrip("/") + path,
                                 headers={"X-Admin-Key": admin_key, "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


def gateway_admin_post(gw, admin_key, path, payload=None, timeout=10):
    headers = {"X-Admin-Key": admin_key, "Accept": "application/json"}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    else:
        data = b""
    req = urllib.request.Request(gw.rstrip("/") + path, data=data,
                                 headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        print(f"warning: gateway admin POST {path} failed: {e}", file=sys.stderr)
        return None


class PersistentClient:
    """One persistent HTTP connection owned by a single virtual user thread."""

    def __init__(self, host, port, base_path, api_key, model, max_tokens, stream,
                 include_usage, ignore_eos, timeout, prompt_prefix):
        self.host = host
        self.port = port
        self.base_path = base_path
        self.api_key = api_key
        self.model = model
        self.max_tokens = max_tokens
        self.stream = stream
        self.include_usage = include_usage
        self.ignore_eos = ignore_eos
        self.timeout = timeout
        self.prompt_prefix = prompt_prefix
        self.conn = None

    def close(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None

    def _connect(self):
        if self.conn is None:
            self.conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        return self.conn

    def request(self, index):
        body = {
            "model": self.model,
            "max_tokens": self.max_tokens,
            "temperature": 0.2,
            "messages": [{
                "role": "user",
                "content": f"{self.prompt_prefix} #{index}：请用两句话解释分布式系统中的负载均衡。"
            }],
        }
        if self.stream:
            body["stream"] = True
            if self.include_usage:
                body["stream_options"] = {"include_usage": True}
        else:
            body["stream"] = False
        if self.ignore_eos:
            body["ignore_eos"] = True
        payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Authorization": "Bearer " + self.api_key,
            "Accept": "text/event-stream" if self.stream else "application/json",
            "Connection": "keep-alive",
        }

        start = time.perf_counter()
        ttft = None
        first_gen = None
        last_gen = None
        content_chunks = 0
        tokens = None
        error_code = None
        status = None
        headers_out = {}
        try:
            conn = self._connect()
            conn.request("POST", self.base_path + "/v1/chat/completions", body=payload, headers=headers)
            resp = conn.getresponse()
            status = resp.status
            headers_out = {k.lower(): v for k, v in resp.getheaders()}
            if self.stream and status == 200:
                while True:
                    line = resp.readline()
                    if not line:
                        break
                    text = line.decode("utf-8", errors="replace").strip()
                    if not text.startswith("data:"):
                        continue
                    data = text[5:].strip()
                    if data == "[DONE]":
                        continue
                    try:
                        obj = json.loads(data)
                    except Exception:
                        continue
                    if "error" in obj:
                        error_code = (obj.get("error") or {}).get("code", "error")
                        continue
                    usage = obj.get("usage")
                    if isinstance(usage, dict) and usage.get("completion_tokens") is not None:
                        tokens = usage["completion_tokens"]
                    choices = obj.get("choices") or []
                    if choices:
                        delta = choices[0].get("delta") or {}
                        if delta.get("content"):
                            now = time.perf_counter()
                            if ttft is None:
                                ttft = now - start
                                first_gen = now
                            last_gen = now
                            content_chunks += 1
            else:
                raw = resp.read()
                if status >= 400:
                    try:
                        err = json.loads(raw.decode("utf-8", errors="replace"))
                        if isinstance(err, dict) and isinstance(err.get("error"), dict):
                            error_code = err["error"].get("code") or "http_error"
                        else:
                            error_code = "http_error"
                    except Exception:
                        error_code = "http_error"
                elif not self.stream:
                    try:
                        obj = json.loads(raw.decode("utf-8", errors="replace"))
                        usage = obj.get("usage") or {}
                        if usage.get("completion_tokens") is not None:
                            tokens = usage["completion_tokens"]
                        choices = obj.get("choices") or []
                        content = ""
                        if choices:
                            message = choices[0].get("message") or {}
                            content = message.get("content") or ""
                        if content:
                            content_chunks = 1
                    except Exception:
                        error_code = "decode_error"
            end = time.perf_counter()
        except Exception as e:
            end = time.perf_counter()
            status = 0
            error_code = type(e).__name__
            self.close()

        ok = status == 200 and error_code is None and (content_chunks > 0 or (tokens or 0) > 0)
        if not ok:
            # Make sure a half-consumed connection is not reused.
            self.close()

        latency_ms = (end - start) * 1000
        ttft_ms = ttft * 1000 if ttft is not None else None
        tpot_ms = None
        if ttft is not None and content_chunks > 1 and last_gen is not None and first_gen is not None:
            gen = last_gen - first_gen
            if gen > 0:
                tpot_ms = (gen / (content_chunks - 1)) * 1000
        return {
            "ok": ok,
            "status": status,
            "error": error_code,
            "worker": headers_out.get("x-infermesh-worker"),
            "attempt": headers_out.get("x-infermesh-attempt"),
            "strategy": headers_out.get("x-infermesh-strategy"),
            "ttft_ms": ttft_ms,
            "latency_ms": latency_ms,
            "tpot_ms": tpot_ms,
            "content_chunks": content_chunks,
            "tokens": tokens if tokens is not None else (content_chunks if ok else 0),
            "usage_tokens": tokens,
        }


def run_level(host, port, base_path, args, concurrency, total_requests):
    # Warm up without recording, using a few persistent clients.
    warm_clients = []
    warm_n = max(2, min(concurrency, 4))
    for i in range(warm_n):
        warm_clients.append(PersistentClient(host, port, base_path, args.api_key, args.model,
                                             min(16, args.max_tokens), args.stream, args.include_usage,
                                             args.ignore_eos, args.timeout, "预热请求"))
    try:
        threads = [threading.Thread(target=lambda c=c, i=i: c.request(100000 + i))
                   for i, c in enumerate(warm_clients)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    finally:
        for c in warm_clients:
            c.close()

    queue = collections.deque(range(total_requests))
    lock = threading.Lock()
    results = []
    errors_started = []

    def worker():
        client = PersistentClient(host, port, base_path, args.api_key, args.model,
                                  args.max_tokens, args.stream, args.include_usage,
                                  args.ignore_eos, args.timeout, "压测请求")
        try:
            while True:
                with lock:
                    if not queue:
                        return
                    idx = queue.popleft()
                results.append(client.request(idx))
        finally:
            client.close()

    wall_start = time.perf_counter()
    threads = [threading.Thread(target=worker, name=f"vu-{i}") for i in range(concurrency)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    wall = time.perf_counter() - wall_start

    ok = [r for r in results if r["ok"]]
    ttfts = [r["ttft_ms"] for r in ok if r["ttft_ms"] is not None]
    latencies = [r["latency_ms"] for r in ok]
    tpots = [r["tpot_ms"] for r in ok if r["tpot_ms"] is not None]
    tokens_total = sum(r["tokens"] for r in ok)
    usage_tokens_total = sum(r["usage_tokens"] for r in ok if r["usage_tokens"] is not None)
    statuses = collections.Counter(str(r["status"]) for r in results)
    error_codes = collections.Counter(r["error"] for r in results if r["error"])
    workers = collections.Counter(r["worker"] for r in ok if r["worker"])
    attempts = collections.Counter(str(r["attempt"]) for r in ok if r["attempt"])
    retried = sum(1 for r in results if r["attempt"] not in (None, "1"))

    return {
        "concurrency": concurrency,
        "requests": total_requests,
        "success": len(ok),
        "success_rate": round(len(ok) / total_requests, 4) if total_requests else 0,
        "statuses": dict(statuses),
        "errors": dict(error_codes),
        "wall_seconds": round(wall, 3),
        "request_throughput": round(len(ok) / wall, 3) if wall > 0 else 0,
        "token_throughput": round(tokens_total / wall, 2) if wall > 0 else 0,
        "output_tokens_total": tokens_total,
        "usage_tokens_total": usage_tokens_total if usage_tokens_total > 0 else None,
        "ttft_ms_p50": round(percentile(ttfts, 0.50), 2) if ttfts else None,
        "ttft_ms_p95": round(percentile(ttfts, 0.95), 2) if ttfts else None,
        "ttft_ms_p99": round(percentile(ttfts, 0.99), 2) if ttfts else None,
        "ttft_ms_avg": round(statistics.mean(ttfts), 2) if ttfts else None,
        "latency_ms_p50": round(percentile(latencies, 0.50), 2) if latencies else None,
        "latency_ms_p95": round(percentile(latencies, 0.95), 2) if latencies else None,
        "latency_ms_p99": round(percentile(latencies, 0.99), 2) if latencies else None,
        "latency_ms_avg": round(statistics.mean(latencies), 2) if latencies else None,
        "tpot_ms_p50": round(percentile(tpots, 0.50), 2) if tpots else None,
        "tpot_ms_p95": round(percentile(tpots, 0.95), 2) if tpots else None,
        "worker_distribution": dict(workers),
        "worker_load_cv": round(statistics.pstdev(list(workers.values())) / statistics.mean(list(workers.values())), 4)
        if workers else None,
        "attempts": dict(attempts),
        "retried_requests": retried,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--cp", default="http://127.0.0.1:18081")
    parser.add_argument("--gw", default="http://127.0.0.1:18080")
    parser.add_argument("--admin-key", default="infermesh-admin-key")
    parser.add_argument("--api-key", default="infermesh-local-key")
    parser.add_argument("--model", default="qwen-real")
    parser.add_argument("--concurrencies", default="1,2,4,8,16",
                        help="comma separated concurrency levels")
    parser.add_argument("--requests", type=int, default=32,
                        help="total requests per concurrency level")
    parser.add_argument("--max-tokens", type=int, default=64)
    parser.add_argument("--stream", type=lambda s: s.lower() not in ("false", "0", "no"), default=True)
    parser.add_argument("--include-usage", action="store_true",
                        help="send stream_options.include_usage (real vLLM supports it)")
    parser.add_argument("--ignore-eos", action="store_true",
                        help="send ignore_eos=true so every response has exactly max_tokens")
    parser.add_argument("--timeout", type=float, default=180.0)
    parser.add_argument("--strategy", default="",
                        help="optional strategy to set before running (round-robin|least-loaded|llm-aware)")
    parser.add_argument("--label", default="")
    parser.add_argument("--notes", default="")
    parser.add_argument("--output", default="")
    args = parser.parse_args()

    levels = [int(x.strip()) for x in args.concurrencies.split(",") if x.strip()]
    scheme, host, port, base_path = parse_http_url(args.gw)

    if args.strategy:
        # Set the strategy on the target gateway itself (important when testing
        # a non-default gateway port / A-B gateway instance).
        result = gateway_admin_post(args.gw, args.admin_key,
                                    f"/internal/scheduler/strategy?strategy={args.strategy}",
                                    {"strategy": args.strategy})
        if not result or result.get("strategy") != args.strategy:
            print(f"warning: failed to set strategy {args.strategy} on {args.gw}: {result}",
                  file=sys.stderr)

    scheduler_before = gateway_admin_get(args.gw, args.admin_key, "/internal/scheduler/status")
    workers_before = gateway_admin_get(args.gw, args.admin_key, "/internal/workers")

    level_reports = []
    for concurrency in levels:
        print(f"level concurrency={concurrency} requests={args.requests} max_tokens={args.max_tokens} stream={args.stream} ...",
              flush=True)
        report = run_level(host, port, base_path, args, concurrency, args.requests)
        level_reports.append(report)
        print(json.dumps(report, ensure_ascii=False))

    scheduler_after = gateway_admin_get(args.gw, args.admin_key, "/internal/scheduler/status")
    result = {
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "label": args.label,
        "notes": args.notes,
        "model": args.model,
        "gateway": args.gw,
        "stream": args.stream,
        "include_usage": args.include_usage,
        "ignore_eos": args.ignore_eos,
        "max_tokens": args.max_tokens,
        "requests_per_level": args.requests,
        "concurrencies": levels,
        "strategy": (scheduler_before or {}).get("strategy"),
        "scheduler_after": (scheduler_after or {}).get("strategy"),
        "worker_count": (workers_before or {}).get("workerCount"),
        "levels": level_reports,
    }

    out_dir = Path(__file__).resolve().parent.parent / "benchmarks" / "results"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = Path(args.output) if args.output else out_dir / f"loadtest-{time.strftime('%Y%m%d-%H%M%S')}.json"
    out_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"saved: {out_path}")
    print()
    print(f"{'conc':>5}{'ok':>7}{'req/s':>9}{'tok/s':>9}{'ttft_p50':>10}{'ttft_p95':>10}"
          f"{'lat_p50':>10}{'lat_p95':>10}{'tpot_p50':>10}  errors")
    for r in level_reports:
        print(f"{r['concurrency']:>5}{str(r['success']) + '/' + str(r['requests']):>7}"
              f"{r['request_throughput']:>9}{r['token_throughput']:>9}"
              f"{str(r['ttft_ms_p50']):>10}{str(r['ttft_ms_p95']):>10}"
              f"{str(r['latency_ms_p50']):>10}{str(r['latency_ms_p95']):>10}"
              f"{str(r['tpot_ms_p50']):>10}  {r['errors']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
