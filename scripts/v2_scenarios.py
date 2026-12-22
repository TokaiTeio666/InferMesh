#!/usr/bin/env python3
"""
V2 scenario benchmark: priority isolation under saturation.

Sends a background stream of low-priority (P3) long requests that saturate all
worker slots, while periodically sending high-priority (P0) short probes. The
Redis priority queue should admit P0 probes ahead of queued P3 work, keeping
P0 TTFT far below P3 wait+prefill latency.

Writes a JSON report under benchmarks/results/.
"""

import argparse
import collections
import concurrent.futures
import json
import math
import statistics
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path


def percentile(values, p):
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return s[0]
    rank = (len(s) - 1) * p
    lo, hi = math.floor(rank), math.ceil(rank)
    if lo == hi:
        return s[lo]
    return s[lo] + (s[hi] - s[lo]) * (rank - lo)


def summarize(samples):
    ok = [s for s in samples if s["status"] == 200]
    ttft = [s["ttft"] for s in ok if s["ttft"] is not None]
    elapsed = [s["elapsed"] for s in ok]
    workers = collections.Counter(s["worker"] for s in ok if s["worker"])
    return {
        "requests": len(samples),
        "success": len(ok),
        "statuses": dict(collections.Counter(str(s["status"]) for s in samples)),
        "ttft_ms_p50": round(percentile(ttft, 0.50) * 1000, 2) if ttft else None,
        "ttft_ms_p95": round(percentile(ttft, 0.95) * 1000, 2) if ttft else None,
        "ttft_ms_avg": round(statistics.mean(ttft) * 1000, 2) if ttft else None,
        "elapsed_ms_p50": round(percentile(elapsed, 0.50) * 1000, 2) if elapsed else None,
        "elapsed_ms_p95": round(percentile(elapsed, 0.95) * 1000, 2) if elapsed else None,
        "worker_distribution": dict(workers),
    }


def request(gw, api_key, model, max_tokens, priority):
    payload = json.dumps({
        "model": model,
        "stream": True,
        "max_tokens": max_tokens,
        "ignore_eos": True,
        "messages": [{"role": "user", "content": f"v2 priority scenario p{priority} {time.time()}"}],
    }).encode("utf-8")
    req = urllib.request.Request(gw.rstrip("/") + "/v1/chat/completions", data=payload,
                                 headers={"Content-Type": "application/json",
                                          "Authorization": "Bearer " + api_key,
                                          "X-InferMesh-Priority": str(priority)})
    t0 = time.perf_counter()
    ttft = None
    status = 0
    worker = None
    body = ""
    try:
        with urllib.request.urlopen(req, timeout=90) as resp:
            status = resp.status
            worker = resp.headers.get("X-InferMesh-Worker")
            for line in resp:
                if line.startswith(b"data:") and line.strip() != b"data: [DONE]":
                    if ttft is None:
                        ttft = time.perf_counter() - t0
    except urllib.error.HTTPError as e:
        status = e.code
        body = e.read().decode("utf-8", errors="replace")[:200]
    except Exception as e:
        status = 0
        body = str(e)[:200]
    return {"status": status, "worker": worker, "ttft": ttft,
            "elapsed": time.perf_counter() - t0, "body": body}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--gw", default="http://127.0.0.1:18080")
    parser.add_argument("--api-key", default="infermesh-local-key")
    parser.add_argument("--model", default="v2-bench")
    parser.add_argument("--background", type=int, default=8)
    parser.add_argument("--bg-max-tokens", type=int, default=60)
    parser.add_argument("--duration", type=float, default=12.0)
    parser.add_argument("--probe-interval", type=float, default=0.35)
    parser.add_argument("--probe-max-tokens", type=int, default=8)
    parser.add_argument("--label", default="v2-priority-isolation")
    args = parser.parse_args()

    stop = threading.Event()
    bg_results = []
    lock = threading.Lock()

    def bg_worker():
        while not stop.is_set():
            r = request(args.gw, args.api_key, args.model, args.bg_max_tokens, 3)
            with lock:
                bg_results.append(r)

    threads = [threading.Thread(target=bg_worker, daemon=True) for _ in range(args.background)]
    for t in threads:
        t.start()
    time.sleep(0.4)  # let background fill the worker slots

    p0_results = []
    deadline = time.perf_counter() + args.duration
    while time.perf_counter() < deadline:
        p0_results.append(request(args.gw, args.api_key, args.model, args.probe_max_tokens, 0))
        time.sleep(args.probe_interval)

    stop.set()
    for t in threads:
        t.join(timeout=30)

    p0 = summarize(p0_results)
    p3 = summarize(bg_results)
    report = {
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "label": args.label,
        "model": args.model,
        "background_concurrency": args.background,
        "duration_seconds": args.duration,
        "p0": p0,
        "p3_background": p3,
        "p0_ttft_avg_ms": p0["ttft_ms_avg"],
        "p3_ttft_avg_ms": p3["ttft_ms_avg"],
    }
    out_dir = Path(__file__).resolve().parent.parent / "benchmarks" / "results"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"v2-priority-{time.strftime('%Y%m%d-%H%M%S')}.json"
    out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False, indent=2))
    print(f"saved: {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
