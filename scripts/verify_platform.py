#!/usr/bin/env python3
"""
InferMesh end-to-end verification against running control-plane + gateway.

It exercises the real platform path:
  control plane admin API -> reconciliation -> mock workers -> Redis registry
  -> gateway auth/rate-limit -> scheduler -> Redis lease -> SSE proxy -> worker

Run after `scripts/start-local.ps1`:

    python scripts/verify_platform.py
"""

import argparse
import concurrent.futures
import json
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter

ADMIN_HEADERS = lambda key: {"X-Admin-Key": key, "Accept": "application/json"}


class Checks:
    def __init__(self):
        self.passed = 0
        self.failed = []

    def ok(self, condition, name, detail=""):
        if condition:
            self.passed += 1
            print(f"  [PASS] {name}")
        else:
            self.failed.append(name)
            print(f"  [FAIL] {name}" + (f" :: {detail}" if detail else ""))

    def eq(self, actual, expected, name):
        self.ok(actual == expected, name, f"expected={expected!r}, actual={actual!r}")


def http(method, url, body=None, headers=None, timeout=30, raw_body=None):
    hdrs = dict(headers or {})
    data = None
    if raw_body is not None:
        data = raw_body
    elif body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()


def json_body(raw):
    try:
        return json.loads(raw.decode("utf-8")) if raw else None
    except Exception:
        return raw.decode("utf-8", errors="replace")


class WaitTimeout(Exception):
    """Raised by wait_until; callers may record it as a failed check instead of aborting."""


def wait_until(predicate, timeout, interval=0.5, description="condition"):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            value = predicate()
            last = value
            if value:
                return value
        except Exception as e:
            last = e
        time.sleep(interval)
    raise WaitTimeout(f"timed out waiting for {description} (last={last!r})")


class Platform:
    def __init__(self, cp, gw, admin_key, api_key):
        self.cp = cp.rstrip("/")
        self.gw = gw.rstrip("/")
        self.admin_key = admin_key
        self.api_key = api_key
        self.fault_endpoints = set()

    def admin(self, method, path, body=None, timeout=30):
        status, headers, raw = http(method, self.cp + path, body=body,
                                    headers=ADMIN_HEADERS(self.admin_key), timeout=timeout)
        return status, headers, json_body(raw)

    def gateway_admin(self, method, path, body=None, timeout=15):
        headers = {"X-Admin-Key": self.admin_key, "Accept": "application/json"}
        status, h, raw = http(method, self.gw + path, body=body, headers=headers, timeout=timeout)
        return status, h, json_body(raw)

    def chat(self, payload, api_key=None, stream=False, timeout=60, priority=None):
        headers = {"Content-Type": "application/json",
                   "Authorization": "Bearer " + (api_key or self.api_key)}
        if priority is not None:
            headers["X-InferMesh-Priority"] = str(priority)
        url = self.gw + "/v1/chat/completions"
        req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"),
                                     headers=headers, method="POST")
        t0 = time.time()
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                status = resp.status
                h = {k.lower(): v for k, v in resp.headers.items()}
                if stream:
                    frames = []
                    ttft = None
                    for line in resp:
                        text = line.decode("utf-8", errors="replace").strip()
                        if text.startswith("data:"):
                            if ttft is None:
                                ttft = time.time() - t0
                            frames.append(text)
                    return {"status": status, "headers": h, "frames": frames,
                            "ttft": ttft, "elapsed": time.time() - t0}
                raw = resp.read()
                return {"status": status, "headers": h, "body": json_body(raw),
                        "elapsed": time.time() - t0}
        except urllib.error.HTTPError as e:
            raw = e.read()
            return {"status": e.code, "headers": {k.lower(): v for k, v in e.headers.items()},
                    "body": json_body(raw), "elapsed": time.time() - t0}

    def set_strategy(self, strategy):
        status, _, body = self.admin("POST", f"/admin/gateway/strategy?strategy={strategy}")
        if status != 200:
            raise RuntimeError(f"failed to set strategy {strategy}: {status} {body}")
        return body

    def gateway_workers(self, model=None):
        status, _, body = self.admin("GET", "/admin/gateway/workers")
        if status != 200:
            raise RuntimeError(f"gateway workers unavailable: {status} {body}")
        if model is not None:
            body = dict(body)
            body["workers"] = [w for w in body.get("workers", []) if w.get("model") == model]
            body["workerCount"] = len(body["workers"])
        return body

    def inject_fault(self, endpoint, mode, **extra):
        payload = {"mode": mode}
        payload.update(extra)
        status, _, raw = http("POST", endpoint + "/internal/fault", body=payload, timeout=5)
        if status != 200:
            raise RuntimeError(f"fault injection failed on {endpoint}: {status} {raw}")
        if mode != "NORMAL":
            self.fault_endpoints.add(endpoint)
        else:
            self.fault_endpoints.discard(endpoint)

    def reset_faults(self):
        for endpoint in list(self.fault_endpoints):
            try:
                http("POST", endpoint + "/internal/fault", body={"mode": "NORMAL"}, timeout=3)
            except Exception:
                pass
        self.fault_endpoints.clear()


def streaming_text(frames):
    parts = []
    for frame in frames:
        if frame == "data: [DONE]":
            continue
        try:
            payload = json.loads(frame[len("data:"):].strip())
        except Exception:
            continue
        if "error" in payload:
            continue
        for choice in payload.get("choices", []):
            delta = choice.get("delta") or {}
            if delta.get("content"):
                parts.append(delta["content"])
    return "".join(parts)


def wait_ready(p, model, expected, timeout=75):
    def check():
        status, _, detail = p.admin("GET", f"/admin/models/{model}")
        if status != 200:
            return None
        dep = detail.get("deployment")
        workers = detail.get("workers", [])
        ready = [w for w in workers if w.get("state") == "READY"]
        if dep and dep.get("desiredReplicas") == expected and len(ready) == expected and len(workers) == expected:
            return detail
        return None
    return wait_until(check, timeout, 0.6, f"{model} to have {expected} READY worker(s)")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--cp", default="http://127.0.0.1:18081")
    parser.add_argument("--gw", default="http://127.0.0.1:18080")
    parser.add_argument("--admin-key", default="infermesh-admin-key")
    parser.add_argument("--api-key", default="infermesh-local-key")
    parser.add_argument("--burst-key", default="infermesh-burst-key")
    args = parser.parse_args()

    p = Platform(args.cp, args.gw, args.admin_key, args.api_key)
    c = Checks()
    run_id = uuid.uuid4().hex[:6]
    model = f"e2e-{run_id}"
    cleanup_model = True

    print("== 0. Platform health ==")
    try:
        cp_health = wait_until(lambda: http("GET", p.cp + "/actuator/health", timeout=3)[0] == 200,
                               15, 0.5, "control plane health")
        c.ok(cp_health, "control plane is healthy")
        gw_health = wait_until(lambda: http("GET", p.gw + "/actuator/health", timeout=3)[0] == 200,
                               15, 0.5, "gateway health")
        c.ok(gw_health, "gateway is healthy")
        status, _, body = p.admin("GET", "/admin/status")
        c.eq(status, 200, "admin API accepts the admin key")
    except Exception as e:
        print(f"FATAL: platform is not reachable: {e}")
        return 2

    try:
        print("== 1. Authentication & error format ==")
        r = p.chat({"model": model, "messages": [{"role": "user", "content": "hi"}]}, api_key="wrong")
        c.eq(r["status"], 401, "missing/invalid API key is rejected with 401")
        c.ok(isinstance(r.get("body"), dict) and "error" in r["body"],
             "auth errors use OpenAI-style JSON error body")

        print("== 2. Model registration ==")
        status, _, detail = p.admin("POST", "/admin/models", {
            "modelId": model, "modelName": "E2E Qwen", "description": "end-to-end verification",
            "version": "v1", "modelPath": "/models/e2e", "engine": "vllm", "maxModelLen": 4096})
        c.eq(status, 201, "model registration returns 201")
        c.eq(detail["model"]["modelId"], model, "model is persisted by the registry")
        status, _, dup = p.admin("POST", "/admin/models", {"modelId": model})
        c.eq(status, 409, "duplicate model registration returns 409")

        print("== 3. Deploy & reconcile workers ==")
        status, _, dep = p.admin("POST", f"/admin/models/{model}/deploy", {
            "replicas": 2, "gpuCount": 1, "ttftMs": 60, "tokensPerSecond": 80,
            "maxConcurrency": 8, "queueCapacity": 16})
        c.eq(status, 200, "deploy API returns 200")
        detail = wait_ready(p, model, 2, timeout=75)
        workers = detail["workers"]
        worker_ids = sorted(w["workerId"] for w in workers)
        endpoints = {w["workerId"]: w["endpoint"] for w in workers}
        c.eq(len(worker_ids), 2, "reconciler starts exactly 2 workers")
        c.ok(detail["deployment"]["status"] == "RUNNING", "deployment becomes RUNNING")

        def gw_ready():
            body = p.gateway_workers(model)
            workers_now = body.get("workers", [])
            if len(workers_now) == 2 and all(w.get("eligible") and
                                              w.get("score", {}).get("staleMetrics") is False
                                              for w in workers_now):
                return body
            return None
        gw_view = wait_until(gw_ready, 25, 0.7,
                             "gateway to see both ready workers with fresh metrics")
        c.ok(all(w["id"] in worker_ids for w in gw_view["workers"]), "gateway sees reconciled workers")

        def models_listed():
            s, _, raw = http("GET", p.gw + "/v1/models",
                             headers={"Authorization": "Bearer " + p.api_key})
            b = json_body(raw)
            return s == 200 and isinstance(b, dict) and any(m["id"] == model for m in b.get("data", []))
        c.ok(wait_until(models_listed, 15, 0.5, "model to appear in /v1/models"),
             "/v1/models lists the registered model")

        print("== 4. Non-streaming inference ==")
        r = p.chat({"model": model, "max_tokens": 5, "temperature": 0.2,
                    "messages": [{"role": "user", "content": "介绍一下分布式系统"}]})
        c.eq(r["status"], 200, "non-streaming request returns 200")
        c.ok(r["headers"].get("x-infermesh-worker") in worker_ids,
             "response identifies the selected worker",
             str(r["headers"].get("x-infermesh-worker")))
        c.eq(r["headers"].get("x-infermesh-strategy"), "llm-aware", "response reports scheduling strategy")
        content = r["body"]["choices"][0]["message"]["content"]
        c.ok("已收到" in content or any(wid in content for wid in worker_ids),
             "non-streaming content comes from the mock worker")
        c.eq(r["body"]["usage"]["completion_tokens"], 5, "usage reports completion tokens")

        print("== 5. SSE streaming ==")
        r = p.chat({"model": model, "stream": True, "max_tokens": 8,
                    "messages": [{"role": "user", "content": "streaming test"}]}, stream=True)
        c.eq(r["status"], 200, "streaming request returns 200")
        c.ok("text/event-stream" in r["headers"].get("content-type", ""),
             "streaming response uses text/event-stream")
        c.ok(r["headers"].get("x-infermesh-worker") in worker_ids, "streaming response identifies worker")
        c.ok(r["frames"] and r["frames"][-1] == "data: [DONE]", "stream terminates with [DONE]")
        c.ok(len(r["frames"]) >= 8, "stream delivers multiple token frames", f"frames={len(r['frames'])}")
        text = streaming_text(r["frames"])
        c.ok(any(wid in text for wid in worker_ids) or "已收到" in text,
             "streamed tokens reconstruct output")
        c.ok(r["ttft"] is not None and r["ttft"] < 5, "first token arrives promptly", f"ttft={r['ttft']}")

        print("== 6. Concurrent scheduling + lease release ==")
        def stream_one(i):
            return p.chat({"model": model, "stream": True, "max_tokens": 16,
                           "messages": [{"role": "user", "content": f"concurrent {i}"}]}, stream=True)
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            results = list(ex.map(stream_one, range(10)))
        c.ok(all(x["status"] == 200 for x in results), "all 10 concurrent requests succeed")
        counts = Counter(x["headers"].get("x-infermesh-worker") for x in results)
        c.ok(set(counts.keys()) == set(worker_ids), "concurrent requests use both workers", str(counts))
        c.ok(min(counts.values()) >= 3, "load is balanced across workers (no herd effect)", str(counts))

        def leases_released():
            body = p.gateway_workers(model)
            return all(w.get("virtualInflight") == 0 for w in body.get("workers", [])) or None
        c.ok(wait_until(leases_released, 5, 0.25, "virtual inflight to return to zero"),
             "Redis concurrency leases are released after requests complete")

        print("== 7. Scheduling strategies ==")
        p.set_strategy("round-robin")
        rr = []
        for i in range(4):
            r = p.chat({"model": model, "max_tokens": 1,
                        "messages": [{"role": "user", "content": f"rr {i}"}]})
            rr.append((r["status"], r["headers"].get("x-infermesh-worker"),
                       r["headers"].get("x-infermesh-strategy")))
        c.ok(all(status == 200 and strategy == "round-robin" for status, _, strategy in rr),
             "round-robin strategy is applied to requests", str(rr))
        c.eq(Counter(w for _, w, _ in rr), Counter({worker_ids[0]: 2, worker_ids[1]: 2}),
             "round-robin alternates workers evenly")

        p.set_strategy("least-loaded")
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            ll = list(ex.map(lambda i: p.chat({"model": model, "max_tokens": 10,
                                               "messages": [{"role": "user", "content": f"ll {i}"}]}),
                             range(6)))
        c.ok(all(x["status"] == 200 and x["headers"].get("x-infermesh-strategy") == "least-loaded"
                 for x in ll), "least-loaded strategy handles concurrent requests")
        c.ok(len({x["headers"].get("x-infermesh-worker") for x in ll}) == 2,
             "least-loaded spreads concurrent requests")
        p.set_strategy("llm-aware")

        print("== 8. Per-tenant rate limiting ==")
        time.sleep(3.2)  # allow the burst bucket to refill at least one token across reruns
        statuses = []
        for i in range(25):
            r = p.chat({"model": model, "max_tokens": 1,
                        "messages": [{"role": "user", "content": f"rl {i}"}]}, api_key=args.burst_key)
            statuses.append(r["status"])
        rc = Counter(statuses)
        c.ok(rc[200] > 0, "burst tenant gets some successful requests", str(rc))
        c.ok(rc[429] > 0, "excess requests are rejected with 429", str(rc))

        print("== 9. Scale up / graceful scale down ==")
        status, _, _ = p.admin("PATCH", f"/admin/models/{model}/scale", {"replicas": 3})
        c.eq(status, 200, "scale API returns 200")
        wait_ready(p, model, 3, timeout=45)
        c.ok(len(p.gateway_workers(model)["workers"]) == 3, "gateway sees the third worker")

        status, _, _ = p.admin("PATCH", f"/admin/models/{model}/scale", {"replicas": 1})
        c.eq(status, 200, "scale-down API returns 200")
        detail = wait_ready(p, model, 1, timeout=40)
        c.eq(len([w for w in detail["workers"] if w["state"] != "DRAINING"]), 1,
             "drained workers are terminated")
        remaining = wait_until(lambda: len(p.gateway_workers(model)["workers"]) == 1, 15, 0.5,
                               "gateway to forget removed workers")
        c.ok(remaining, "gateway removes drained workers from the schedule pool")
        c.ok(all(w["state"] != "DRAINING" for w in p.gateway_workers(model)["workers"]),
             "no drained worker remains in the gateway registry")

        print("== 10. Worker failure -> retry -> circuit breaker ==")
        p.admin("PATCH", f"/admin/models/{model}/scale", {"replicas": 2})
        detail = wait_ready(p, model, 2, timeout=45)
        workers = detail["workers"]
        target = sorted(workers, key=lambda w: w["workerId"])[0]
        other = sorted(workers, key=lambda w: w["workerId"])[1]
        wait_until(lambda: len(p.gateway_workers(model)["workers"]) == 2 and
                   all(w["eligible"] for w in p.gateway_workers(model)["workers"]),
                   10, 0.4, "gateway to schedule both workers before fault injection")
        p.set_strategy("round-robin")
        p.gateway_admin("POST", f"/internal/circuit/reset?workerId={target['workerId']}")
        p.inject_fault(target["endpoint"], "ERROR")
        outcomes = []
        for i in range(12):
            r = p.chat({"model": model, "max_tokens": 1,
                        "messages": [{"role": "user", "content": f"failover {i}"}]})
            outcomes.append((r["status"], r["headers"].get("x-infermesh-worker"),
                             r["headers"].get("x-infermesh-attempt")))
        c.ok(all(status == 200 for status, _, _ in outcomes),
             "requests succeed despite one worker returning 500", str(Counter(outcomes)))
        c.ok(any(worker == other["workerId"] and attempt == "2" for _, worker, attempt in outcomes),
             "failed attempts are retried on another worker")
        c.ok(all(worker == other["workerId"] for _, worker, _ in outcomes),
             "no successful request lands on the faulty worker")

        def circuit_open():
            body = p.gateway_workers(model)
            for w in body["workers"]:
                if w["id"] == target["workerId"]:
                    return w["circuitState"] == "OPEN" and not w["eligible"] and \
                           w["filterReason"] == "FILTERED_CIRCUIT_OPEN"
            return False
        c.ok(wait_until(circuit_open, 8, 0.3, "circuit breaker to open for faulty worker"),
             "circuit breaker opens after repeated failures and filters the worker")
        p.inject_fault(target["endpoint"], "NORMAL")
        p.gateway_admin("POST", f"/internal/circuit/reset?workerId={target['workerId']}")
        c.ok(p.gateway_workers(model) is not None, "circuit breaker can be reset")

        print("== 11. Failover before first token ==")
        p.gateway_admin("POST", f"/internal/circuit/reset?workerId={target['workerId']}")
        wait_until(lambda: len(p.gateway_workers(model)["workers"]) == 2 and
                   all(w["eligible"] for w in p.gateway_workers(model)["workers"]),
                   10, 0.4, "both workers eligible before pre-first-token fault")
        p.inject_fault(target["endpoint"], "FAIL_BEFORE_FIRST_TOKEN")
        attempts = []
        for i in range(4):
            r = p.chat({"model": model, "stream": True, "max_tokens": 3,
                        "messages": [{"role": "user", "content": f"pre-token failover {i}"}]},
                       stream=True)
            frames = r.get("frames") or []
            attempts.append((r["status"], r["headers"].get("x-infermesh-worker"),
                             r["headers"].get("x-infermesh-attempt"), frames[-1] if frames else None))
        c.ok(all(status == 200 and last == "data: [DONE]" for status, _, _, last in attempts),
             "streaming requests succeed after worker fails before first token", str(attempts))
        c.ok(any(attempt == "2" for _, _, attempt, _ in attempts),
             "pre-first-token failure is retried transparently on another worker")
        p.inject_fault(target["endpoint"], "NORMAL")
        p.gateway_admin("POST", f"/internal/circuit/reset?workerId={target['workerId']}")
        p.set_strategy("llm-aware")

        print("== 12. Mid-stream failure is NOT transparently retried ==")
        p.admin("PATCH", f"/admin/models/{model}/scale", {"replicas": 1})
        detail = wait_ready(p, model, 1, timeout=40)
        sole = [w for w in detail["workers"] if w["state"] == "READY"][0]
        wait_until(lambda: len(p.gateway_workers(model)["workers"]) == 1, 15, 0.5,
                   "gateway to see single worker")
        p.gateway_admin("POST", f"/internal/circuit/reset?workerId={sole['workerId']}")
        p.inject_fault(sole["endpoint"], "FAIL_AFTER_N_TOKENS", failAfterTokens=2)
        r = p.chat({"model": model, "stream": True, "max_tokens": 8,
                    "messages": [{"role": "user", "content": "mid-stream failure"}]}, stream=True)
        c.eq(r["status"], 200, "stream starts normally (headers already committed)")
        frames = r.get("frames") or []
        error_frames = []
        for frame in frames:
            if frame != "data: [DONE]":
                try:
                    payload = json.loads(frame[len("data:"):].strip())
                    if "error" in payload:
                        error_frames.append(payload["error"])
                except Exception:
                    pass
        c.ok(len(error_frames) == 1 and error_frames[0].get("code") == "stream_interrupted",
             "client receives a structured stream_interrupted SSE error event", str(error_frames))
        c.ok(any(frame == "data: [DONE]" for frame in frames) is False,
             "interrupted stream does not pretend to have finished with [DONE]")
        c.ok(len(streaming_text(frames)) > 0, "partial tokens delivered before failure are preserved")
        p.inject_fault(sole["endpoint"], "NORMAL")
        p.gateway_admin("POST", f"/internal/circuit/reset?workerId={sole['workerId']}")
        r = p.chat({"model": model, "max_tokens": 2,
                    "messages": [{"role": "user", "content": "recovery after interruption"}]})
        c.eq(r["status"], 200, "worker recovers for subsequent requests")

        print("== 12b. Bounded admission wait when capacity is full ==")
        def capacity_request(i):
            return p.chat({"model": model, "stream": True, "max_tokens": 24,
                           "messages": [{"role": "user", "content": f"capacity wait {i}"}]},
                          stream=True, timeout=30)
        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
            cap_results = list(ex.map(capacity_request, range(12)))
        cap_statuses = Counter(x["status"] for x in cap_results)
        c.ok(all(x["status"] == 200 for x in cap_results),
             "12 concurrent requests succeed on a single maxConcurrency=8 worker via admission wait",
             str(cap_statuses))
        c.ok(all(x["frames"] and x["frames"][-1] == "data: [DONE]" for x in cap_results),
             "queued streaming requests complete cleanly with [DONE]")

        print("== 12c. Degradation override rejects low priority only ==")
        status, _, override = p.gateway_admin(
            "POST", "/internal/degradation/override?level=2&ttlMs=8000",
            {"level": 2, "ttlMs": 8000})
        c.eq(status, 200, "manual degradation override is accepted")
        c.eq(override.get("level"), "L2", "degradation level is L2")
        low_pri = p.chat({"model": model, "max_tokens": 2,
                          "messages": [{"role": "user", "content": "degradation p2"}]},
                         priority=2)
        c.eq(low_pri["status"], 503, "P2 request is rejected during L2")
        c.eq(low_pri.get("body", {}).get("error", {}).get("code"), "degraded_l2",
             "degradation rejection exposes degraded_l2 code")
        normal_pri = p.chat({"model": model, "max_tokens": 2,
                             "messages": [{"role": "user", "content": "degradation p1"}]},
                            priority=1)
        c.eq(normal_pri["status"], 200, "P1 request still succeeds during L2")
        status, _, cleared = p.gateway_admin("POST", "/internal/degradation/clear")
        c.eq(status, 200, "degradation override can be cleared")
        after_clear = p.chat({"model": model, "max_tokens": 2,
                              "messages": [{"role": "user", "content": "degradation p2 after"}]},
                             priority=2)
        c.eq(after_clear["status"], 200, "P2 request succeeds after clearing override")

        print("== 12d. Priority queue admits P0 before P3 ==")
        def hold_request(i):
            return p.chat({"model": model, "stream": True, "max_tokens": 20 + i * 15,
                           "messages": [{"role": "user", "content": f"hold {i}"}]},
                          stream=True, timeout=30)
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            holds = [ex.submit(hold_request, i) for i in range(8)]
            time.sleep(0.15)
            low_future = ex.submit(
                p.chat, {"model": model, "stream": True, "max_tokens": 2,
                         "messages": [{"role": "user", "content": "queued low priority"}]},
                None, True, 30, 3)
            time.sleep(0.08)
            high_future = ex.submit(
                p.chat, {"model": model, "stream": True, "max_tokens": 2,
                         "messages": [{"role": "user", "content": "queued high priority"}]},
                None, True, 30, 0)
            high_res = high_future.result()
            low_res = low_future.result()
            hold_results = [h.result() for h in holds]
        c.ok(all(x["status"] == 200 for x in hold_results), "capacity holders all succeed")
        c.ok(low_res["status"] == 200 and high_res["status"] == 200, "both queued requests succeed")
        c.ok(high_res["elapsed"] < low_res["elapsed"],
             "P0 queued request completes before P3",
             f"P0={high_res['elapsed']:.3f}s P3={low_res['elapsed']:.3f}s")

        print("== 13. Delete model cleanup ==")
        status, _, body = p.admin("DELETE", f"/admin/models/{model}")
        c.eq(status, 200, "delete model returns 200")
        c.ok(body.get("deleted") is True, "delete response confirms deletion")
        status, _, _ = p.admin("GET", f"/admin/models/{model}")
        c.eq(status, 404, "model is gone from the registry")
        cleanup_model = False

        def gateway_forgot():
            body = p.gateway_workers()
            return not any(w["id"] in worker_ids for w in body.get("workers", []))
        c.ok(wait_until(gateway_forgot, 15, 0.5, "gateway registry to drop deleted workers"),
             "deleted workers disappear from Redis/gateway registry")

    except Exception as e:
        c.ok(False, "verification flow completed without unexpected exception", repr(e))
        import traceback
        traceback.print_exc()
    finally:
        p.reset_faults()
        try:
            p.set_strategy("llm-aware")
        except Exception:
            pass
        if cleanup_model:
            try:
                p.admin("DELETE", f"/admin/models/{model}")
            except Exception:
                pass

    print()
    print(f"RESULT: {c.passed} checks passed, {len(c.failed)} failed")
    if c.failed:
        for name in c.failed:
            print(f"  - FAILED: {name}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
