package io.infermesh.mock;

import io.infermesh.common.WorkerMetricsSnapshot;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Mutable runtime state of a mock worker: readiness, concurrency counters,
 * latency aggregates and fault injection switches.
 */
@Component
public class WorkerRuntimeState {

    public enum FaultMode {
        NORMAL,
        ERROR,
        TIMEOUT,
        SLOW,
        NOT_READY,
        FAIL_BEFORE_FIRST_TOKEN,
        FAIL_AFTER_N_TOKENS
    }

    private final WorkerProperties props;

    private final AtomicBoolean ready = new AtomicBoolean(false);
    private final AtomicReference<FaultMode> faultMode = new AtomicReference<>(FaultMode.NORMAL);
    private final AtomicInteger faultErrorStatus = new AtomicInteger(500);
    private final AtomicLong faultDelayMs = new AtomicLong(30_000);
    private final AtomicInteger failAfterTokens = new AtomicInteger(3);

    private final AtomicInteger running = new AtomicInteger(0);
    private final AtomicInteger waiting = new AtomicInteger(0);

    private final AtomicLong totalRequests = new AtomicLong(0);
    private final AtomicLong completedRequests = new AtomicLong(0);
    private final AtomicLong failedRequests = new AtomicLong(0);
    private final AtomicLong generatedTokens = new AtomicLong(0);

    private final AtomicLong ttftNanosSum = new AtomicLong(0);
    private final AtomicLong ttftCount = new AtomicLong(0);
    private final AtomicLong interTokenNanosSum = new AtomicLong(0);
    private final AtomicLong interTokenCount = new AtomicLong(0);

    public WorkerRuntimeState(WorkerProperties props) {
        this.props = props;
        if (props.startupDelayMs() <= 0) {
            ready.set(true);
        }
    }

    public WorkerProperties props() {
        return props;
    }

    public boolean isReady() {
        return ready.get() && faultMode.get() != FaultMode.NOT_READY;
    }

    public void markReady() {
        ready.set(true);
    }

    public FaultMode faultMode() {
        return faultMode.get();
    }

    public int faultErrorStatus() {
        return faultErrorStatus.get();
    }

    public long faultDelayMs() {
        return faultDelayMs.get();
    }

    public int failAfterTokens() {
        return failAfterTokens.get();
    }

    public void applyFault(FaultRequest request) {
        if (request.mode() != null && !request.mode().isBlank()) {
            faultMode.set(FaultMode.valueOf(request.mode().trim().toUpperCase()));
        }
        if (request.errorStatus() != null) {
            faultErrorStatus.set(request.errorStatus());
        }
        if (request.delayMs() != null) {
            faultDelayMs.set(request.delayMs());
        }
        if (request.failAfterTokens() != null) {
            failAfterTokens.set(request.failAfterTokens());
        }
    }

    public void resetFault() {
        faultMode.set(FaultMode.NORMAL);
    }

    public int beginWaiting() {
        return waiting.incrementAndGet();
    }

    public void endWaiting() {
        waiting.updateAndGet(v -> Math.max(0, v - 1));
    }

    public void onRequestStarted() {
        totalRequests.incrementAndGet();
        running.incrementAndGet();
    }

    public void onRequestFinished() {
        running.updateAndGet(v -> Math.max(0, v - 1));
    }

    public void onSuccess(long ttftNanos, long interTokenNanosTotal, long tokenCount) {
        completedRequests.incrementAndGet();
        generatedTokens.addAndGet(tokenCount);
        if (ttftNanos > 0) {
            ttftNanosSum.addAndGet(ttftNanos);
            ttftCount.incrementAndGet();
        }
        if (tokenCount > 1 && interTokenNanosTotal > 0) {
            interTokenNanosSum.addAndGet(interTokenNanosTotal);
            interTokenCount.addAndGet(tokenCount - 1);
        }
    }

    public void onFailure() {
        failedRequests.incrementAndGet();
    }

    public int running() {
        return running.get();
    }

    public int waiting() {
        return waiting.get();
    }

    public double kvCacheUsage() {
        double base = props.kvCacheBase();
        int max = Math.max(1, props.maxConcurrency());
        double load = Math.min(1.0, (double) running.get() / max);
        double usage = base + (0.95 - base) * load;
        return Math.max(0.0, Math.min(0.98, usage));
    }

    public WorkerMetricsSnapshot snapshot() {
        double avgTtft = ttftCount.get() == 0 ? 0.0 : (ttftNanosSum.get() / 1_000_000_000.0) / ttftCount.get();
        double avgTpot = interTokenCount.get() == 0 ? 0.0
                : (interTokenNanosSum.get() / 1_000_000_000.0) / interTokenCount.get();
        return new WorkerMetricsSnapshot(running.get(), waiting.get(), kvCacheUsage(), avgTtft, avgTpot,
                true, System.currentTimeMillis());
    }

    public String prometheusText() {
        double avgTtft = ttftCount.get() == 0 ? 0.0 : (ttftNanosSum.get() / 1_000_000_000.0) / ttftCount.get();
        double avgTpot = interTokenCount.get() == 0 ? 0.0
                : (interTokenNanosSum.get() / 1_000_000_000.0) / interTokenCount.get();
        double ttftSecondsSum = ttftNanosSum.get() / 1_000_000_000.0;
        double tpotSecondsSum = interTokenNanosSum.get() / 1_000_000_000.0;
        String model = props.modelName();

        return """
                # HELP vllm:num_requests_running Number of requests currently running.
                # TYPE vllm:num_requests_running gauge
                vllm:num_requests_running{model_name="%s"} %d
                # HELP vllm:num_requests_waiting Number of requests waiting to be scheduled.
                # TYPE vllm:num_requests_waiting gauge
                vllm:num_requests_waiting{model_name="%s"} %d
                # HELP vllm:kv_cache_usage_perc KV cache usage percentage.
                # TYPE vllm:kv_cache_usage_perc gauge
                vllm:kv_cache_usage_perc{model_name="%s"} %.6f
                # HELP vllm:time_to_first_token_seconds Time to first token.
                # TYPE vllm:time_to_first_token_seconds histogram
                vllm:time_to_first_token_seconds_sum{model_name="%s"} %.9f
                vllm:time_to_first_token_seconds_count{model_name="%s"} %d
                # HELP vllm:inter_token_latency_seconds Inter-token latency.
                # TYPE vllm:inter_token_latency_seconds histogram
                vllm:inter_token_latency_seconds_sum{model_name="%s"} %.9f
                vllm:inter_token_latency_seconds_count{model_name="%s"} %d
                # HELP infermesh_mock_worker_running_avg_ttft_seconds Average TTFT observed by worker.
                # TYPE infermesh_mock_worker_running_avg_ttft_seconds gauge
                infermesh_mock_worker_running_avg_ttft_seconds{model_name="%s"} %.9f
                # HELP infermesh_mock_worker_running_avg_tpot_seconds Average TPOT observed by worker.
                # TYPE infermesh_mock_worker_running_avg_tpot_seconds gauge
                infermesh_mock_worker_running_avg_tpot_seconds{model_name="%s"} %.9f
                """.formatted(
                model, running.get(),
                model, waiting.get(),
                model, kvCacheUsage(),
                model, ttftSecondsSum, model, ttftCount.get(),
                model, tpotSecondsSum, model, interTokenCount.get(),
                model, avgTtft,
                model, avgTpot);
    }

    public long totalRequests() {
        return totalRequests.get();
    }

    public long completedRequests() {
        return completedRequests.get();
    }

    public long failedRequests() {
        return failedRequests.get();
    }

    public long generatedTokens() {
        return generatedTokens.get();
    }
}
