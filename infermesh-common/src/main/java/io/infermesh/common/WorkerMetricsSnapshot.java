package io.infermesh.common;

/**
 * Point-in-time view of a worker's inference metrics.
 *
 * <p>Besides the derived averages used for scoring, the raw cumulative TTFT /
 * TPOT histogram sums and counts and the {@link MetricState} are retained so the
 * gateway can compute recent (delta/EWMA) latency and distinguish "idle" from
 * "metrics missing".</p>
 */
public record WorkerMetricsSnapshot(
        int runningRequests,
        int waitingRequests,
        double kvCacheUsage,
        double avgTtftSeconds,
        double avgTpotSeconds,
        boolean available,
        long updatedAtMillis,
        MetricState metricState,
        double ttftSumSeconds,
        long ttftCount,
        double tpotSumSeconds,
        long tpotCount,
        boolean prefixCacheEnabled
) {

    /**
     * Backwards-compatible constructor for callers that do not track raw
     * histogram counters (mock worker, tests).
     */
    public WorkerMetricsSnapshot(int runningRequests, int waitingRequests, double kvCacheUsage,
                                 double avgTtftSeconds, double avgTpotSeconds,
                                 boolean available, long updatedAtMillis) {
        this(runningRequests, waitingRequests, kvCacheUsage, avgTtftSeconds, avgTpotSeconds,
                available, updatedAtMillis,
                available ? MetricState.OK : MetricState.MISSING,
                0.0, 0L, 0.0, 0L, false);
    }

    public static WorkerMetricsSnapshot unavailable(long nowMillis) {
        return new WorkerMetricsSnapshot(0, 0, 0.0, 0.0, 0.0, false, nowMillis,
                MetricState.MISSING, 0.0, 0L, 0.0, 0L, false);
    }

    public boolean stale(long nowMillis, long staleAfterMillis) {
        return updatedAtMillis <= 0 || nowMillis - updatedAtMillis > staleAfterMillis;
    }

    public boolean metricsOk() {
        return metricState == MetricState.OK;
    }
}
