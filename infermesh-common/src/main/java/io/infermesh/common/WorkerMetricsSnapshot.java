package io.infermesh.common;

/**
 * Point-in-time view of a worker's inference metrics.
 */
public record WorkerMetricsSnapshot(
        int runningRequests,
        int waitingRequests,
        double kvCacheUsage,
        double avgTtftSeconds,
        double avgTpotSeconds,
        boolean available,
        long updatedAtMillis
) {

    public static WorkerMetricsSnapshot unavailable(long nowMillis) {
        return new WorkerMetricsSnapshot(0, 0, 0.0, 0.0, 0.0, false, nowMillis);
    }

    public boolean stale(long nowMillis, long staleAfterMillis) {
        return nowMillis - updatedAtMillis > staleAfterMillis;
    }
}
