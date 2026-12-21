package io.infermesh.gateway.scheduler;

/**
 * Full scoring breakdown for one worker. Kept as a record so it can be
 * serialized directly by the diagnostics endpoints and used in experiments.
 */
public record WorkerScore(
        String workerId,
        double score,
        double waitingPressure,
        double runningPressure,
        double kvCachePressure,
        double ttftPressure,
        boolean staleMetrics,
        int virtualInflight,
        int runningRequests,
        int waitingRequests,
        double kvCacheUsage,
        double avgTtftSeconds,
        double avgTpotSeconds,
        int effectiveLoad,
        long metricsAgeMillis
) {
}
