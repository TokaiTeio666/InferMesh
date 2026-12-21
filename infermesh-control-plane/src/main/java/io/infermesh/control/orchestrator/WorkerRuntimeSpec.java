package io.infermesh.control.orchestrator;

public record WorkerRuntimeSpec(
        String workerId,
        String deploymentId,
        int slot,
        int port,
        String endpoint,
        String model,
        String modelVersion,
        long ttftMs,
        double tokensPerSecond,
        int maxConcurrency,
        int queueCapacity,
        double kvCacheBase
) {
}
