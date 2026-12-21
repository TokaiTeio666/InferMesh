package io.infermesh.control.registry;

import java.time.Instant;

public record WorkerEntity(
        String workerId,
        String deploymentId,
        String modelId,
        String modelVersion,
        String podName,
        String podIp,
        String nodeName,
        String endpoint,
        String state,
        String healthStatus,
        boolean managed,
        int maxConcurrency,
        int queueCapacity,
        Integer slot,
        Integer port,
        Instant lastHeartbeat,
        Instant createdAt,
        Instant updatedAt
) {
    public WorkerEntity withState(String newState, String newHealthStatus, Instant now) {
        return new WorkerEntity(workerId, deploymentId, modelId, modelVersion, podName, podIp, nodeName,
                endpoint, newState, newHealthStatus, managed, maxConcurrency, queueCapacity,
                slot, port, lastHeartbeat, createdAt, now);
    }

    public WorkerEntity withHeartbeat(Instant now) {
        return new WorkerEntity(workerId, deploymentId, modelId, modelVersion, podName, podIp, nodeName,
                endpoint, state, healthStatus, managed, maxConcurrency, queueCapacity,
                slot, port, now, createdAt, now);
    }

    public WorkerEntity withStateAndHeartbeat(String newState, String newHealthStatus, Instant now) {
        return new WorkerEntity(workerId, deploymentId, modelId, modelVersion, podName, podIp, nodeName,
                endpoint, newState, newHealthStatus, managed, maxConcurrency, queueCapacity,
                slot, port, now, createdAt, now);
    }

    public WorkerEntity forRestart(String newState, String newHealthStatus, Instant now) {
        return new WorkerEntity(workerId, deploymentId, modelId, modelVersion, podName, podIp, nodeName,
                endpoint, newState, newHealthStatus, managed, maxConcurrency, queueCapacity,
                slot, port, null, now, now);
    }
}
