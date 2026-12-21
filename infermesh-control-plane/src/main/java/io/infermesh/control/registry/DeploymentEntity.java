package io.infermesh.control.registry;

import java.time.Instant;

public record DeploymentEntity(
        String deploymentId,
        String modelId,
        String modelVersion,
        int desiredReplicas,
        int gpuCount,
        String status,
        boolean autoscalingEnabled,
        int minReplicas,
        int maxReplicas,
        Long ttftMs,
        Double tokensPerSecond,
        Integer maxConcurrency,
        Integer queueCapacity,
        Instant createdAt,
        Instant updatedAt
) {
    public DeploymentEntity withDesiredReplicas(int replicas, Instant now) {
        return new DeploymentEntity(deploymentId, modelId, modelVersion, replicas, gpuCount, status,
                autoscalingEnabled, minReplicas, maxReplicas, ttftMs, tokensPerSecond,
                maxConcurrency, queueCapacity, createdAt, now);
    }

    public DeploymentEntity withStatus(String newStatus, Instant now) {
        return new DeploymentEntity(deploymentId, modelId, modelVersion, desiredReplicas, gpuCount, newStatus,
                autoscalingEnabled, minReplicas, maxReplicas, ttftMs, tokensPerSecond,
                maxConcurrency, queueCapacity, createdAt, now);
    }
}
