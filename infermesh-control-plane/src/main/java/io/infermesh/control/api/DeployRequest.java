package io.infermesh.control.api;

public record DeployRequest(
        String version,
        Integer replicas,
        Integer gpuCount,
        Boolean autoscalingEnabled,
        Integer minReplicas,
        Integer maxReplicas,
        Long ttftMs,
        Double tokensPerSecond,
        Integer maxConcurrency,
        Integer queueCapacity
) {
}
