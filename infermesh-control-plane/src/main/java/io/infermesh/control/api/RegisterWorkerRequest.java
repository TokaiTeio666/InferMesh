package io.infermesh.control.api;

public record RegisterWorkerRequest(
        String id,
        String url,
        String model,
        String modelVersion,
        Integer maxConcurrency,
        Integer queueCapacity
) {
}
