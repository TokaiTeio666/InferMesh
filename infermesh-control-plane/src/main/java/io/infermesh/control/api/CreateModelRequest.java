package io.infermesh.control.api;

public record CreateModelRequest(
        String modelId,
        String modelName,
        String description,
        String version,
        String modelPath,
        String engine,
        String quantization,
        Integer maxModelLen
) {
}
