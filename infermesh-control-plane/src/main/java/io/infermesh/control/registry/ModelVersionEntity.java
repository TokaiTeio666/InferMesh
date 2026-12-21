package io.infermesh.control.registry;

import java.time.Instant;

public record ModelVersionEntity(
        Long id,
        String modelId,
        String version,
        String modelPath,
        String engine,
        String quantization,
        Integer maxModelLen,
        Instant createdAt
) {
}
