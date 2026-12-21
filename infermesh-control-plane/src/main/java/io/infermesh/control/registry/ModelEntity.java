package io.infermesh.control.registry;

import java.time.Instant;

public record ModelEntity(
        String modelId,
        String modelName,
        String description,
        Instant createdAt,
        Instant updatedAt
) {
}
