package io.infermesh.mock;

/**
 * Fault injection request handled by {@code POST /internal/fault}.
 * Any null field leaves the current setting unchanged.
 */
public record FaultRequest(
        String mode,
        Integer errorStatus,
        Long delayMs,
        Integer failAfterTokens
) {
}
