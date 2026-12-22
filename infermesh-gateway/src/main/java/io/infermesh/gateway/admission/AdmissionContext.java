package io.infermesh.gateway.admission;

/**
 * Per-request admission context threaded through scheduling, layered
 * concurrency leases and proxy release paths.
 */
public record AdmissionContext(
        String requestId,
        String clientRequestId,
        String model,
        String tenant,
        int priority,
        int tenantMaxInflight,
        int estimatedPromptTokens,
        int maxTokens,
        boolean streaming,
        long startedNanos
) {

    /** Minimal context for tests / legacy callers. */
    public static AdmissionContext minimal(String model, String requestId) {
        return new AdmissionContext(requestId, null, model, "default", 1, 0, 0, 0, false, System.nanoTime());
    }
}
