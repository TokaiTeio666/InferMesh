package io.infermesh.gateway.scheduler;

import io.infermesh.common.WorkerRegistration;

public record CandidateEvaluation(
        WorkerRegistration worker,
        WorkerScore score,
        boolean eligible,
        String filterReason
) {
}
