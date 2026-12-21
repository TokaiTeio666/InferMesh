package io.infermesh.gateway.scheduler;

import io.infermesh.common.WorkerRegistration;

import java.util.List;

public record SchedulingDecision(
        WorkerRegistration worker,
        double score,
        String strategy,
        String reason,
        int attempt,
        boolean staleMetrics,
        List<CandidateEvaluation> evaluated
) {
}
