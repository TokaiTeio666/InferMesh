package io.infermesh.gateway.scheduler;

import io.infermesh.common.WorkerMetricsSnapshot;
import io.infermesh.common.WorkerRegistration;
import io.infermesh.gateway.circuit.WorkerCircuitBreakerService;
import io.infermesh.gateway.config.GatewayProperties;
import io.infermesh.gateway.metrics.WorkerMetricsService;
import io.infermesh.gateway.registry.WorkerRegistryService;
import io.infermesh.gateway.admission.AdmissionContext;
import io.infermesh.gateway.reservation.ReservationService;
import io.infermesh.gateway.reservation.ReservationService.ReservationResult;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SchedulerServiceTest {

    private GatewayProperties properties;
    private WorkerRegistryService registry;
    private WorkerMetricsService metrics;
    private ReservationService reservations;
    private WorkerCircuitBreakerService circuit;
    private SchedulerService scheduler;

    private long now;
    private WorkerRegistration workerA;
    private WorkerRegistration workerB;

    @BeforeEach
    void setUp() {
        now = System.currentTimeMillis();
        properties = new GatewayProperties();
        registry = mock(WorkerRegistryService.class);
        metrics = mock(WorkerMetricsService.class);
        reservations = mock(ReservationService.class);
        circuit = mock(WorkerCircuitBreakerService.class);
        scheduler = new SchedulerService(properties, registry, metrics, reservations, circuit,
                new SimpleMeterRegistry());

        workerA = new WorkerRegistration("worker-a", "http://a", "qwen-7b", "v1", "dep",
                "READY", 8, 16, true, "local", now);
        workerB = new WorkerRegistration("worker-b", "http://b", "qwen-7b", "v1", "dep",
                "READY", 8, 16, true, "local", now);
        when(registry.candidatesForModel("qwen-7b")).thenReturn(List.of(workerA, workerB));
        when(registry.all()).thenReturn(List.of(workerA, workerB));
        when(metrics.snapshot(anyString())).thenReturn(Optional.empty());
        when(reservations.inflight(anyString())).thenReturn(0);
        when(reservations.reserve(any(AdmissionContext.class), anyString(), anyInt()))
                .thenReturn(Mono.just(ReservationResult.ok()));
        when(circuit.isBlocked(anyString())).thenReturn(false);
    }

    private void snapshots(WorkerMetricsSnapshot a, WorkerMetricsSnapshot b) {
        when(metrics.snapshot("worker-a")).thenReturn(Optional.of(a));
        when(metrics.snapshot("worker-b")).thenReturn(Optional.of(b));
    }

    @Test
    void llmAwarePicksLowestWeightedScore() {
        snapshots(
                new WorkerMetricsSnapshot(8, 12, 0.90, 2.0, 0.05, true, now),
                new WorkerMetricsSnapshot(1, 0, 0.10, 0.1, 0.02, true, now));

        SchedulingDecision decision = scheduler.schedule("qwen-7b", "req-1", Set.of()).block();
        assertEquals("worker-b", decision.worker().id());
        assertEquals("llm-aware", decision.strategy());

        CandidateEvaluation evalA = scheduler.evaluate("qwen-7b").stream()
                .filter(e -> e.worker().id().equals("worker-a")).findFirst().orElseThrow();
        // Q=12/16=0.75, R=8/8=1.0, K=0.90, T=min(1,2/2)=1.0
        // default weights: .20*.75 + .15*1 + .20*.9 + .45*1 = 0.93
        assertEquals(0.93, evalA.score().score(), 0.0001);
        verify(reservations).reserve(any(AdmissionContext.class), eq("worker-b"), eq(8));
    }

    @Test
    void filtersUnhealthyAndCircuitOpenWorkers() {
        snapshots(
                WorkerMetricsSnapshot.unavailable(now),
                new WorkerMetricsSnapshot(1, 0, 0.10, 0.1, 0.02, true, now));
        when(circuit.isBlocked("worker-b")).thenReturn(true);

        NoAvailableWorkerException error = assertThrows(NoAvailableWorkerException.class,
                () -> scheduler.schedule("qwen-7b", "req-1", Set.of()).block());
        assertTrue(error.getMessage().contains("FILTERED_UNHEALTHY"));
        assertTrue(error.getMessage().contains("FILTERED_CIRCUIT_OPEN"));
    }

    @Test
    void llmAwareFiltersKvSaturatedWorkerButLeastLoadedDoesNot() {
        snapshots(
                new WorkerMetricsSnapshot(1, 0, 0.99, 0.1, 0.02, true, now),
                new WorkerMetricsSnapshot(6, 0, 0.20, 0.1, 0.02, true, now));

        SchedulingDecision llm = scheduler.schedule("qwen-7b", "req-1", Set.of()).block();
        assertEquals("worker-b", llm.worker().id());
        assertTrue(scheduler.evaluate("qwen-7b").stream()
                .filter(e -> e.worker().id().equals("worker-a")).findFirst().orElseThrow()
                .filterReason().equals("FILTERED_KV_SATURATED"));

        scheduler.setStrategy(SchedulingStrategy.LEAST_LOADED);
        SchedulingDecision least = scheduler.schedule("qwen-7b", "req-2", Set.of()).block();
        assertEquals("worker-a", least.worker().id());
    }

    @Test
    void leastLoadedUsesEffectiveVirtualInflightForStaleMetrics() {
        snapshots(
                new WorkerMetricsSnapshot(0, 0, 0.05, 0.0, 0.0, true, now - 100_000),
                new WorkerMetricsSnapshot(0, 0, 0.05, 0.0, 0.0, true, now - 100_000));
        when(reservations.inflight("worker-a")).thenReturn(5);
        when(reservations.inflight("worker-b")).thenReturn(1);
        scheduler.setStrategy(SchedulingStrategy.LEAST_LOADED);

        SchedulingDecision decision = scheduler.schedule("qwen-7b", "req-1", Set.of()).block();
        assertEquals("worker-b", decision.worker().id());
        assertTrue(decision.staleMetrics());
        // Stale metrics fall back to virtual inflight for running pressure: R=1/8.
        CandidateEvaluation b = scheduler.evaluate("qwen-7b").stream()
                .filter(e -> e.worker().id().equals("worker-b")).findFirst().orElseThrow();
        assertEquals(1.0 / 8.0, b.score().runningPressure(), 0.0001);
        assertTrue(b.score().staleMetrics());
    }

    @Test
    void roundRobinCyclesThroughEligibleWorkers() {
        scheduler.setStrategy(SchedulingStrategy.ROUND_ROBIN);
        SchedulingDecision first = scheduler.schedule("qwen-7b", "r1", Set.of()).block();
        SchedulingDecision second = scheduler.schedule("qwen-7b", "r2", Set.of()).block();
        assertEquals("worker-a", first.worker().id());
        assertEquals("worker-b", second.worker().id());
    }

    @Test
    void reservationConflictRetriesNextCandidate() {
        snapshots(
                new WorkerMetricsSnapshot(1, 0, 0.10, 0.1, 0.02, true, now),
                new WorkerMetricsSnapshot(1, 0, 0.10, 0.1, 0.02, true, now));
        when(reservations.reserve(any(AdmissionContext.class), eq("worker-a"), anyInt()))
                .thenReturn(Mono.just(ReservationResult.failed("WORKER_FULL")));
        when(reservations.reserve(any(AdmissionContext.class), eq("worker-b"), anyInt()))
                .thenReturn(Mono.just(ReservationResult.ok()));

        SchedulingDecision decision = scheduler.schedule("qwen-7b", "req-1", Set.of()).block();
        assertEquals("worker-b", decision.worker().id());
        assertEquals(2, decision.attempt());
    }

    @Test
    void excludedWorkersAreSkipped() {
        snapshots(
                new WorkerMetricsSnapshot(0, 0, 0.05, 0.0, 0.0, true, now),
                new WorkerMetricsSnapshot(5, 0, 0.30, 0.2, 0.02, true, now));
        SchedulingDecision decision = scheduler.schedule("qwen-7b", "req-1", Set.of("worker-a")).block();
        assertEquals("worker-b", decision.worker().id());
        assertFalse(decision.attempt() > 1);
    }

    @Test
    void noEligibleWorkerRaisesWithReason() {
        when(registry.candidatesForModel("missing-model")).thenReturn(List.of());
        NoAvailableWorkerException error = assertThrows(NoAvailableWorkerException.class,
                () -> scheduler.schedule("missing-model", "req-1", Set.of()).block());
        assertTrue(error.getMessage().contains("no workers registered"));
        assertFalse(error.capacityExhausted());
    }

    @Test
    void llmAwareRotatesNearTiedWorkersForFairness() {
        snapshots(
                new WorkerMetricsSnapshot(0, 0, 0.05, 0.100, 0.02, true, now),
                new WorkerMetricsSnapshot(0, 0, 0.05, 0.101, 0.02, true, now));
        SchedulingDecision first = scheduler.schedule("qwen-7b", "r1", Set.of()).block();
        SchedulingDecision second = scheduler.schedule("qwen-7b", "r2", Set.of()).block();
        assertEquals("worker-a", first.worker().id());
        assertEquals("worker-b", second.worker().id());
    }

    @Test
    void leastLoadedRotatesWorkersWithEqualLoadAndQueue() {
        snapshots(
                new WorkerMetricsSnapshot(0, 0, 0.05, 0.0, 0.0, true, now),
                new WorkerMetricsSnapshot(0, 0, 0.05, 0.0, 0.0, true, now));
        scheduler.setStrategy(SchedulingStrategy.LEAST_LOADED);
        SchedulingDecision first = scheduler.schedule("qwen-7b", "r1", Set.of()).block();
        SchedulingDecision second = scheduler.schedule("qwen-7b", "r2", Set.of()).block();
        assertEquals("worker-a", first.worker().id());
        assertEquals("worker-b", second.worker().id());
    }

    @Test
    void capacityExhaustionIsReportedSeparatelyFromNoEligibleWorker() {
        snapshots(
                new WorkerMetricsSnapshot(0, 0, 0.05, 0.0, 0.0, true, now),
                new WorkerMetricsSnapshot(0, 0, 0.05, 0.0, 0.0, true, now));
        when(reservations.reserve(any(AdmissionContext.class), anyString(), anyInt()))
                .thenReturn(Mono.just(ReservationResult.failed("WORKER_FULL")));
        NoAvailableWorkerException error = assertThrows(NoAvailableWorkerException.class,
                () -> scheduler.schedule("qwen-7b", "req-1", Set.of()).block());
        assertTrue(error.capacityExhausted());

        when(metrics.snapshot("worker-a")).thenReturn(Optional.of(WorkerMetricsSnapshot.unavailable(now)));
        when(metrics.snapshot("worker-b")).thenReturn(Optional.of(WorkerMetricsSnapshot.unavailable(now)));
        NoAvailableWorkerException filtered = assertThrows(NoAvailableWorkerException.class,
                () -> scheduler.schedule("qwen-7b", "req-2", Set.of()).block());
        assertFalse(filtered.capacityExhausted());
    }

    @Test
    void freshIdleWorkerIsPreferredOverStaleOrMissingMetricsWorker() {
        WorkerMetricsSnapshot stale = new WorkerMetricsSnapshot(0, 0, 0.05, 0.0, 0.0, true, now - 100_000);
        WorkerMetricsSnapshot fresh = new WorkerMetricsSnapshot(0, 0, 0.05, 0.0, 0.0, true, now);
        snapshots(stale, fresh);
        SchedulingDecision decision = scheduler.schedule("qwen-7b", "req-1", Set.of()).block();
        assertEquals("worker-b", decision.worker().id());
        assertFalse(decision.staleMetrics());

        WorkerMetricsSnapshot missingState = new WorkerMetricsSnapshot(
                0, 0, 0.05, 0.0, 0.0, true, now,
                io.infermesh.common.MetricState.MISSING, 0.0, 0L, 0.0, 0L, false);
        snapshots(missingState, fresh);
        SchedulingDecision second = scheduler.schedule("qwen-7b", "req-2", Set.of()).block();
        assertEquals("worker-b", second.worker().id());
        CandidateEvaluation evalA = scheduler.evaluate("qwen-7b").stream()
                .filter(e -> e.worker().id().equals("worker-a")).findFirst().orElseThrow();
        assertTrue(evalA.score().staleMetrics());
        assertTrue(evalA.score().score() >= 0.5);
    }

    @Test
    void reservationExhaustionTriesEveryEligibleCandidate() {
        List<WorkerRegistration> workers = new java.util.ArrayList<>();
        for (String id : List.of("worker-a", "worker-b", "worker-c", "worker-d")) {
            workers.add(new WorkerRegistration(id, "http://" + id, "qwen-7b", "v1", "dep",
                    "READY", 8, 16, true, "local", now));
        }
        when(registry.candidatesForModel("qwen-7b")).thenReturn(workers);
        when(registry.all()).thenReturn(workers);
        for (WorkerRegistration w : workers) {
            when(metrics.snapshot(w.id())).thenReturn(Optional.of(
                    new WorkerMetricsSnapshot(0, 0, 0.05, 0.0, 0.0, true, now)));
        }
        when(reservations.reserve(any(AdmissionContext.class), anyString(), anyInt())).thenAnswer(invocation -> {
            String id = invocation.getArgument(1);
            return Mono.just("worker-d".equals(id)
                    ? ReservationResult.ok() : ReservationResult.failed("WORKER_FULL"));
        });
        SchedulingDecision decision = scheduler.schedule("qwen-7b", "req-1", Set.of()).block();
        assertEquals("worker-d", decision.worker().id());
        assertTrue(decision.attempt() >= 1 && decision.attempt() <= 4);
    }
}
