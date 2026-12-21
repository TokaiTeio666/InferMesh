package io.infermesh.gateway.scheduler;

import io.infermesh.common.WorkerMetricsSnapshot;
import io.infermesh.common.WorkerRegistration;
import io.infermesh.gateway.circuit.WorkerCircuitBreakerService;
import io.infermesh.gateway.config.GatewayProperties;
import io.infermesh.gateway.metrics.WorkerMetricsService;
import io.infermesh.gateway.registry.WorkerRegistryService;
import io.infermesh.gateway.reservation.ReservationService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * Core scheduling logic: Filter -> Score -> Pick with atomic reservation.
 *
 * <p>Strategies:
 * <ul>
 *   <li>{@code round-robin}: cycle through eligible workers, ignoring load.</li>
 *   <li>{@code least-loaded}: choose the worker with the lowest effective load
 *       (max of scraped running requests and Redis virtual inflight).</li>
 *   <li>{@code llm-aware}: weighted score over waiting queue pressure, running
 *       pressure, KV cache usage and TTFT pressure.</li>
 * </ul>
 * Only {@code llm-aware} filters out KV-cache-saturated workers.</p>
 */
@Service
public class SchedulerService {

    private static final Logger log = LoggerFactory.getLogger(SchedulerService.class);

    private final GatewayProperties properties;
    private final WorkerRegistryService registryService;
    private final WorkerMetricsService metricsService;
    private final ReservationService reservationService;
    private final WorkerCircuitBreakerService circuitBreakerService;
    private final MeterRegistry meterRegistry;

    private final AtomicReference<SchedulingStrategy> strategy;
    private final ConcurrentHashMap<String, AtomicInteger> roundRobinCounters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicInteger> tieBreakCounters = new ConcurrentHashMap<>();
    /**
     * Short critical section around score evaluation + initial lease request.
     * It guarantees that a second request on this gateway sees the pending
     * reservation of the first one instead of choosing the same idle worker.
     */
    private final Object selectionLock = new Object();

    public SchedulerService(GatewayProperties properties,
                            WorkerRegistryService registryService,
                            WorkerMetricsService metricsService,
                            ReservationService reservationService,
                            WorkerCircuitBreakerService circuitBreakerService,
                            MeterRegistry meterRegistry) {
        this.properties = properties;
        this.registryService = registryService;
        this.metricsService = metricsService;
        this.reservationService = reservationService;
        this.circuitBreakerService = circuitBreakerService;
        this.meterRegistry = meterRegistry;
        this.strategy = new AtomicReference<>(SchedulingStrategy.parse(properties.getScheduler().getStrategy()));
    }

    public SchedulingStrategy strategy() {
        return strategy.get();
    }

    public void setStrategy(SchedulingStrategy newStrategy) {
        SchedulingStrategy previous = strategy.getAndSet(newStrategy);
        log.info("scheduling strategy changed: {} -> {}", previous, newStrategy);
    }

    public Mono<SchedulingDecision> schedule(String model, String requestId, Set<String> excludedWorkers) {
        synchronized (selectionLock) {
            return scheduleLocked(model, requestId, excludedWorkers);
        }
    }

    private Mono<SchedulingDecision> scheduleLocked(String model, String requestId, Set<String> excludedWorkers) {
        long startedNanos = System.nanoTime();
        SchedulingStrategy currentStrategy = strategy.get();
        List<CandidateEvaluation> evaluations = evaluate(model);

        List<CandidateEvaluation> eligible = evaluations.stream()
                .filter(CandidateEvaluation::eligible)
                .filter(e -> excludedWorkers == null || !excludedWorkers.contains(e.worker().id()))
                .collect(Collectors.toList());

        if (eligible.isEmpty()) {
            String detail = describeNoCandidate(evaluations, excludedWorkers);
            recordDecision(currentStrategy, "no_candidate", "none");
            return Mono.error(new NoAvailableWorkerException(model, detail));
        }

        List<CandidateEvaluation> ordered = order(eligible, currentStrategy, model);
        int maxAttempts = Math.max(1, Math.min(
                properties.getScheduler().getMaxPickAttempts(), ordered.size()));
        List<CandidateEvaluation> attempts = ordered.subList(0, maxAttempts);

        return attemptReserve(model, requestId, currentStrategy, evaluations, attempts, 0, startedNanos);
    }

    private Mono<SchedulingDecision> attemptReserve(String model,
                                                    String requestId,
                                                    SchedulingStrategy currentStrategy,
                                                    List<CandidateEvaluation> evaluations,
                                                    List<CandidateEvaluation> attempts,
                                                    int index,
                                                    long startedNanos) {
        if (index >= attempts.size()) {
            recordDecision(currentStrategy, "reservation_exhausted", "none");
            return Mono.error(new NoAvailableWorkerException(model,
                    "all " + attempts.size() + " candidate(s) reached their concurrency lease limit", true));
        }
        CandidateEvaluation candidate = attempts.get(index);
        WorkerRegistration worker = candidate.worker();
        int maxConcurrency = worker.maxConcurrency() > 0
                ? worker.maxConcurrency() : properties.getReservation().getDefaultMaxConcurrency();

        return reservationService.reserve(worker.id(), requestId, maxConcurrency)
                .flatMap(acquired -> {
                    if (acquired) {
                        recordDecision(currentStrategy, "selected", worker.id());
                        long latencyMicros = (System.nanoTime() - startedNanos) / 1_000;
                        meterRegistry.timer("infermesh_scheduler_decision_latency_seconds")
                                .record(java.time.Duration.ofNanos((System.nanoTime() - startedNanos)));
                        log.debug("scheduled request {} model={} strategy={} worker={} score={} attempt={} latencyMicros={}",
                                requestId, model, currentStrategy, worker.id(),
                                candidate.score().score(), index + 1, latencyMicros);
                        return Mono.just(new SchedulingDecision(
                                worker,
                                candidate.score().score(),
                                currentStrategy.configValue(),
                                "SELECTED",
                                index + 1,
                                candidate.score().staleMetrics(),
                                evaluations));
                    }
                    recordDecision(currentStrategy, "reserve_conflict", worker.id());
                    return attemptReserve(model, requestId, currentStrategy, evaluations,
                            attempts, index + 1, startedNanos);
                });
    }

    private List<CandidateEvaluation> order(List<CandidateEvaluation> eligible,
                                            SchedulingStrategy currentStrategy,
                                            String model) {
        List<CandidateEvaluation> copy = new ArrayList<>(eligible);
        switch (currentStrategy) {
            case ROUND_ROBIN -> {
                copy.sort(Comparator.comparing(e -> e.worker().id()));
                AtomicInteger counter = roundRobinCounters.computeIfAbsent(model, k -> new AtomicInteger(0));
                int size = copy.size();
                int start = Math.floorMod(counter.getAndIncrement(), size);
                List<CandidateEvaluation> rotated = new ArrayList<>(size);
                for (int i = 0; i < size; i++) {
                    rotated.add(copy.get((start + i) % size));
                }
                return rotated;
            }
            case LEAST_LOADED -> {
                copy.sort(Comparator
                        .comparingInt((CandidateEvaluation e) -> e.score().effectiveLoad())
                        .thenComparingInt(e -> e.score().waitingRequests())
                        .thenComparingDouble(e -> e.score().score())
                        .thenComparing(e -> e.worker().id()));
                // Workers with the same effective load and queue depth are a tie:
                // rotate them so sequential low-concurrency traffic is spread evenly.
                int end = 1;
                while (end < copy.size()
                        && copy.get(end).score().effectiveLoad() == copy.get(0).score().effectiveLoad()
                        && copy.get(end).score().waitingRequests() == copy.get(0).score().waitingRequests()) {
                    end++;
                }
                rotatePrefix(copy, end, model);
                return copy;
            }
            case LLM_AWARE -> {
                copy.sort(Comparator
                        .comparingDouble((CandidateEvaluation e) -> e.score().score())
                        .thenComparingInt(e -> e.score().effectiveLoad())
                        .thenComparing(e -> e.worker().id()));
                // Near-equal scores (e.g. idle workers differing only by historical
                // TTFT noise) should not pin all traffic to one replica. Rotate the
                // top group within tieBreakEpsilon; clear score differences still win.
                if (copy.size() > 1) {
                    double best = copy.get(0).score().score();
                    double epsilon = Math.max(0.0, properties.getScheduler().getTieBreakEpsilon());
                    int end = 1;
                    while (end < copy.size() && copy.get(end).score().score() <= best + epsilon) {
                        end++;
                    }
                    rotatePrefix(copy, end, model);
                }
                return copy;
            }
            default -> {
                return copy;
            }
        }
    }

    private void rotatePrefix(List<CandidateEvaluation> ordered, int length, String model) {
        if (length <= 1) {
            return;
        }
        List<CandidateEvaluation> prefix = new ArrayList<>(ordered.subList(0, length));
        AtomicInteger counter = tieBreakCounters.computeIfAbsent(model, k -> new AtomicInteger(0));
        int start = Math.floorMod(counter.getAndIncrement(), length);
        for (int i = 0; i < length; i++) {
            ordered.set(i, prefix.get((start + i) % length));
        }
    }

    /**
     * Evaluates all registered workers for a model without consuming probes or
     * leases. Used by diagnostics endpoints and experiment tooling.
     */
    public List<CandidateEvaluation> evaluate(String model) {
        List<WorkerRegistration> candidates = registryService.candidatesForModel(model);
        List<CandidateEvaluation> result = new ArrayList<>(candidates.size());
        long now = System.currentTimeMillis();
        SchedulingStrategy currentStrategy = strategy.get();
        for (WorkerRegistration worker : candidates) {
            result.add(evaluateWorker(worker, now, currentStrategy));
        }
        return result;
    }

    public List<CandidateEvaluation> evaluateAll() {
        List<CandidateEvaluation> result = new ArrayList<>();
        long now = System.currentTimeMillis();
        SchedulingStrategy currentStrategy = strategy.get();
        for (WorkerRegistration worker : registryService.all()) {
            result.add(evaluateWorker(worker, now, currentStrategy));
        }
        return result;
    }

    private CandidateEvaluation evaluateWorker(WorkerRegistration worker, long now,
                                               SchedulingStrategy currentStrategy) {
        Optional<WorkerMetricsSnapshot> snapshotOpt = metricsService.snapshot(worker.id());
        WorkerMetricsSnapshot snapshot = snapshotOpt.orElse(null);
        boolean stale = snapshot == null
                || snapshot.updatedAtMillis() <= 0
                || snapshot.stale(now, properties.getMetrics().getStaleAfterMs());
        boolean healthy = snapshot == null || snapshot.available();
        int virtualInflight = reservationService.inflight(worker.id());
        int maxConcurrency = worker.maxConcurrency() > 0
                ? worker.maxConcurrency() : properties.getReservation().getDefaultMaxConcurrency();
        int queueCapacity = Math.max(1, worker.queueCapacity());

        int running = snapshot == null ? 0 : snapshot.runningRequests();
        int waiting = snapshot == null ? 0 : snapshot.waitingRequests();
        double kv = snapshot == null ? 0.0 : snapshot.kvCacheUsage();
        double ttft = snapshot == null ? 0.0 : snapshot.avgTtftSeconds();
        double tpot = snapshot == null ? 0.0 : snapshot.avgTpotSeconds();

        int effectiveLoad = Math.max(running, virtualInflight);
        double q;
        double r;
        double k;
        double t;
        if (stale) {
            q = 0.0;
            r = clamp((double) effectiveLoad / maxConcurrency);
            k = 0.0;
            t = 0.0;
        } else {
            q = clamp((double) waiting / queueCapacity);
            r = clamp((double) effectiveLoad / maxConcurrency);
            k = clamp(kv);
            t = clamp(ttft / Math.max(0.001, properties.getScheduler().getTtftTargetSeconds()));
        }
        double score = properties.getScheduler().getWaitingWeight() * q
                + properties.getScheduler().getRunningWeight() * r
                + properties.getScheduler().getKvCacheWeight() * k
                + properties.getScheduler().getTtftWeight() * t;

        String filterReason = null;
        if (!WorkerRegistration.STATE_READY.equalsIgnoreCase(worker.state())) {
            filterReason = worker.draining() ? "FILTERED_DRAINING" : "FILTERED_NOT_READY";
        } else if (!healthy) {
            filterReason = "FILTERED_UNHEALTHY";
        } else if (circuitBreakerService.isBlocked(worker.id())) {
            filterReason = "FILTERED_CIRCUIT_OPEN";
        } else if (currentStrategy == SchedulingStrategy.LLM_AWARE
                && !stale && kv > properties.getScheduler().getMaxKvCacheUsage()) {
            filterReason = "FILTERED_KV_SATURATED";
        }

        WorkerScore workerScore = new WorkerScore(
                worker.id(),
                score,
                q, r, k, t,
                stale,
                virtualInflight,
                running,
                waiting,
                kv,
                ttft,
                tpot,
                effectiveLoad,
                snapshot == null || snapshot.updatedAtMillis() <= 0
                        ? -1L : Math.max(0L, now - snapshot.updatedAtMillis()));

        return new CandidateEvaluation(worker, workerScore, filterReason == null, filterReason);
    }

    private String describeNoCandidate(List<CandidateEvaluation> evaluations, Set<String> excludedWorkers) {
        if (evaluations.isEmpty()) {
            return "no workers registered for this model";
        }
        Map<String, Long> reasons = evaluations.stream()
                .filter(e -> !e.eligible())
                .collect(Collectors.groupingBy(CandidateEvaluation::filterReason,
                        LinkedHashMap::new, Collectors.counting()));
        long excluded = evaluations.stream()
                .filter(e -> e.eligible() && excludedWorkers != null && excludedWorkers.contains(e.worker().id()))
                .count();
        StringBuilder sb = new StringBuilder();
        reasons.forEach((reason, count) -> sb.append(reason).append('=').append(count).append(' '));
        if (excluded > 0) {
            sb.append("excluded=").append(excluded);
        }
        return sb.toString().trim().isEmpty() ? "no eligible workers" : sb.toString().trim();
    }

    private void recordDecision(SchedulingStrategy strategy, String result, String workerId) {
        Counter.builder("infermesh_scheduler_decisions_total")
                .tag("strategy", strategy.configValue())
                .tag("result", result)
                .tag("worker", workerId)
                .register(meterRegistry)
                .increment();
    }

    private static double clamp(double value) {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            return 0.0;
        }
        return Math.max(0.0, Math.min(1.0, value));
    }
}
