package io.infermesh.gateway.metrics;

import io.infermesh.gateway.circuit.WorkerCircuitBreakerService;
import io.infermesh.gateway.scheduler.CandidateEvaluation;
import io.infermesh.gateway.scheduler.SchedulerService;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Publishes per-worker state gauges used by alerting:
 * {@code infermesh_worker_state{worker,model,state}} and
 * {@code infermesh_circuit_state{worker,model,state}}, each 1 for the current state.
 */
@Component
public class WorkerStateMetrics {

    private static final Set<String> WORKER_STATES = Set.of(
            "READY", "STARTING", "UNHEALTHY", "DRAINING", "TERMINATED", "UNKNOWN");
    private static final Set<String> CIRCUIT_STATES = Set.of("CLOSED", "OPEN", "HALF_OPEN");

    private final SchedulerService schedulerService;
    private final WorkerCircuitBreakerService circuitBreakerService;
    private final MeterRegistry meterRegistry;
    private final Map<String, AtomicInteger> values = new LinkedHashMap<>();
    private final Map<String, Gauge> gauges = new LinkedHashMap<>();

    public WorkerStateMetrics(SchedulerService schedulerService,
                              WorkerCircuitBreakerService circuitBreakerService,
                              MeterRegistry meterRegistry) {
        this.schedulerService = schedulerService;
        this.circuitBreakerService = circuitBreakerService;
        this.meterRegistry = meterRegistry;
    }

    @Scheduled(fixedDelayString = "${infermesh.metrics.scrape-interval-ms:2000}")
    public void refresh() {
        try {
            Set<String> seen = new HashSet<>();
            for (CandidateEvaluation evaluation : schedulerService.evaluateAll()) {
                String workerId = evaluation.worker().id();
                String model = evaluation.worker().model();
                String state = normalizeWorkerState(evaluation.worker().state(), evaluation.filterReason());
                String circuit = circuitBreakerService.snapshot(workerId).state().name();

                for (String candidate : WORKER_STATES) {
                    String key = "worker|" + workerId + "|" + model + "|" + candidate;
                    seen.add(key);
                    set("infermesh_worker_state", key, state.equals(candidate) ? 1 : 0,
                            workerId, model, candidate);
                }
                for (String candidate : CIRCUIT_STATES) {
                    String key = "circuit|" + workerId + "|" + model + "|" + candidate;
                    seen.add(key);
                    set("infermesh_circuit_state", key, circuit.equals(candidate) ? 1 : 0,
                            workerId, model, candidate);
                }
            }
            // Drop gauges for workers that disappeared so alerts stop firing.
            values.keySet().removeIf(key -> {
                if (seen.contains(key)) {
                    return false;
                }
                Gauge gauge = gauges.remove(key);
                if (gauge != null) {
                    meterRegistry.remove(gauge);
                }
                return true;
            });
        } catch (Exception ignored) {
            // Metrics must never break scheduling.
        }
    }

    private void set(String name, String key, int value,
                     String workerId, String model, String state) {
        AtomicInteger holder = values.get(key);
        if (holder == null) {
            holder = new AtomicInteger(value);
            values.put(key, holder);
            AtomicInteger finalHolder = holder;
            gauges.put(key, Gauge.builder(name, finalHolder, AtomicInteger::get)
                    .tag("worker", workerId)
                    .tag("model", model)
                    .tag("state", state)
                    .register(meterRegistry));
        } else {
            holder.set(value);
        }
    }

    private static String normalizeWorkerState(String state, String filterReason) {
        if (filterReason != null && filterReason.startsWith("FILTERED_CIRCUIT_OPEN")) {
            return "UNHEALTHY";
        }
        if (state == null) {
            return "UNKNOWN";
        }
        return WORKER_STATES.contains(state.toUpperCase()) ? state.toUpperCase() : "UNKNOWN";
    }
}
