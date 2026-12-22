package io.infermesh.gateway.metrics;

import io.infermesh.common.MetricState;
import io.infermesh.common.WorkerMetricsSnapshot;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Computes recent per-worker TTFT/TPOT estimates from cumulative vLLM histogram
 * counters using scrape deltas and an EWMA. Handles worker restarts (counter
 * reset), zero-sample intervals (keep previous EWMA) and missing metrics.
 */
public class WorkerEwmaTracker {

    public record Observation(Optional<Double> ttftSeconds, Optional<Double> tpotSeconds) {
        public static Observation empty() {
            return new Observation(Optional.empty(), Optional.empty());
        }
    }

    private static final class State {
        boolean initialized;
        double prevTtftSum;
        long prevTtftCount;
        double prevTpotSum;
        long prevTpotCount;
        Double ttftEwma;
        Double tpotEwma;
        long updatedAt;
    }

    private final double alpha;
    private final ConcurrentHashMap<String, State> states = new ConcurrentHashMap<>();

    public WorkerEwmaTracker(double alpha) {
        this.alpha = Math.max(0.01, Math.min(1.0, alpha));
    }

    public Observation update(String workerId, WorkerMetricsSnapshot snapshot) {
        if (workerId == null || snapshot == null || snapshot.metricState() != MetricState.OK) {
            return current(workerId);
        }
        State state = states.computeIfAbsent(workerId, k -> new State());
        synchronized (state) {
            updateTtft(state, snapshot);
            updateTpot(state, snapshot);
            state.initialized = true;
            state.updatedAt = snapshot.updatedAtMillis();
            return new Observation(Optional.ofNullable(state.ttftEwma),
                    Optional.ofNullable(state.tpotEwma));
        }
    }

    private void updateTtft(State state, WorkerMetricsSnapshot snapshot) {
        long count = snapshot.ttftCount();
        double sum = snapshot.ttftSumSeconds();
        double lifetimeAvg = snapshot.avgTtftSeconds();
        if (count <= 0) {
            if (state.ttftEwma == null && lifetimeAvg > 0) {
                state.ttftEwma = lifetimeAvg;
            }
            return;
        }
        if (!state.initialized || count < state.prevTtftCount || sum < state.prevTtftSum - 1e-9) {
            // First observation or worker restarted (counters went backwards).
            state.ttftEwma = lifetimeAvg > 0 ? lifetimeAvg : (state.ttftEwma == null ? 0.0 : state.ttftEwma);
        } else {
            long deltaCount = count - state.prevTtftCount;
            double deltaSum = Math.max(0.0, sum - state.prevTtftSum);
            if (deltaCount > 0) {
                double deltaAvg = deltaSum / deltaCount;
                if (state.ttftEwma == null) {
                    state.ttftEwma = deltaAvg;
                } else {
                    state.ttftEwma = alpha * deltaAvg + (1.0 - alpha) * state.ttftEwma;
                }
            }
        }
        state.prevTtftSum = sum;
        state.prevTtftCount = count;
    }

    private void updateTpot(State state, WorkerMetricsSnapshot snapshot) {
        long count = snapshot.tpotCount();
        double sum = snapshot.tpotSumSeconds();
        double lifetimeAvg = snapshot.avgTpotSeconds();
        if (count <= 0) {
            if (state.tpotEwma == null && lifetimeAvg > 0) {
                state.tpotEwma = lifetimeAvg;
            }
            return;
        }
        if (!state.initialized || count < state.prevTpotCount || sum < state.prevTpotSum - 1e-9) {
            state.tpotEwma = lifetimeAvg > 0 ? lifetimeAvg : (state.tpotEwma == null ? 0.0 : state.tpotEwma);
        } else {
            long deltaCount = count - state.prevTpotCount;
            double deltaSum = Math.max(0.0, sum - state.prevTpotSum);
            if (deltaCount > 0) {
                double deltaAvg = deltaSum / deltaCount;
                if (state.tpotEwma == null) {
                    state.tpotEwma = deltaAvg;
                } else {
                    state.tpotEwma = alpha * deltaAvg + (1.0 - alpha) * state.tpotEwma;
                }
            }
        }
        state.prevTpotSum = sum;
        state.prevTpotCount = count;
    }

    private Observation current(String workerId) {
        if (workerId == null) {
            return Observation.empty();
        }
        State state = states.get(workerId);
        if (state == null) {
            return Observation.empty();
        }
        synchronized (state) {
            return new Observation(Optional.ofNullable(state.ttftEwma),
                    Optional.ofNullable(state.tpotEwma));
        }
    }

    public Optional<Double> ttft(String workerId) {
        return current(workerId).ttftSeconds();
    }

    public Optional<Double> tpot(String workerId) {
        return current(workerId).tpotSeconds();
    }
}
