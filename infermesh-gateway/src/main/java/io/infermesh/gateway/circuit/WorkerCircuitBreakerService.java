package io.infermesh.gateway.circuit;

import io.infermesh.gateway.config.GatewayProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Service;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Lightweight per-worker circuit breaker with CLOSED / OPEN / HALF_OPEN states.
 * It tracks failure rate and slow-call rate (measured by TTFT for streaming
 * requests, or end-to-end latency for non-streaming requests).
 */
@Service
public class WorkerCircuitBreakerService {

    public enum CircuitState {
        CLOSED, OPEN, HALF_OPEN
    }

    public record CircuitSnapshot(
            String workerId,
            CircuitState state,
            int calls,
            int failures,
            int slowCalls,
            int halfOpenProbes,
            long openUntilMillis,
            double failureRate,
            double slowCallRate
    ) {
    }

    private static final class Outcome {
        final boolean failure;
        final boolean slow;

        Outcome(boolean failure, boolean slow) {
            this.failure = failure;
            this.slow = slow;
        }
    }

    private static final class State {
        CircuitState state = CircuitState.CLOSED;
        final Deque<Outcome> window = new ArrayDeque<>();
        int halfOpenProbes = 0;
        long openUntilMillis = 0;
    }

    private final GatewayProperties properties;
    private final MeterRegistry meterRegistry;
    private final ConcurrentHashMap<String, State> states = new ConcurrentHashMap<>();

    public WorkerCircuitBreakerService(GatewayProperties properties, MeterRegistry meterRegistry) {
        this.properties = properties;
        this.meterRegistry = meterRegistry;
    }

    private State state(String workerId) {
        return states.computeIfAbsent(workerId, k -> new State());
    }

    /**
     * Gate called on the hot path before dispatching to a worker. For HALF_OPEN
     * it reserves one of the limited probe slots.
     */
    public boolean allowRequest(String workerId) {
        if (!properties.getCircuitBreaker().isEnabled()) {
            return true;
        }
        State s = state(workerId);
        synchronized (s) {
            long now = System.currentTimeMillis();
            normalize(s, now);
            if (s.state == CircuitState.OPEN) {
                return false;
            }
            if (s.state == CircuitState.HALF_OPEN) {
                if (s.halfOpenProbes >= properties.getCircuitBreaker().getHalfOpenMaxCalls()) {
                    return false;
                }
                s.halfOpenProbes++;
                return true;
            }
            return true;
        }
    }

    /**
     * Non-consuming check used by the scheduler Filter step.
     */
    public boolean isBlocked(String workerId) {
        if (!properties.getCircuitBreaker().isEnabled()) {
            return false;
        }
        State s = state(workerId);
        synchronized (s) {
            long now = System.currentTimeMillis();
            normalize(s, now);
            if (s.state == CircuitState.OPEN) {
                return true;
            }
            return s.state == CircuitState.HALF_OPEN
                    && s.halfOpenProbes >= properties.getCircuitBreaker().getHalfOpenMaxCalls();
        }
    }

    public void recordSuccess(String workerId, long observedLatencyMs) {
        if (!properties.getCircuitBreaker().isEnabled()) {
            return;
        }
        State s = state(workerId);
        synchronized (s) {
            long now = System.currentTimeMillis();
            normalize(s, now);
            if (s.state == CircuitState.HALF_OPEN) {
                transition(s, CircuitState.CLOSED, now);
                s.window.clear();
                s.halfOpenProbes = 0;
                return;
            }
            if (s.state == CircuitState.OPEN) {
                return;
            }
            boolean slow = observedLatencyMs > properties.getCircuitBreaker().getSlowCallThresholdMs();
            addOutcome(s, new Outcome(false, slow));
            evaluate(s, now);
        }
    }

    public void recordFailure(String workerId) {
        if (!properties.getCircuitBreaker().isEnabled()) {
            return;
        }
        State s = state(workerId);
        synchronized (s) {
            long now = System.currentTimeMillis();
            normalize(s, now);
            if (s.state == CircuitState.HALF_OPEN) {
                transition(s, CircuitState.OPEN, now);
                s.openUntilMillis = now + properties.getCircuitBreaker().getOpenDurationMs();
                s.halfOpenProbes = 0;
                return;
            }
            if (s.state == CircuitState.OPEN) {
                return;
            }
            addOutcome(s, new Outcome(true, false));
            evaluate(s, now);
        }
    }

    /**
     * Releases a HALF_OPEN probe slot when the caller cancels without a result.
     */
    public void recordCancel(String workerId) {
        if (!properties.getCircuitBreaker().isEnabled()) {
            return;
        }
        State s = state(workerId);
        synchronized (s) {
            if (s.state == CircuitState.HALF_OPEN && s.halfOpenProbes > 0) {
                s.halfOpenProbes--;
            }
        }
    }

    /**
     * Neutral outcome (e.g. upstream 4xx caused by the client request): does not
     * count as success or failure; releases a HALF_OPEN probe slot if held.
     */
    public void recordNeutral(String workerId) {
        recordCancel(workerId);
    }

    public CircuitSnapshot snapshot(String workerId) {
        State s = state(workerId);
        synchronized (s) {
            normalize(s, System.currentTimeMillis());
            int calls = s.window.size();
            int failures = (int) s.window.stream().filter(o -> o.failure).count();
            int slow = (int) s.window.stream().filter(o -> o.slow).count();
            double failureRate = calls == 0 ? 0.0 : (double) failures / calls;
            double slowRate = calls == 0 ? 0.0 : (double) slow / calls;
            return new CircuitSnapshot(workerId, s.state, calls, failures, slow,
                    s.halfOpenProbes, s.openUntilMillis, failureRate, slowRate);
        }
    }

    public void reset(String workerId) {
        State s = states.get(workerId);
        if (s != null) {
            synchronized (s) {
                transition(s, CircuitState.CLOSED, System.currentTimeMillis());
                s.window.clear();
                s.halfOpenProbes = 0;
                s.openUntilMillis = 0;
            }
        }
    }

    private void normalize(State s, long now) {
        if (s.state == CircuitState.OPEN && now >= s.openUntilMillis) {
            s.state = CircuitState.HALF_OPEN;
            s.halfOpenProbes = 0;
        }
    }

    private void addOutcome(State s, Outcome outcome) {
        s.window.addLast(outcome);
        int max = Math.max(1, properties.getCircuitBreaker().getWindowSize());
        while (s.window.size() > max) {
            s.window.removeFirst();
        }
    }

    private void evaluate(State s, long now) {
        int minCalls = Math.max(1, properties.getCircuitBreaker().getMinimumCalls());
        int calls = s.window.size();
        if (calls < minCalls) {
            return;
        }
        long failures = s.window.stream().filter(o -> o.failure).count();
        long slow = s.window.stream().filter(o -> o.slow).count();
        double failureRate = (double) failures / calls;
        double slowRate = (double) slow / calls;
        if (failureRate >= properties.getCircuitBreaker().getFailureRateThreshold()
                || slowRate >= properties.getCircuitBreaker().getSlowCallRateThreshold()) {
            transition(s, CircuitState.OPEN, now);
            s.openUntilMillis = now + properties.getCircuitBreaker().getOpenDurationMs();
            s.halfOpenProbes = 0;
        }
    }

    private void transition(State s, CircuitState next, long now) {
        CircuitState previous = s.state;
        s.state = next;
        if (previous != next) {
            Counter.builder("infermesh_circuit_transitions_total")
                    .tag("state", next.name())
                    .register(meterRegistry)
                    .increment();
        }
    }
}
