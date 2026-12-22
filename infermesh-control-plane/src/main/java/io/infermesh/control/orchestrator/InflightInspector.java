package io.infermesh.control.orchestrator;

import io.infermesh.control.config.ControlPlaneProperties;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Optional;

/**
 * Reads the gateway-owned concurrency leases from Redis so a draining worker
 * can wait until in-flight requests complete before it is terminated.
 *
 * <p>V3 distinguishes "known zero" from "unknown": a Redis error must never be
 * interpreted as "no in-flight requests", otherwise a Redis blip would let the
 * reconciler terminate a busy worker.</p>
 */
@Component
public class InflightInspector {

    public enum DrainState {
        KNOWN_ZERO,
        KNOWN_NONZERO,
        UNKNOWN
    }

    public record Inflight(DrainState state, int count) {
        public static Inflight zero() {
            return new Inflight(DrainState.KNOWN_ZERO, 0);
        }

        public static Inflight nonzero(int count) {
            return new Inflight(DrainState.KNOWN_NONZERO, count);
        }

        public static Inflight unknown() {
            return new Inflight(DrainState.UNKNOWN, -1);
        }

        public boolean safelyDrained() {
            return state == DrainState.KNOWN_ZERO;
        }
    }

    private static final String COUNT_LUA = """
            redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', tonumber(ARGV[1]))
            return redis.call('ZCARD', KEYS[1])
            """;

    private final StringRedisTemplate redisTemplate;
    private final ControlPlaneProperties properties;
    private final DefaultRedisScript<Long> countScript = new DefaultRedisScript<>(COUNT_LUA, Long.class);

    public InflightInspector(StringRedisTemplate redisTemplate, ControlPlaneProperties properties) {
        this.redisTemplate = redisTemplate;
        this.properties = properties;
    }

    public Inflight inflightState(String workerId) {
        try {
            Long count = redisTemplate.execute(countScript,
                    List.of(leaseKey(workerId)),
                    List.of(String.valueOf(System.currentTimeMillis())));
            int value = count == null ? 0 : count.intValue();
            return value == 0 ? Inflight.zero() : Inflight.nonzero(value);
        } catch (Exception e) {
            return Inflight.unknown();
        }
    }

    /**
     * Legacy API: empty means unknown (do not treat as drained).
     */
    public Optional<Integer> inflight(String workerId) {
        Inflight state = inflightState(workerId);
        return state.state() == DrainState.UNKNOWN ? Optional.empty() : Optional.of(state.count());
    }

    public String leaseKey(String workerId) {
        return properties.getCoordination().getKeyPrefix() + "worker:" + workerId + ":leases";
    }
}
