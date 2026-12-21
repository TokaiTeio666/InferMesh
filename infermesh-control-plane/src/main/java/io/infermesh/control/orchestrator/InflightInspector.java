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
 */
@Component
public class InflightInspector {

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

    public Optional<Integer> inflight(String workerId) {
        try {
            Long count = redisTemplate.execute(countScript,
                    List.of(leaseKey(workerId)),
                    List.of(String.valueOf(System.currentTimeMillis())));
            return Optional.of(count == null ? 0 : count.intValue());
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    private String leaseKey(String workerId) {
        return properties.getRegistry().getKeyPrefix() + "worker:" + workerId + ":leases";
    }
}
