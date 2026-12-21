package io.infermesh.gateway.ratelimit;

import io.infermesh.gateway.config.GatewayProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Per-tenant token-bucket rate limiter. Token bucket state lives in Redis so
 * several gateway replicas share one budget; when Redis is unavailable the
 * limiter falls back to a local bucket per replica.
 */
@Service
public class RateLimitService {

    private static final Logger log = LoggerFactory.getLogger(RateLimitService.class);

    private static final String LUA = """
            local capacity = tonumber(ARGV[1])
            local refillPerMs = tonumber(ARGV[2])
            local now = tonumber(ARGV[3])
            local ttlMs = tonumber(ARGV[4])
            local data = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
            local tokens = tonumber(data[1])
            local ts = tonumber(data[2])
            if tokens == nil or ts == nil then
                tokens = capacity
                ts = now
            end
            local elapsed = math.max(0, now - ts)
            tokens = math.min(capacity, tokens + elapsed * refillPerMs)
            if tokens < 1 then
                redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
                redis.call('PEXPIRE', KEYS[1], ttlMs)
                return "-1"
            end
            tokens = tokens - 1
            redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
            redis.call('PEXPIRE', KEYS[1], ttlMs)
            return tostring(math.floor(tokens))
            """;

    private final DefaultRedisScript<String> script;
    private final GatewayProperties properties;
    private final ReactiveStringRedisTemplate redisTemplate;
    private final MeterRegistry meterRegistry;
    private final ConcurrentHashMap<String, LocalBucket> localBuckets = new ConcurrentHashMap<>();
    private final AtomicLong lastFallbackWarnMillis = new AtomicLong(0);

    public RateLimitService(GatewayProperties properties,
                            ReactiveStringRedisTemplate redisTemplate,
                            MeterRegistry meterRegistry) {
        this.properties = properties;
        this.redisTemplate = redisTemplate;
        this.meterRegistry = meterRegistry;
        this.script = new DefaultRedisScript<>(LUA, String.class);
    }

    public record RateLimitResult(boolean allowed, int limit, int remaining, boolean fallback) {
    }

    public Mono<RateLimitResult> tryAcquire(String tenant, int rpm) {
        int limit = Math.max(1, rpm);
        if (!properties.getRateLimit().isEnabled()) {
            return Mono.just(new RateLimitResult(true, limit, -1, false));
        }
        if (!properties.getRedis().isEnabled()) {
            return Mono.just(localFallback(tenant, limit));
        }

        long now = System.currentTimeMillis();
        double refillPerMs = limit / 60000.0;
        String key = properties.getRedis().getKeyPrefix() + "ratelimit:" + tenant;

        return redisTemplate.execute(script, List.of(key), List.of(
                        String.valueOf(limit),
                        Double.toString(refillPerMs),
                        String.valueOf(now),
                        "120000"))
                .next()
                .map(result -> {
                    int remaining = parseRemaining(result);
                    RateLimitResult r = new RateLimitResult(remaining >= 0, limit, Math.max(remaining, 0), false);
                    recordMetric(tenant, r);
                    return r;
                })
                .defaultIfEmpty(new RateLimitResult(true, limit, -1, false))
                .onErrorResume(error -> {
                    if (!properties.getRateLimit().isLocalFallbackEnabled()) {
                        RateLimitResult denied = new RateLimitResult(false, limit, 0, false);
                        recordMetric(tenant, denied);
                        return Mono.just(denied);
                    }
                    long nowMs = System.currentTimeMillis();
                    long last = lastFallbackWarnMillis.get();
                    if (nowMs - last > 10_000 && lastFallbackWarnMillis.compareAndSet(last, nowMs)) {
                        log.warn("Redis rate limiter unavailable ({}); using local fallback bucket", error.toString());
                    }
                    RateLimitResult fallback = localFallback(tenant, limit);
                    recordMetric(tenant, fallback);
                    return Mono.just(fallback);
                });
    }

    private RateLimitResult localFallback(String tenant, int limit) {
        LocalBucket bucket = localBuckets.computeIfAbsent(tenant, t -> new LocalBucket(limit));
        int remaining = bucket.tryAcquire(limit);
        return new RateLimitResult(remaining >= 0, limit, Math.max(remaining, 0), true);
    }

    private int parseRemaining(String result) {
        if (result == null) {
            return -1;
        }
        try {
            return Integer.parseInt(result.trim());
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private void recordMetric(String tenant, RateLimitResult result) {
        Counter.builder("infermesh_rate_limit_decisions_total")
                .tag("tenant", tenant)
                .tag("result", result.allowed() ? "allowed" : "denied")
                .tag("fallback", Boolean.toString(result.fallback()))
                .register(meterRegistry)
                .increment();
    }

    private static final class LocalBucket {
        private double tokens;
        private long lastRefillMillis;

        private LocalBucket(int limit) {
            this.tokens = limit;
            this.lastRefillMillis = System.currentTimeMillis();
        }

        private synchronized int tryAcquire(int limit) {
            long now = System.currentTimeMillis();
            long elapsed = Math.max(0, now - lastRefillMillis);
            tokens = Math.min(limit, tokens + elapsed * (limit / 60000.0));
            lastRefillMillis = now;
            if (tokens < 1.0) {
                return -1;
            }
            tokens -= 1.0;
            return (int) Math.floor(tokens);
        }
    }
}
