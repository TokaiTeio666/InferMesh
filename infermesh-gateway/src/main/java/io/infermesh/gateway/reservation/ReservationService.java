package io.infermesh.gateway.reservation;

import io.infermesh.common.WorkerRegistration;
import io.infermesh.gateway.config.GatewayProperties;
import io.infermesh.gateway.registry.WorkerRegistryService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Atomic concurrency lease management.
 *
 * <p>Each worker has a Redis ZSET of leases keyed by requestId and scored by
 * expiry timestamp. A Lua script prunes expired leases, checks the concurrency
 * limit and inserts the new lease atomically, so multiple gateway replicas
 * cannot oversubscribe a worker. Releasing a lease is idempotent because the
 * ZSET member is the requestId. When Redis is unavailable the service falls
 * back to an in-process lease table.</p>
 */
@Service
public class ReservationService {

    private static final Logger log = LoggerFactory.getLogger(ReservationService.class);

    private static final String RESERVE_LUA = """
            local now = tonumber(ARGV[1])
            local limit = tonumber(ARGV[2])
            local ttl = tonumber(ARGV[3])
            local requestId = ARGV[4]
            redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
            local count = redis.call('ZCARD', KEYS[1])
            if count >= limit then
                return 0
            end
            redis.call('ZADD', KEYS[1], now + ttl, requestId)
            redis.call('PEXPIRE', KEYS[1], ttl + 5000)
            return 1
            """;

    private static final String RELEASE_LUA = """
            return redis.call('ZREM', KEYS[1], ARGV[1])
            """;

    private static final String COUNT_LUA = """
            redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', tonumber(ARGV[1]))
            return redis.call('ZCARD', KEYS[1])
            """;

    private final GatewayProperties properties;
    private final ReactiveStringRedisTemplate redisTemplate;
    private final WorkerRegistryService registryService;
    private final MeterRegistry meterRegistry;

    private final DefaultRedisScript<Long> reserveScript = new DefaultRedisScript<>(RESERVE_LUA, Long.class);
    private final DefaultRedisScript<Long> releaseScript = new DefaultRedisScript<>(RELEASE_LUA, Long.class);
    private final DefaultRedisScript<Long> countScript = new DefaultRedisScript<>(COUNT_LUA, Long.class);

    /** workerId -> (requestId -> expiry millis) for leases held by this gateway. */
    private final ConcurrentHashMap<String, ConcurrentHashMap<String, Long>> localLeases = new ConcurrentHashMap<>();
    /** Latest distributed lease count observed from Redis. */
    private final ConcurrentHashMap<String, Integer> sharedInflight = new ConcurrentHashMap<>();
    /**
     * Reservations currently in flight to Redis. Counted immediately so two
     * concurrent scheduling decisions on this gateway do not both pick the same
     * "idle" worker before the first Redis round-trip finishes.
     */
    private final ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicInteger> pendingReservations =
            new ConcurrentHashMap<>();
    private final AtomicLong lastWarnMillis = new AtomicLong(0);
    private volatile boolean degraded = false;

    public ReservationService(GatewayProperties properties,
                              ReactiveStringRedisTemplate redisTemplate,
                              WorkerRegistryService registryService,
                              MeterRegistry meterRegistry) {
        this.properties = properties;
        this.redisTemplate = redisTemplate;
        this.registryService = registryService;
        this.meterRegistry = meterRegistry;
    }

    public Mono<Boolean> reserve(String workerId, String requestId, int maxConcurrency) {
        if (!properties.getReservation().isEnabled()) {
            return Mono.just(true);
        }
        int limit = maxConcurrency > 0 ? maxConcurrency : properties.getReservation().getDefaultMaxConcurrency();
        long now = System.currentTimeMillis();
        long ttl = properties.getReservation().getLeaseTtlMs();

        if (!properties.getRedis().isEnabled()) {
            boolean acquired = localReserve(workerId, requestId, limit, now, ttl);
            recordReservation(acquired ? "acquired_local" : "conflict_local");
            return Mono.just(acquired);
        }

        String key = leaseKey(workerId);
        pendingReservations.computeIfAbsent(workerId, k -> new java.util.concurrent.atomic.AtomicInteger())
                .incrementAndGet();
        return redisTemplate.execute(reserveScript, List.of(key), List.of(
                        String.valueOf(now),
                        String.valueOf(limit),
                        String.valueOf(ttl),
                        requestId))
                .next()
                .map(result -> result != null && result == 1L)
                .doOnNext(acquired -> {
                    degraded = false;
                    if (acquired) {
                        putLocalLease(workerId, requestId, now + ttl);
                        recordReservation("acquired");
                    } else {
                        recordReservation("conflict");
                    }
                })
                .defaultIfEmpty(false)
                .onErrorResume(error -> {
                    degraded = true;
                    warnRedisFailure("reserve", error);
                    if (!properties.getReservation().isLocalFallbackEnabled()) {
                        recordReservation("conflict_redis_down");
                        return Mono.just(false);
                    }
                    boolean acquired = localReserve(workerId, requestId, limit, now, ttl);
                    recordReservation(acquired ? "acquired_fallback" : "conflict_fallback");
                    return Mono.just(acquired);
                })
                .doFinally(signal -> {
                    java.util.concurrent.atomic.AtomicInteger pending = pendingReservations.get(workerId);
                    if (pending != null) {
                        pending.updateAndGet(v -> Math.max(0, v - 1));
                    }
                });
    }

    /**
     * Releases a lease. Safe to call multiple times and from reactive cleanup
     * callbacks because it never blocks the caller.
     */
    public void release(String workerId, String requestId) {
        if (!properties.getReservation().isEnabled()) {
            return;
        }
        removeLocalLease(workerId, requestId);
        if (!properties.getRedis().isEnabled()) {
            return;
        }
        try {
            redisTemplate.execute(releaseScript, List.of(leaseKey(workerId)), List.of(requestId))
                    .onErrorResume(error -> {
                        degraded = true;
                        warnRedisFailure("release", error);
                        return Mono.empty();
                    })
                    .subscribe();
        } catch (Exception e) {
            degraded = true;
            warnRedisFailure("release", e);
        }
    }

    public int inflight(String workerId) {
        int local = localCount(workerId);
        int pending = pendingReservations.getOrDefault(workerId, new java.util.concurrent.atomic.AtomicInteger(0)).get();
        int shared = sharedInflight.getOrDefault(workerId, 0);
        return Math.max(local + pending, shared);
    }

    public boolean isDegraded() {
        return degraded;
    }

    @Scheduled(fixedDelayString = "${infermesh.redis.inflight-refresh-ms:500}")
    public void refreshSharedInflight() {
        if (!properties.getReservation().isEnabled() || !properties.getRedis().isEnabled()) {
            return;
        }
        List<WorkerRegistration> workers = registryService.all();
        if (workers.isEmpty()) {
            sharedInflight.clear();
            return;
        }
        long now = System.currentTimeMillis();
        try {
            Map<String, Integer> counts = reactor.core.publisher.Flux.fromIterable(workers)
                    .flatMap(worker -> redisTemplate.execute(countScript,
                                    List.of(leaseKey(worker.id())), List.of(String.valueOf(now)))
                            .next()
                            .map(count -> Map.entry(worker.id(), count == null ? 0 : count.intValue()))
                            .onErrorResume(error -> {
                                degraded = true;
                                warnRedisFailure("inflight-refresh", error);
                                return Mono.empty();
                            }))
                    .collectMap(Map.Entry::getKey, Map.Entry::getValue)
                    .block(Duration.ofMillis(1500));
            if (counts != null) {
                sharedInflight.clear();
                sharedInflight.putAll(counts);
            }
        } catch (Exception e) {
            warnRedisFailure("inflight-refresh", e);
        }
    }

    private String leaseKey(String workerId) {
        return properties.getRedis().getKeyPrefix() + "worker:" + workerId + ":leases";
    }

    private void putLocalLease(String workerId, String requestId, long expireAt) {
        ConcurrentHashMap<String, Long> leases = localLeases.computeIfAbsent(workerId,
                k -> new ConcurrentHashMap<>());
        leases.put(requestId, expireAt);
    }

    private void removeLocalLease(String workerId, String requestId) {
        ConcurrentHashMap<String, Long> leases = localLeases.get(workerId);
        if (leases != null) {
            leases.remove(requestId);
        }
    }

    private int localCount(String workerId) {
        ConcurrentHashMap<String, Long> leases = localLeases.get(workerId);
        if (leases == null) {
            return 0;
        }
        long now = System.currentTimeMillis();
        synchronized (leases) {
            leases.entrySet().removeIf(entry -> entry.getValue() <= now);
            return leases.size();
        }
    }

    private boolean localReserve(String workerId, String requestId, int limit, long now, long ttl) {
        ConcurrentHashMap<String, Long> leases = localLeases.computeIfAbsent(workerId,
                k -> new ConcurrentHashMap<>());
        synchronized (leases) {
            leases.entrySet().removeIf(entry -> entry.getValue() <= now);
            if (leases.containsKey(requestId)) {
                return true;
            }
            if (leases.size() >= limit) {
                return false;
            }
            leases.put(requestId, now + ttl);
            return true;
        }
    }

    private void recordReservation(String result) {
        Counter.builder("infermesh_reservation_total")
                .tag("result", result)
                .register(meterRegistry)
                .increment();
    }

    private void warnRedisFailure(String operation, Throwable error) {
        long now = System.currentTimeMillis();
        long last = lastWarnMillis.get();
        if (now - last > 10_000 && lastWarnMillis.compareAndSet(last, now)) {
            log.warn("Redis reservation {} failed ({}); degraded={}", operation, error.toString(),
                    properties.getReservation().isLocalFallbackEnabled() ? "local-fallback" : "fail-closed");
        }
    }
}
