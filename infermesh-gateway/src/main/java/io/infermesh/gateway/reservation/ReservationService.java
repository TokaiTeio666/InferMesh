package io.infermesh.gateway.reservation;

import io.infermesh.common.WorkerRegistration;
import io.infermesh.gateway.admission.AdmissionContext;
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
 * Atomic layered concurrency lease management.
 *
 * <p>V2: one Lua script atomically checks/acquires three layers — tenant
 * in-flight, model in-flight and per-worker leases. The worker lease key keeps
 * the V1 format ({prefix}worker:{workerId}:leases) so control-plane
 * InflightInspector / draining continues to work. P0/P1 may use the full worker
 * limit; P2/P3 are limited to max(1, limit - headroomReserve) so interactive
 * traffic is not starved by batch work. Redis TIME is used inside Lua to avoid
 * gateway clock skew. When Redis is unavailable an in-process layered lease
 * table is used (best effort) if local fallback is enabled.</p>
 */
@Service
public class ReservationService {

    private static final Logger log = LoggerFactory.getLogger(ReservationService.class);

    public record ReservationResult(boolean acquired, String reason) {
        public static ReservationResult ok() {
            return new ReservationResult(true, "OK");
        }

        public static ReservationResult failed(String reason) {
            return new ReservationResult(false, reason);
        }

        public boolean limitedByTenantOrModel() {
            return "TENANT_LIMIT".equals(reason) || "MODEL_LIMIT".equals(reason);
        }
    }

    private static final String LAYERED_RESERVE_LUA = """
            local time = redis.call('TIME')
            local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
            local workerHigh = tonumber(ARGV[1])
            local workerLow = tonumber(ARGV[2])
            local tenantLimit = tonumber(ARGV[3])
            local modelLimit = tonumber(ARGV[4])
            local ttl = tonumber(ARGV[5])
            local requestId = ARGV[6]
            local priority = tonumber(ARGV[7])
            local workerLimit = workerHigh
            if priority > 1 then
                workerLimit = workerLow
            end
            if redis.call('ZSCORE', KEYS[1], requestId) then
                return 0
            end
            redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
            if redis.call('ZCARD', KEYS[1]) >= workerLimit then
                return 1
            end
            redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now)
            if tenantLimit > 0 and redis.call('ZCARD', KEYS[2]) >= tenantLimit then
                return 2
            end
            redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now)
            if modelLimit > 0 and redis.call('ZCARD', KEYS[3]) >= modelLimit then
                return 3
            end
            local expireAt = now + ttl
            redis.call('ZADD', KEYS[1], expireAt, requestId)
            redis.call('ZADD', KEYS[2], expireAt, requestId)
            redis.call('ZADD', KEYS[3], expireAt, requestId)
            local keyTtl = ttl + 5000
            redis.call('PEXPIRE', KEYS[1], keyTtl)
            redis.call('PEXPIRE', KEYS[2], keyTtl)
            redis.call('PEXPIRE', KEYS[3], keyTtl)
            return 0
            """;

    private static final String LAYERED_RELEASE_LUA = """
            local removed = redis.call('ZREM', KEYS[1], ARGV[1])
            redis.call('ZREM', KEYS[2], ARGV[1])
            redis.call('ZREM', KEYS[3], ARGV[1])
            return removed
            """;

    private static final String LEGACY_RELEASE_LUA = """
            return redis.call('ZREM', KEYS[1], ARGV[1])
            """;

    private static final String LAYERED_RENEW_LUA = """
            local t = redis.call('TIME')
            local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
            local requestId = ARGV[1]
            local ttl = tonumber(ARGV[2])
            local expireAt = now + ttl
            local changed = 0
            for i = 1, 3 do
                if redis.call('ZSCORE', KEYS[i], requestId) then
                    redis.call('ZADD', KEYS[i], expireAt, requestId)
                    changed = 1
                end
            end
            if changed == 1 then
                local keyTtl = ttl + 5000
                for i = 1, 3 do
                    redis.call('PEXPIRE', KEYS[i], keyTtl)
                end
            end
            return changed
            """;

    private static final String COUNT_LUA = """
            redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', tonumber(ARGV[1]))
            return redis.call('ZCARD', KEYS[1])
            """;

    private final GatewayProperties properties;
    private final ReactiveStringRedisTemplate redisTemplate;
    private final WorkerRegistryService registryService;
    private final MeterRegistry meterRegistry;

    private final DefaultRedisScript<Long> layeredReserveScript =
            new DefaultRedisScript<>(LAYERED_RESERVE_LUA, Long.class);
    private final DefaultRedisScript<Long> layeredReleaseScript =
            new DefaultRedisScript<>(LAYERED_RELEASE_LUA, Long.class);
    private final DefaultRedisScript<Long> layeredRenewScript =
            new DefaultRedisScript<>(LAYERED_RENEW_LUA, Long.class);
    private final DefaultRedisScript<Long> legacyReleaseScript =
            new DefaultRedisScript<>(LEGACY_RELEASE_LUA, Long.class);
    private final DefaultRedisScript<Long> countScript =
            new DefaultRedisScript<>(COUNT_LUA, Long.class);

    /** workerId -> (requestId -> expiry millis) for leases held by this gateway. */
    private final ConcurrentHashMap<String, ConcurrentHashMap<String, Long>> localLeases = new ConcurrentHashMap<>();
    /** tenant -> (requestId -> expiry millis) for local fallback / visibility. */
    private final ConcurrentHashMap<String, ConcurrentHashMap<String, Long>> localTenantLeases = new ConcurrentHashMap<>();
    /** model -> (requestId -> expiry millis) for local fallback / visibility. */
    private final ConcurrentHashMap<String, ConcurrentHashMap<String, Long>> localModelLeases = new ConcurrentHashMap<>();
    private final Object localLock = new Object();

    /** Latest distributed worker lease count observed from Redis. */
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

    /**
     * Legacy worker-only reserve; kept for callers/tests that do not carry an
     * admission context. New code must use {@link #reserve(AdmissionContext, String, int)}.
     */
    public Mono<Boolean> reserve(String workerId, String requestId, int maxConcurrency) {
        return reserve(AdmissionContext.minimal("default", requestId), workerId, maxConcurrency)
                .map(ReservationResult::acquired);
    }

    public Mono<ReservationResult> reserve(AdmissionContext context, String workerId, int maxConcurrency) {
        if (!properties.getReservation().isEnabled()) {
            return Mono.just(ReservationResult.ok());
        }
        int limit = maxConcurrency > 0 ? maxConcurrency : properties.getReservation().getDefaultMaxConcurrency();
        int priority = context == null ? 1 : context.priority();
        Layers layers = computeLimits(context, limit, priority);
        long ttl = properties.getReservation().getLeaseTtlMs();

        if (!properties.getRedis().isEnabled()) {
            ReservationResult local = localReserveLayered(context, workerId, layers, ttl);
            recordReservation(local.acquired() ? "acquired_local" : local.reason().toLowerCase());
            return Mono.just(local);
        }

        String workerKey = leaseKey(workerId);
        String tenantKey = tenantKey(context);
        String modelKey = modelKey(context);
        pendingReservations.computeIfAbsent(workerId, k -> new java.util.concurrent.atomic.AtomicInteger())
                .incrementAndGet();
        return redisTemplate.execute(layeredReserveScript,
                        List.of(workerKey, tenantKey, modelKey),
                        List.of(
                                String.valueOf(layers.workerHigh),
                                String.valueOf(layers.workerLow),
                                String.valueOf(layers.tenantLimit),
                                String.valueOf(layers.modelLimit),
                                String.valueOf(ttl),
                                context.requestId(),
                                String.valueOf(priority)))
                .next()
                .map(code -> {
                    degraded = false;
                    return switch (code == null ? 0 : code.intValue()) {
                        case 0 -> ReservationResult.ok();
                        case 1 -> ReservationResult.failed("WORKER_FULL");
                        case 2 -> ReservationResult.failed("TENANT_LIMIT");
                        case 3 -> ReservationResult.failed("MODEL_LIMIT");
                        default -> ReservationResult.failed("UNKNOWN");
                    };
                })
                .doOnNext(result -> {
                    if (result.acquired()) {
                        putLocalLease(workerId, context.requestId(), System.currentTimeMillis() + ttl);
                    }
                    recordReservation(result.acquired() ? "acquired" : result.reason().toLowerCase());
                })
                .defaultIfEmpty(ReservationResult.failed("EMPTY_RESULT"))
                .onErrorResume(error -> {
                    degraded = true;
                    warnRedisFailure("reserve", error);
                    if (!properties.getReservation().isLocalFallbackEnabled()) {
                        recordReservation("redis_down_fail_closed");
                        return Mono.just(ReservationResult.failed("REDIS_UNAVAILABLE"));
                    }
                    ReservationResult local = localReserveLayered(context, workerId, layers, ttl);
                    recordReservation(local.acquired() ? "acquired_fallback" : "fallback_" + local.reason().toLowerCase());
                    return Mono.just(local);
                })
                .doFinally(signal -> {
                    java.util.concurrent.atomic.AtomicInteger pending = pendingReservations.get(workerId);
                    if (pending != null) {
                        pending.updateAndGet(v -> Math.max(0, v - 1));
                    }
                });
    }

    private record Layers(int workerHigh, int workerLow, int tenantLimit, int modelLimit) {
    }

    private Layers computeLimits(AdmissionContext context, int maxConcurrency, int priority) {
        if (!properties.getLimits().isEnabled()) {
            return new Layers(maxConcurrency, maxConcurrency, 0, 0);
        }
        int high = Math.max(1, maxConcurrency);
        int reserve = high >= 2
                ? Math.max(1, (int) Math.ceil(high * properties.getLimits().getWorker().getHeadroomRatio()))
                : 0;
        int low = Math.max(1, high - reserve);
        int tenantLimit = context != null && context.tenantMaxInflight() > 0
                ? context.tenantMaxInflight()
                : properties.getLimits().getTenant().getDefaultMaxInflight();
        int modelLimit = properties.getLimits().getModel().getDefaultMaxInflight();
        return new Layers(high, low, Math.max(0, tenantLimit), Math.max(0, modelLimit));
    }

    /**
     * Legacy release (worker lease only). New code should use
     * {@link #release(AdmissionContext, String)} so tenant/model layers are released too.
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
            redisTemplate.execute(legacyReleaseScript, List.of(leaseKey(workerId)), List.of(requestId))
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

    public void release(AdmissionContext context, String workerId) {
        if (!properties.getReservation().isEnabled() || context == null) {
            return;
        }
        String requestId = context.requestId();
        removeLocalLease(workerId, requestId);
        removeLocalFrom(localTenantLeases, tenantName(context), requestId);
        removeLocalFrom(localModelLeases, modelName(context), requestId);
        if (!properties.getRedis().isEnabled()) {
            return;
        }
        try {
            redisTemplate.execute(layeredReleaseScript,
                            List.of(leaseKey(workerId), tenantKey(context), modelKey(context)),
                            List.of(requestId))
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
        int local = localCount(localLeases.get(workerId));
        int pending = pendingReservations.getOrDefault(workerId, new java.util.concurrent.atomic.AtomicInteger(0)).get();
        int shared = sharedInflight.getOrDefault(workerId, 0);
        return Math.max(local + pending, shared);
    }

    /**
     * Extends all three lease layers for a still-running request (used by
     * periodic renewal for long streaming responses).
     */
    public void renew(AdmissionContext context, String workerId) {
        if (!properties.getReservation().isEnabled() || context == null) {
            return;
        }
        long ttl = properties.getReservation().getLeaseTtlMs();
        long expireAt = System.currentTimeMillis() + ttl;
        extendLocal(localLeases, workerId, context.requestId(), expireAt);
        extendLocal(localTenantLeases, tenantName(context), context.requestId(), expireAt);
        extendLocal(localModelLeases, modelName(context), context.requestId(), expireAt);
        if (!properties.getRedis().isEnabled()) {
            return;
        }
        try {
            redisTemplate.execute(layeredRenewScript,
                            List.of(leaseKey(workerId), tenantKey(context), modelKey(context)),
                            List.of(context.requestId(), String.valueOf(ttl)))
                    .onErrorResume(error -> {
                        degraded = true;
                        warnRedisFailure("renew", error);
                        return Mono.empty();
                    })
                    .subscribe();
        } catch (Exception e) {
            degraded = true;
            warnRedisFailure("renew", e);
        }
    }

    private void extendLocal(ConcurrentHashMap<String, ConcurrentHashMap<String, Long>> map,
                             String key, String requestId, long expireAt) {
        ConcurrentHashMap<String, Long> leases = map.get(key);
        if (leases != null) {
            leases.computeIfPresent(requestId, (k, v) -> expireAt);
        }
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

    private String tenantKey(AdmissionContext context) {
        return properties.getRedis().getKeyPrefix() + "limit:tenant:" + tenantName(context) + ":inflight";
    }

    private String modelKey(AdmissionContext context) {
        return properties.getRedis().getKeyPrefix() + "limit:model:" + modelName(context) + ":inflight";
    }

    private static String tenantName(AdmissionContext context) {
        return context == null || context.tenant() == null || context.tenant().isBlank()
                ? "default" : context.tenant();
    }

    private static String modelName(AdmissionContext context) {
        return context == null || context.model() == null || context.model().isBlank()
                ? "default" : context.model();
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

    private void removeLocalFrom(ConcurrentHashMap<String, ConcurrentHashMap<String, Long>> map,
                                 String key, String requestId) {
        ConcurrentHashMap<String, Long> leases = map.get(key);
        if (leases != null) {
            leases.remove(requestId);
        }
    }

    private int localCount(ConcurrentHashMap<String, Long> leases) {
        if (leases == null) {
            return 0;
        }
        long now = System.currentTimeMillis();
        synchronized (leases) {
            leases.entrySet().removeIf(entry -> entry.getValue() <= now);
            return leases.size();
        }
    }

    private ReservationResult localReserveLayered(AdmissionContext context, String workerId,
                                                  Layers layers, long ttl) {
        long now = System.currentTimeMillis();
        long expireAt = now + ttl;
        String requestId = context == null ? "unknown" : context.requestId();
        String tenant = tenantName(context);
        String model = modelName(context);
        int priority = context == null ? 1 : context.priority();
        synchronized (localLock) {
            ConcurrentHashMap<String, Long> workerLeases =
                    localLeases.computeIfAbsent(workerId, k -> new ConcurrentHashMap<>());
            prune(workerLeases, now);
            if (workerLeases.containsKey(requestId)) {
                return ReservationResult.ok();
            }
            int workerLimit = priority > 1 ? layers.workerLow : layers.workerHigh;
            if (workerLeases.size() >= workerLimit) {
                return ReservationResult.failed("WORKER_FULL");
            }
            ConcurrentHashMap<String, Long> tenantLeases =
                    localTenantLeases.computeIfAbsent(tenant, k -> new ConcurrentHashMap<>());
            prune(tenantLeases, now);
            if (layers.tenantLimit > 0 && tenantLeases.size() >= layers.tenantLimit) {
                return ReservationResult.failed("TENANT_LIMIT");
            }
            ConcurrentHashMap<String, Long> modelLeases =
                    localModelLeases.computeIfAbsent(model, k -> new ConcurrentHashMap<>());
            prune(modelLeases, now);
            if (layers.modelLimit > 0 && modelLeases.size() >= layers.modelLimit) {
                return ReservationResult.failed("MODEL_LIMIT");
            }
            workerLeases.put(requestId, expireAt);
            tenantLeases.put(requestId, expireAt);
            modelLeases.put(requestId, expireAt);
            return ReservationResult.ok();
        }
    }

    private static void prune(ConcurrentHashMap<String, Long> leases, long now) {
        synchronized (leases) {
            leases.entrySet().removeIf(entry -> entry.getValue() <= now);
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
