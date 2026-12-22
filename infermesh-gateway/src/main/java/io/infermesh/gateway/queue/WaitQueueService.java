package io.infermesh.gateway.queue;

import io.infermesh.gateway.admission.AdmissionContext;
import io.infermesh.gateway.config.GatewayProperties;
import io.infermesh.gateway.degradation.DegradationService;
import io.infermesh.gateway.reservation.ReservationService;
import io.infermesh.gateway.reservation.ReservationService.ReservationResult;
import io.infermesh.gateway.scheduler.CandidateEvaluation;
import io.infermesh.gateway.scheduler.SchedulerService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * V2 distributed wait queue for capacity-exhausted requests.
 *
 * <p>Design (single-master Redis for coordination): metadata lives in Redis
 * hashes; request payload stays in the owner gateway; priority class ZSETs +
 * per-tenant ZSETs order requests; a CAS-elected leader dispatcher admits
 * requests in priority/aging order by atomically (via the layered lease Lua)
 * reserving a worker and then marking the request ADMITTED; owners poll their
 * meta hash (Pub/Sub is a later optimization) and continue proxying.</p>
 */
@Service
public class WaitQueueService {

    private static final Logger log = LoggerFactory.getLogger(WaitQueueService.class);

    public static class QueueException extends RuntimeException {
        private final String code;

        public QueueException(String code, String message) {
            super(message);
            this.code = code;
        }

        public String code() {
            return code;
        }
    }

    public record QueueAdmission(String workerId, String workerUrl, String strategy, int attempt) {
    }

    private static final String ENQUEUE_LUA = """
            local t = redis.call('TIME')
            local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
            local requestId = ARGV[1]
            local priority = tonumber(ARGV[2])
            local ownerId = ARGV[4]
            local queueBudgetMs = tonumber(ARGV[5])
            local modelMaxDepth = tonumber(ARGV[10])
            local tenantMaxDepth = tonumber(ARGV[11])
            local metaTtlMs = tonumber(ARGV[12])
            local model = ARGV[13]
            local metaKey = KEYS[7]
            local state = redis.call('HGET', metaKey, 'state')
            if state then
                if state == 'QUEUED' then
                    return 1
                end
                return 2
            end
            local modelDepth = 0
            for i = 1, 4 do
                modelDepth = modelDepth + redis.call('ZCARD', KEYS[i])
            end
            if modelDepth >= modelMaxDepth then
                return 3
            end
            local tenantDepth = redis.call('ZCARD', KEYS[5])
            if tenantMaxDepth > 0 and tenantDepth >= tenantMaxDepth then
                return 4
            end
            local classKey = KEYS[priority + 1]
            local deadlineAt = now + queueBudgetMs
            redis.call('ZADD', classKey, now, requestId)
            redis.call('ZADD', KEYS[5], now, requestId)
            redis.call('ZADD', KEYS[6], deadlineAt, requestId)
            redis.call('HSET', metaKey,
                'state', 'QUEUED',
                'requestId', requestId,
                'priority', tostring(priority),
                'originalPriority', tostring(priority),
                'tenant', ARGV[3],
                'model', model,
                'enqueuedAt', tostring(now),
                'deadlineAt', tostring(deadlineAt),
                'ownerId', ownerId,
                'promptTokens', ARGV[6],
                'maxTokens', ARGV[7],
                'tenantMaxInflight', ARGV[8],
                'stream', ARGV[9],
                'attempts', '0')
            redis.call('PEXPIRE', metaKey, metaTtlMs)
            redis.call('SADD', KEYS[8], model)
            return 0
            """;

    private static final String CANCEL_LUA = """
            local state = redis.call('HGET', KEYS[4], 'state')
            if not state then
                return 0
            end
            if state == 'QUEUED' then
                redis.call('ZREM', KEYS[1], ARGV[2])
                redis.call('ZREM', KEYS[2], ARGV[2])
                redis.call('ZREM', KEYS[3], ARGV[2])
                redis.call('HSET', KEYS[4], 'state', ARGV[1])
                return 1
            elseif state == 'ADMITTED' or state == 'PROXYING' then
                redis.call('HSET', KEYS[4], 'state', ARGV[1])
                return 2
            else
                return 0
            end
            """;

    private static final String ADMIT_LUA = """
            local state = redis.call('HGET', KEYS[4], 'state')
            if state ~= 'QUEUED' then
                return 0
            end
            redis.call('ZREM', KEYS[1], ARGV[1])
            redis.call('ZREM', KEYS[2], ARGV[1])
            redis.call('ZREM', KEYS[3], ARGV[1])
            local t = redis.call('TIME')
            local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
            redis.call('HSET', KEYS[4],
                'state', 'ADMITTED',
                'workerId', ARGV[2],
                'workerUrl', ARGV[3],
                'strategy', ARGV[4],
                'attempt', ARGV[5],
                'admittedAt', tostring(now))
            return 1
            """;

    private static final String RENEW_LEADER_LUA = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
                redis.call('PEXPIRE', KEYS[1], ARGV[2])
                return 1
            end
            return 0
            """;

    private static final String REDIS_NOW_LUA = """
            local t = redis.call('TIME')
            return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
            """;

    private final GatewayProperties properties;
    private final ReactiveStringRedisTemplate reactiveRedis;
    private final StringRedisTemplate stringRedis;
    private final SchedulerService schedulerService;
    private final ReservationService reservationService;
    private final DegradationService degradationService;
    private final MeterRegistry meterRegistry;

    private final DefaultRedisScript<Long> enqueueScript = new DefaultRedisScript<>(ENQUEUE_LUA, Long.class);
    private final DefaultRedisScript<Long> cancelScript = new DefaultRedisScript<>(CANCEL_LUA, Long.class);
    private final DefaultRedisScript<Long> admitScript = new DefaultRedisScript<>(ADMIT_LUA, Long.class);
    private final DefaultRedisScript<Long> renewLeaderScript = new DefaultRedisScript<>(RENEW_LEADER_LUA, Long.class);
    private final DefaultRedisScript<Long> redisNowScript = new DefaultRedisScript<>(REDIS_NOW_LUA, Long.class);

    private final String ownerId = "gw-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    private volatile boolean leader = false;

    public WaitQueueService(GatewayProperties properties,
                            ReactiveStringRedisTemplate reactiveRedis,
                            StringRedisTemplate stringRedis,
                            SchedulerService schedulerService,
                            ReservationService reservationService,
                            DegradationService degradationService,
                            MeterRegistry meterRegistry) {
        this.properties = properties;
        this.reactiveRedis = reactiveRedis;
        this.stringRedis = stringRedis;
        this.schedulerService = schedulerService;
        this.reservationService = reservationService;
        this.degradationService = degradationService;
        this.meterRegistry = meterRegistry;
    }

    @PostConstruct
    public void init() {
        log.info("wait-queue ownerId={} enabled={}", ownerId, properties.getQueue().isEnabled());
    }

    public String ownerId() {
        return ownerId;
    }

    // ------------------------------------------------------------------
    // Owner side: enqueue and poll for admission
    // ------------------------------------------------------------------

    public Mono<QueueAdmission> enqueueAndWait(AdmissionContext context) {
        GatewayProperties.Queue cfg = properties.getQueue();
        long budget = Math.max(1, cfg.getMaxWaitMs());
        long metaTtl = budget + Math.max(1000, properties.getProxy().getTotalTimeoutMs()) + 60_000;
        String model = context.model();
        String tenant = context.tenant() == null || context.tenant().isBlank() ? "default" : context.tenant();
        List<String> keys = new ArrayList<>();
        for (int p = 0; p < 4; p++) {
            keys.add(classKey(model, p));
        }
        keys.add(tenantKey(model, tenant));
        keys.add(expiryKey(model));
        keys.add(metaKey(context.requestId()));
        keys.add(modelsKey());
        List<String> args = List.of(
                context.requestId(),
                String.valueOf(context.priority()),
                tenant,
                ownerId,
                String.valueOf(budget),
                String.valueOf(Math.max(0, context.estimatedPromptTokens())),
                String.valueOf(Math.max(0, context.maxTokens())),
                String.valueOf(Math.max(0, context.tenantMaxInflight())),
                context.streaming() ? "1" : "0",
                String.valueOf(Math.max(1, cfg.getModelMaxDepth())),
                String.valueOf(Math.max(0, cfg.getTenantMaxDepth())),
                String.valueOf(metaTtl),
                model);

        Timer.Sample sample = Timer.start(meterRegistry);
        return reactiveRedis.opsForValue()
                .set(aliveKey(ownerId), "1", Duration.ofMillis(15_000))
                .then(Mono.defer(() -> reactiveRedis.execute(enqueueScript, keys, args)
                .next()
                .defaultIfEmpty(-1L)
                .flatMap(code -> {
                    if (code == 0L || code == 1L) {
                        counter("infermesh_queue_enqueued_total", "result", "ok").increment();
                        long deadlineNanos = System.nanoTime() + Duration.ofMillis(budget).toNanos();
                        return pollAdmission(context, deadlineNanos)
                                .doOnSuccess(a -> {
                                    counter("infermesh_queue_admitted_total", "model", model).increment();
                                    sample.stop(Timer.builder("infermesh_queue_wait_seconds")
                                            .tag("model", model)
                                            .register(meterRegistry));
                                });
                    }
                    String reason = switch (code.intValue()) {
                        case 2 -> "duplicate";
                        case 3 -> "queue_full";
                        case 4 -> "tenant_queue_full";
                        default -> "enqueue_error";
                    };
                    counter("infermesh_queue_rejected_total", "reason", reason).increment();
                    String errCode = "queue_full".equals(reason) || "tenant_queue_full".equals(reason)
                            ? "queue_full" : "queue_" + reason;
                    return Mono.error(new QueueException(errCode,
                            "Request cannot be queued (" + reason + ")"));
                })));
    }

    private Mono<QueueAdmission> pollAdmission(AdmissionContext context, long deadlineNanos) {
        GatewayProperties.Queue cfg = properties.getQueue();
        return reactiveRedis.opsForHash().entries(metaKey(context.requestId()))
                .collectMap(entry -> String.valueOf(entry.getKey()), entry -> String.valueOf(entry.getValue()))
                .flatMap(meta -> {
                    if (!degradationService.allows(context.priority())) {
                        return cancelReactive(context)
                                .then(Mono.error(new QueueException(degradationService.rejectCode(),
                                        "Request priority rejected by degradation level "
                                                + degradationService.level().name())));
                    }
                    String state = meta.get("state");
                    if ("ADMITTED".equals(state)) {
                        return Mono.just(new QueueAdmission(
                                meta.get("workerId"),
                                meta.get("workerUrl"),
                                meta.getOrDefault("strategy", "queue"),
                                parseInt(meta.get("attempt"), 1)));
                    }
                    if ("CANCELLED".equals(state) || "EXPIRED".equals(state) || "FAILED".equals(state)) {
                        return Mono.error(new QueueException("queue_" + state.toLowerCase(),
                                "Queued request ended with state " + state));
                    }
                    if (!"QUEUED".equals(state)) {
                        return Mono.error(new QueueException("queue_expired",
                                "Queued request metadata is missing or finished"));
                    }
                    if (System.nanoTime() >= deadlineNanos) {
                        counter("infermesh_queue_timeout_total", "model", context.model()).increment();
                        return cancelReactive(context)
                                .then(Mono.error(new QueueException("queue_timeout",
                                        "Timed out waiting for inference capacity")));
                    }
                    return Mono.delay(Duration.ofMillis(Math.max(10, cfg.getPollIntervalMs())))
                            .then(Mono.defer(() -> pollAdmission(context, deadlineNanos)));
                })
                .doOnCancel(() -> cancelReactive(context).subscribe());
    }

    private Mono<Void> cancelReactive(AdmissionContext context) {
        List<String> keys = List.of(
                classKey(context.model(), Math.max(0, Math.min(3, context.priority()))),
                tenantKey(context.model(), context.tenant() == null || context.tenant().isBlank()
                        ? "default" : context.tenant()),
                expiryKey(context.model()),
                metaKey(context.requestId()));
        return reactiveRedis.execute(cancelScript, keys, List.of("CANCELLED", context.requestId()))
                .next()
                .flatMap(code -> {
                    if (code != null && code == 2L) {
                        return reactiveRedis.opsForHash().get(metaKey(context.requestId()), "workerId")
                                .flatMap(worker -> {
                                    if (worker != null) {
                                        reservationService.release(context, String.valueOf(worker));
                                    }
                                    return Mono.empty();
                                })
                                .then();
                    }
                    return Mono.empty();
                })
                .onErrorResume(error -> Mono.empty())
                .then();
    }

    // ------------------------------------------------------------------
    // Dispatcher side (leader only)
    // ------------------------------------------------------------------

    @Scheduled(fixedDelayString = "${infermesh.queue.heartbeat-interval-ms:5000}")
    public void heartbeat() {
        if (!properties.getQueue().isEnabled() || !properties.getRedis().isEnabled()) {
            return;
        }
        try {
            stringRedis.opsForValue().set(aliveKey(ownerId), "1", Duration.ofMillis(15_000));
        } catch (Exception e) {
            log.debug("queue owner heartbeat failed: {}", e.toString());
        }
    }

    @Scheduled(fixedDelayString = "${infermesh.queue.dispatch-interval-ms:25}")
    public void dispatchTick() {
        if (!properties.getQueue().isEnabled() || !properties.getRedis().isEnabled()) {
            return;
        }
        try {
            if (!acquireOrRenewLeader()) {
                leader = false;
                return;
            }
            leader = true;
            Set<String> models = stringRedis.opsForSet().members(modelsKey());
            if (models == null || models.isEmpty()) {
                return;
            }
            for (String model : models) {
                long now = redisNowMs();
                cleanupExpired(model, now);
                int batch = Math.max(1, properties.getQueue().getDispatchBatchSize());
                for (int i = 0; i < batch; i++) {
                    if (!admitOne(model, now)) {
                        break;
                    }
                    now = redisNowMs();
                }
            }
        } catch (Exception e) {
            log.debug("queue dispatch tick failed: {}", e.toString());
        }
    }

    private boolean acquireOrRenewLeader() {
        long ttl = Math.max(200, properties.getQueue().getLeaderTtlMs());
        Boolean acquired = stringRedis.opsForValue()
                .setIfAbsent(leaderKey(), ownerId, Duration.ofMillis(ttl));
        if (Boolean.TRUE.equals(acquired)) {
            return true;
        }
        Long renewed = stringRedis.execute(renewLeaderScript, List.of(leaderKey()),
                ownerId, String.valueOf(ttl));
        return renewed != null && renewed == 1L;
    }

    private boolean admitOne(String model, long now) {
        List<Candidate> candidates = buildCandidates(model, now);
        if (candidates.isEmpty()) {
            return false;
        }
        List<CandidateEvaluation> workers = schedulerService.rankEligible(model);
        if (workers.isEmpty()) {
            return false;
        }
        int maxWorkers = Math.min(workers.size(), 8);
        for (Candidate candidate : candidates) {
            Map<String, String> meta = candidate.meta();
            if (!"QUEUED".equals(meta.get("state"))) {
                continue;
            }
            String owner = meta.get("ownerId");
            if (owner == null || !Boolean.TRUE.equals(stringRedis.hasKey(aliveKey(owner)))) {
                continue; // SUSPECT owner: skip, do not delete
            }
            int priority = parseInt(meta.get("priority"), 0);
            if (!degradationService.allows(priority)) {
                continue; // owner will cancel/reject; leader must not admit disallowed priority
            }
            int tenantMaxInflight = parseInt(meta.get("tenantMaxInflight"), 0);
            boolean streaming = "1".equals(meta.get("stream"));
            AdmissionContext context = new AdmissionContext(
                    candidate.requestId(),
                    null,
                    model,
                    meta.getOrDefault("tenant", "default"),
                    priority,
                    tenantMaxInflight,
                    parseInt(meta.get("promptTokens"), 0),
                    parseInt(meta.get("maxTokens"), 0),
                    streaming,
                    System.nanoTime());
            for (int w = 0; w < maxWorkers; w++) {
                CandidateEvaluation candidateWorker = workers.get(w);
                if (!candidateWorker.eligible()) {
                    continue;
                }
                String workerId = candidateWorker.worker().id();
                int maxConcurrency = candidateWorker.worker().maxConcurrency() > 0
                        ? candidateWorker.worker().maxConcurrency()
                        : properties.getReservation().getDefaultMaxConcurrency();
                ReservationResult reserved = reservationService.reserve(context, workerId, maxConcurrency)
                        .block(Duration.ofMillis(1500));
                if (reserved == null) {
                    continue;
                }
                if (reserved.acquired()) {
                    List<String> keys = List.of(
                            classKey(model, Math.max(0, Math.min(3, priority))),
                            tenantKey(model, context.tenant()),
                            expiryKey(model),
                            metaKey(candidate.requestId()));
                    Long admitted = stringRedis.execute(admitScript, keys,
                            candidate.requestId(), workerId, candidateWorker.worker().url(),
                            schedulerService.strategy().configValue(),
                            String.valueOf(parseInt(meta.get("attempts"), 0) + 1));
                    if (admitted != null && admitted == 1L) {
                        return true;
                    }
                    // Cancelled/expired between selection and admission: release and drop this candidate.
                    reservationService.release(context, workerId);
                    break;
                }
                if (reserved.limitedByTenantOrModel()) {
                    if ("MODEL_LIMIT".equals(reserved.reason())) {
                        return false; // model is saturated; stop dispatching this model
                    }
                    break; // tenant limit: skip this request, try another tenant's request
                }
                // WORKER_FULL: try next worker candidate
            }
        }
        return false;
    }

    private record Candidate(String requestId, int effectivePriority, long enqueuedAt, Map<String, String> meta) {
    }

    private List<Candidate> buildCandidates(String model, long now) {
        GatewayProperties.Queue cfg = properties.getQueue();
        int lookahead = Math.max(1, cfg.getLookahead());
        List<Candidate> candidates = new ArrayList<>();
        for (int p = 0; p < 4; p++) {
            // Fetch a wider window than lookahead so requests from other tenants
            // behind a flooding tenant are visible, then round-robin by tenant.
            int window = Math.max(16, lookahead * 3);
            Set<ZSetOperations.TypedTuple<String>> tuples =
                    stringRedis.opsForZSet().rangeWithScores(classKey(model, p), 0, window - 1);
            if (tuples == null || tuples.isEmpty()) {
                continue;
            }
            List<Candidate> classCandidates = new ArrayList<>();
            for (ZSetOperations.TypedTuple<String> tuple : tuples) {
                String requestId = tuple.getValue();
                Double score = tuple.getScore();
                if (requestId == null || score == null) {
                    continue;
                }
                Map<String, String> meta = stringHash(metaKey(requestId));
                if (meta == null || !"QUEUED".equals(meta.get("state"))) {
                    continue;
                }
                long enqueuedAt = parseLong(meta.get("enqueuedAt"), score.longValue());
                int original = parseInt(meta.get("originalPriority"), parseInt(meta.get("priority"), p));
                long wait = Math.max(0, now - enqueuedAt);
                int steps = 0;
                if (cfg.getMaxAgingSteps() > 0 && cfg.getAgingStepMs() > 0) {
                    steps = (int) Math.min(cfg.getMaxAgingSteps(), wait / cfg.getAgingStepMs());
                }
                int effective = Math.max(0, original - steps);
                classCandidates.add(new Candidate(requestId, effective, enqueuedAt, meta));
            }
            candidates.addAll(fairOrderByTenant(classCandidates, lookahead));
        }
        candidates.sort(Comparator.comparingInt(Candidate::effectivePriority)
                .thenComparingLong(Candidate::enqueuedAt)
                .thenComparing(Candidate::requestId));
        if (candidates.size() > lookahead) {
            return new ArrayList<>(candidates.subList(0, lookahead));
        }
        return candidates;
    }

    private List<Candidate> fairOrderByTenant(List<Candidate> classCandidates, int limit) {
        Map<String, java.util.ArrayDeque<Candidate>> byTenant = new LinkedHashMap<>();
        for (Candidate candidate : classCandidates) {
            String tenant = candidate.meta().getOrDefault("tenant", "default");
            byTenant.computeIfAbsent(tenant, k -> new java.util.ArrayDeque<>()).addLast(candidate);
        }
        List<Candidate> ordered = new ArrayList<>();
        boolean progress = true;
        while (ordered.size() < limit && progress) {
            progress = false;
            for (java.util.ArrayDeque<Candidate> queue : byTenant.values()) {
                if (!queue.isEmpty()) {
                    ordered.add(queue.removeFirst());
                    progress = true;
                    if (ordered.size() >= limit) {
                        break;
                    }
                }
            }
        }
        return ordered;
    }

    private void cleanupExpired(String model, long now) {
        Set<String> expired = stringRedis.opsForZSet()
                .rangeByScore(expiryKey(model), 0.0, (double) now, 0, 50);
        if (expired == null || expired.isEmpty()) {
            return;
        }
        for (String requestId : expired) {
            Map<String, String> meta = stringHash(metaKey(requestId));
            if (meta != null && "QUEUED".equals(meta.get("state"))) {
                int priority = parseInt(meta.get("priority"), 0);
                String tenant = meta.getOrDefault("tenant", "default");
                List<String> keys = List.of(
                        classKey(model, Math.max(0, Math.min(3, priority))),
                        tenantKey(model, tenant),
                        expiryKey(model),
                        metaKey(requestId));
                Long removed = stringRedis.execute(cancelScript, keys, "EXPIRED", requestId);
                if (removed != null && removed == 1L) {
                    counter("infermesh_queue_expired_total", "model", model).increment();
                }
            } else {
                stringRedis.opsForZSet().remove(expiryKey(model), requestId);
            }
        }
    }

    private Map<String, String> stringHash(String key) {
        Map<Object, Object> raw = stringRedis.opsForHash().entries(key);
        if (raw.isEmpty()) {
            return null;
        }
        Map<String, String> map = new LinkedHashMap<>();
        raw.forEach((k, v) -> map.put(String.valueOf(k), String.valueOf(v)));
        return map;
    }

    private long redisNowMs() {
        Long now = stringRedis.execute(redisNowScript, List.of());
        return now == null ? System.currentTimeMillis() : now;
    }

    // ------------------------------------------------------------------
    // Keys & helpers
    // ------------------------------------------------------------------

    private String prefix() {
        return properties.getRedis().getKeyPrefix();
    }

    private String classKey(String model, int priority) {
        return prefix() + "queue:" + model + ":p" + priority;
    }

    private String tenantKey(String model, String tenant) {
        return prefix() + "queue:tenant:" + model + ":" + tenant;
    }

    private String expiryKey(String model) {
        return prefix() + "queue:expiry:" + model;
    }

    private String metaKey(String requestId) {
        return prefix() + "queue:meta:" + requestId;
    }

    private String modelsKey() {
        return prefix() + "queue:models";
    }

    private String leaderKey() {
        return prefix() + "dispatch:leader";
    }

    private String aliveKey(String owner) {
        return prefix() + "gateway:alive:" + owner;
    }

    private Counter counter(String name, String tagKey, String tagValue) {
        return Counter.builder(name).tag(tagKey, tagValue).register(meterRegistry);
    }

    private static int parseInt(String value, int fallback) {
        if (value == null) {
            return fallback;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private static long parseLong(String value, long fallback) {
        if (value == null) {
            return fallback;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
