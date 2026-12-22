package io.infermesh.gateway.metrics;

import io.infermesh.common.MetricState;
import io.infermesh.common.PrometheusMetricsParser;
import io.infermesh.common.WorkerMetricsSnapshot;
import io.infermesh.common.WorkerRegistration;
import io.infermesh.gateway.config.GatewayProperties;
import io.infermesh.gateway.registry.WorkerRegistryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Periodically scrapes each worker's /health and /metrics endpoints and keeps
 * an in-memory snapshot for the scheduler. Scraping is off the request path.
 *
 * <p>V2: parses metrics with label/model awareness, keeps raw histogram sums
 * and counts, tracks METRIC state (OK/MISSING/PARSE_ERROR), computes recent
 * TTFT/TPOT EWMA from scrape deltas, and publishes the EWMA best-effort to a
 * shared Redis hash for multi-gateway visibility.</p>
 */
@Service
public class WorkerMetricsService {

    private static final Logger log = LoggerFactory.getLogger(WorkerMetricsService.class);

    private final GatewayProperties properties;
    private final WorkerRegistryService registryService;
    private final WebClient webClient;
    private final ReactiveStringRedisTemplate redisTemplate;
    private final WorkerEwmaTracker ewmaTracker;
    private final ConcurrentHashMap<String, WorkerMetricsSnapshot> snapshots = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> lastFailureWarnMillis = new ConcurrentHashMap<>();

    public WorkerMetricsService(GatewayProperties properties,
                                WorkerRegistryService registryService,
                                WebClient inferenceWebClient,
                                ReactiveStringRedisTemplate redisTemplate) {
        this.properties = properties;
        this.registryService = registryService;
        this.webClient = inferenceWebClient;
        this.redisTemplate = redisTemplate;
        this.ewmaTracker = new WorkerEwmaTracker(properties.getMetrics().getEwmaAlpha());
    }

    @Scheduled(fixedDelayString = "${infermesh.metrics.scrape-interval-ms:2000}")
    public void scrapeAll() {
        List<WorkerRegistration> workers = registryService.all();
        if (workers.isEmpty()) {
            snapshots.clear();
            return;
        }
        try {
            reactor.core.publisher.Flux.fromIterable(workers)
                    .flatMap(this::scrapeOne, 16)
                    .then()
                    .block(Duration.ofSeconds(Math.max(3, properties.getMetrics().getScrapeTimeoutMs() / 1000 + 2)));
        } catch (Exception e) {
            log.debug("metrics scrape cycle interrupted: {}", e.toString());
        }
        var ids = workers.stream().map(WorkerRegistration::id).toList();
        snapshots.keySet().removeIf(id -> !ids.contains(id));
    }

    private Mono<Void> scrapeOne(WorkerRegistration worker) {
        Duration timeout = Duration.ofMillis(properties.getMetrics().getScrapeTimeoutMs());
        String base = worker.url();
        Mono<Boolean> health = webClient.get()
                .uri(base + "/health")
                .exchangeToMono(response -> {
                    boolean ok = response.statusCode().is2xxSuccessful();
                    return response.releaseBody().thenReturn(ok);
                })
                .timeout(timeout)
                .onErrorReturn(false);

        return health.flatMap(healthy -> {
            long now = System.currentTimeMillis();
            WorkerMetricsSnapshot previous = snapshots.get(worker.id());
            if (!healthy) {
                snapshots.put(worker.id(), healthFailed(previous));
                return Mono.empty();
            }
            return webClient.get()
                    .uri(base + "/metrics")
                    .retrieve()
                    .bodyToMono(String.class)
                    .timeout(timeout)
                    .doOnNext(text -> {
                        WorkerMetricsSnapshot parsed =
                                PrometheusMetricsParser.toWorkerMetrics(text, worker.model(), now);
                        WorkerMetricsSnapshot stored = parsed;
                        if (parsed.metricState() != MetricState.OK) {
                            // Health is fine but metric families are missing/invalid:
                            // keep health=true but expose the non-OK metric state so
                            // the scheduler never treats this as an idle worker.
                            stored = new WorkerMetricsSnapshot(
                                    parsed.runningRequests(), parsed.waitingRequests(), parsed.kvCacheUsage(),
                                    parsed.avgTtftSeconds(), parsed.avgTpotSeconds(),
                                    true, now, parsed.metricState(),
                                    parsed.ttftSumSeconds(), parsed.ttftCount(),
                                    parsed.tpotSumSeconds(), parsed.tpotCount(),
                                    parsed.prefixCacheEnabled());
                        }
                        snapshots.put(worker.id(), stored);
                        if (stored.metricState() == MetricState.OK) {
                            WorkerEwmaTracker.Observation observation = ewmaTracker.update(worker.id(), stored);
                            publishSharedEwma(worker.id(), observation, now);
                        }
                    })
                    .onErrorResume(error -> {
                        snapshots.put(worker.id(), metricsFetchFailed(previous));
                        return Mono.empty();
                    })
                    .then();
        }).doOnError(error -> {
            long now = System.currentTimeMillis();
            long last = lastFailureWarnMillis.getOrDefault(worker.id(), 0L);
            if (now - last > 15_000) {
                lastFailureWarnMillis.put(worker.id(), now);
                log.debug("metrics scrape failed for worker {}: {}", worker.id(), error.toString());
            }
        }).onErrorResume(error -> Mono.empty());
    }

    private WorkerMetricsSnapshot healthFailed(WorkerMetricsSnapshot previous) {
        if (previous == null) {
            return new WorkerMetricsSnapshot(0, 0, 0, 0, 0, false, 0,
                    MetricState.MISSING, 0, 0, 0, 0, false);
        }
        return new WorkerMetricsSnapshot(
                previous.runningRequests(), previous.waitingRequests(), previous.kvCacheUsage(),
                previous.avgTtftSeconds(), previous.avgTpotSeconds(),
                false, previous.updatedAtMillis(), previous.metricState(),
                previous.ttftSumSeconds(), previous.ttftCount(),
                previous.tpotSumSeconds(), previous.tpotCount(),
                previous.prefixCacheEnabled());
    }

    private WorkerMetricsSnapshot metricsFetchFailed(WorkerMetricsSnapshot previous) {
        if (previous == null) {
            return new WorkerMetricsSnapshot(0, 0, 0, 0, 0, true, 0,
                    MetricState.MISSING, 0, 0, 0, 0, false);
        }
        // Keep last known values but do not refresh updatedAt: they become stale
        // and the scheduler stops treating them as fresh.
        return new WorkerMetricsSnapshot(
                previous.runningRequests(), previous.waitingRequests(), previous.kvCacheUsage(),
                previous.avgTtftSeconds(), previous.avgTpotSeconds(),
                true, previous.updatedAtMillis(), previous.metricState(),
                previous.ttftSumSeconds(), previous.ttftCount(),
                previous.tpotSumSeconds(), previous.tpotCount(),
                previous.prefixCacheEnabled());
    }

    private void publishSharedEwma(String workerId, WorkerEwmaTracker.Observation observation, long now) {
        if (!properties.getRedis().isEnabled()) {
            return;
        }
        Map<String, String> hash = new LinkedHashMap<>();
        observation.ttftSeconds().ifPresent(v ->
                hash.put("ttftMs", String.format(Locale.ROOT, "%.3f", v * 1000.0)));
        observation.tpotSeconds().ifPresent(v ->
                hash.put("tpotMs", String.format(Locale.ROOT, "%.3f", v * 1000.0)));
        hash.put("updatedAt", String.valueOf(now));
        String key = properties.getRedis().getKeyPrefix() + "metrics:ewma:" + workerId;
        try {
            redisTemplate.opsForHash().putAll(key, hash)
                    .onErrorResume(error -> Mono.empty())
                    .subscribe();
        } catch (Exception e) {
            log.debug("failed to publish EWMA for {}: {}", workerId, e.toString());
        }
    }

    public Optional<WorkerMetricsSnapshot> snapshot(String workerId) {
        return Optional.ofNullable(snapshots.get(workerId));
    }

    public Optional<Double> ewmaTtftSeconds(String workerId) {
        return ewmaTracker.ttft(workerId);
    }

    public Optional<Double> ewmaTpotSeconds(String workerId) {
        return ewmaTracker.tpot(workerId);
    }

    public Map<String, WorkerMetricsSnapshot> allSnapshots() {
        return Map.copyOf(snapshots);
    }
}
