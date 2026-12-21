package io.infermesh.gateway.metrics;

import io.infermesh.common.PrometheusMetricsParser;
import io.infermesh.common.WorkerMetricsSnapshot;
import io.infermesh.common.WorkerRegistration;
import io.infermesh.gateway.config.GatewayProperties;
import io.infermesh.gateway.registry.WorkerRegistryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Periodically scrapes each worker's /health and /metrics endpoints and keeps
 * an in-memory snapshot for the scheduler. Scraping is off the request path.
 */
@Service
public class WorkerMetricsService {

    private static final Logger log = LoggerFactory.getLogger(WorkerMetricsService.class);

    private final GatewayProperties properties;
    private final WorkerRegistryService registryService;
    private final WebClient webClient;
    private final ConcurrentHashMap<String, WorkerMetricsSnapshot> snapshots = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> lastFailureWarnMillis = new ConcurrentHashMap<>();

    public WorkerMetricsService(GatewayProperties properties,
                                WorkerRegistryService registryService,
                                WebClient inferenceWebClient) {
        this.properties = properties;
        this.registryService = registryService;
        this.webClient = inferenceWebClient;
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
        // Drop snapshots for workers that are no longer registered.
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
                int running = previous == null ? 0 : previous.runningRequests();
                int waiting = previous == null ? 0 : previous.waitingRequests();
                double kv = previous == null ? 0 : previous.kvCacheUsage();
                double ttft = previous == null ? 0 : previous.avgTtftSeconds();
                double tpot = previous == null ? 0 : previous.avgTpotSeconds();
                snapshots.put(worker.id(), new WorkerMetricsSnapshot(
                        running, waiting, kv, ttft, tpot, false, previous == null ? 0 : previous.updatedAtMillis()));
                return Mono.empty();
            }
            return webClient.get()
                    .uri(base + "/metrics")
                    .retrieve()
                    .bodyToMono(String.class)
                    .timeout(timeout)
                    .doOnNext(text -> snapshots.put(worker.id(),
                            PrometheusMetricsParser.toWorkerMetrics(text, System.currentTimeMillis())))
                    .onErrorResume(error -> {
                        snapshots.put(worker.id(), previous == null
                                ? new WorkerMetricsSnapshot(0, 0, 0, 0, 0, true, 0)
                                : new WorkerMetricsSnapshot(previous.runningRequests(), previous.waitingRequests(),
                                previous.kvCacheUsage(), previous.avgTtftSeconds(), previous.avgTpotSeconds(),
                                true, previous.updatedAtMillis()));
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

    public Optional<WorkerMetricsSnapshot> snapshot(String workerId) {
        return Optional.ofNullable(snapshots.get(workerId));
    }

    public Map<String, WorkerMetricsSnapshot> allSnapshots() {
        return Map.copyOf(snapshots);
    }
}
