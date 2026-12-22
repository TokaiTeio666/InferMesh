package io.infermesh.gateway.web;

import com.fasterxml.jackson.databind.JsonNode;
import io.infermesh.common.InferMeshHeaders;
import io.infermesh.gateway.circuit.WorkerCircuitBreakerService;
import io.infermesh.gateway.config.GatewayProperties;
import io.infermesh.gateway.degradation.DegradationService;
import io.infermesh.gateway.metrics.WorkerMetricsService;
import io.infermesh.gateway.proxy.InferenceProxyService;
import io.infermesh.gateway.proxy.ProxyResponse;
import io.infermesh.gateway.registry.WorkerRegistryService;
import io.infermesh.gateway.reservation.ReservationService;
import io.infermesh.gateway.scheduler.CandidateEvaluation;
import io.infermesh.gateway.scheduler.SchedulerService;
import io.infermesh.gateway.scheduler.SchedulingStrategy;
import io.infermesh.common.WorkerMetricsSnapshot;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@RestController
public class GatewayController {

    private final InferenceProxyService proxyService;
    private final WorkerRegistryService registryService;
    private final WorkerMetricsService metricsService;
    private final SchedulerService schedulerService;
    private final ReservationService reservationService;
    private final WorkerCircuitBreakerService circuitBreakerService;
    private final DegradationService degradationService;
    private final GatewayProperties properties;
    private final long startedAtEpochSeconds = Instant.now().getEpochSecond();

    public GatewayController(InferenceProxyService proxyService,
                             WorkerRegistryService registryService,
                             WorkerMetricsService metricsService,
                             SchedulerService schedulerService,
                             ReservationService reservationService,
                             WorkerCircuitBreakerService circuitBreakerService,
                             DegradationService degradationService,
                             GatewayProperties properties) {
        this.proxyService = proxyService;
        this.registryService = registryService;
        this.metricsService = metricsService;
        this.schedulerService = schedulerService;
        this.reservationService = reservationService;
        this.circuitBreakerService = circuitBreakerService;
        this.degradationService = degradationService;
        this.properties = properties;
    }

    @PostMapping("/v1/chat/completions")
    public Mono<Void> chatCompletions(@RequestBody Mono<JsonNode> body, ServerWebExchange exchange) {
        return proxy(exchange, body, "/v1/chat/completions");
    }

    @PostMapping("/v1/completions")
    public Mono<Void> completions(@RequestBody Mono<JsonNode> body, ServerWebExchange exchange) {
        return proxy(exchange, body, "/v1/completions");
    }

    private Mono<Void> proxy(ServerWebExchange exchange, Mono<JsonNode> bodyMono, String path) {
        // Internal coordination id is always server generated; client headers are
        // kept only for tracing so two clients reusing an id cannot collide in
        // Redis leases/queue keys.
        String requestId = "req-" + UUID.randomUUID().toString().replace("-", "").substring(0, 20);
        String clientRequestId = resolveClientRequestId(exchange);
        exchange.getAttributes().put("infermesh.requestId", requestId);

        io.infermesh.gateway.auth.ApiKeyRegistry.KeyInfo policy =
                exchange.getAttribute(io.infermesh.gateway.auth.RequestAttributes.POLICY);
        String tenant = policy != null ? policy.tenant() : "anonymous";
        int tenantMaxInflight = policy != null ? policy.maxInflight() : 0;
        int defaultPriority = policy != null ? policy.defaultPriority() : 1;
        int priority = resolvePriority(exchange, policy, defaultPriority);

        return bodyMono
                .defaultIfEmpty(com.fasterxml.jackson.databind.node.MissingNode.getInstance())
                .flatMap(body -> proxyService.execute(path, body, requestId, tenant, priority,
                        tenantMaxInflight, clientRequestId, exchange.getResponse().bufferFactory()))
                .flatMap(result -> writeResult(exchange, result, requestId));
    }

    private int resolvePriority(ServerWebExchange exchange,
                                io.infermesh.gateway.auth.ApiKeyRegistry.KeyInfo policy,
                                int defaultPriority) {
        String raw = exchange.getRequest().getHeaders().getFirst(InferMeshHeaders.PRIORITY);
        if (raw == null || raw.isBlank()) {
            return defaultPriority;
        }
        int parsed;
        String normalized = raw.trim().toLowerCase();
        switch (normalized) {
            case "critical", "p0" -> parsed = 0;
            case "high", "p1" -> parsed = 1;
            case "normal", "medium" -> parsed = 1;
            case "low", "batch", "p2" -> parsed = 2;
            case "bulk", "best-effort", "p3" -> parsed = 3;
            default -> {
                try {
                    parsed = Integer.parseInt(normalized);
                } catch (NumberFormatException e) {
                    parsed = defaultPriority;
                }
            }
        }
        if (parsed < 0 || parsed > 3) {
            parsed = defaultPriority;
        }
        if (policy != null && !policy.allowsPriority(parsed)) {
            return defaultPriority;
        }
        return parsed;
    }

    private String resolveClientRequestId(ServerWebExchange exchange) {
        String header = exchange.getRequest().getHeaders().getFirst(InferMeshHeaders.REQUEST_ID);
        if (header == null || header.isBlank()) {
            header = exchange.getRequest().getHeaders().getFirst("X-Request-Id");
        }
        return header == null || header.isBlank() ? null : header.trim();
    }

    private Mono<Void> writeResult(ServerWebExchange exchange, ProxyResponse result, String requestId) {
        ServerHttpResponse response = exchange.getResponse();
        response.setStatusCode(HttpStatus.valueOf(result.status()));
        response.getHeaders().setContentType(result.contentType());
        response.getHeaders().set(InferMeshHeaders.REQUEST_ID, requestId);
        if (result.workerId() != null) {
            response.getHeaders().set(InferMeshHeaders.WORKER, result.workerId());
            response.getHeaders().set(InferMeshHeaders.STRATEGY,
                    result.strategy() == null ? "" : result.strategy());
            response.getHeaders().set(InferMeshHeaders.ATTEMPT, String.valueOf(result.attempt()));
        }
        if (result.streaming()) {
            response.getHeaders().setCacheControl("no-cache");
            response.getHeaders().set("X-Accel-Buffering", "no");
        }
        return response.writeWith(result.body());
    }

    private String resolveRequestId(ServerWebExchange exchange) {
        return "req-" + UUID.randomUUID().toString().replace("-", "").substring(0, 20);
    }

    @GetMapping("/v1/models")
    public Mono<Map<String, Object>> models() {
        List<Map<String, Object>> data = new ArrayList<>();
        for (String model : registryService.models()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", model);
            item.put("object", "model");
            item.put("created", startedAtEpochSeconds);
            item.put("owned_by", "infermesh");
            data.add(item);
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("object", "list");
        body.put("data", data);
        return Mono.just(body);
    }

    @GetMapping("/")
    public Mono<Map<String, Object>> info() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("service", "infermesh-gateway");
        body.put("instanceId", properties.getInstanceId());
        body.put("strategy", schedulerService.strategy().configValue());
        body.put("models", registryService.models());
        body.put("endpoints", List.of("/v1/chat/completions", "/v1/completions", "/v1/models",
                "/internal/workers", "/internal/scheduler/status", "/actuator/health"));
        return Mono.just(body);
    }

    // ------------------------------------------------------------------
    // Diagnostics / administration (admin key required by auth filter)
    // ------------------------------------------------------------------

    @GetMapping("/internal/workers")
    public Mono<Map<String, Object>> workers() {
        List<Map<String, Object>> workers = new ArrayList<>();
        for (CandidateEvaluation evaluation : schedulerService.evaluateAll()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", evaluation.worker().id());
            item.put("url", evaluation.worker().url());
            item.put("model", evaluation.worker().model());
            item.put("modelVersion", evaluation.worker().modelVersion());
            item.put("deploymentId", evaluation.worker().deploymentId());
            item.put("state", evaluation.worker().state());
            item.put("managed", evaluation.worker().managed());
            item.put("maxConcurrency", evaluation.worker().maxConcurrency());
            item.put("queueCapacity", evaluation.worker().queueCapacity());
            item.put("eligible", evaluation.eligible());
            item.put("filterReason", evaluation.filterReason());
            item.put("score", evaluation.score());
            Optional<WorkerMetricsSnapshot> snapshot = metricsService.snapshot(evaluation.worker().id());
            item.put("metricsAvailable", snapshot.map(WorkerMetricsSnapshot::available).orElse(null));
            item.put("metricState", snapshot.map(s -> s.metricState().name()).orElse(null));
            item.put("ewmaTtftMs", metricsService.ewmaTtftSeconds(evaluation.worker().id())
                    .map(v -> Math.round(v * 1000.0)).orElse(null));
            WorkerCircuitBreakerService.CircuitSnapshot circuit =
                    circuitBreakerService.snapshot(evaluation.worker().id());
            item.put("circuitState", circuit.state().name());
            item.put("circuitFailures", circuit.failures());
            item.put("circuitSlowCalls", circuit.slowCalls());
            item.put("circuitWindowCalls", circuit.calls());
            item.put("circuitOpenUntilMillis", circuit.openUntilMillis());
            item.put("virtualInflight", reservationService.inflight(evaluation.worker().id()));
            workers.add(item);
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("service", "infermesh-gateway");
        body.put("instanceId", properties.getInstanceId());
        body.put("timestamp", System.currentTimeMillis());
        body.put("strategy", schedulerService.strategy().configValue());
        body.put("redisAvailable", registryService.redisAvailable());
        body.put("reservationDegraded", reservationService.isDegraded());
        body.put("workerCount", workers.size());
        body.put("workers", workers);
        return Mono.just(body);
    }

    @GetMapping("/internal/scheduler/status")
    public Mono<Map<String, Object>> schedulerStatus() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("strategy", schedulerService.strategy().configValue());
        body.put("availableStrategies", List.of("round-robin", "least-loaded", "llm-aware"));
        Map<String, Object> weights = new LinkedHashMap<>();
        weights.put("waiting", properties.getScheduler().getWaitingWeight());
        weights.put("running", properties.getScheduler().getRunningWeight());
        weights.put("kvCache", properties.getScheduler().getKvCacheWeight());
        weights.put("ttft", properties.getScheduler().getTtftWeight());
        body.put("weights", weights);
        body.put("maxKvCacheUsage", properties.getScheduler().getMaxKvCacheUsage());
        body.put("ttftTargetSeconds", properties.getScheduler().getTtftTargetSeconds());
        body.put("maxPickAttempts", properties.getScheduler().getMaxPickAttempts());
        body.put("models", registryService.models());
        return Mono.just(body);
    }

    @PostMapping("/internal/scheduler/strategy")
    public Mono<Map<String, Object>> setStrategy(@RequestParam(value = "strategy", required = false) String strategy,
                                                 @RequestBody(required = false) Map<String, Object> body) {
        String value = strategy;
        if ((value == null || value.isBlank()) && body != null && body.get("strategy") != null) {
            value = String.valueOf(body.get("strategy"));
        }
        if (value == null || value.isBlank()) {
            Map<String, Object> error = new LinkedHashMap<>();
            error.put("error", "strategy is required (round-robin | least-loaded | llm-aware)");
            return Mono.just(error);
        }
        try {
            schedulerService.setStrategy(SchedulingStrategy.parse(value));
        } catch (IllegalArgumentException e) {
            Map<String, Object> error = new LinkedHashMap<>();
            error.put("error", e.getMessage());
            return Mono.just(error);
        }
        return schedulerStatus();
    }

    @PostMapping("/internal/circuit/reset")
    public Mono<Map<String, Object>> resetCircuit(@RequestParam("workerId") String workerId) {
        circuitBreakerService.reset(workerId);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("workerId", workerId);
        body.put("circuitState", circuitBreakerService.snapshot(workerId).state().name());
        return Mono.just(body);
    }

    @GetMapping("/internal/degradation")
    public Mono<Map<String, Object>> degradation() {
        return Mono.just(degradationService.status());
    }

    @PostMapping("/internal/degradation/override")
    public Mono<Map<String, Object>> overrideDegradation(
            @RequestParam(value = "level", required = false) Integer levelParam,
            @RequestParam(value = "ttlMs", required = false, defaultValue = "60000") long ttlMs,
            @RequestBody(required = false) Map<String, Object> body) {
        Integer level = levelParam;
        if (level == null && body != null && body.get("level") != null) {
            level = Integer.parseInt(String.valueOf(body.get("level")));
        }
        if (level == null) {
            Map<String, Object> error = new LinkedHashMap<>();
            error.put("error", "level is required (0-3)");
            return Mono.just(error);
        }
        long ttl = ttlMs;
        if (body != null && body.get("ttlMs") != null) {
            ttl = Long.parseLong(String.valueOf(body.get("ttlMs")));
        }
        degradationService.setManual(level, ttl);
        return Mono.just(degradationService.status());
    }

    @PostMapping("/internal/degradation/clear")
    public Mono<Map<String, Object>> clearDegradationOverride() {
        degradationService.clearManual();
        return Mono.just(degradationService.status());
    }
}
