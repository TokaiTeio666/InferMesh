package io.infermesh.gateway.proxy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.infermesh.common.InferMeshHeaders;
import io.infermesh.common.WorkerRegistration;
import io.infermesh.gateway.admission.AdmissionContext;
import io.infermesh.gateway.degradation.DegradationService;
import io.infermesh.gateway.circuit.WorkerCircuitBreakerService;
import io.infermesh.gateway.config.GatewayProperties;
import io.infermesh.gateway.registry.WorkerRegistryService;
import io.infermesh.gateway.queue.WaitQueueService;
import io.infermesh.gateway.queue.WaitQueueService.QueueAdmission;
import io.infermesh.gateway.queue.WaitQueueService.QueueException;
import io.infermesh.gateway.reservation.ReservationService;
import io.infermesh.gateway.scheduler.NoAvailableWorkerException;
import io.infermesh.gateway.scheduler.SchedulerService;
import io.infermesh.gateway.scheduler.SchedulingDecision;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Proxies OpenAI-compatible requests to vLLM (or mock vLLM) workers with:
 * <ul>
 *   <li>scheduling + Redis concurrency lease acquisition</li>
 *   <li>streaming SSE pass-through and first-token failover</li>
 *   <li>circuit breaker reporting and bounded retries before any token is sent</li>
 *   <li>SSE error event when a stream breaks after tokens were already emitted</li>
 * </ul>
 */
@Service
public class InferenceProxyService {

    private static final Logger log = LoggerFactory.getLogger(InferenceProxyService.class);

    private final GatewayProperties properties;
    private final SchedulerService schedulerService;
    private final ReservationService reservationService;
    private final WorkerCircuitBreakerService circuitBreakerService;
    private final WorkerRegistryService registryService;
    private final WaitQueueService waitQueueService;
    private final DegradationService degradationService;
    private final WebClient webClient;
    private final MeterRegistry meterRegistry;
    private final ObjectMapper objectMapper;

    public InferenceProxyService(GatewayProperties properties,
                                 SchedulerService schedulerService,
                                 ReservationService reservationService,
                                 WorkerCircuitBreakerService circuitBreakerService,
                                 WorkerRegistryService registryService,
                                 WaitQueueService waitQueueService,
                                 DegradationService degradationService,
                                 WebClient inferenceWebClient,
                                 MeterRegistry meterRegistry,
                                 ObjectMapper objectMapper) {
        this.properties = properties;
        this.schedulerService = schedulerService;
        this.reservationService = reservationService;
        this.circuitBreakerService = circuitBreakerService;
        this.registryService = registryService;
        this.waitQueueService = waitQueueService;
        this.degradationService = degradationService;
        this.webClient = inferenceWebClient;
        this.meterRegistry = meterRegistry;
        this.objectMapper = objectMapper;
    }

    public Mono<ProxyResponse> execute(String path, JsonNode requestBody, String requestId,
                                       String tenant, int priority, int tenantMaxInflight,
                                       String clientRequestId, DataBufferFactory bufferFactory) {
        if (requestBody == null || !requestBody.isObject()) {
            return Mono.just(errorResponse(400, "invalid_request_error",
                    "Request body must be a JSON object", "invalid_request", requestId, bufferFactory));
        }
        String model = requestBody.path("model").asText("");
        if (model.isBlank()) {
            return Mono.just(errorResponse(400, "invalid_request_error",
                    "Missing required field: model", "missing_model", requestId, bufferFactory));
        }
        if (!registryService.modelExists(model)) {
            if (registryService.all().isEmpty()) {
                return Mono.just(errorResponse(503, "service_unavailable",
                        "No inference workers are registered yet", "no_workers", requestId, bufferFactory));
            }
            return Mono.just(errorResponse(404, "invalid_request_error",
                    "The model '" + model + "' does not exist", "model_not_found", requestId, bufferFactory));
        }

        byte[] bodyBytes;
        try {
            bodyBytes = objectMapper.writeValueAsBytes(requestBody);
        } catch (Exception e) {
            return Mono.just(errorResponse(400, "invalid_request_error",
                    "Request body is not valid JSON", "invalid_json", requestId, bufferFactory));
        }
        if (!degradationService.allows(priority)) {
            Counter.builder("infermesh_degradation_rejections_total")
                    .tag("level", degradationService.level().name())
                    .tag("priority", String.valueOf(priority))
                    .register(meterRegistry)
                    .increment();
            return Mono.just(errorResponse(503, "service_unavailable",
                    "Service is degraded (level " + degradationService.level().name()
                            + "); priority " + priority + " is temporarily rejected",
                    degradationService.rejectCode(), requestId, bufferFactory));
        }
        boolean stream = requestBody.path("stream").asBoolean(false);
        long startedNanos = System.nanoTime();
        AdmissionContext admission = new AdmissionContext(
                requestId,
                clientRequestId,
                model,
                tenant == null || tenant.isBlank() ? "anonymous" : tenant,
                Math.max(0, Math.min(3, priority)),
                Math.max(0, tenantMaxInflight),
                estimatePromptTokens(requestBody),
                resolveMaxTokens(requestBody),
                stream,
                startedNanos);
        RequestContext context = new RequestContext(
                path, model, bodyBytes, requestId, stream, bufferFactory, startedNanos, admission);
        return attempt(context, new LinkedHashSet<>(), 0);
    }

    private Mono<ProxyResponse> attempt(RequestContext context, Set<String> excluded, int attempt) {
        return schedulerService.schedule(context.admission(), excluded)
                .flatMap(decision -> {
                    String workerId = decision.worker().id();
                    if (!circuitBreakerService.allowRequest(workerId)) {
                        reservationService.release(context.admission(), workerId);
                        recordRetry("circuit_open");
                        excluded.add(workerId);
                        if (attempt < properties.getProxy().getMaxRetries()) {
                            return attempt(context, excluded, attempt + 1);
                        }
                        return Mono.just(errorResponse(503, "service_unavailable",
                                "Worker '" + workerId + "' is temporarily circuit-broken",
                                "circuit_open", context.requestId(), context.bufferFactory()));
                    }
                    if (context.streaming()) {
                        return streamAttempt(context, decision, attempt, excluded);
                    }
                    return nonStreamAttempt(context, decision, attempt, excluded);
                })
                .onErrorResume(error -> {
                    if (error instanceof NoAvailableWorkerException noWorker) {
                        if (noWorker.capacityExhausted()) {
                            if (attempt == 0 && properties.getQueue().isEnabled()) {
                                return queueAdmission(context, excluded);
                            }
                            long waitBudgetMs = properties.getProxy().getCapacityWaitMs();
                            long elapsedMs = elapsedMillis(context.startedNanos());
                            if (waitBudgetMs > 0 && elapsedMs < waitBudgetMs) {
                                long interval = Math.max(1, properties.getProxy().getCapacityRetryIntervalMs());
                                long delayMs = Math.min(interval, Math.max(1, waitBudgetMs - elapsedMs));
                                recordCapacityWait();
                                return Mono.delay(Duration.ofMillis(delayMs))
                                        .then(Mono.defer(() -> attempt(context, excluded, attempt)));
                            }
                            recordCapacityWaitExhausted();
                        }
                        recordOutcome(context, "none", "no_worker", context.streaming(), context.startedNanos());
                        return Mono.just(errorResponse(503, "service_unavailable",
                                noWorker.getMessage(), "no_available_worker",
                                context.requestId(), context.bufferFactory()));
                    }
                    log.error("unexpected proxy error for request {}: {}", context.requestId(), error.toString());
                    recordOutcome(context, "none", "gateway_error", context.streaming(), context.startedNanos());
                    return Mono.just(errorResponse(500, "server_error",
                            "Internal gateway error while scheduling the request",
                            "gateway_error", context.requestId(), context.bufferFactory()));
                });
    }

    private Mono<ProxyResponse> queueAdmission(RequestContext context, Set<String> excluded) {
        return waitQueueService.enqueueAndWait(context.admission())
                .flatMap((QueueAdmission admission) -> {
                    String workerId = admission.workerId();
                    Optional<WorkerRegistration> workerOpt = registryService.get(workerId);
                    if (workerOpt.isEmpty()) {
                        reservationService.release(context.admission(), workerId);
                        return attempt(context, excluded, 1);
                    }
                    if (!circuitBreakerService.allowRequest(workerId)) {
                        reservationService.release(context.admission(), workerId);
                        excluded.add(workerId);
                        return attempt(context, excluded, 1);
                    }
                    WorkerRegistration worker = workerOpt.get();
                    SchedulingDecision decision = new SchedulingDecision(
                            worker, 0.0, admission.strategy(), "QUEUED_ADMITTED",
                            1, false, List.of());
                    if (context.streaming()) {
                        return streamAttempt(context, decision, 0, excluded);
                    }
                    return nonStreamAttempt(context, decision, 0, excluded);
                })
                .onErrorResume(error -> {
                    if (error instanceof QueueException queueError) {
                        log.debug("queue admission ended for request {}: {} ({})",
                                context.requestId(), queueError.code(), queueError.getMessage());
                        recordOutcome(context, "none", queueError.code(), context.streaming(),
                                context.startedNanos());
                        return Mono.just(errorResponse(503, "service_unavailable",
                                queueError.getMessage(), queueError.code(),
                                context.requestId(), context.bufferFactory()));
                    }
                    if (error instanceof NoAvailableWorkerException) {
                        return Mono.just(errorResponse(503, "service_unavailable",
                                error.getMessage(), "no_available_worker",
                                context.requestId(), context.bufferFactory()));
                    }
                    log.error("queue admission failed for request {}: {}", context.requestId(), error.toString());
                    return Mono.just(errorResponse(503, "service_unavailable",
                            "Queue coordination unavailable", "queue_unavailable",
                            context.requestId(), context.bufferFactory()));
                });
    }

    // ------------------------------------------------------------------
    // Streaming path
    // ------------------------------------------------------------------

    private Mono<ProxyResponse> streamAttempt(RequestContext context, SchedulingDecision decision,
                                              int attempt, Set<String> excluded) {
        String workerId = decision.worker().id();
        AttemptState state = new AttemptState(workerId, context.admission());
        long dispatchNanos = System.nanoTime();
        String url = joinUrl(decision.worker().url(), context.path());

        Mono<ProxyResponse> call = webClient.post()
                .uri(url)
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .header(InferMeshHeaders.REQUEST_ID, context.requestId())
                .bodyValue(context.bodyBytes())
                .exchangeToMono(response -> {
                    int status = response.statusCode().value();
                    if (status >= 200 && status < 300) {
                        return bridgeStream(response, context, decision, attempt, excluded,
                                dispatchNanos, state);
                    }
                    return response.bodyToMono(String.class).defaultIfEmpty("")
                            .flatMap(errorBody -> handleUpstreamStatusFailure(
                                    status, errorBody, context, decision, attempt, excluded,
                                    state, true));
                });

        return call
                .timeout(Duration.ofMillis(properties.getProxy().getTotalTimeoutMs()))
                .onErrorResume(error -> handleTransportFailure(error, context, decision, attempt,
                        excluded, state, true));
    }

    /**
     * Waits for the first upstream data buffer before returning a response, so
     * a worker that dies before producing any token can be retried on another
     * worker before any HTTP headers are committed to the client. Subsequent
     * buffers are forwarded through a unicast sink.
     */
    private Mono<ProxyResponse> bridgeStream(ClientResponse response,
                                             RequestContext context,
                                             SchedulingDecision decision,
                                             int attempt,
                                             Set<String> excluded,
                                             long dispatchNanos,
                                             AttemptState state) {
        String workerId = decision.worker().id();
        Flux<DataBuffer> upstream = response.bodyToFlux(DataBuffer.class);
        Sinks.Many<DataBuffer> downstream = Sinks.many().unicast().onBackpressureBuffer();
        Sinks.One<Boolean> firstReady = Sinks.one();
        AtomicBoolean gotFirst = new AtomicBoolean(false);
        AtomicLong ttftMillis = new AtomicLong(0);

        reactor.core.Disposable subscription = upstream.subscribe(
                buffer -> {
                    if (gotFirst.compareAndSet(false, true)) {
                        ttftMillis.set(elapsedMillis(dispatchNanos));
                        firstReady.tryEmitValue(Boolean.TRUE);
                    }
                    Sinks.EmitResult result = downstream.tryEmitNext(buffer);
                    if (result.isFailure()) {
                        DataBufferUtils.release(buffer);
                    }
                },
                error -> {
                    if (gotFirst.get()) {
                        downstream.tryEmitError(error);
                    } else {
                        firstReady.tryEmitError(error);
                    }
                },
                () -> {
                    if (gotFirst.get()) {
                        downstream.tryEmitComplete();
                    } else {
                        firstReady.tryEmitValue(Boolean.FALSE);
                    }
                });

        return firstReady.asMono()
                .timeout(Duration.ofMillis(properties.getProxy().getFirstTokenTimeoutMs()))
                .flatMap(gotToken -> {
                    if (!gotToken) {
                        subscription.dispose();
                        state.failureOnce();
                        state.releaseOnce();
                        recordRetry("empty_stream");
                        excluded.add(workerId);
                        if (attempt < properties.getProxy().getMaxRetries()) {
                            return attempt(context, excluded, attempt + 1);
                        }
                        recordOutcome(context, workerId, "empty_stream", true, context.startedNanos());
                        return Mono.just(errorResponse(502, "upstream_error",
                                "Worker '" + workerId + "' closed the stream without sending a token",
                                "empty_stream", context.requestId(), context.bufferFactory()));
                    }

                    long ttft = ttftMillis.get();
                    Timer.builder("infermesh_ttft_seconds")
                            .tag("model", context.model())
                            .tag("worker", workerId)
                            .register(meterRegistry)
                            .record(Duration.ofMillis(ttft));

                    Flux<DataBuffer> finalBody = downstream.asFlux()
                            .timeout(Duration.ofMillis(properties.getProxy().getStreamIdleTimeoutMs()))
                            .doOnComplete(() -> {
                                if (state.successOnce(ttft)) {
                                    recordOutcome(context, workerId, "success", true, context.startedNanos());
                                }
                            })
                            .doOnError(error -> {
                                if (state.failureOnce()) {
                                    recordStreamInterrupted(workerId);
                                    recordOutcome(context, workerId, "stream_error", true, context.startedNanos());
                                }
                            })
                            .onErrorResume(error -> {
                                log.warn("stream for request {} interrupted after first token on worker {}: {}",
                                        context.requestId(), workerId, error.toString());
                                return Flux.just(context.bufferFactory().wrap(
                                        streamErrorFrame(context.requestId(), workerId, error)
                                                .getBytes(StandardCharsets.UTF_8)));
                            })
                            .doFinally(signal -> {
                                if (signal == SignalType.CANCEL && state.cancelOnce()) {
                                    recordOutcome(context, workerId, "cancelled", true, context.startedNanos());
                                }
                                state.releaseOnce();
                                subscription.dispose();
                            });

                    return Mono.just(new ProxyResponse(
                            200, MediaType.TEXT_EVENT_STREAM, finalBody,
                            workerId, decision.strategy(), attempt + 1, true));
                })
                .doOnCancel(() -> {
                    subscription.dispose();
                    if (state.cancelOnce()) {
                        recordOutcome(context, workerId, "cancelled", true, context.startedNanos());
                    }
                    state.releaseOnce();
                })
                .onErrorResume(error -> {
                    subscription.dispose();
                    if (state.hasOutcome()) {
                        // A recursive retry failed in an unexpected way; do not retry twice.
                        return Mono.just(errorResponse(502, "upstream_error",
                                "Worker '" + workerId + "' failed", "upstream_error",
                                context.requestId(), context.bufferFactory()));
                    }
                    state.failureOnce();
                    state.releaseOnce();
                    boolean timeout = isTimeout(error);
                    recordRetry(timeout ? "first_token_timeout" : "stream_before_first_token");
                    excluded.add(workerId);
                    if (attempt < properties.getProxy().getMaxRetries()) {
                        return attempt(context, excluded, attempt + 1);
                    }
                    recordOutcome(context, workerId, timeout ? "timeout" : "failure", true,
                            context.startedNanos());
                    return Mono.just(errorResponse(timeout ? 504 : 502, "upstream_error",
                            timeout ? "Worker '" + workerId + "' timed out before the first token"
                                    : "Worker '" + workerId + "' failed before the first token",
                            timeout ? "first_token_timeout" : "upstream_error",
                            context.requestId(), context.bufferFactory()));
                });
    }

    // ------------------------------------------------------------------
    // Non-streaming path
    // ------------------------------------------------------------------

    private Mono<ProxyResponse> nonStreamAttempt(RequestContext context, SchedulingDecision decision,
                                                 int attempt, Set<String> excluded) {
        String workerId = decision.worker().id();
        AttemptState state = new AttemptState(workerId, context.admission());
        long dispatchNanos = System.nanoTime();
        String url = joinUrl(decision.worker().url(), context.path());

        Mono<ProxyResponse> call = webClient.post()
                .uri(url)
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON)
                .header(InferMeshHeaders.REQUEST_ID, context.requestId())
                .bodyValue(context.bodyBytes())
                .exchangeToMono(response -> {
                    int status = response.statusCode().value();
                    MediaType contentType = response.headers().contentType().orElse(MediaType.APPLICATION_JSON);
                    return response.bodyToMono(byte[].class)
                            .defaultIfEmpty(new byte[0])
                            .flatMap(bytes -> {
                                long elapsed = elapsedMillis(dispatchNanos);
                                if (status >= 200 && status < 300) {
                                    state.successOnce(elapsed);
                                    state.releaseOnce();
                                    recordOutcome(context, workerId, "success", false, context.startedNanos());
                                    return Mono.just(new ProxyResponse(status, contentType,
                                            Flux.just(context.bufferFactory().wrap(bytes)),
                                            workerId, decision.strategy(), attempt + 1, false));
                                }
                                if (isRetryableStatus(status)) {
                                    state.failureOnce();
                                    state.releaseOnce();
                                    recordRetry("upstream_" + status);
                                    excluded.add(workerId);
                                    if (attempt < properties.getProxy().getMaxRetries()) {
                                        return attempt(context, excluded, attempt + 1);
                                    }
                                    recordOutcome(context, workerId, "failure", false, context.startedNanos());
                                    return Mono.just(errorResponse(502, "upstream_error",
                                            "Worker '" + workerId + "' returned HTTP " + status,
                                            "upstream_error", context.requestId(), context.bufferFactory()));
                                }
                                // Client error from the worker: pass through unchanged; neutral for breaker.
                                state.neutralOnce();
                                state.releaseOnce();
                                recordOutcome(context, workerId, "client_error", false, context.startedNanos());
                                return Mono.just(new ProxyResponse(status, contentType,
                                        Flux.just(context.bufferFactory().wrap(bytes)),
                                        workerId, decision.strategy(), attempt + 1, false));
                            });
                });

        return call
                .timeout(Duration.ofMillis(properties.getProxy().getTotalTimeoutMs()))
                .onErrorResume(error -> handleTransportFailure(error, context, decision, attempt,
                        excluded, state, false));
    }

    // ------------------------------------------------------------------
    // Failure handling
    // ------------------------------------------------------------------

    private Mono<ProxyResponse> handleUpstreamStatusFailure(int status,
                                                            String errorBody,
                                                            RequestContext context,
                                                            SchedulingDecision decision,
                                                            int attempt,
                                                            Set<String> excluded,
                                                            AttemptState state,
                                                            boolean streaming) {
        String workerId = decision.worker().id();
        if (!isRetryableStatus(status)) {
            state.neutralOnce();
            state.releaseOnce();
            recordOutcome(context, workerId, "client_error", streaming, context.startedNanos());
            byte[] bytes = errorBody == null ? new byte[0] : errorBody.getBytes(StandardCharsets.UTF_8);
            return Mono.just(new ProxyResponse(status, MediaType.APPLICATION_JSON,
                    Flux.just(context.bufferFactory().wrap(bytes)),
                    workerId, decision.strategy(), attempt + 1, streaming));
        }
        state.failureOnce();
        state.releaseOnce();
        recordRetry("upstream_" + status);
        excluded.add(workerId);
        if (attempt < properties.getProxy().getMaxRetries()) {
            return attempt(context, excluded, attempt + 1);
        }
        recordOutcome(context, workerId, "failure", streaming, context.startedNanos());
        return Mono.just(errorResponse(502, "upstream_error",
                "Worker '" + workerId + "' returned HTTP " + status,
                "upstream_error", context.requestId(), context.bufferFactory()));
    }

    private Mono<ProxyResponse> handleTransportFailure(Throwable error,
                                                       RequestContext context,
                                                       SchedulingDecision decision,
                                                       int attempt,
                                                       Set<String> excluded,
                                                       AttemptState state,
                                                       boolean streaming) {
        String workerId = decision.worker().id();
        if (state.hasOutcome()) {
            // Already handled in an inner attempt (e.g. recursive retry threw).
            return Mono.just(errorResponse(502, "upstream_error",
                    "Worker '" + workerId + "' failed", "upstream_error",
                    context.requestId(), context.bufferFactory()));
        }
        state.failureOnce();
        state.releaseOnce();
        boolean timeout = isTimeout(error);
        recordRetry(timeout ? "timeout" : "connect_error");
        log.debug("worker {} transport failure for request {}: {}", workerId, context.requestId(), error.toString());
        excluded.add(workerId);
        if (attempt < properties.getProxy().getMaxRetries()) {
            return attempt(context, excluded, attempt + 1);
        }
        recordOutcome(context, workerId, timeout ? "timeout" : "failure", streaming, context.startedNanos());
        return Mono.just(errorResponse(timeout ? 504 : 502, "upstream_error",
                timeout ? "Worker '" + workerId + "' timed out"
                        : "Worker '" + workerId + "' is unreachable",
                timeout ? "upstream_timeout" : "upstream_unreachable",
                context.requestId(), context.bufferFactory()));
    }

    // ------------------------------------------------------------------
    // Helpers and metrics
    // ------------------------------------------------------------------

    private ProxyResponse errorResponse(int status, String type, String message, String code,
                                        String requestId, DataBufferFactory bufferFactory) {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("message", message);
        error.put("type", type);
        error.put("param", null);
        error.put("code", code);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", error);
        try {
            byte[] bytes = objectMapper.writeValueAsBytes(body);
            return new ProxyResponse(status, MediaType.APPLICATION_JSON,
                    Flux.just(bufferFactory.wrap(bytes)), null, null, 0, false);
        } catch (Exception e) {
            byte[] fallback = ("{\"error\":{\"message\":\"" + message.replace("\"", "'")
                    + "\",\"type\":\"" + type + "\",\"code\":\"" + code + "\"}}")
                    .getBytes(StandardCharsets.UTF_8);
            return new ProxyResponse(status, MediaType.APPLICATION_JSON,
                    Flux.just(bufferFactory.wrap(fallback)), null, null, 0, false);
        }
    }

    private String streamErrorFrame(String requestId, String workerId, Throwable error) {
        Map<String, Object> errorMap = new LinkedHashMap<>();
        errorMap.put("message", "The upstream worker stream was interrupted. The request cannot be "
                + "transparently retried because tokens have already been delivered.");
        errorMap.put("type", "stream_error");
        errorMap.put("param", null);
        errorMap.put("code", "stream_interrupted");
        errorMap.put("request_id", requestId);
        errorMap.put("worker", workerId);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", errorMap);
        try {
            return "data: " + objectMapper.writeValueAsString(body) + "\n\n";
        } catch (Exception e) {
            return "data: {\"error\":{\"message\":\"stream interrupted\",\"type\":\"stream_error\","
                    + "\"code\":\"stream_interrupted\"}}\n\n";
        }
    }

    private void recordOutcome(RequestContext context, String workerId, String outcome,
                               boolean streaming, long startedNanos) {
        try {
            long elapsedNanos = Math.max(0, System.nanoTime() - startedNanos);
            Timer.builder("infermesh_proxy_request_duration_seconds")
                    .tag("model", context.model())
                    .tag("worker", workerId)
                    .tag("stream", Boolean.toString(streaming))
                    .tag("outcome", outcome)
                    .register(meterRegistry)
                    .record(Duration.ofNanos(elapsedNanos));
            Counter.builder("infermesh_proxy_requests_total")
                    .tag("model", context.model())
                    .tag("worker", workerId)
                    .tag("stream", Boolean.toString(streaming))
                    .tag("outcome", outcome)
                    .register(meterRegistry)
                    .increment();
            // Unified SLO denominator: every completed request, tagged by class and
            // whether the platform itself caused the rejection.
            boolean success = "success".equals(outcome);
            boolean clientError = "client_error".equals(outcome);
            boolean platformReject = outcome.startsWith("no_worker") || outcome.startsWith("queue_")
                    || outcome.startsWith("degraded_") || "circuit_open".equals(outcome);
            Counter.builder("infermesh_request_outcome_total")
                    .tag("model", context.model())
                    .tag("priority", String.valueOf(context.admission() == null ? 1 : context.admission().priority()))
                    .tag("status_class", success ? "2xx" : clientError ? "4xx" : platformReject ? "platform" : "5xx")
                    .tag("platform_reject", Boolean.toString(platformReject))
                    .register(meterRegistry)
                    .increment();
        } catch (Exception ignored) {
            // Metrics must never fail a request.
        }
    }

    private void recordRetry(String reason) {
        Counter.builder("infermesh_retries_total")
                .tag("reason", reason)
                .register(meterRegistry)
                .increment();
    }

    private void recordStreamInterrupted(String workerId) {
        Counter.builder("infermesh_stream_interrupted_total")
                .tag("worker", workerId)
                .register(meterRegistry)
                .increment();
    }

    private void recordCapacityWait() {
        Counter.builder("infermesh_capacity_wait_total")
                .register(meterRegistry)
                .increment();
    }

    private void recordCapacityWaitExhausted() {
        Counter.builder("infermesh_capacity_wait_exhausted_total")
                .register(meterRegistry)
                .increment();
    }

    private static boolean isRetryableStatus(int status) {
        return status == 408 || status == 429 || status >= 500;
    }

    private static boolean isTimeout(Throwable error) {
        Throwable current = error;
        int depth = 0;
        while (current != null && depth < 10) {
            if (current instanceof TimeoutException
                    || current.getClass().getSimpleName().toLowerCase().contains("timeout")) {
                return true;
            }
            current = current.getCause();
            depth++;
        }
        return false;
    }

    private static long elapsedMillis(long startNanos) {
        return Math.max(0, (System.nanoTime() - startNanos) / 1_000_000L);
    }

    private static String joinUrl(String base, String path) {
        String normalizedBase = base.endsWith("/") ? base.substring(0, base.length() - 1) : base;
        String normalizedPath = path.startsWith("/") ? path : "/" + path;
        return normalizedBase + normalizedPath;
    }

    private static int estimatePromptTokens(JsonNode body) {
        int chars = 0;
        JsonNode messages = body.path("messages");
        if (messages.isArray()) {
            for (JsonNode message : messages) {
                JsonNode content = message.path("content");
                if (content.isTextual()) {
                    chars += content.asText().length();
                } else if (content.isArray()) {
                    for (JsonNode part : content) {
                        if (part.has("text")) {
                            chars += part.get("text").asText().length();
                        }
                    }
                }
            }
        } else if (body.path("prompt").isTextual()) {
            chars += body.path("prompt").asText().length();
        }
        return Math.max(1, (int) Math.ceil(chars / 3.0));
    }

    private static int resolveMaxTokens(JsonNode body) {
        int value = 512;
        if (body.has("max_completion_tokens") && body.get("max_completion_tokens").isNumber()) {
            value = body.get("max_completion_tokens").asInt();
        } else if (body.has("max_tokens") && body.get("max_tokens").isNumber()) {
            value = body.get("max_tokens").asInt();
        }
        return Math.max(1, Math.min(value, 32768));
    }

    private record RequestContext(
            String path,
            String model,
            byte[] bodyBytes,
            String requestId,
            boolean streaming,
            DataBufferFactory bufferFactory,
            long startedNanos,
            AdmissionContext admission
    ) {
    }

    private final class AttemptState {
        private final String workerId;
        private final AdmissionContext admission;
        private final AtomicBoolean released = new AtomicBoolean(false);
        private final AtomicBoolean outcome = new AtomicBoolean(false);
        private final reactor.core.Disposable renewHandle;

        private AttemptState(String workerId, AdmissionContext admission) {
            this.workerId = workerId;
            this.admission = admission;
            long periodMs = Math.max(1000L, properties.getReservation().getLeaseTtlMs() / 3);
            this.renewHandle = Flux.interval(Duration.ofMillis(periodMs))
                    .subscribe(tick -> reservationService.renew(admission, workerId));
        }

        boolean hasOutcome() {
            return outcome.get();
        }

        void releaseOnce() {
            if (released.compareAndSet(false, true)) {
                if (renewHandle != null) {
                    renewHandle.dispose();
                }
                reservationService.release(admission, workerId);
            }
        }

        boolean successOnce(long latencyMs) {
            if (outcome.compareAndSet(false, true)) {
                circuitBreakerService.recordSuccess(workerId, latencyMs);
                return true;
            }
            return false;
        }

        boolean failureOnce() {
            if (outcome.compareAndSet(false, true)) {
                circuitBreakerService.recordFailure(workerId);
                return true;
            }
            return false;
        }

        boolean cancelOnce() {
            if (outcome.compareAndSet(false, true)) {
                circuitBreakerService.recordCancel(workerId);
                return true;
            }
            return false;
        }

        boolean neutralOnce() {
            if (outcome.compareAndSet(false, true)) {
                circuitBreakerService.recordNeutral(workerId);
                return true;
            }
            return false;
        }
    }
}
