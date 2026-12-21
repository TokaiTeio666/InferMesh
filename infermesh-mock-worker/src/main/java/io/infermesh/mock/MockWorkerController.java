package io.infermesh.mock;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.infermesh.common.WorkerMetricsSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * OpenAI-compatible mock inference endpoints. The wire format follows vLLM's
 * OpenAI server closely enough that InferMesh can proxy real and mock workers
 * without knowing the difference.
 */
@RestController
public class MockWorkerController {

    private static final Logger log = LoggerFactory.getLogger(MockWorkerController.class);

    private final WorkerProperties props;
    private final WorkerRuntimeState state;
    private final ObjectMapper mapper;
    private final Semaphore concurrency;
    private final long createdEpochSeconds = Instant.now().getEpochSecond();
    private final AtomicLong requestSequence = new AtomicLong();

    public MockWorkerController(WorkerProperties props, WorkerRuntimeState state, ObjectMapper mapper) {
        this.props = props;
        this.state = state;
        this.mapper = mapper;
        this.concurrency = new Semaphore(Math.max(1, props.maxConcurrency()), true);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void scheduleReady() {
        if (props.startupDelayMs() <= 0) {
            state.markReady();
            log.info("mock worker '{}' ready immediately (model={}, port configured)",
                    props.id(), props.modelName());
        } else {
            log.info("mock worker '{}' simulating model load for {} ms", props.id(), props.startupDelayMs());
            CompletableFuture.delayedExecutor(props.startupDelayMs(), TimeUnit.MILLISECONDS)
                    .execute(() -> {
                        state.markReady();
                        log.info("mock worker '{}' finished simulated model load and is ready", props.id());
                    });
        }
    }

    // ------------------------------------------------------------------
    // Health / metrics / internal control
    // ------------------------------------------------------------------

    @GetMapping("/health")
    public Mono<ResponseEntity<Map<String, Object>>> health() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", state.isReady() ? "ok" : "not_ready");
        body.put("worker", props.id());
        body.put("model", props.modelName());
        body.put("ready", state.isReady());
        return Mono.just(ResponseEntity.status(state.isReady() ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_JSON)
                .body(body));
    }

    @GetMapping(value = "/metrics", produces = MediaType.TEXT_PLAIN_VALUE)
    public Mono<ResponseEntity<String>> metrics() {
        return Mono.just(ResponseEntity.ok()
                .contentType(MediaType.parseMediaType("text/plain; version=0.0.4; charset=utf-8"))
                .body(state.prometheusText()));
    }

    @GetMapping("/v1/models")
    public Mono<ResponseEntity<Map<String, Object>>> models() {
        Map<String, Object> model = new LinkedHashMap<>();
        model.put("id", props.modelName());
        model.put("object", "model");
        model.put("created", createdEpochSeconds);
        model.put("owned_by", "infermesh-mock");
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("object", "list");
        body.put("data", List.of(model));
        return Mono.just(ResponseEntity.ok(body));
    }

    @GetMapping("/internal/status")
    public Mono<ResponseEntity<Map<String, Object>>> status() {
        WorkerMetricsSnapshot snapshot = state.snapshot();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("id", props.id());
        body.put("model", props.modelName());
        body.put("ready", state.isReady());
        body.put("faultMode", state.faultMode().name());
        body.put("running", snapshot.runningRequests());
        body.put("waiting", snapshot.waitingRequests());
        body.put("kvCacheUsage", snapshot.kvCacheUsage());
        body.put("avgTtftSeconds", snapshot.avgTtftSeconds());
        body.put("avgTpotSeconds", snapshot.avgTpotSeconds());
        body.put("maxConcurrency", props.maxConcurrency());
        body.put("queueCapacity", props.queueCapacity());
        body.put("ttftMs", props.ttftMs());
        body.put("tokensPerSecond", props.tokensPerSecond());
        body.put("totalRequests", state.totalRequests());
        body.put("completedRequests", state.completedRequests());
        body.put("failedRequests", state.failedRequests());
        body.put("generatedTokens", state.generatedTokens());
        return Mono.just(ResponseEntity.ok(body));
    }

    @PostMapping("/internal/fault")
    public Mono<ResponseEntity<Map<String, Object>>> fault(@RequestBody(required = false) FaultRequest request) {
        if (request != null) {
            state.applyFault(request);
            log.warn("mock worker '{}' fault configured: mode={}, errorStatus={}, delayMs={}, failAfterTokens={}",
                    props.id(), state.faultMode(), state.faultErrorStatus(),
                    state.faultDelayMs(), state.failAfterTokens());
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("id", props.id());
        body.put("faultMode", state.faultMode().name());
        body.put("errorStatus", state.faultErrorStatus());
        body.put("delayMs", state.faultDelayMs());
        body.put("failAfterTokens", state.failAfterTokens());
        return Mono.just(ResponseEntity.ok(body));
    }

    // ------------------------------------------------------------------
    // OpenAI-compatible inference endpoints
    // ------------------------------------------------------------------

    @PostMapping("/v1/chat/completions")
    public Mono<Void> chatCompletions(@RequestBody Mono<JsonNode> bodyMono, ServerWebExchange exchange) {
        return bodyMono.defaultIfEmpty(mapper.createObjectNode())
                .flatMap(body -> handleChat(body, exchange));
    }

    @PostMapping("/v1/completions")
    public Mono<Void> completions(@RequestBody Mono<JsonNode> bodyMono, ServerWebExchange exchange) {
        return bodyMono.defaultIfEmpty(mapper.createObjectNode())
                .flatMap(body -> handleCompletion(body, exchange));
    }

    private Mono<Void> handleChat(JsonNode body, ServerWebExchange exchange) {
        Mono<Void> fault = applyPreRequestFaults(exchange);
        if (fault != null) {
            return fault;
        }

        String model = body.path("model").asText(props.modelName());
        boolean stream = body.path("stream").asBoolean(false);
        int maxTokens = resolveMaxTokens(body);
        String prompt = extractPrompt(body, true);
        List<String> tokens = generateTokens(prompt, maxTokens);
        long ttftMs = effectiveTtftMs();
        long intervalMs = tokenIntervalMs();

        return acquireSlot().flatMap(acquired -> {
            if (!acquired) {
                return writeError(exchange, HttpStatus.SERVICE_UNAVAILABLE, "server_overloaded",
                        "mock worker queue is full or timed out", "server_overloaded");
            }
            AtomicBoolean released = new AtomicBoolean(false);
            if (stream) {
                return streamChat(acquired, released, model, tokens, ttftMs, intervalMs, exchange);
            }
            return nonStream(acquired, released, model, tokens, ttftMs, intervalMs,
                    prompt, body, true, exchange);
        });
    }

    private Mono<Void> handleCompletion(JsonNode body, ServerWebExchange exchange) {
        Mono<Void> fault = applyPreRequestFaults(exchange);
        if (fault != null) {
            return fault;
        }

        String model = body.path("model").asText(props.modelName());
        boolean stream = body.path("stream").asBoolean(false);
        int maxTokens = resolveMaxTokens(body);
        String prompt = extractPrompt(body, false);
        List<String> tokens = generateTokens(prompt, maxTokens);
        long ttftMs = effectiveTtftMs();
        long intervalMs = tokenIntervalMs();

        return acquireSlot().flatMap(acquired -> {
            if (!acquired) {
                return writeError(exchange, HttpStatus.SERVICE_UNAVAILABLE, "server_overloaded",
                        "mock worker queue is full or timed out", "server_overloaded");
            }
            AtomicBoolean released = new AtomicBoolean(false);
            if (stream) {
                return streamCompletion(acquired, released, model, tokens, ttftMs, intervalMs, exchange);
            }
            return nonStream(acquired, released, model, tokens, ttftMs, intervalMs,
                    prompt, body, false, exchange);
        });
    }

    /**
     * Returns a Mono that completes the response for faults which happen before
     * any inference work starts, or {@code null} when the request is normal.
     */
    private Mono<Void> applyPreRequestFaults(ServerWebExchange exchange) {
        return switch (state.faultMode()) {
            case NOT_READY -> writeError(exchange, HttpStatus.SERVICE_UNAVAILABLE, "worker_not_ready",
                    "mock worker is not ready", "worker_not_ready");
            case ERROR -> writeError(exchange, HttpStatus.valueOf(state.faultErrorStatus()), "worker_error",
                    "simulated worker error", "worker_error");
            case FAIL_BEFORE_FIRST_TOKEN -> Mono.delay(Duration.ofMillis(effectiveTtftMs()))
                    .then(Mono.defer(() -> writeError(exchange, HttpStatus.valueOf(state.faultErrorStatus()),
                            "worker_error", "simulated failure before first token", "before_first_token")));
            case TIMEOUT -> Mono.delay(Duration.ofMillis(state.faultDelayMs()))
                    .then(Mono.defer(() -> writeError(exchange, HttpStatus.GATEWAY_TIMEOUT, "worker_timeout",
                            "simulated worker timeout", "timeout")));
            default -> null;
        };
    }

    private Mono<Boolean> acquireSlot() {
        int waiting = state.beginWaiting();
        if (waiting > props.queueCapacity()) {
            state.endWaiting();
            return Mono.just(false);
        }
        return Mono.fromCallable(() -> {
                    try {
                        return concurrency.tryAcquire(props.maxQueueWaitMs(), TimeUnit.MILLISECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return false;
                    }
                })
                .subscribeOn(Schedulers.boundedElastic())
                .doFinally(signal -> state.endWaiting())
                .map(acquired -> {
                    if (acquired) {
                        state.onRequestStarted();
                    }
                    return acquired;
                })
                .defaultIfEmpty(false);
    }

    private void releaseSlot(AtomicBoolean released) {
        if (released.compareAndSet(false, true)) {
            state.onRequestFinished();
            concurrency.release();
        }
    }

    private long effectiveTtftMs() {
        long base = props.ttftMs();
        if (state.faultMode() == WorkerRuntimeState.FaultMode.SLOW) {
            base += state.faultDelayMs();
        }
        return Math.max(0, base);
    }

    private long tokenIntervalMs() {
        double tps = Math.max(0.5, props.tokensPerSecond());
        return Math.max(1, Math.round(1000.0 / tps));
    }

    private Mono<Void> streamChat(boolean acquired, AtomicBoolean released, String model,
                                  List<String> tokens, long ttftMs, long intervalMs,
                                  ServerWebExchange exchange) {
        prepareSseResponse(exchange);
        long startNanos = System.nanoTime();
        long totalInterTokenNanos = (long) (tokens.size() - 1) * intervalMs * 1_000_000L;
        String id = "chatcmpl-" + UUID.randomUUID().toString().replace("-", "").substring(0, 24);
        long created = Instant.now().getEpochSecond();

        Flux<String> contentFrames = Mono.delay(Duration.ofMillis(ttftMs))
                .thenMany(Flux.zip(
                        Flux.interval(Duration.ZERO, Duration.ofMillis(intervalMs)).take(tokens.size()),
                        Flux.fromIterable(tokens),
                        (tick, token) -> {
                            final ObjectNode chunk = mapper.createObjectNode();
                            chunk.put("id", id);
                            chunk.put("object", "chat.completion.chunk");
                            chunk.put("created", created);
                            chunk.put("model", model);
                            chunk.put("system_fingerprint", "infermesh-mock-" + props.id());
                            ArrayNode choices = chunk.putArray("choices");
                            ObjectNode choice = choices.addObject();
                            choice.put("index", 0);
                            ObjectNode delta = choice.putObject("delta");
                            if (tick == 0) {
                                delta.put("role", "assistant");
                            }
                            delta.put("content", token);
                            choice.putNull("logprobs");
                            choice.putNull("finish_reason");
                            return sse(chunk);
                        }));

        int failAfter = state.failAfterTokens();
        Flux<String> frames;
        if (state.faultMode() == WorkerRuntimeState.FaultMode.FAIL_AFTER_N_TOKENS) {
            frames = contentFrames.take(Math.max(1, Math.min(failAfter, tokens.size())))
                    .concatWith(Flux.error(new IllegalStateException("simulated stream failure after "
                            + failAfter + " tokens")));
        } else {
            ObjectNode finalChunk = mapper.createObjectNode();
            finalChunk.put("id", id);
            finalChunk.put("object", "chat.completion.chunk");
            finalChunk.put("created", created);
            finalChunk.put("model", model);
            finalChunk.put("system_fingerprint", "infermesh-mock-" + props.id());
            ArrayNode choices = finalChunk.putArray("choices");
            ObjectNode choice = choices.addObject();
            choice.put("index", 0);
            choice.putObject("delta");
            choice.putNull("logprobs");
            choice.put("finish_reason", "stop");
            frames = contentFrames.concatWith(Flux.just(sse(finalChunk), "data: [DONE]\n\n"));
        }

        AtomicBoolean recorded = new AtomicBoolean(false);
        return exchange.getResponse().writeWith(frames
                        .doOnComplete(() -> {
                            if (recorded.compareAndSet(false, true)) {
                                state.onSuccess(TimeUnit.MILLISECONDS.toNanos(ttftMs), totalInterTokenNanos, tokens.size());
                            }
                        })
                        .doOnError(err -> {
                            if (recorded.compareAndSet(false, true)) {
                                state.onFailure();
                            }
                        })
                        .map(frame -> exchange.getResponse().bufferFactory()
                                .wrap(frame.getBytes(StandardCharsets.UTF_8))))
                .doFinally(signal -> releaseSlot(released));
    }

    private Mono<Void> streamCompletion(boolean acquired, AtomicBoolean released, String model,
                                        List<String> tokens, long ttftMs, long intervalMs,
                                        ServerWebExchange exchange) {
        prepareSseResponse(exchange);
        long startNanos = System.nanoTime();
        long totalInterTokenNanos = (long) (tokens.size() - 1) * intervalMs * 1_000_000L;
        String id = "cmpl-" + UUID.randomUUID().toString().replace("-", "").substring(0, 24);
        long created = Instant.now().getEpochSecond();

        Flux<String> contentFrames = Mono.delay(Duration.ofMillis(ttftMs))
                .thenMany(Flux.zip(
                        Flux.interval(Duration.ZERO, Duration.ofMillis(intervalMs)).take(tokens.size()),
                        Flux.fromIterable(tokens),
                        (tick, token) -> {
                            ObjectNode chunk = mapper.createObjectNode();
                            chunk.put("id", id);
                            chunk.put("object", "text_completion");
                            chunk.put("created", created);
                            chunk.put("model", model);
                            chunk.put("system_fingerprint", "infermesh-mock-" + props.id());
                            ArrayNode choices = chunk.putArray("choices");
                            ObjectNode choice = choices.addObject();
                            choice.put("text", token);
                            choice.put("index", 0);
                            choice.putNull("logprobs");
                            choice.putNull("finish_reason");
                            return sse(chunk);
                        }));

        int failAfter = state.failAfterTokens();
        Flux<String> frames;
        if (state.faultMode() == WorkerRuntimeState.FaultMode.FAIL_AFTER_N_TOKENS) {
            frames = contentFrames.take(Math.max(1, Math.min(failAfter, tokens.size())))
                    .concatWith(Flux.error(new IllegalStateException("simulated stream failure after "
                            + failAfter + " tokens")));
        } else {
            ObjectNode finalChunk = mapper.createObjectNode();
            finalChunk.put("id", id);
            finalChunk.put("object", "text_completion");
            finalChunk.put("created", created);
            finalChunk.put("model", model);
            finalChunk.put("system_fingerprint", "infermesh-mock-" + props.id());
            ArrayNode choices = finalChunk.putArray("choices");
            ObjectNode choice = choices.addObject();
            choice.put("text", "");
            choice.put("index", 0);
            choice.putNull("logprobs");
            choice.put("finish_reason", "stop");
            frames = contentFrames.concatWith(Flux.just(sse(finalChunk), "data: [DONE]\n\n"));
        }

        AtomicBoolean recorded = new AtomicBoolean(false);
        return exchange.getResponse().writeWith(frames
                        .doOnComplete(() -> {
                            if (recorded.compareAndSet(false, true)) {
                                state.onSuccess(TimeUnit.MILLISECONDS.toNanos(ttftMs), totalInterTokenNanos, tokens.size());
                            }
                        })
                        .doOnError(err -> {
                            if (recorded.compareAndSet(false, true)) {
                                state.onFailure();
                            }
                        })
                        .map(frame -> exchange.getResponse().bufferFactory()
                                .wrap(frame.getBytes(StandardCharsets.UTF_8))))
                .doFinally(signal -> releaseSlot(released));
    }

    private Mono<Void> nonStream(boolean acquired, AtomicBoolean released, String model,
                                 List<String> tokens, long ttftMs, long intervalMs,
                                 String prompt, JsonNode requestBody, boolean chat,
                                 ServerWebExchange exchange) {
        long totalDelayMs = ttftMs + (long) (tokens.size() - 1) * intervalMs;
        long startNanos = System.nanoTime();
        long ttftNanos = TimeUnit.MILLISECONDS.toNanos(ttftMs);
        long interTokenNanos = (long) (tokens.size() - 1) * intervalMs * 1_000_000L;
        AtomicBoolean recorded = new AtomicBoolean(false);

        return Mono.delay(Duration.ofMillis(totalDelayMs))
                .then(Mono.defer(() -> {
                    if (recorded.compareAndSet(false, true)) {
                        state.onSuccess(ttftNanos, interTokenNanos, tokens.size());
                    }
                    String fullText = String.join("", tokens);
                    ObjectNode payload = chat
                            ? buildChatCompletion(model, fullText, prompt, requestBody, tokens.size())
                            : buildTextCompletion(model, fullText, prompt, requestBody, tokens.size());
                    return writeJson(exchange, HttpStatus.OK, payload);
                }))
                .doFinally(signal -> releaseSlot(released));
    }

    private ObjectNode buildChatCompletion(String model, String content, String prompt,
                                           JsonNode requestBody, int completionTokens) {
        ObjectNode root = mapper.createObjectNode();
        root.put("id", "chatcmpl-" + UUID.randomUUID().toString().replace("-", "").substring(0, 24));
        root.put("object", "chat.completion");
        root.put("created", Instant.now().getEpochSecond());
        root.put("model", model);
        root.put("system_fingerprint", "infermesh-mock-" + props.id());
        ArrayNode choices = root.putArray("choices");
        ObjectNode choice = choices.addObject();
        choice.put("index", 0);
        ObjectNode message = choice.putObject("message");
        message.put("role", "assistant");
        message.put("content", content);
        choice.putNull("logprobs");
        choice.put("finish_reason", "stop");
        putUsage(root, prompt, completionTokens);
        return root;
    }

    private ObjectNode buildTextCompletion(String model, String text, String prompt,
                                           JsonNode requestBody, int completionTokens) {
        ObjectNode root = mapper.createObjectNode();
        root.put("id", "cmpl-" + UUID.randomUUID().toString().replace("-", "").substring(0, 24));
        root.put("object", "text_completion");
        root.put("created", Instant.now().getEpochSecond());
        root.put("model", model);
        root.put("system_fingerprint", "infermesh-mock-" + props.id());
        ArrayNode choices = root.putArray("choices");
        ObjectNode choice = choices.addObject();
        choice.put("text", text);
        choice.put("index", 0);
        choice.putNull("logprobs");
        choice.put("finish_reason", "stop");
        putUsage(root, prompt, completionTokens);
        return root;
    }

    private void putUsage(ObjectNode root, String prompt, int completionTokens) {
        int promptTokens = estimatePromptTokens(prompt);
        ObjectNode usage = root.putObject("usage");
        usage.put("prompt_tokens", promptTokens);
        usage.put("completion_tokens", completionTokens);
        usage.put("total_tokens", promptTokens + completionTokens);
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private void prepareSseResponse(ServerWebExchange exchange) {
        exchange.getResponse().setStatusCode(HttpStatus.OK);
        exchange.getResponse().getHeaders().setContentType(MediaType.TEXT_EVENT_STREAM);
        exchange.getResponse().getHeaders().setCacheControl("no-cache");
        exchange.getResponse().getHeaders().set("X-Accel-Buffering", "no");
    }

    private int resolveMaxTokens(JsonNode body) {
        int configured = Math.max(1, props.maxTokensDefault());
        int limit = Math.max(1, props.maxTokensLimit());
        int requested = configured;
        if (body.has("max_completion_tokens") && body.get("max_completion_tokens").isNumber()) {
            requested = body.get("max_completion_tokens").asInt();
        } else if (body.has("max_tokens") && body.get("max_tokens").isNumber()) {
            requested = body.get("max_tokens").asInt();
        }
        return Math.max(1, Math.min(requested, limit));
    }

    private String extractPrompt(JsonNode body, boolean chat) {
        if (chat) {
            JsonNode messages = body.path("messages");
            String lastUser = "";
            String lastAny = "";
            if (messages.isArray()) {
                for (JsonNode message : messages) {
                    String text = contentText(message.path("content"));
                    if (!text.isBlank()) {
                        lastAny = text;
                        if ("user".equalsIgnoreCase(message.path("role").asText())) {
                            lastUser = text;
                        }
                    }
                }
            }
            return lastUser.isBlank() ? lastAny : lastUser;
        }
        JsonNode prompt = body.path("prompt");
        if (prompt.isTextual()) {
            return prompt.asText();
        }
        if (prompt.isArray()) {
            List<String> parts = new ArrayList<>();
            prompt.forEach(node -> parts.add(contentText(node)));
            return String.join("\n", parts);
        }
        return "";
    }

    private String contentText(JsonNode content) {
        if (content == null || content.isMissingNode() || content.isNull()) {
            return "";
        }
        if (content.isTextual()) {
            return content.asText();
        }
        if (content.isArray()) {
            StringBuilder sb = new StringBuilder();
            for (JsonNode part : content) {
                if (part.has("text")) {
                    sb.append(part.get("text").asText());
                } else if (part.isTextual()) {
                    sb.append(part.asText());
                }
            }
            return sb.toString();
        }
        return content.toString();
    }

    private List<String> generateTokens(String prompt, int count) {
        String snippet = prompt == null ? "" : prompt.replaceAll("\\s+", " ").trim();
        if (snippet.length() > 28) {
            snippet = snippet.substring(0, 28) + "…";
        }
        if (snippet.isEmpty()) {
            snippet = "hello";
        }
        long seq = requestSequence.incrementAndGet();
        List<String> template = List.of(
                "[", props.id(), "] ", "已收到", "请求", "：", snippet, "。",
                " 这是", " InferMesh", " 分布式", "推理平台", "的", "模拟", "流式", "输出", "。",
                " 请求序号", " #", String.valueOf(seq), "，", "调度", "与", "流式", "转发", "工作正常",
                "。", " Token", " 持续", "生成", "中", "……");
        List<String> tokens = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            tokens.add(template.get(i % template.size()));
        }
        return tokens;
    }

    private int estimatePromptTokens(String prompt) {
        if (prompt == null || prompt.isBlank()) {
            return 1;
        }
        return Math.max(1, (int) Math.ceil(prompt.length() / 3.0));
    }

    private String sse(Object payload) {
        try {
            return "data: " + mapper.writeValueAsString(payload) + "\n\n";
        } catch (Exception e) {
            return "data: {\"error\":\"serialization failure\"}\n\n";
        }
    }

    private Mono<Void> writeJson(ServerWebExchange exchange, HttpStatus status, Object payload) {
        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
        try {
            byte[] bytes = mapper.writeValueAsBytes(payload);
            return exchange.getResponse().writeWith(Mono.just(
                    exchange.getResponse().bufferFactory().wrap(bytes)));
        } catch (Exception e) {
            return Mono.error(e);
        }
    }

    private Mono<Void> writeError(ServerWebExchange exchange, HttpStatus status,
                                  String type, String message, String code) {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("message", message);
        error.put("type", type);
        error.put("param", null);
        error.put("code", code);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", error);
        return writeJson(exchange, status, body);
    }
}
