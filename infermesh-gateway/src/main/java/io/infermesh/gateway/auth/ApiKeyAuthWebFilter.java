package io.infermesh.gateway.auth;

import io.infermesh.gateway.ratelimit.RateLimitService;
import io.infermesh.gateway.support.ErrorResponses;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.Optional;

/**
 * Authenticates OpenAI-style API calls with Bearer / x-api-key credentials,
 * protects internal management endpoints with the admin key, and applies
 * per-tenant rate limiting.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class ApiKeyAuthWebFilter implements WebFilter {

    private final ApiKeyRegistry apiKeyRegistry;
    private final RateLimitService rateLimitService;
    private final MeterRegistry meterRegistry;

    public ApiKeyAuthWebFilter(ApiKeyRegistry apiKeyRegistry, RateLimitService rateLimitService,
                               MeterRegistry meterRegistry) {
        this.apiKeyRegistry = apiKeyRegistry;
        this.rateLimitService = rateLimitService;
        this.meterRegistry = meterRegistry;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String path = exchange.getRequest().getPath().pathWithinApplication().value();
        HttpMethod method = exchange.getRequest().getMethod();

        if (HttpMethod.OPTIONS.equals(method) || isPublicPath(path)) {
            return chain.filter(exchange);
        }

        String presentedKey = extractKey(exchange, false);

        if (path.startsWith("/internal") || path.startsWith("/admin")) {
            String adminKey = extractKey(exchange, true);
            if (!apiKeyRegistry.isAdmin(adminKey)) {
                return ErrorResponses.write(exchange, HttpStatus.UNAUTHORIZED,
                        "authentication_error", "Invalid or missing admin key", "invalid_admin_key");
            }
            return chain.filter(exchange);
        }

        if (path.startsWith("/v1")) {
            Optional<ApiKeyRegistry.KeyInfo> keyInfo = apiKeyRegistry.authenticate(presentedKey);
            if (keyInfo.isEmpty()) {
                Counter.builder("infermesh_request_outcome_total")
                        .tag("model", "unknown")
                        .tag("priority", "unknown")
                        .tag("status_class", "4xx")
                        .tag("platform_reject", "false")
                        .register(meterRegistry)
                        .increment();
                return ErrorResponses.write(exchange, HttpStatus.UNAUTHORIZED,
                        "authentication_error",
                        "Missing or invalid API key. Pass 'Authorization: Bearer <key>' or 'x-api-key'.",
                        "invalid_api_key");
            }
            ApiKeyRegistry.KeyInfo info = keyInfo.get();
            exchange.getAttributes().put(RequestAttributes.API_KEY, presentedKey);
            exchange.getAttributes().put(RequestAttributes.TENANT, info.tenant());
            exchange.getAttributes().put(RequestAttributes.RPM, info.rpm());
            exchange.getAttributes().put(RequestAttributes.POLICY, info);

            return rateLimitService.tryAcquire(info.tenant(), info.rpm())
                    .flatMap(result -> {
                        exchange.getResponse().getHeaders().set("X-RateLimit-Limit", String.valueOf(result.limit()));
                        exchange.getResponse().getHeaders().set("X-RateLimit-Remaining",
                                String.valueOf(Math.max(result.remaining(), 0)));
                        if (!result.allowed()) {
                            Counter.builder("infermesh_request_outcome_total")
                                    .tag("model", "unknown")
                                    .tag("priority", "unknown")
                                    .tag("status_class", "4xx")
                                    .tag("platform_reject", "false")
                                    .register(meterRegistry)
                                    .increment();
                            exchange.getResponse().getHeaders().set(HttpHeaders.RETRY_AFTER, "1");
                            return ErrorResponses.write(exchange, HttpStatus.TOO_MANY_REQUESTS,
                                    "rate_limit_exceeded",
                                    "Rate limit exceeded for tenant '" + info.tenant() + "'",
                                    "rate_limit_exceeded");
                        }
                        return chain.filter(exchange);
                    });
        }

        return chain.filter(exchange);
    }

    private boolean isPublicPath(String path) {
        return path.equals("/")
                || path.equals("/favicon.ico")
                || path.startsWith("/actuator/health")
                || path.startsWith("/actuator/info");
    }

    private String extractKey(ServerWebExchange exchange, boolean admin) {
        HttpHeaders headers = exchange.getRequest().getHeaders();
        if (admin) {
            String header = headers.getFirst("X-Admin-Key");
            if (header != null && !header.isBlank()) {
                return header.trim();
            }
        }
        String apiKeyHeader = headers.getFirst("X-Api-Key");
        if (apiKeyHeader != null && !apiKeyHeader.isBlank()) {
            return apiKeyHeader.trim();
        }
        String authorization = headers.getFirst(HttpHeaders.AUTHORIZATION);
        if (authorization != null && authorization.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return authorization.substring(7).trim();
        }
        return null;
    }
}
