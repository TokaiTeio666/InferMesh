package io.infermesh.control.support;

import io.infermesh.common.PrometheusMetricsParser;
import io.infermesh.common.WorkerMetricsSnapshot;
import io.infermesh.control.config.ControlPlaneProperties;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Optional;

/**
 * Minimal HTTP client used by the reconciler and autoscaler to probe workers'
 * /health and /metrics endpoints.
 */
@Component
public class WorkerClient {

    private final HttpClient httpClient;
    private final ControlPlaneProperties properties;

    public WorkerClient(ControlPlaneProperties properties) {
        this.properties = properties;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(800))
                .version(HttpClient.Version.HTTP_1_1)
                .build();
    }

    public boolean isHealthy(String baseUrl) {
        if (baseUrl == null || baseUrl.isBlank()) {
            return false;
        }
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(stripTrailingSlash(baseUrl) + "/health"))
                    .timeout(timeout())
                    .GET()
                    .build();
            HttpResponse<Void> response = httpClient.send(request, HttpResponse.BodyHandlers.discarding());
            return response.statusCode() >= 200 && response.statusCode() < 300;
        } catch (Exception e) {
            return false;
        }
    }

    public Optional<WorkerMetricsSnapshot> fetchMetrics(String baseUrl) {
        if (baseUrl == null || baseUrl.isBlank()) {
            return Optional.empty();
        }
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(stripTrailingSlash(baseUrl) + "/metrics"))
                    .timeout(timeout())
                    .GET()
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                return Optional.empty();
            }
            return Optional.of(PrometheusMetricsParser.toWorkerMetrics(
                    response.body(), System.currentTimeMillis()));
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    private Duration timeout() {
        return Duration.ofMillis(Math.max(300, properties.getAutoscaling().getMetricsTimeoutMs()));
    }

    private static String stripTrailingSlash(String url) {
        return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    }
}
