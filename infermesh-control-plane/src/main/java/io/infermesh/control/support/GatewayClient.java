package io.infermesh.control.support;

import io.infermesh.control.config.ControlPlaneProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Optional;

/**
 * Thin client used by the control plane's dashboard endpoints to read live
 * scheduling state from the gateway's admin API.
 */
@Component
public class GatewayClient {

    private static final Logger log = LoggerFactory.getLogger(GatewayClient.class);

    private final ControlPlaneProperties properties;
    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofMillis(800))
            .version(HttpClient.Version.HTTP_1_1)
            .build();

    public GatewayClient(ControlPlaneProperties properties) {
        this.properties = properties;
    }

    public Optional<String> get(String path) {
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl() + path))
                    .timeout(Duration.ofSeconds(3))
                    .header("X-Admin-Key", properties.getAdminKey())
                    .header("Accept", "application/json")
                    .GET()
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() >= 200 && response.statusCode() < 300) {
                return Optional.of(response.body());
            }
            log.debug("gateway GET {} returned HTTP {}", path, response.statusCode());
            return Optional.empty();
        } catch (Exception e) {
            log.debug("gateway GET {} failed: {}", path, e.toString());
            return Optional.empty();
        }
    }

    public Optional<String> post(String path, String jsonBody) {
        try {
            HttpRequest.Builder builder = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl() + path))
                    .timeout(Duration.ofSeconds(3))
                    .header("X-Admin-Key", properties.getAdminKey())
                    .header("Content-Type", "application/json")
                    .header("Accept", "application/json");
            if (jsonBody == null || jsonBody.isBlank()) {
                builder.POST(HttpRequest.BodyPublishers.noBody());
            } else {
                builder.POST(HttpRequest.BodyPublishers.ofString(jsonBody));
            }
            HttpResponse<String> response = httpClient.send(builder.build(),
                    HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() >= 200 && response.statusCode() < 300) {
                return Optional.of(response.body());
            }
            log.debug("gateway POST {} returned HTTP {}", path, response.statusCode());
            return Optional.empty();
        } catch (Exception e) {
            log.debug("gateway POST {} failed: {}", path, e.toString());
            return Optional.empty();
        }
    }

    private String baseUrl() {
        String url = properties.getGatewayUrl();
        return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    }
}
