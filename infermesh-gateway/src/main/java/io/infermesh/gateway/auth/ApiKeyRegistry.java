package io.infermesh.gateway.auth;

import io.infermesh.gateway.config.GatewayProperties;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@Component
public class ApiKeyRegistry {

    public record KeyInfo(String key, String tenant, int rpm) {
    }

    private final GatewayProperties properties;
    private final Map<String, KeyInfo> keys = new HashMap<>();

    public ApiKeyRegistry(GatewayProperties properties) {
        this.properties = properties;
        int defaultRpm = Math.max(1, properties.getRateLimit().getDefaultRpm());
        for (GatewayProperties.ApiKey configured : properties.getAuth().getApiKeys()) {
            if (configured.getKey() == null || configured.getKey().isBlank()) {
                continue;
            }
            String tenant = configured.getTenant() == null || configured.getTenant().isBlank()
                    ? "default" : configured.getTenant();
            int rpm = configured.getRpm() > 0 ? configured.getRpm() : defaultRpm;
            keys.put(configured.getKey(), new KeyInfo(configured.getKey(), tenant, rpm));
        }
    }

    public boolean authEnabled() {
        return properties.getAuth().isEnabled();
    }

    public Optional<KeyInfo> authenticate(String apiKey) {
        if (!authEnabled()) {
            int rpm = Math.max(1, properties.getRateLimit().getDefaultRpm());
            return Optional.of(new KeyInfo(apiKey == null ? "anonymous" : apiKey, "anonymous", rpm));
        }
        if (apiKey == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(keys.get(apiKey));
    }

    public boolean isAdmin(String key) {
        if (!authEnabled()) {
            return true;
        }
        String adminKey = properties.getAuth().getAdminKey();
        return adminKey != null && !adminKey.isBlank() && adminKey.equals(key);
    }
}
