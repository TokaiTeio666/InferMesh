package io.infermesh.gateway.auth;

import io.infermesh.gateway.config.GatewayProperties;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

@Component
public class ApiKeyRegistry {

    public record KeyInfo(
            String key,
            String tenant,
            int rpm,
            int maxInflight,
            int defaultPriority,
            Set<Integer> allowedPriorities
    ) {
        public boolean allowsPriority(int priority) {
            return allowedPriorities.isEmpty() || allowedPriorities.contains(priority);
        }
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
            int maxInflight = Math.max(0, configured.getMaxInflight());
            int defaultPriority = clampPriority(configured.getDefaultPriority());
            Set<Integer> allowed = normalizeAllowed(configured.getAllowedPriorities(), defaultPriority);
            keys.put(configured.getKey(), new KeyInfo(configured.getKey(), tenant, rpm,
                    maxInflight, defaultPriority, allowed));
        }
    }

    public boolean authEnabled() {
        return properties.getAuth().isEnabled();
    }

    public Optional<KeyInfo> authenticate(String apiKey) {
        if (!authEnabled()) {
            int rpm = Math.max(1, properties.getRateLimit().getDefaultRpm());
            return Optional.of(new KeyInfo(apiKey == null ? "anonymous" : apiKey, "anonymous",
                    rpm, 0, 1, Set.of(0, 1, 2, 3)));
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
        if (adminKey == null || adminKey.isBlank() || key == null) {
            return false;
        }
        return java.security.MessageDigest.isEqual(
                adminKey.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    /** Fail closed when auth is enabled but no admin key is configured. */
    public boolean adminAuthConfigured() {
        return !authEnabled() || (properties.getAuth().getAdminKey() != null
                && !properties.getAuth().getAdminKey().isBlank());
    }

    private static int clampPriority(int priority) {
        return Math.max(0, Math.min(3, priority));
    }

    private static Set<Integer> normalizeAllowed(List<Integer> allowed, int defaultPriority) {
        if (allowed == null || allowed.isEmpty()) {
            return Set.of(0, 1, 2, 3);
        }
        Set<Integer> normalized = new LinkedHashSet<>();
        for (Integer p : allowed) {
            if (p != null) {
                normalized.add(clampPriority(p));
            }
        }
        if (normalized.isEmpty()) {
            normalized.add(defaultPriority);
        }
        return Set.copyOf(normalized);
    }
}
