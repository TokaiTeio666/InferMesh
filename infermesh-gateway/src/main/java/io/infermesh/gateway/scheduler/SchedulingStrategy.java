package io.infermesh.gateway.scheduler;

import java.util.Locale;

public enum SchedulingStrategy {
    ROUND_ROBIN,
    LEAST_LOADED,
    LLM_AWARE;

    public static SchedulingStrategy parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return LLM_AWARE;
        }
        return switch (raw.trim().toLowerCase(Locale.ROOT).replace('_', '-')) {
            case "round-robin", "roundrobin", "rr" -> ROUND_ROBIN;
            case "least-loaded", "leastloaded", "least-connections" -> LEAST_LOADED;
            case "llm-aware", "llmaware", "llm" -> LLM_AWARE;
            default -> throw new IllegalArgumentException(
                    "Unknown scheduling strategy '" + raw + "'. Use round-robin, least-loaded or llm-aware.");
        };
    }

    public String configValue() {
        return switch (this) {
            case ROUND_ROBIN -> "round-robin";
            case LEAST_LOADED -> "least-loaded";
            case LLM_AWARE -> "llm-aware";
        };
    }
}
