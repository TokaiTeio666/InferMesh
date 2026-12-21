package io.infermesh.common;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Worker identity and scheduling metadata shared between the control plane
 * (which publishes it to Redis) and the gateway (which consumes it).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record WorkerRegistration(
        String id,
        String url,
        String model,
        String modelVersion,
        String deploymentId,
        String state,
        int maxConcurrency,
        int queueCapacity,
        boolean managed,
        String node,
        long updatedAtMillis
) {

    public static final String STATE_STARTING = "STARTING";
    public static final String STATE_READY = "READY";
    public static final String STATE_DRAINING = "DRAINING";
    public static final String STATE_UNHEALTHY = "UNHEALTHY";
    public static final String STATE_TERMINATED = "TERMINATED";

    public boolean ready() {
        return STATE_READY.equalsIgnoreCase(state);
    }

    public boolean draining() {
        return STATE_DRAINING.equalsIgnoreCase(state);
    }
}
