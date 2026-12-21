package io.infermesh.gateway.circuit;

import io.infermesh.gateway.config.GatewayProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerCircuitBreakerServiceTest {

    private GatewayProperties properties() {
        GatewayProperties properties = new GatewayProperties();
        properties.getCircuitBreaker().setWindowSize(4);
        properties.getCircuitBreaker().setMinimumCalls(2);
        properties.getCircuitBreaker().setFailureRateThreshold(0.5);
        properties.getCircuitBreaker().setSlowCallThresholdMs(100);
        properties.getCircuitBreaker().setSlowCallRateThreshold(0.5);
        properties.getCircuitBreaker().setOpenDurationMs(150);
        properties.getCircuitBreaker().setHalfOpenMaxCalls(1);
        return properties;
    }

    @Test
    void opensOnFailureRateAndRecoversThroughHalfOpen() throws InterruptedException {
        WorkerCircuitBreakerService service =
                new WorkerCircuitBreakerService(properties(), new SimpleMeterRegistry());

        assertTrue(service.allowRequest("w1"));
        service.recordFailure("w1");
        service.recordFailure("w1");
        assertEquals(WorkerCircuitBreakerService.CircuitState.OPEN, service.snapshot("w1").state());
        assertTrue(service.isBlocked("w1"));
        assertFalse(service.allowRequest("w1"));

        Thread.sleep(180);
        assertEquals(WorkerCircuitBreakerService.CircuitState.HALF_OPEN, service.snapshot("w1").state());
        assertTrue(service.allowRequest("w1"));
        // Only one probe is permitted while half-open.
        assertFalse(service.allowRequest("w1"));
        service.recordSuccess("w1", 10);
        assertEquals(WorkerCircuitBreakerService.CircuitState.CLOSED, service.snapshot("w1").state());
        assertTrue(service.allowRequest("w1"));
    }

    @Test
    void opensOnSlowCalls() {
        WorkerCircuitBreakerService service =
                new WorkerCircuitBreakerService(properties(), new SimpleMeterRegistry());
        service.recordSuccess("w1", 500);
        service.recordSuccess("w1", 500);
        assertEquals(WorkerCircuitBreakerService.CircuitState.OPEN, service.snapshot("w1").state());
    }

    @Test
    void failedHalfOpenProbeReopensCircuit() throws InterruptedException {
        WorkerCircuitBreakerService service =
                new WorkerCircuitBreakerService(properties(), new SimpleMeterRegistry());
        service.recordFailure("w1");
        service.recordFailure("w1");
        Thread.sleep(180);
        assertTrue(service.allowRequest("w1"));
        service.recordFailure("w1");
        assertEquals(WorkerCircuitBreakerService.CircuitState.OPEN, service.snapshot("w1").state());
    }

    @Test
    void cancelReleasesHalfOpenProbeSlot() throws InterruptedException {
        WorkerCircuitBreakerService service =
                new WorkerCircuitBreakerService(properties(), new SimpleMeterRegistry());
        service.recordFailure("w1");
        service.recordFailure("w1");
        Thread.sleep(180);
        assertTrue(service.allowRequest("w1"));
        assertFalse(service.allowRequest("w1"));
        service.recordCancel("w1");
        assertTrue(service.allowRequest("w1"));
    }

    @Test
    void disabledBreakerAlwaysAllows() {
        GatewayProperties props = properties();
        props.getCircuitBreaker().setEnabled(false);
        WorkerCircuitBreakerService service = new WorkerCircuitBreakerService(props, new SimpleMeterRegistry());
        for (int i = 0; i < 10; i++) {
            service.recordFailure("w1");
        }
        assertTrue(service.allowRequest("w1"));
        assertFalse(service.isBlocked("w1"));
    }
}
