package io.infermesh.gateway.degradation;

import io.infermesh.gateway.config.GatewayProperties;
import io.infermesh.gateway.metrics.WorkerMetricsService;
import io.infermesh.gateway.registry.WorkerRegistryService;
import io.infermesh.gateway.scheduler.SchedulerService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class DegradationServiceTest {

    private DegradationService service() {
        return new DegradationService(new GatewayProperties(),
                mock(WorkerRegistryService.class),
                mock(SchedulerService.class),
                mock(WorkerMetricsService.class),
                mock(StringRedisTemplate.class),
                new SimpleMeterRegistry());
    }

    @Test
    void manualOverrideControlsAllowedPrioritiesAndExpires() throws InterruptedException {
        DegradationService service = service();
        assertTrue(service.allows(3));
        assertEquals(DegradationService.Level.L0, service.level());

        service.setManual(2, 120);
        assertEquals(DegradationService.Level.L2, service.level());
        assertTrue(service.allows(0));
        assertTrue(service.allows(1));
        assertFalse(service.allows(2));
        assertFalse(service.allows(3));
        assertEquals("degraded_l2", service.rejectCode());

        service.setManual(3, 120);
        assertTrue(service.allows(0));
        assertFalse(service.allows(1));
        assertFalse(service.allows(2));

        service.clearManual();
        assertEquals(DegradationService.Level.L0, service.level());
        assertTrue(service.allows(3));
    }

    @Test
    void levelAllowsMatrixMatchesRules() {
        assertTrue(DegradationService.Level.L0.allows(3));
        assertTrue(DegradationService.Level.L1.allows(2));
        assertFalse(DegradationService.Level.L1.allows(3));
        assertTrue(DegradationService.Level.L2.allows(1));
        assertFalse(DegradationService.Level.L2.allows(2));
        assertTrue(DegradationService.Level.L3.allows(0));
        assertFalse(DegradationService.Level.L3.allows(1));
    }
}
