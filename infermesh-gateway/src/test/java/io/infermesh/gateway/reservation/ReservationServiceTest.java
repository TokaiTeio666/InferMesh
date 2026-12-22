package io.infermesh.gateway.reservation;

import io.infermesh.gateway.admission.AdmissionContext;
import io.infermesh.gateway.config.GatewayProperties;
import io.infermesh.gateway.registry.WorkerRegistryService;
import io.infermesh.gateway.reservation.ReservationService.ReservationResult;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class ReservationServiceTest {

    private GatewayProperties properties;
    private ReservationService service;

    @BeforeEach
    void setUp() {
        properties = new GatewayProperties();
        properties.getRedis().setEnabled(false); // exercise local layered fallback deterministically
        properties.getLimits().setEnabled(true);
        properties.getLimits().getTenant().setDefaultMaxInflight(10);
        properties.getLimits().getModel().setDefaultMaxInflight(10);
        properties.getLimits().getWorker().setHeadroomRatio(0.5);
        service = new ReservationService(properties,
                mock(org.springframework.data.redis.core.ReactiveStringRedisTemplate.class),
                mock(WorkerRegistryService.class),
                new SimpleMeterRegistry());
    }

    private AdmissionContext ctx(String requestId, String tenant, int priority, String model) {
        return new AdmissionContext(requestId, null, model, tenant, priority, 0, 10, 10, false,
                System.nanoTime());
    }

    @Test
    void lowPriorityCannotUseHeadroomReservedForInteractiveTraffic() {
        // maxConcurrency=2 -> high=2, low=1 (headroom 50% => reserve 1)
        ReservationResult firstLow = service.reserve(ctx("r1", "t1", 2, "m1"), "w1", 2).block();
        assertTrue(firstLow.acquired());
        ReservationResult secondLow = service.reserve(ctx("r2", "t1", 2, "m1"), "w1", 2).block();
        assertFalse(secondLow.acquired());
        assertEquals("WORKER_FULL", secondLow.reason());

        ReservationResult high = service.reserve(ctx("r3", "t1", 1, "m1"), "w1", 2).block();
        assertTrue(high.acquired());
        ReservationResult third = service.reserve(ctx("r4", "t2", 0, "m1"), "w1", 2).block();
        assertFalse(third.acquired());

        service.release(ctx("r1", "t1", 2, "m1"), "w1");
        service.release(ctx("r3", "t1", 1, "m1"), "w1");
        assertTrue(service.reserve(ctx("r5", "t1", 2, "m1"), "w1", 2).block().acquired());
    }

    @Test
    void tenantInflightLimitIsEnforcedAcrossWorkersAndReleased() {
        properties.getLimits().getTenant().setDefaultMaxInflight(2);
        assertTrue(service.reserve(ctx("t-a", "tenant-a", 1, "m1"), "w1", 8).block().acquired());
        assertTrue(service.reserve(ctx("t-b", "tenant-a", 1, "m1"), "w2", 8).block().acquired());
        ReservationResult limited = service.reserve(ctx("t-c", "tenant-a", 1, "m1"), "w3", 8).block();
        assertFalse(limited.acquired());
        assertEquals("TENANT_LIMIT", limited.reason());
        assertTrue(limited.limitedByTenantOrModel());

        service.release(ctx("t-a", "tenant-a", 1, "m1"), "w1");
        assertTrue(service.reserve(ctx("t-d", "tenant-a", 1, "m1"), "w3", 8).block().acquired());
    }

    @Test
    void modelInflightLimitIsEnforcedAcrossTenants() {
        properties.getLimits().getModel().setDefaultMaxInflight(2);
        assertTrue(service.reserve(ctx("m-a", "tenant-a", 1, "m1"), "w1", 8).block().acquired());
        assertTrue(service.reserve(ctx("m-b", "tenant-b", 1, "m1"), "w2", 8).block().acquired());
        ReservationResult limited = service.reserve(ctx("m-c", "tenant-c", 1, "m1"), "w3", 8).block();
        assertFalse(limited.acquired());
        assertEquals("MODEL_LIMIT", limited.reason());
    }

    @Test
    void reserveIsIdempotentForSameRequestId() {
        AdmissionContext context = ctx("same", "t1", 2, "m1");
        assertTrue(service.reserve(context, "w1", 2).block().acquired());
        assertTrue(service.reserve(context, "w1", 2).block().acquired());
        assertEquals("WORKER_FULL", service.reserve(ctx("other", "t1", 2, "m1"), "w1", 2).block().reason());
    }
}
