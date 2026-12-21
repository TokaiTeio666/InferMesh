package io.infermesh.control.autoscaling;

import io.infermesh.common.WorkerMetricsSnapshot;
import io.infermesh.control.config.ControlPlaneProperties;
import io.infermesh.control.registry.DeploymentEntity;
import io.infermesh.control.registry.RegistryRepository;
import io.infermesh.control.registry.WorkerEntity;
import io.infermesh.control.support.WorkerClient;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AutoscalerTest {

    private DeploymentEntity deployment(int desired, int min, int max) {
        Instant now = Instant.now();
        return new DeploymentEntity("dep-1", "qwen-7b", "v1", desired, 1, "RUNNING",
                true, min, max, null, null, null, null, now, now);
    }

    private WorkerEntity worker(String id) {
        Instant now = Instant.now();
        return new WorkerEntity(id, "dep-1", "qwen-7b", "v1", "pod-" + id, "127.0.0.1", "local",
                "http://127.0.0.1:19001", "READY", "HEALTHY", true, 8, 16, 0, 19001,
                now, now, now);
    }

    @Test
    void scalesUpWhenKvCacheOrWaitingExceedsThreshold() {
        RegistryRepository repository = mock(RegistryRepository.class);
        WorkerClient workerClient = mock(WorkerClient.class);
        ControlPlaneProperties properties = new ControlPlaneProperties();
        DeploymentEntity dep = deployment(1, 1, 4);
        when(repository.findDeployments()).thenReturn(List.of(dep));
        when(repository.findWorkersByDeployment("dep-1")).thenReturn(List.of(worker("w0")));
        when(workerClient.fetchMetrics(anyString())).thenReturn(Optional.of(
                new WorkerMetricsSnapshot(8, 10, 0.95, 0.2, 0.02, true, System.currentTimeMillis())));

        Autoscaler autoscaler = new Autoscaler(repository, workerClient, properties);
        List<Map<String, Object>> result = autoscaler.evaluateAll();

        assertEquals("SCALE_UP", result.get(0).get("action"));
        assertEquals(2, result.get(0).get("newDesiredReplicas"));
        ArgumentCaptor<DeploymentEntity> captor = ArgumentCaptor.forClass(DeploymentEntity.class);
        verify(repository).updateDeployment(captor.capture());
        assertEquals(2, captor.getValue().desiredReplicas());
    }

    @Test
    void scalesDownOnlyWhenIdleAndWithinBounds() {
        RegistryRepository repository = mock(RegistryRepository.class);
        WorkerClient workerClient = mock(WorkerClient.class);
        ControlPlaneProperties properties = new ControlPlaneProperties();
        properties.getAutoscaling().setScaleDownCooldownMs(0);
        properties.getAutoscaling().setScaleUpCooldownMs(0);
        DeploymentEntity dep = deployment(2, 1, 4);
        when(repository.findDeployments()).thenReturn(List.of(dep));
        when(repository.findWorkersByDeployment("dep-1")).thenReturn(List.of(worker("w0"), worker("w1")));
        when(workerClient.fetchMetrics(anyString())).thenReturn(Optional.of(
                new WorkerMetricsSnapshot(0, 0, 0.05, 0.0, 0.0, true, System.currentTimeMillis())));

        Autoscaler autoscaler = new Autoscaler(repository, workerClient, properties);
        List<Map<String, Object>> result = autoscaler.evaluateAll();

        assertEquals("SCALE_DOWN", result.get(0).get("action"));
        assertEquals(1, result.get(0).get("newDesiredReplicas"));
    }

    @Test
    void skipsWhileReplicasAreStillConverging() {
        RegistryRepository repository = mock(RegistryRepository.class);
        WorkerClient workerClient = mock(WorkerClient.class);
        ControlPlaneProperties properties = new ControlPlaneProperties();
        when(repository.findDeployments()).thenReturn(List.of(deployment(3, 1, 4)));
        when(repository.findWorkersByDeployment("dep-1")).thenReturn(List.of(worker("w0")));

        Autoscaler autoscaler = new Autoscaler(repository, workerClient, properties);
        List<Map<String, Object>> result = autoscaler.evaluateAll();
        assertEquals("SKIP_CONVERGING", result.get(0).get("action"));
        verify(repository, times(0)).updateDeployment(org.mockito.ArgumentMatchers.any());
    }

    @Test
    void respectsMaxReplicas() {
        RegistryRepository repository = mock(RegistryRepository.class);
        WorkerClient workerClient = mock(WorkerClient.class);
        ControlPlaneProperties properties = new ControlPlaneProperties();
        DeploymentEntity dep = deployment(4, 1, 4);
        when(repository.findDeployments()).thenReturn(List.of(dep));
        when(repository.findWorkersByDeployment("dep-1")).thenReturn(List.of(
                worker("w0"), worker("w1"), worker("w2"), worker("w3")));
        when(workerClient.fetchMetrics(anyString())).thenReturn(Optional.of(
                new WorkerMetricsSnapshot(8, 20, 0.99, 1.0, 0.02, true, System.currentTimeMillis())));

        Autoscaler autoscaler = new Autoscaler(repository, workerClient, properties);
        List<Map<String, Object>> result = autoscaler.evaluateAll();
        assertEquals("NO_CHANGE", result.get(0).get("action"));
        verify(repository, times(0)).updateDeployment(org.mockito.ArgumentMatchers.any());
    }
}
