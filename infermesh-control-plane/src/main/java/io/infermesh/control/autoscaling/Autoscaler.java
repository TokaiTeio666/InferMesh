package io.infermesh.control.autoscaling;

import io.infermesh.common.WorkerMetricsSnapshot;
import io.infermesh.common.WorkerRegistration;
import io.infermesh.control.config.ControlPlaneProperties;
import io.infermesh.control.registry.DeploymentEntity;
import io.infermesh.control.registry.RegistryRepository;
import io.infermesh.control.registry.WorkerEntity;
import io.infermesh.control.support.WorkerClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Signals-based autoscaler. Evaluates waiting requests and KV cache usage per
 * ready worker, scales up with a short cooldown, and scales down only after a
 * longer idle window so model cold starts and stream interruptions are avoided.
 */
@Component
public class Autoscaler {

    private static final Logger log = LoggerFactory.getLogger(Autoscaler.class);

    private final RegistryRepository repository;
    private final WorkerClient workerClient;
    private final ControlPlaneProperties properties;

    private final ConcurrentHashMap<String, Long> lastBusyMillis = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> lastScaleUpMillis = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> lastScaleDownMillis = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> lastAction = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> lastActionMillis = new ConcurrentHashMap<>();

    public Autoscaler(RegistryRepository repository,
                      WorkerClient workerClient,
                      ControlPlaneProperties properties) {
        this.repository = repository;
        this.workerClient = workerClient;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${infermesh.control-plane.autoscaling.interval-ms:5000}")
    public void scheduledEvaluate() {
        if (!properties.getAutoscaling().isEnabled()) {
            return;
        }
        try {
            evaluateAll();
        } catch (Exception e) {
            log.warn("autoscaler evaluation failed: {}", e.toString());
        }
    }

    public List<Map<String, Object>> evaluateAll() {
        List<Map<String, Object>> results = new ArrayList<>();
        for (DeploymentEntity deployment : repository.findDeployments()) {
            if (!deployment.autoscalingEnabled()) {
                continue;
            }
            String status = deployment.status();
            if (!"RUNNING".equals(status) && !"DEGRADED".equals(status)) {
                continue;
            }
            results.add(evaluateDeployment(deployment));
        }
        return results;
    }

    private Map<String, Object> evaluateDeployment(DeploymentEntity deployment) {
        String deploymentId = deployment.deploymentId();
        long now = System.currentTimeMillis();
        ControlPlaneProperties.Autoscaling autoscaling = properties.getAutoscaling();

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("deploymentId", deploymentId);
        result.put("modelId", deployment.modelId());
        result.put("desiredReplicas", deployment.desiredReplicas());
        result.put("minReplicas", deployment.minReplicas());
        result.put("maxReplicas", deployment.maxReplicas());

        List<WorkerEntity> workers = repository.findWorkersByDeployment(deploymentId);
        List<WorkerEntity> ready = workers.stream()
                .filter(w -> WorkerRegistration.STATE_READY.equals(w.state()))
                .toList();
        if (ready.isEmpty() || ready.size() < deployment.desiredReplicas()) {
            result.put("action", "SKIP_CONVERGING");
            result.put("readyWorkers", ready.size());
            return result;
        }

        List<WorkerMetricsSnapshot> snapshots = new ArrayList<>();
        for (WorkerEntity worker : ready) {
            Optional<WorkerMetricsSnapshot> snapshot = workerClient.fetchMetrics(worker.endpoint());
            snapshot.ifPresent(snapshots::add);
        }
        if (snapshots.isEmpty()) {
            result.put("action", "SKIP_NO_METRICS");
            result.put("readyWorkers", ready.size());
            return result;
        }

        int totalWaiting = snapshots.stream().mapToInt(WorkerMetricsSnapshot::waitingRequests).sum();
        int totalRunning = snapshots.stream().mapToInt(WorkerMetricsSnapshot::runningRequests).sum();
        double avgWaiting = (double) totalWaiting / snapshots.size();
        double avgKv = snapshots.stream().mapToDouble(WorkerMetricsSnapshot::kvCacheUsage).average().orElse(0.0);
        result.put("readyWorkers", ready.size());
        result.put("totalWaiting", totalWaiting);
        result.put("totalRunning", totalRunning);
        result.put("avgWaitingPerWorker", avgWaiting);
        result.put("avgKvCacheUsage", avgKv);

        if (totalWaiting > 0 || totalRunning > 0 || avgKv >= autoscaling.getKvCacheLowThreshold()) {
            lastBusyMillis.put(deploymentId, now);
        } else {
            lastBusyMillis.putIfAbsent(deploymentId, now);
        }

        boolean needScaleUp = avgWaiting > autoscaling.getWaitingThresholdPerWorker()
                || avgKv > autoscaling.getKvCacheThreshold();
        long lastUp = lastScaleUpMillis.getOrDefault(deploymentId, 0L);
        long lastDown = lastScaleDownMillis.getOrDefault(deploymentId, 0L);
        boolean canScaleUp = now - lastUp >= autoscaling.getScaleUpCooldownMs();
        boolean canScaleDown = now - lastDown >= autoscaling.getScaleDownCooldownMs()
                && now - lastBusyMillis.getOrDefault(deploymentId, now) >= autoscaling.getScaleDownCooldownMs();

        if (needScaleUp && canScaleUp && deployment.desiredReplicas() < deployment.maxReplicas()) {
            int next = deployment.desiredReplicas() + 1;
            DeploymentEntity updated = deployment.withDesiredReplicas(next, Instant.now());
            repository.updateDeployment(updated);
            lastScaleUpMillis.put(deploymentId, now);
            recordAction(deploymentId, "SCALE_UP " + deployment.desiredReplicas() + " -> " + next
                    + " (avgWaiting=" + String.format("%.2f", avgWaiting)
                    + ", avgKv=" + String.format("%.2f", avgKv) + ")", now);
            result.put("action", "SCALE_UP");
            result.put("newDesiredReplicas", next);
            log.info("autoscaler scaled up deployment {}: {} -> {} (avgWaiting={}, avgKv={})",
                    deploymentId, deployment.desiredReplicas(), next, avgWaiting, avgKv);
        } else if (!needScaleUp
                && totalWaiting == 0
                && totalRunning == 0
                && avgKv < autoscaling.getKvCacheLowThreshold()
                && canScaleDown
                && deployment.desiredReplicas() > deployment.minReplicas()) {
            int next = deployment.desiredReplicas() - 1;
            DeploymentEntity updated = deployment.withDesiredReplicas(next, Instant.now());
            repository.updateDeployment(updated);
            lastScaleDownMillis.put(deploymentId, now);
            recordAction(deploymentId, "SCALE_DOWN " + deployment.desiredReplicas() + " -> " + next
                    + " (idle, avgKv=" + String.format("%.2f", avgKv) + ")", now);
            result.put("action", "SCALE_DOWN");
            result.put("newDesiredReplicas", next);
            log.info("autoscaler scaled down deployment {}: {} -> {} (idle, avgKv={})",
                    deploymentId, deployment.desiredReplicas(), next, avgKv);
        } else {
            result.put("action", "NO_CHANGE");
        }
        result.put("lastAction", lastAction.get(deploymentId));
        result.put("lastActionMillis", lastActionMillis.get(deploymentId));
        return result;
    }

    private void recordAction(String deploymentId, String action, long now) {
        lastAction.put(deploymentId, action);
        lastActionMillis.put(deploymentId, now);
    }

    public Map<String, Object> status() {
        ControlPlaneProperties.Autoscaling cfg = properties.getAutoscaling();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("enabled", cfg.isEnabled());
        body.put("waitingThresholdPerWorker", cfg.getWaitingThresholdPerWorker());
        body.put("kvCacheThreshold", cfg.getKvCacheThreshold());
        body.put("kvCacheLowThreshold", cfg.getKvCacheLowThreshold());
        body.put("scaleUpCooldownMs", cfg.getScaleUpCooldownMs());
        body.put("scaleDownCooldownMs", cfg.getScaleDownCooldownMs());
        body.put("lastScaleUpMillis", new LinkedHashMap<>(lastScaleUpMillis));
        body.put("lastScaleDownMillis", new LinkedHashMap<>(lastScaleDownMillis));
        body.put("lastBusyMillis", new LinkedHashMap<>(lastBusyMillis));
        body.put("lastAction", new LinkedHashMap<>(lastAction));
        return body;
    }
}
