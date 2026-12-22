package io.infermesh.control.reconcile;

import io.infermesh.common.WorkerRegistration;
import io.infermesh.control.config.ControlPlaneProperties;
import io.infermesh.control.orchestrator.InflightInspector;
import io.infermesh.control.orchestrator.LocalProcessOrchestrator;
import io.infermesh.control.orchestrator.WorkerRuntimeSpec;
import io.infermesh.control.registry.DeploymentEntity;
import io.infermesh.control.registry.RegistryRepository;
import io.infermesh.control.registry.WorkerEntity;
import io.infermesh.control.registry.WorkerRegistryPublisher;
import io.infermesh.control.support.WorkerClient;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * Desired-state reconciler.
 *
 * <p>Compares the desired replica count stored in PostgreSQL with the actual
 * worker instances, spawns/stops local mock-worker processes, tracks model
 * readiness, performs graceful draining on scale-down, and republishes the
 * worker registry to Redis for the gateway.</p>
 */
@Component
public class Reconciler {

    private static final Logger log = LoggerFactory.getLogger(Reconciler.class);

    private final RegistryRepository repository;
    private final LocalProcessOrchestrator orchestrator;
    private final WorkerClient workerClient;
    private final WorkerRegistryPublisher publisher;
    private final InflightInspector inflightInspector;
    private final ControlPlaneProperties properties;
    private final MeterRegistry meterRegistry;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final ConcurrentHashMap<String, Long> drainingSince = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> lastRestartMillis = new ConcurrentHashMap<>();

    public Reconciler(RegistryRepository repository,
                      LocalProcessOrchestrator orchestrator,
                      WorkerClient workerClient,
                      WorkerRegistryPublisher publisher,
                      InflightInspector inflightInspector,
                      ControlPlaneProperties properties,
                      MeterRegistry meterRegistry) {
        this.repository = repository;
        this.orchestrator = orchestrator;
        this.workerClient = workerClient;
        this.publisher = publisher;
        this.inflightInspector = inflightInspector;
        this.properties = properties;
        this.meterRegistry = meterRegistry;
    }

    public void triggerAsync() {
        Thread.ofVirtual().name("infermesh-reconcile-trigger").start(this::reconcileAll);
    }

    @Scheduled(fixedDelayString = "${infermesh.control-plane.reconcile.interval-ms:1500}")
    public void reconcileAll() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        try {
            for (DeploymentEntity deployment : repository.findDeployments()) {
                if ("DELETING".equalsIgnoreCase(deployment.status())) {
                    continue;
                }
                try {
                    reconcileDeployment(deployment);
                } catch (Exception e) {
                    log.error("reconcile failed for deployment {}: {}", deployment.deploymentId(), e.toString());
                }
            }
            reconcileExternalWorkers();
            publisher.publish(repository.findWorkers());
        } catch (Exception e) {
            log.error("reconciliation cycle failed: {}", e.toString());
        } finally {
            running.set(false);
        }
    }

    private void reconcileDeployment(DeploymentEntity deployment) {
        String deploymentId = deployment.deploymentId();
        int desired = Math.max(0, deployment.desiredReplicas());
        List<WorkerEntity> current = repository.findWorkersByDeployment(deploymentId);

        Map<Integer, WorkerEntity> bySlot = new HashMap<>();
        for (WorkerEntity worker : current) {
            if (worker.managed() && worker.slot() != null) {
                bySlot.putIfAbsent(worker.slot(), worker);
            }
        }
        Set<Integer> usedPorts = repository.findWorkers().stream()
                .filter(w -> w.port() != null)
                .map(WorkerEntity::port)
                .collect(Collectors.toCollection(HashSet::new));

        // ---- Scale up / create missing slots ----
        for (int slot = 0; slot < desired; slot++) {
            if (bySlot.containsKey(slot)) {
                continue;
            }
            int port = allocatePort(usedPorts);
            if (port < 0) {
                log.error("no free worker port in range [{}, {}] for deployment {}",
                        properties.getOrchestrator().getWorkerPortMin(),
                        properties.getOrchestrator().getWorkerPortMax(), deploymentId);
                break;
            }
            usedPorts.add(port);
            String workerId = deploymentId + "-w" + slot;
            // Clean up any orphan row left behind by a previous failed stop.
            repository.findWorker(workerId).ifPresent(orphan -> {
                orchestrator.stop(workerId);
                repository.deleteWorker(workerId);
            });

            Instant now = Instant.now();
            String endpoint = "http://" + properties.getOrchestrator().getWorkerHost() + ":" + port;
            WorkerEntity created = new WorkerEntity(
                    workerId,
                    deploymentId,
                    deployment.modelId(),
                    deployment.modelVersion(),
                    "mock-" + workerId,
                    "127.0.0.1",
                    "local",
                    endpoint,
                    WorkerRegistration.STATE_STARTING,
                    "STARTING",
                    true,
                    effectiveMaxConcurrency(deployment),
                    effectiveQueueCapacity(deployment),
                    slot,
                    port,
                    null,
                    now,
                    now);
            repository.insertWorker(created);
            try {
                orchestrator.start(specFor(created, deployment));
            } catch (Exception e) {
                log.error("failed to start worker {}: {}", workerId, e.toString());
                repository.updateWorker(created.withState(WorkerRegistration.STATE_UNHEALTHY, "START_ERROR", now));
            }
        }

        // ---- Scale down / graceful drain ----
        for (WorkerEntity worker : current) {
            if (!worker.managed() || worker.slot() == null || worker.slot() < desired) {
                continue;
            }
            Instant now = Instant.now();
            if (!WorkerRegistration.STATE_DRAINING.equals(worker.state())) {
                repository.updateWorker(worker.withState(WorkerRegistration.STATE_DRAINING, "DRAINING", now));
                drainingSince.putIfAbsent(worker.workerId(), System.currentTimeMillis());
                log.info("draining worker {} (deployment {} scaled to {})",
                        worker.workerId(), deploymentId, desired);
                continue;
            }
            long since = drainingSince.computeIfAbsent(worker.workerId(), k -> System.currentTimeMillis());
            long elapsed = System.currentTimeMillis() - since;
            InflightInspector.Inflight inflight = inflightInspector.inflightState(worker.workerId());
            long drainTimeout = properties.getReconcile().getDrainTimeoutMs();
            long drainMaxWait = properties.getReconcile().getDrainMaxWaitMs();
            // Fail closed: only KNOWN_ZERO (or hitting the hard max wait) allows termination.
            boolean canStop = elapsed >= drainTimeout
                    && (inflight.safelyDrained() || elapsed >= drainMaxWait);
            if (inflight.state() == InflightInspector.DrainState.UNKNOWN) {
                Counter.builder("infermesh_drain_blocked_unknown_total")
                        .register(meterRegistry)
                        .increment();
            }
            if (canStop) {
                orchestrator.stop(worker.workerId());
                repository.deleteWorker(worker.workerId());
                drainingSince.remove(worker.workerId());
                lastRestartMillis.remove(worker.workerId());
                log.info("terminated drained worker {} (inflight={}, state={})",
                        worker.workerId(), inflight.count(), inflight.state());
            }
        }

        // ---- Health / liveness / readiness for active slots ----
        List<WorkerEntity> latest = repository.findWorkersByDeployment(deploymentId);
        for (WorkerEntity worker : latest) {
            if (!worker.managed() || worker.slot() == null || worker.slot() >= desired) {
                continue;
            }
            reconcileManagedWorker(worker, deployment);
        }

        // ---- Desired status ----
        List<WorkerEntity> after = repository.findWorkersByDeployment(deploymentId);
        long readyCount = after.stream()
                .filter(w -> WorkerRegistration.STATE_READY.equals(w.state()))
                .count();
        long activeCount = after.stream()
                .filter(w -> !WorkerRegistration.STATE_DRAINING.equals(w.state()))
                .count();
        String newStatus;
        if (desired == 0) {
            newStatus = activeCount == 0 ? "STOPPED" : "DEGRADED";
        } else if (readyCount >= desired) {
            newStatus = "RUNNING";
        } else if (readyCount > 0) {
            newStatus = "DEGRADED";
        } else {
            newStatus = "DEPLOYING";
        }
        if (!newStatus.equals(deployment.status())) {
            DeploymentEntity updated = deployment.withStatus(newStatus, Instant.now());
            repository.updateDeployment(updated);
            log.info("deployment {} status: {} -> {} (desired={}, ready={})",
                    deploymentId, deployment.status(), newStatus, desired, readyCount);
        }
    }

    private void reconcileManagedWorker(WorkerEntity worker, DeploymentEntity deployment) {
        Instant now = Instant.now();
        boolean alive = orchestrator.isAlive(worker.workerId());
        boolean healthy = alive && workerClient.isHealthy(worker.endpoint());

        if (healthy) {
            if (!WorkerRegistration.STATE_READY.equals(worker.state())) {
                WorkerEntity ready = worker.withStateAndHeartbeat(WorkerRegistration.STATE_READY, "HEALTHY", now);
                repository.updateWorker(ready);
                drainingSince.remove(worker.workerId());
                log.info("worker {} is READY at {}", worker.workerId(), worker.endpoint());
            } else if (worker.lastHeartbeat() == null
                    || now.toEpochMilli() - worker.lastHeartbeat().toEpochMilli() > 10_000) {
                repository.updateWorker(worker.withHeartbeat(now));
            }
            return;
        }

        if (!alive) {
            if (orchestrator.isEnabled()) {
                long lastRestart = lastRestartMillis.getOrDefault(worker.workerId(), 0L);
                if (now.toEpochMilli() - lastRestart > 3000) {
                    lastRestartMillis.put(worker.workerId(), now.toEpochMilli());
                    try {
                        orchestrator.stop(worker.workerId());
                        orchestrator.start(specFor(worker, deployment));
                        repository.updateWorker(worker.forRestart(WorkerRegistration.STATE_STARTING, "RESTARTING", now));
                        log.warn("worker {} process was not alive; restarted pid={}", worker.workerId(),
                                orchestrator.pid(worker.workerId()).orElse(null));
                        return;
                    } catch (Exception e) {
                        log.error("failed to restart worker {}: {}", worker.workerId(), e.toString());
                    }
                }
            }
            if (!WorkerRegistration.STATE_UNHEALTHY.equals(worker.state())) {
                repository.updateWorker(worker.withState(WorkerRegistration.STATE_UNHEALTHY, "PROCESS_DEAD", now));
                log.warn("worker {} process is dead; marked UNHEALTHY", worker.workerId());
            }
            return;
        }

        // Alive but not passing /health.
        long age = worker.createdAt() == null ? 0
                : now.toEpochMilli() - worker.createdAt().toEpochMilli();
        if (WorkerRegistration.STATE_STARTING.equals(worker.state())
                && age < properties.getOrchestrator().getStartupTimeoutMs()) {
            // Still loading; stay STARTING.
            return;
        }
        if (!WorkerRegistration.STATE_UNHEALTHY.equals(worker.state())) {
            repository.updateWorker(worker.withState(WorkerRegistration.STATE_UNHEALTHY, "UNHEALTHY", now));
            log.warn("worker {} is alive but failed /health; marked UNHEALTHY", worker.workerId());
        }
    }

    private void reconcileExternalWorkers() {
        Instant now = Instant.now();
        for (WorkerEntity worker : repository.findWorkers()) {
            if (worker.managed()) {
                continue;
            }
            boolean healthy = workerClient.isHealthy(worker.endpoint());
            String state = healthy ? WorkerRegistration.STATE_READY : WorkerRegistration.STATE_UNHEALTHY;
            String health = healthy ? "HEALTHY" : "UNHEALTHY";
            boolean stateChanged = !state.equals(worker.state());
            boolean heartbeatStale = worker.lastHeartbeat() == null
                    || now.toEpochMilli() - worker.lastHeartbeat().toEpochMilli() > 10_000;
            if (stateChanged || (healthy && heartbeatStale)) {
                WorkerEntity updated = stateChanged
                        ? worker.withStateAndHeartbeat(state, health, now)
                        : worker.withHeartbeat(now);
                repository.updateWorker(updated);
            }
        }
    }

    private WorkerRuntimeSpec specFor(WorkerEntity worker, DeploymentEntity deployment) {
        ControlPlaneProperties.Orchestrator orchestratorProps = properties.getOrchestrator();
        long ttftMs = deployment.ttftMs() != null && deployment.ttftMs() > 0
                ? deployment.ttftMs() : orchestratorProps.getDefaultTtftMs();
        double tps = deployment.tokensPerSecond() != null && deployment.tokensPerSecond() > 0
                ? deployment.tokensPerSecond() : orchestratorProps.getDefaultTokensPerSecond();
        return new WorkerRuntimeSpec(
                worker.workerId(),
                deployment.deploymentId(),
                worker.slot() == null ? 0 : worker.slot(),
                worker.port() == null ? orchestratorProps.getWorkerPortMin() : worker.port(),
                worker.endpoint(),
                worker.modelId(),
                worker.modelVersion(),
                ttftMs,
                tps,
                worker.maxConcurrency(),
                worker.queueCapacity(),
                orchestratorProps.getDefaultKvCacheBase());
    }

    private int effectiveMaxConcurrency(DeploymentEntity deployment) {
        return deployment.maxConcurrency() != null && deployment.maxConcurrency() > 0
                ? deployment.maxConcurrency()
                : properties.getOrchestrator().getDefaultMaxConcurrency();
    }

    private int effectiveQueueCapacity(DeploymentEntity deployment) {
        return deployment.queueCapacity() != null && deployment.queueCapacity() > 0
                ? deployment.queueCapacity()
                : properties.getOrchestrator().getDefaultQueueCapacity();
    }

    private int allocatePort(Set<Integer> usedPorts) {
        int min = properties.getOrchestrator().getWorkerPortMin();
        int max = properties.getOrchestrator().getWorkerPortMax();
        for (int port = min; port <= max; port++) {
            if (usedPorts.contains(port)) {
                continue;
            }
            if (isPortFree(port)) {
                return port;
            }
        }
        return -1;
    }

    private boolean isPortFree(int port) {
        try (ServerSocket socket = new ServerSocket()) {
            socket.setReuseAddress(true);
            socket.bind(new InetSocketAddress("127.0.0.1", port));
            return true;
        } catch (IOException e) {
            return false;
        }
    }
}
