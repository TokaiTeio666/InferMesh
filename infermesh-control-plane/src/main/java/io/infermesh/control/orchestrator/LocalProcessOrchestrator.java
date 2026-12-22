package io.infermesh.control.orchestrator;

import io.infermesh.control.config.ControlPlaneProperties;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Local development orchestrator: starts and stops infermesh-mock-worker as
 * child JVMs on the host. This plays the role Kubernetes plays in production,
 * and keeps the Deployment / Worker lifecycle API fully exercisable locally.
 */
@Component
public class LocalProcessOrchestrator implements WorkerOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(LocalProcessOrchestrator.class);

    private final ControlPlaneProperties properties;
    private final ConcurrentHashMap<String, Process> processes = new ConcurrentHashMap<>();

    public LocalProcessOrchestrator(ControlPlaneProperties properties) {
        this.properties = properties;
    }

    @Override
    public boolean isEnabled() {
        return "local".equalsIgnoreCase(properties.getOrchestrator().getMode());
    }

    @Override
    public String runtimeKind() {
        return "process";
    }

    /**
     * Local mode has no shared Deployment: each worker is an independent process,
     * so ensure() only starts processes that are missing. Reconciler still owns
     * port allocation and slot assignment for this runtime.
     */
    @Override
    public void ensure(String deploymentId, int desiredReplicas, WorkerRuntimeSpec spec) {
        if (isEnabled() && !isAlive(spec.workerId())) {
            start(spec);
        }
    }

    @Override
    public void drainAndRemove(String deploymentId, String workerId, WorkerRuntimeSpec spec) {
        stop(workerId);
    }

    @Override
    public void removeDeployment(String deploymentId) {
        processes.keySet().stream()
                .filter(id -> id.startsWith(deploymentId + "-w"))
                .toList()
                .forEach(this::stop);
    }

    @Override
    public Optional<WorkerRuntimeStatus> status(String workerId) {
        Process process = processes.get(workerId);
        if (process == null) {
            return Optional.empty();
        }
        return Optional.of(WorkerRuntimeStatus.ofProcess(workerId, process.isAlive(), process.pid()));
    }

    public boolean isAlive(String workerId) {
        Process process = processes.get(workerId);
        return process != null && process.isAlive();
    }

    public Optional<Long> pid(String workerId) {
        Process process = processes.get(workerId);
        return process == null ? Optional.empty() : Optional.of(process.pid());
    }

    public void start(WorkerRuntimeSpec spec) {
        if (!isEnabled()) {
            log.debug("orchestrator mode is '{}'; not spawning process for {}",
                    properties.getOrchestrator().getMode(), spec.workerId());
            return;
        }
        Process existing = processes.get(spec.workerId());
        if (existing != null && existing.isAlive()) {
            log.debug("process for {} already alive (pid={})", spec.workerId(), existing.pid());
            return;
        }
        Path jar = Path.of(properties.getOrchestrator().getWorkerJar()).toAbsolutePath().normalize();
        if (!Files.isRegularFile(jar)) {
            throw new IllegalStateException("worker jar not found: " + jar
                    + " (build infermesh-mock-worker first or set INFERMESH_WORKER_JAR)");
        }
        List<String> command = new ArrayList<>();
        command.add(javaExecutable());
        command.add("-Xmx256m");
        command.add("-jar");
        command.add(jar.toString());
        command.add("--server.port=" + spec.port());
        command.add("--infermesh.worker.id=" + spec.workerId());
        command.add("--infermesh.worker.model-name=" + spec.model());
        command.add("--infermesh.worker.ttft-ms=" + spec.ttftMs());
        command.add("--infermesh.worker.tokens-per-second=" + spec.tokensPerSecond());
        command.add("--infermesh.worker.max-concurrency=" + spec.maxConcurrency());
        command.add("--infermesh.worker.queue-capacity=" + spec.queueCapacity());
        command.add("--infermesh.worker.kv-cache-base=" + spec.kvCacheBase());

        try {
            Path logDir = Path.of(properties.getOrchestrator().getLogDir()).toAbsolutePath().normalize();
            Files.createDirectories(logDir);
            Path logFile = logDir.resolve(spec.workerId() + ".log");
            ProcessBuilder builder = new ProcessBuilder(command);
            builder.directory(new File(System.getProperty("user.dir")));
            builder.redirectErrorStream(true);
            builder.redirectOutput(ProcessBuilder.Redirect.appendTo(logFile.toFile()));
            Process process = builder.start();
            processes.put(spec.workerId(), process);
            log.info("started mock worker {} pid={} port={} model={} log={}",
                    spec.workerId(), process.pid(), spec.port(), spec.model(), logFile);
        } catch (IOException e) {
            throw new IllegalStateException("failed to start mock worker " + spec.workerId() + ": " + e.getMessage(), e);
        }
    }

    public Long pidOrNull(String workerId) {
        Process process = processes.get(workerId);
        return process == null ? null : process.pid();
    }

    public void stop(String workerId) {
        Process process = processes.remove(workerId);
        if (process == null) {
            return;
        }
        process.destroy();
        try {
            if (!process.waitFor(Math.max(500, properties.getOrchestrator().getStopTimeoutMs()), TimeUnit.MILLISECONDS)) {
                process.destroyForcibly();
                process.waitFor(3, TimeUnit.SECONDS);
            }
            log.info("stopped mock worker {} pid={}", workerId, process.pid());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            process.destroyForcibly();
        }
    }

    @PreDestroy
    public void shutdown() {
        if (!processes.isEmpty()) {
            log.info("stopping {} managed mock worker process(es)", processes.size());
        }
        for (String workerId : List.copyOf(processes.keySet())) {
            stop(workerId);
        }
    }

    private String javaExecutable() {
        String configured = properties.getOrchestrator().getJavaExecutable();
        if (configured != null && !configured.isBlank()) {
            return configured;
        }
        String executable = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win")
                ? "java.exe" : "java";
        return Path.of(System.getProperty("java.home"), "bin", executable).toString();
    }
}
