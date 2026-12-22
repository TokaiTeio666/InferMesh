package io.infermesh.control.manage;

import io.infermesh.common.WorkerRegistration;
import io.infermesh.control.api.CreateModelRequest;
import io.infermesh.control.api.DeployRequest;
import io.infermesh.control.api.RegisterWorkerRequest;
import io.infermesh.control.config.ControlPlaneProperties;
import io.infermesh.control.orchestrator.InflightInspector;
import io.infermesh.control.orchestrator.LocalProcessOrchestrator;
import io.infermesh.control.reconcile.Reconciler;
import io.infermesh.control.registry.DeploymentEntity;
import io.infermesh.control.registry.ModelEntity;
import io.infermesh.control.registry.ModelVersionEntity;
import io.infermesh.control.registry.RegistryRepository;
import io.infermesh.control.registry.WorkerEntity;
import io.infermesh.control.registry.WorkerRegistryPublisher;
import io.infermesh.control.support.ApiException;
import io.infermesh.control.support.WorkerClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

@Service
public class ModelManagementService {

    private static final Logger log = LoggerFactory.getLogger(ModelManagementService.class);
    private static final Pattern ID_PATTERN = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,63}");
    private static final Pattern VERSION_PATTERN = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,31}");

    private final RegistryRepository repository;
    private final LocalProcessOrchestrator orchestrator;
    private final WorkerRegistryPublisher publisher;
    private final InflightInspector inflightInspector;
    private final WorkerClient workerClient;
    private final Reconciler reconciler;
    private final ControlPlaneProperties properties;

    public ModelManagementService(RegistryRepository repository,
                                  LocalProcessOrchestrator orchestrator,
                                  WorkerRegistryPublisher publisher,
                                  InflightInspector inflightInspector,
                                  WorkerClient workerClient,
                                  Reconciler reconciler,
                                  ControlPlaneProperties properties) {
        this.repository = repository;
        this.orchestrator = orchestrator;
        this.publisher = publisher;
        this.inflightInspector = inflightInspector;
        this.workerClient = workerClient;
        this.reconciler = reconciler;
        this.properties = properties;
    }

    // ------------------------------------------------------------------
    // Models and versions
    // ------------------------------------------------------------------

    public Map<String, Object> registerModel(CreateModelRequest request) {
        if (request == null) {
            throw ApiException.badRequest("invalid_request", "Request body is required");
        }
        String modelId = trim(request.modelId());
        if (modelId == null || !ID_PATTERN.matcher(modelId).matches()) {
            throw ApiException.badRequest("invalid_model_id",
                    "modelId is required and may contain letters, digits, '.', '_' and '-' (max 64 chars)");
        }
        if (repository.findModel(modelId).isPresent()) {
            throw ApiException.conflict("model_already_exists", "Model '" + modelId + "' already exists");
        }
        String modelName = trim(request.modelName());
        if (modelName == null) {
            modelName = modelId;
        }
        String version = trim(request.version());
        if (version == null) {
            version = "v1";
        }
        if (!VERSION_PATTERN.matcher(version).matches()) {
            throw ApiException.badRequest("invalid_version", "Invalid model version '" + version + "'");
        }
        String modelPath = trim(request.modelPath());
        if (modelPath == null) {
            modelPath = "/models/" + modelId;
        }
        String engine = trim(request.engine());
        if (engine == null) {
            engine = "vllm";
        }
        int maxModelLen = request.maxModelLen() == null ? 8192 : request.maxModelLen();
        if (maxModelLen <= 0) {
            throw ApiException.badRequest("invalid_max_model_len", "maxModelLen must be positive");
        }

        Instant now = Instant.now();
        repository.insertModel(new ModelEntity(modelId, modelName, request.description(), now, now));
        repository.insertModelVersion(new ModelVersionEntity(
                null, modelId, version, modelPath, engine, trim(request.quantization()),
                maxModelLen, now));
        log.info("registered model {} version {} (engine={})", modelId, version, engine);
        return getModelDetail(modelId);
    }

    public List<Map<String, Object>> listModels() {
        List<Map<String, Object>> result = new ArrayList<>();
        for (ModelEntity model : repository.findModels()) {
            result.add(getModelDetail(model.modelId()));
        }
        return result;
    }

    public Map<String, Object> getModelDetail(String modelId) {
        ModelEntity model = repository.findModel(modelId)
                .orElseThrow(() -> ApiException.notFound("model_not_found", "Model '" + modelId + "' does not exist"));
        List<ModelVersionEntity> versions = repository.findVersions(modelId);
        DeploymentEntity deployment = repository.findDeploymentByModelId(modelId).orElse(null);
        List<WorkerEntity> workers = repository.findWorkersByModel(modelId);

        Map<String, Object> body = new LinkedHashMap<>();
        Map<String, Object> modelView = new LinkedHashMap<>();
        modelView.put("modelId", model.modelId());
        modelView.put("modelName", model.modelName());
        modelView.put("description", model.description());
        modelView.put("createdAtMillis", millis(model.createdAt()));
        modelView.put("updatedAtMillis", millis(model.updatedAt()));
        body.put("model", modelView);

        List<Map<String, Object>> versionViews = new ArrayList<>();
        for (ModelVersionEntity version : versions) {
            Map<String, Object> v = new LinkedHashMap<>();
            v.put("version", version.version());
            v.put("modelPath", version.modelPath());
            v.put("engine", version.engine());
            v.put("quantization", version.quantization());
            v.put("maxModelLen", version.maxModelLen());
            v.put("createdAtMillis", millis(version.createdAt()));
            versionViews.add(v);
        }
        body.put("versions", versionViews);
        body.put("deployment", deployment == null ? null : deploymentView(deployment, workers));
        body.put("workers", workerViews(workers));
        return body;
    }

    public List<Map<String, Object>> getModelWorkers(String modelId) {
        if (repository.findModel(modelId).isEmpty()) {
            throw ApiException.notFound("model_not_found", "Model '" + modelId + "' does not exist");
        }
        return workerViews(repository.findWorkersByModel(modelId));
    }

    // ------------------------------------------------------------------
    // Deployments and scaling
    // ------------------------------------------------------------------

    public Map<String, Object> deployModel(String modelId, DeployRequest request) {
        ModelEntity model = repository.findModel(modelId)
                .orElseThrow(() -> ApiException.notFound("model_not_found", "Model '" + modelId + "' does not exist"));
        DeployRequest req = request == null
                ? new DeployRequest(null, null, null, null, null, null, null, null, null, null)
                : request;

        DeploymentEntity existing = repository.findDeploymentByModelId(modelId).orElse(null);
        String version = resolveVersion(modelId, req.version(), existing);
        int replicas = req.replicas() != null ? req.replicas()
                : (existing != null ? existing.desiredReplicas() : 1);
        if (replicas < 0) {
            throw ApiException.badRequest("invalid_replicas", "replicas must be >= 0");
        }
        boolean autoscaling = req.autoscalingEnabled() != null ? req.autoscalingEnabled()
                : (existing != null && existing.autoscalingEnabled());
        int minReplicas = req.minReplicas() != null ? req.minReplicas()
                : (existing != null ? existing.minReplicas() : Math.min(1, replicas));
        int maxReplicas = req.maxReplicas() != null ? req.maxReplicas()
                : (existing != null ? existing.maxReplicas() : Math.max(replicas, 5));
        if (minReplicas < 0 || maxReplicas < 1 || minReplicas > maxReplicas) {
            throw ApiException.badRequest("invalid_replica_bounds",
                    "minReplicas must be >= 0, maxReplicas >= 1 and minReplicas <= maxReplicas");
        }
        if (replicas < minReplicas || replicas > maxReplicas) {
            throw ApiException.badRequest("replicas_out_of_bounds",
                    "replicas must be between minReplicas (" + minReplicas + ") and maxReplicas (" + maxReplicas + ")");
        }
        int gpuCount = req.gpuCount() != null ? req.gpuCount()
                : (existing != null ? existing.gpuCount() : 1);
        if (gpuCount <= 0) {
            throw ApiException.badRequest("invalid_gpu_count", "gpuCount must be positive");
        }
        Long ttftMs = req.ttftMs() != null ? req.ttftMs() : (existing != null ? existing.ttftMs() : null);
        Double tps = req.tokensPerSecond() != null ? req.tokensPerSecond()
                : (existing != null ? existing.tokensPerSecond() : null);
        Integer maxConcurrency = req.maxConcurrency() != null ? req.maxConcurrency()
                : (existing != null ? existing.maxConcurrency() : null);
        Integer queueCapacity = req.queueCapacity() != null ? req.queueCapacity()
                : (existing != null ? existing.queueCapacity() : null);
        validateWorkerProfile(ttftMs, tps, maxConcurrency, queueCapacity);

        Instant now = Instant.now();
        DeploymentEntity saved;
        if (existing == null) {
            String deploymentId = "dep-" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
            saved = new DeploymentEntity(deploymentId, model.modelId(), version, replicas, gpuCount,
                    replicas == 0 ? "STOPPED" : "DEPLOYING", autoscaling, minReplicas, maxReplicas,
                    ttftMs, tps, maxConcurrency, queueCapacity, now, now);
            repository.insertDeployment(saved);
            log.info("created deployment {} for model {} (version={}, replicas={})",
                    deploymentId, modelId, version, replicas);
        } else {
            if (!existing.modelVersion().equals(version) && !repository.findWorkersByDeployment(existing.deploymentId()).isEmpty()) {
                throw ApiException.conflict("version_change_not_supported",
                        "Deployment already uses version '" + existing.modelVersion()
                                + "'. Delete and redeploy to change versions.");
            }
            saved = new DeploymentEntity(existing.deploymentId(), modelId, version, replicas, gpuCount,
                    existing.status(), autoscaling, minReplicas, maxReplicas,
                    ttftMs, tps, maxConcurrency, queueCapacity, existing.createdAt(), now);
            repository.updateDeployment(saved);
            log.info("updated deployment {} for model {} (replicas={}, autoscaling={})",
                    saved.deploymentId(), modelId, replicas, autoscaling);
        }
        reconciler.triggerAsync();
        return deploymentView(saved, repository.findWorkersByDeployment(saved.deploymentId()));
    }

    public Map<String, Object> scaleModel(String modelId, Integer replicas) {
        if (replicas == null) {
            throw ApiException.badRequest("invalid_replicas", "replicas is required");
        }
        if (replicas < 0) {
            throw ApiException.badRequest("invalid_replicas", "replicas must be >= 0");
        }
        DeploymentEntity deployment = repository.findDeploymentByModelId(modelId)
                .orElseThrow(() -> ApiException.notFound("deployment_not_found",
                        "Model '" + modelId + "' has no active deployment; deploy it first"));
        if (deployment.autoscalingEnabled()
                && (replicas < deployment.minReplicas() || replicas > deployment.maxReplicas())) {
            throw ApiException.badRequest("replicas_out_of_bounds",
                    "Autoscaling bounds are [" + deployment.minReplicas() + ", " + deployment.maxReplicas() + "]");
        }
        DeploymentEntity updated = deployment.withDesiredReplicas(replicas, Instant.now());
        repository.updateDeployment(updated);
        log.info("scaled deployment {} ({}): {} -> {}",
                deployment.deploymentId(), modelId, deployment.desiredReplicas(), replicas);
        reconciler.triggerAsync();
        return deploymentView(updated, repository.findWorkersByDeployment(updated.deploymentId()));
    }

    public List<Map<String, Object>> listDeployments() {
        List<Map<String, Object>> result = new ArrayList<>();
        for (DeploymentEntity deployment : repository.findDeployments()) {
            result.add(deploymentView(deployment, repository.findWorkersByDeployment(deployment.deploymentId())));
        }
        return result;
    }

    public Map<String, Object> getDeployment(String deploymentId) {
        DeploymentEntity deployment = repository.findDeploymentById(deploymentId)
                .orElseThrow(() -> ApiException.notFound("deployment_not_found",
                        "Deployment '" + deploymentId + "' does not exist"));
        return deploymentView(deployment, repository.findWorkersByDeployment(deploymentId));
    }

    // ------------------------------------------------------------------
    // Deletion
    // ------------------------------------------------------------------

    public Map<String, Object> deleteModel(String modelId) {
        ModelEntity model = repository.findModel(modelId)
                .orElseThrow(() -> ApiException.notFound("model_not_found", "Model '" + modelId + "' does not exist"));
        DeploymentEntity deployment = repository.findDeploymentByModelId(modelId).orElse(null);
        List<WorkerEntity> workers = repository.findWorkersByModel(modelId);
        Instant now = Instant.now();

        for (WorkerEntity worker : workers) {
            if (!WorkerRegistration.STATE_DRAINING.equals(worker.state())) {
                repository.updateWorker(worker.withState(WorkerRegistration.STATE_DRAINING, "DRAINING", now));
            }
        }
        if (deployment != null) {
            repository.updateDeployment(deployment.withStatus("DELETING", now));
        }
        publisher.publish(repository.findWorkers());

        // Give in-flight leases a brief grace period to drain.
        long deadline = System.currentTimeMillis()
                + Math.min(properties.getReconcile().getDrainTimeoutMs(), 2000);
        while (System.currentTimeMillis() < deadline) {
            boolean inflight = workers.stream()
                    .anyMatch(w -> inflightInspector.inflight(w.workerId()).orElse(0) > 0);
            if (!inflight) {
                break;
            }
            sleepQuietly(100);
        }

        for (WorkerEntity worker : workers) {
            if (worker.managed()) {
                orchestrator.stop(worker.workerId());
            }
            repository.deleteWorker(worker.workerId());
        }
        repository.deleteWorkersByModel(modelId);
        if (deployment != null) {
            repository.deleteDeployment(deployment.deploymentId());
        }
        repository.deleteModelVersions(modelId);
        repository.deleteModel(modelId);
        publisher.publish(repository.findWorkers());

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("deleted", true);
        result.put("modelId", modelId);
        result.put("removedWorkers", workers.size());
        log.info("deleted model {} and {} worker(s)", modelId, workers.size());
        return result;
    }

    // ------------------------------------------------------------------
    // External / static worker registration
    // ------------------------------------------------------------------

    public Map<String, Object> registerWorker(RegisterWorkerRequest request) {
        if (request == null) {
            throw ApiException.badRequest("invalid_request", "Request body is required");
        }
        String id = trim(request.id());
        if (id == null || !Pattern.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,95}", id)) {
            throw ApiException.badRequest("invalid_worker_id", "worker id is required");
        }
        String url = trim(request.url());
        if (url == null) {
            throw ApiException.badRequest("invalid_worker_url", "url is required");
        }
        url = normalizeUrl(url);
        String model = trim(request.model());
        if (model == null) {
            throw ApiException.badRequest("invalid_worker_model", "model is required");
        }
        String version = trim(request.modelVersion());
        if (version == null) {
            version = "v1";
        }
        if (repository.findWorker(id).isPresent()) {
            throw ApiException.conflict("worker_already_exists", "Worker '" + id + "' already exists");
        }
        int maxConcurrency = request.maxConcurrency() != null && request.maxConcurrency() > 0
                ? request.maxConcurrency() : properties.getOrchestrator().getDefaultMaxConcurrency();
        int queueCapacity = request.queueCapacity() != null && request.queueCapacity() > 0
                ? request.queueCapacity() : properties.getOrchestrator().getDefaultQueueCapacity();

        boolean healthy = workerClient.isHealthy(url);
        Instant now = Instant.now();
        WorkerEntity worker = new WorkerEntity(
                id, null, model, version, "external-" + id, null, "external", url,
                healthy ? WorkerRegistration.STATE_READY : WorkerRegistration.STATE_UNHEALTHY,
                healthy ? "HEALTHY" : "UNHEALTHY",
                false, maxConcurrency, queueCapacity, null, null,
                healthy ? now : null, now, now);
        repository.insertWorker(worker);
        publisher.publish(repository.findWorkers());
        log.info("registered external worker {} at {} (model={}, healthy={})", id, url, model, healthy);
        return workerView(worker);
    }

    public Map<String, Object> removeWorker(String workerId) {
        WorkerEntity worker = repository.findWorker(workerId)
                .orElseThrow(() -> ApiException.notFound("worker_not_found",
                        "Worker '" + workerId + "' does not exist"));
        Instant now = Instant.now();
        if (worker.managed()) {
            repository.updateWorker(worker.withState(WorkerRegistration.STATE_DRAINING, "DRAINING", now));
            publisher.publish(repository.findWorkers());
            sleepQuietly(Math.min(500, properties.getReconcile().getDrainTimeoutMs()));
            orchestrator.stop(workerId);
        } else {
            repository.updateWorker(worker.withState(WorkerRegistration.STATE_TERMINATED, "TERMINATED", now));
            publisher.publish(repository.findWorkers());
        }
        repository.deleteWorker(workerId);
        publisher.publish(repository.findWorkers());
        log.info("removed worker {}", workerId);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("deleted", true);
        result.put("workerId", workerId);
        return result;
    }

    public List<Map<String, Object>> listWorkers() {
        return workerViews(repository.findWorkers());
    }

    // ------------------------------------------------------------------
    // Views
    // ------------------------------------------------------------------

    private Map<String, Object> deploymentView(DeploymentEntity deployment, List<WorkerEntity> workers) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("deploymentId", deployment.deploymentId());
        view.put("modelId", deployment.modelId());
        view.put("modelVersion", deployment.modelVersion());
        view.put("desiredReplicas", deployment.desiredReplicas());
        view.put("gpuCount", deployment.gpuCount());
        view.put("status", deployment.status());
        view.put("autoscalingEnabled", deployment.autoscalingEnabled());
        view.put("minReplicas", deployment.minReplicas());
        view.put("maxReplicas", deployment.maxReplicas());
        Map<String, Object> profile = new LinkedHashMap<>();
        profile.put("ttftMs", deployment.ttftMs());
        profile.put("tokensPerSecond", deployment.tokensPerSecond());
        profile.put("maxConcurrency", deployment.maxConcurrency());
        profile.put("queueCapacity", deployment.queueCapacity());
        view.put("workerProfile", profile);
        long ready = workers.stream().filter(w -> WorkerRegistration.STATE_READY.equals(w.state())).count();
        long starting = workers.stream().filter(w -> WorkerRegistration.STATE_STARTING.equals(w.state())).count();
        long draining = workers.stream().filter(w -> WorkerRegistration.STATE_DRAINING.equals(w.state())).count();
        long unhealthy = workers.stream().filter(w -> WorkerRegistration.STATE_UNHEALTHY.equals(w.state())).count();
        view.put("readyReplicas", ready);
        view.put("startingReplicas", starting);
        view.put("drainingReplicas", draining);
        view.put("unhealthyReplicas", unhealthy);
        view.put("createdAtMillis", millis(deployment.createdAt()));
        view.put("updatedAtMillis", millis(deployment.updatedAt()));
        return view;
    }

    private List<Map<String, Object>> workerViews(List<WorkerEntity> workers) {
        List<Map<String, Object>> views = new ArrayList<>();
        for (WorkerEntity worker : workers) {
            views.add(workerView(worker));
        }
        return views;
    }

    private Map<String, Object> workerView(WorkerEntity worker) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("workerId", worker.workerId());
        view.put("deploymentId", worker.deploymentId());
        view.put("modelId", worker.modelId());
        view.put("modelVersion", worker.modelVersion());
        view.put("endpoint", worker.endpoint());
        view.put("state", worker.state());
        view.put("healthStatus", worker.healthStatus());
        view.put("managed", worker.managed());
        view.put("maxConcurrency", worker.maxConcurrency());
        view.put("queueCapacity", worker.queueCapacity());
        view.put("slot", worker.slot());
        view.put("port", worker.port());
        view.put("nodeName", worker.nodeName());
        view.put("pid", worker.managed() ? orchestrator.pid(worker.workerId()).orElse(null) : null);
        view.put("lastHeartbeatMillis", millis(worker.lastHeartbeat()));
        view.put("createdAtMillis", millis(worker.createdAt()));
        view.put("updatedAtMillis", millis(worker.updatedAt()));
        return view;
    }

    // ------------------------------------------------------------------
    // Validation helpers
    // ------------------------------------------------------------------

    private String resolveVersion(String modelId, String requested, DeploymentEntity existing) {
        String wanted = trim(requested);
        if (wanted == null && existing != null) {
            wanted = existing.modelVersion();
        }
        if (wanted != null) {
            final String version = wanted;
            return repository.findVersion(modelId, version)
                    .map(ModelVersionEntity::version)
                    .orElseThrow(() -> ApiException.notFound("version_not_found",
                            "Model '" + modelId + "' has no version '" + version + "'"));
        }
        return repository.findLatestVersion(modelId)
                .map(ModelVersionEntity::version)
                .orElseThrow(() -> ApiException.notFound("version_not_found",
                        "Model '" + modelId + "' has no versions"));
    }

    private void validateWorkerProfile(Long ttftMs, Double tps, Integer maxConcurrency, Integer queueCapacity) {
        if (ttftMs != null && ttftMs < 0) {
            throw ApiException.badRequest("invalid_ttft", "ttftMs must be >= 0");
        }
        if (tps != null && tps <= 0) {
            throw ApiException.badRequest("invalid_tokens_per_second", "tokensPerSecond must be > 0");
        }
        if (maxConcurrency != null && maxConcurrency <= 0) {
            throw ApiException.badRequest("invalid_max_concurrency", "maxConcurrency must be > 0");
        }
        if (queueCapacity != null && queueCapacity <= 0) {
            throw ApiException.badRequest("invalid_queue_capacity", "queueCapacity must be > 0");
        }
    }

    private static String trim(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private static String normalizeUrl(String raw) {
        try {
            URI uri = URI.create(raw);
            if (uri.getScheme() == null || uri.getHost() == null) {
                throw ApiException.badRequest("invalid_worker_url", "url must be an absolute http(s) URL");
            }
            String scheme = uri.getScheme().toLowerCase();
            if (!scheme.equals("http") && !scheme.equals("https")) {
                throw ApiException.badRequest("invalid_worker_url", "url must use http or https");
            }
            String normalized = raw.endsWith("/") ? raw.substring(0, raw.length() - 1) : raw;
            return normalized;
        } catch (IllegalArgumentException e) {
            throw ApiException.badRequest("invalid_worker_url", "Invalid url: " + raw);
        }
    }

    private static Long millis(Instant instant) {
        return instant == null ? null : instant.toEpochMilli();
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(Math.max(0, millis));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
