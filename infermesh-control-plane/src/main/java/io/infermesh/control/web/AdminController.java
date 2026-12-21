package io.infermesh.control.web;

import io.infermesh.control.api.CreateModelRequest;
import io.infermesh.control.api.DeployRequest;
import io.infermesh.control.api.RegisterWorkerRequest;
import io.infermesh.control.api.ScaleRequest;
import io.infermesh.control.autoscaling.Autoscaler;
import io.infermesh.control.config.ControlPlaneProperties;
import io.infermesh.control.manage.ModelManagementService;
import io.infermesh.control.registry.RegistryRepository;
import io.infermesh.control.registry.WorkerEntity;
import io.infermesh.control.registry.WorkerRegistryPublisher;
import io.infermesh.control.support.GatewayClient;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/admin")
public class AdminController {

    private final ModelManagementService managementService;
    private final Autoscaler autoscaler;
    private final RegistryRepository repository;
    private final WorkerRegistryPublisher publisher;
    private final GatewayClient gatewayClient;
    private final ControlPlaneProperties properties;

    public AdminController(ModelManagementService managementService,
                           Autoscaler autoscaler,
                           RegistryRepository repository,
                           WorkerRegistryPublisher publisher,
                           GatewayClient gatewayClient,
                           ControlPlaneProperties properties) {
        this.managementService = managementService;
        this.autoscaler = autoscaler;
        this.repository = repository;
        this.publisher = publisher;
        this.gatewayClient = gatewayClient;
        this.properties = properties;
    }

    // ------------------------------------------------------------------
    // Models
    // ------------------------------------------------------------------

    @PostMapping("/models")
    public ResponseEntity<Map<String, Object>> createModel(@RequestBody CreateModelRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(managementService.registerModel(request));
    }

    @GetMapping("/models")
    public List<Map<String, Object>> listModels() {
        return managementService.listModels();
    }

    @GetMapping("/models/{modelId}")
    public Map<String, Object> getModel(@PathVariable String modelId) {
        return managementService.getModelDetail(modelId);
    }

    @PostMapping("/models/{modelId}/deploy")
    public Map<String, Object> deployModel(@PathVariable String modelId,
                                           @RequestBody(required = false) DeployRequest request) {
        return managementService.deployModel(modelId, request);
    }

    @PostMapping("/models/{modelId}/scale")
    public Map<String, Object> scaleModel(@PathVariable String modelId,
                                          @RequestParam(value = "replicas", required = false) Integer replicasParam,
                                          @RequestBody(required = false) ScaleRequest request) {
        Integer replicas = request != null && request.replicas() != null ? request.replicas() : replicasParam;
        return managementService.scaleModel(modelId, replicas);
    }

    @PatchMapping("/models/{modelId}/scale")
    public Map<String, Object> patchScaleModel(@PathVariable String modelId,
                                               @RequestParam(value = "replicas", required = false) Integer replicasParam,
                                               @RequestBody(required = false) ScaleRequest request) {
        Integer replicas = request != null && request.replicas() != null ? request.replicas() : replicasParam;
        return managementService.scaleModel(modelId, replicas);
    }

    @GetMapping("/models/{modelId}/workers")
    public List<Map<String, Object>> getModelWorkers(@PathVariable String modelId) {
        return managementService.getModelWorkers(modelId);
    }

    @DeleteMapping("/models/{modelId}")
    public Map<String, Object> deleteModel(@PathVariable String modelId) {
        return managementService.deleteModel(modelId);
    }

    // ------------------------------------------------------------------
    // Deployments & workers
    // ------------------------------------------------------------------

    @GetMapping("/deployments")
    public List<Map<String, Object>> listDeployments() {
        return managementService.listDeployments();
    }

    @GetMapping("/deployments/{deploymentId}")
    public Map<String, Object> getDeployment(@PathVariable String deploymentId) {
        return managementService.getDeployment(deploymentId);
    }

    @GetMapping("/workers")
    public List<Map<String, Object>> listWorkers() {
        return managementService.listWorkers();
    }

    @PostMapping("/workers")
    public ResponseEntity<Map<String, Object>> registerWorker(@RequestBody RegisterWorkerRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(managementService.registerWorker(request));
    }

    @DeleteMapping("/workers/{workerId}")
    public Map<String, Object> removeWorker(@PathVariable String workerId) {
        return managementService.removeWorker(workerId);
    }

    // ------------------------------------------------------------------
    // Autoscaling & status
    // ------------------------------------------------------------------

    @GetMapping("/autoscaling/status")
    public Map<String, Object> autoscalingStatus() {
        return autoscaler.status();
    }

    @PostMapping("/autoscaling/evaluate")
    public Map<String, Object> evaluateAutoscaling() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("evaluations", autoscaler.evaluateAll());
        return body;
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        List<WorkerEntity> workers = repository.findWorkers();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("service", "infermesh-control-plane");
        body.put("instanceId", properties.getInstanceId());
        body.put("orchestratorMode", properties.getOrchestrator().getMode());
        body.put("redisAvailable", publisher.redisAvailable());
        body.put("publishedWorkers", publisher.publishedWorkers());
        body.put("lastRegistryPublishMillis", publisher.lastPublishMillis());
        body.put("models", repository.findModels().size());
        body.put("deployments", repository.findDeployments().size());
        body.put("workers", workers.size());
        body.put("readyWorkers", workers.stream().filter(w -> "READY".equals(w.state())).count());
        body.put("autoscaling", autoscaler.status());
        return body;
    }

    // ------------------------------------------------------------------
    // Gateway live-state proxy for the dashboard
    // ------------------------------------------------------------------

    @GetMapping("/gateway/workers")
    public ResponseEntity<String> gatewayWorkers() {
        return proxyGet("/internal/workers");
    }

    @GetMapping("/gateway/scheduler")
    public ResponseEntity<String> gatewayScheduler() {
        return proxyGet("/internal/scheduler/status");
    }

    @PostMapping("/gateway/strategy")
    public ResponseEntity<String> gatewayStrategy(@RequestParam("strategy") String strategy) {
        String encoded;
        try {
            encoded = java.net.URLEncoder.encode(strategy, java.nio.charset.StandardCharsets.UTF_8);
        } catch (Exception e) {
            encoded = strategy.replaceAll("[^a-zA-Z0-9_-]", "");
        }
        return gatewayClient.post("/internal/scheduler/strategy?strategy=" + encoded, null)
                .map(json -> ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(json))
                .orElseGet(() -> ResponseEntity.status(HttpStatus.BAD_GATEWAY)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body("{\"error\":{\"message\":\"gateway is unavailable\",\"code\":\"gateway_unavailable\"}}"));
    }

    private ResponseEntity<String> proxyGet(String path) {
        return gatewayClient.get(path)
                .map(json -> ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(json))
                .orElseGet(() -> ResponseEntity.status(HttpStatus.BAD_GATEWAY)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body("{\"error\":{\"message\":\"gateway is unavailable\",\"code\":\"gateway_unavailable\"}}"));
    }
}
