package io.infermesh.control.registry;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Repository
public class RegistryRepository {

    private final JdbcTemplate jdbc;

    public RegistryRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    private static Timestamp ts(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp value = rs.getTimestamp(column);
        return value == null ? null : value.toInstant();
    }

    private static final RowMapper<ModelEntity> MODEL_MAPPER = (rs, rowNum) -> new ModelEntity(
            rs.getString("model_id"),
            rs.getString("model_name"),
            rs.getString("description"),
            instant(rs, "created_at"),
            instant(rs, "updated_at"));

    private static final RowMapper<ModelVersionEntity> VERSION_MAPPER = (rs, rowNum) -> new ModelVersionEntity(
            rs.getLong("id"),
            rs.getString("model_id"),
            rs.getString("version"),
            rs.getString("model_path"),
            rs.getString("engine"),
            rs.getString("quantization"),
            (Integer) rs.getObject("max_model_len"),
            instant(rs, "created_at"));

    private static final RowMapper<DeploymentEntity> DEPLOYMENT_MAPPER = (rs, rowNum) -> new DeploymentEntity(
            rs.getString("deployment_id"),
            rs.getString("model_id"),
            rs.getString("model_version"),
            rs.getInt("desired_replicas"),
            rs.getInt("gpu_count"),
            rs.getString("status"),
            rs.getBoolean("autoscaling_enabled"),
            rs.getInt("min_replicas"),
            rs.getInt("max_replicas"),
            rs.getObject("ttft_ms") == null ? null : rs.getLong("ttft_ms"),
            rs.getObject("tokens_per_second") == null ? null : rs.getDouble("tokens_per_second"),
            (Integer) rs.getObject("max_concurrency"),
            (Integer) rs.getObject("queue_capacity"),
            instant(rs, "created_at"),
            instant(rs, "updated_at"));

    private static final RowMapper<WorkerEntity> WORKER_MAPPER = (rs, rowNum) -> new WorkerEntity(
            rs.getString("worker_id"),
            rs.getString("deployment_id"),
            rs.getString("model_id"),
            rs.getString("model_version"),
            rs.getString("pod_name"),
            rs.getString("pod_ip"),
            rs.getString("node_name"),
            rs.getString("endpoint"),
            rs.getString("state"),
            rs.getString("health_status"),
            rs.getBoolean("managed"),
            rs.getInt("max_concurrency"),
            rs.getInt("queue_capacity"),
            (Integer) rs.getObject("slot"),
            (Integer) rs.getObject("port"),
            instant(rs, "last_heartbeat"),
            instant(rs, "created_at"),
            instant(rs, "updated_at"));

    // ------------------------------------------------------------------
    // Models
    // ------------------------------------------------------------------

    public void insertModel(ModelEntity model) {
        jdbc.update("INSERT INTO model (model_id, model_name, description, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                model.modelId(), model.modelName(), model.description(),
                ts(model.createdAt()), ts(model.updatedAt()));
    }

    public void updateModel(ModelEntity model) {
        jdbc.update("UPDATE model SET model_name = ?, description = ?, updated_at = ? WHERE model_id = ?",
                model.modelName(), model.description(), ts(model.updatedAt()), model.modelId());
    }

    public Optional<ModelEntity> findModel(String modelId) {
        List<ModelEntity> rows = jdbc.query("SELECT * FROM model WHERE model_id = ?", MODEL_MAPPER, modelId);
        return rows.stream().findFirst();
    }

    public List<ModelEntity> findModels() {
        return jdbc.query("SELECT * FROM model ORDER BY created_at, model_id", MODEL_MAPPER);
    }

    public void deleteModel(String modelId) {
        jdbc.update("DELETE FROM model WHERE model_id = ?", modelId);
    }

    // ------------------------------------------------------------------
    // Model versions
    // ------------------------------------------------------------------

    public void insertModelVersion(ModelVersionEntity version) {
        jdbc.update("INSERT INTO model_version (model_id, version, model_path, engine, quantization, max_model_len, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                version.modelId(), version.version(), version.modelPath(), version.engine(),
                version.quantization(), version.maxModelLen(), ts(version.createdAt()));
    }

    public List<ModelVersionEntity> findVersions(String modelId) {
        return jdbc.query("SELECT * FROM model_version WHERE model_id = ? ORDER BY id", VERSION_MAPPER, modelId);
    }

    public Optional<ModelVersionEntity> findVersion(String modelId, String version) {
        List<ModelVersionEntity> rows = jdbc.query(
                "SELECT * FROM model_version WHERE model_id = ? AND version = ?", VERSION_MAPPER, modelId, version);
        return rows.stream().findFirst();
    }

    public Optional<ModelVersionEntity> findLatestVersion(String modelId) {
        List<ModelVersionEntity> rows = jdbc.query(
                "SELECT * FROM model_version WHERE model_id = ? ORDER BY id DESC", VERSION_MAPPER, modelId);
        return rows.stream().findFirst();
    }

    public void deleteModelVersions(String modelId) {
        jdbc.update("DELETE FROM model_version WHERE model_id = ?", modelId);
    }

    // ------------------------------------------------------------------
    // Deployments
    // ------------------------------------------------------------------

    public void insertDeployment(DeploymentEntity d) {
        jdbc.update("""
                        INSERT INTO deployment (deployment_id, model_id, model_version, desired_replicas, gpu_count,
                            status, autoscaling_enabled, min_replicas, max_replicas, ttft_ms, tokens_per_second,
                            max_concurrency, queue_capacity, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                d.deploymentId(), d.modelId(), d.modelVersion(), d.desiredReplicas(), d.gpuCount(),
                d.status(), d.autoscalingEnabled(), d.minReplicas(), d.maxReplicas(), d.ttftMs(),
                d.tokensPerSecond(), d.maxConcurrency(), d.queueCapacity(), ts(d.createdAt()), ts(d.updatedAt()));
    }

    public void updateDeployment(DeploymentEntity d) {
        jdbc.update("""
                        UPDATE deployment SET model_version = ?, desired_replicas = ?, gpu_count = ?, status = ?,
                            autoscaling_enabled = ?, min_replicas = ?, max_replicas = ?, ttft_ms = ?,
                            tokens_per_second = ?, max_concurrency = ?, queue_capacity = ?, updated_at = ?
                        WHERE deployment_id = ?
                        """,
                d.modelVersion(), d.desiredReplicas(), d.gpuCount(), d.status(), d.autoscalingEnabled(),
                d.minReplicas(), d.maxReplicas(), d.ttftMs(), d.tokensPerSecond(), d.maxConcurrency(),
                d.queueCapacity(), ts(d.updatedAt()), d.deploymentId());
    }

    public Optional<DeploymentEntity> findDeploymentById(String deploymentId) {
        List<DeploymentEntity> rows = jdbc.query(
                "SELECT * FROM deployment WHERE deployment_id = ?", DEPLOYMENT_MAPPER, deploymentId);
        return rows.stream().findFirst();
    }

    public Optional<DeploymentEntity> findDeploymentByModelId(String modelId) {
        List<DeploymentEntity> rows = jdbc.query(
                "SELECT * FROM deployment WHERE model_id = ? ORDER BY created_at DESC", DEPLOYMENT_MAPPER, modelId);
        return rows.stream().findFirst();
    }

    public List<DeploymentEntity> findDeployments() {
        return jdbc.query("SELECT * FROM deployment ORDER BY created_at, deployment_id", DEPLOYMENT_MAPPER);
    }

    public void deleteDeployment(String deploymentId) {
        jdbc.update("DELETE FROM deployment WHERE deployment_id = ?", deploymentId);
    }

    // ------------------------------------------------------------------
    // Workers
    // ------------------------------------------------------------------

    public void insertWorker(WorkerEntity w) {
        jdbc.update("""
                        INSERT INTO worker_instance (worker_id, deployment_id, model_id, model_version, pod_name,
                            pod_ip, node_name, endpoint, state, health_status, managed, max_concurrency,
                            queue_capacity, slot, port, last_heartbeat, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                w.workerId(), w.deploymentId(), w.modelId(), w.modelVersion(), w.podName(), w.podIp(),
                w.nodeName(), w.endpoint(), w.state(), w.healthStatus(), w.managed(),
                w.maxConcurrency(), w.queueCapacity(), w.slot(), w.port(),
                ts(w.lastHeartbeat()), ts(w.createdAt()), ts(w.updatedAt()));
    }

    public void updateWorker(WorkerEntity w) {
        jdbc.update("""
                        UPDATE worker_instance SET deployment_id = ?, model_id = ?, model_version = ?, pod_name = ?,
                            pod_ip = ?, node_name = ?, endpoint = ?, state = ?, health_status = ?, managed = ?,
                            max_concurrency = ?, queue_capacity = ?, slot = ?, port = ?, last_heartbeat = ?,
                            created_at = ?, updated_at = ?
                        WHERE worker_id = ?
                        """,
                w.deploymentId(), w.modelId(), w.modelVersion(), w.podName(), w.podIp(), w.nodeName(),
                w.endpoint(), w.state(), w.healthStatus(), w.managed(), w.maxConcurrency(), w.queueCapacity(),
                w.slot(), w.port(), ts(w.lastHeartbeat()), ts(w.createdAt()), ts(w.updatedAt()), w.workerId());
    }

    public Optional<WorkerEntity> findWorker(String workerId) {
        List<WorkerEntity> rows = jdbc.query(
                "SELECT * FROM worker_instance WHERE worker_id = ?", WORKER_MAPPER, workerId);
        return rows.stream().findFirst();
    }

    public List<WorkerEntity> findWorkers() {
        return jdbc.query("SELECT * FROM worker_instance ORDER BY created_at, worker_id", WORKER_MAPPER);
    }

    public List<WorkerEntity> findWorkersByDeployment(String deploymentId) {
        return jdbc.query("SELECT * FROM worker_instance WHERE deployment_id = ? ORDER BY slot, worker_id",
                WORKER_MAPPER, deploymentId);
    }

    public List<WorkerEntity> findWorkersByModel(String modelId) {
        return jdbc.query("SELECT * FROM worker_instance WHERE model_id = ? ORDER BY created_at, worker_id",
                WORKER_MAPPER, modelId);
    }

    public void deleteWorker(String workerId) {
        jdbc.update("DELETE FROM worker_instance WHERE worker_id = ?", workerId);
    }

    public void deleteWorkersByDeployment(String deploymentId) {
        jdbc.update("DELETE FROM worker_instance WHERE deployment_id = ?", deploymentId);
    }

    public void deleteWorkersByModel(String modelId) {
        jdbc.update("DELETE FROM worker_instance WHERE model_id = ?", modelId);
    }
}
