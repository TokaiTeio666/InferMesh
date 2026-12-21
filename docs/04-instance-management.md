# 04 · 模型实例管理

## 4.1 要解决的问题

> 用户请求很多，平台应该什么时候创建新的模型实例？实例宕机后又应该如何恢复？

这一模块对应 InferMesh 的控制平面（Control Plane），核心是**模型注册、部署、实例发现、健康检查与期望状态对账**。

## 4.2 为什么需要 Kubernetes

假设系统有三个 Worker：

```text
Worker A
Worker B
Worker C
```

突然 Worker B 崩溃。如果没有容器编排平台，你需要自己实现：

- 检测实例是否存活。
- 重新启动实例。
- 重新注册实例。
- 等待模型加载完成。
- 将实例重新加入请求调度。

这些工作 Kubernetes 已经提供了相当成熟的机制，InferMesh 需要做的是把这些能力组织起来。

| Kubernetes 功能 | 在项目中的作用 |
| --- | --- |
| Deployment | 管理 vLLM 实例副本 |
| Pod | 运行具体模型实例 |
| Service | 提供集群内部服务发现 |
| Readiness Probe | 判断模型是否真正可以接收请求 |
| Liveness Probe | 检测容器是否需要重启 |
| Startup Probe | 为模型加载预留启动时间 |
| HPA | 根据指标调整副本数量 |
| NVIDIA GPU Device Plugin | 让 Kubernetes 识别和分配 GPU |

### 容器启动 ≠ 模型就绪

模型容器启动不代表模型已经准备好：

```mermaid
flowchart TD
    A["Pod 创建"] --> B["下载模型权重"]
    B --> C["加载模型到 GPU 显存"]
    C --> D["初始化推理引擎"]
    D --> E["模型 Ready"]
    E --> F["加入调度器"]
```

只有最后一步完成，才能将该实例加入可用 Worker 列表。否则请求会被转发到一个还无法推理的实例，导致大量超时与重试。

## 4.3 设计模型注册中心（Model Registry）

例如用户希望部署一个 Qwen 模型：

```json
{
  "modelId": "qwen-7b",
  "modelName": "Qwen",
  "modelVersion": "v1",
  "modelPath": "/models/qwen",
  "engine": "vllm",
  "replicas": 2,
  "gpuCount": 1,
  "maxModelLen": 8192
}
```

管理平台收到部署指令后：

```mermaid
sequenceDiagram
    autonumber
    participant U as 管理员
    participant CP as Control Plane
    participant DB as PostgreSQL
    participant K as Kubernetes API
    participant P as vLLM Pod
    participant WR as Worker Registry

    U->>CP: POST /admin/models/{id}/deploy
    CP->>DB: 保存模型部署配置（期望状态）
    CP->>K: 创建 / 更新 Deployment、Service
    K->>P: 调度并启动 Pod
    P->>P: 下载权重 → 加载模型 → 初始化推理引擎
    P-->>K: Readiness Probe 通过
    K-->>CP: Watch：Pod Ready
    CP->>WR: 注册 Worker（READY）
    WR-->>CP: 加入调度候选池
```

推荐使用 Java 的 **Fabric8 Kubernetes Client** 与 Kubernetes API 交互。

### 管理 API 设计

| 方法与路径 | 说明 |
| --- | --- |
| `POST /admin/models` | 注册模型（及版本信息） |
| `GET /admin/models` | 列出模型 |
| `GET /admin/models/{id}` | 查看模型详情 |
| `POST /admin/models/{id}/deploy` | 部署模型（可指定版本、副本数、GPU 数） |
| `DELETE /admin/models/{id}` | 删除模型及其部署 |
| `GET /admin/models/{id}/workers` | 查看该模型的 Worker 实例与状态 |

> 后续可扩展：`PATCH /admin/models/{id}/scale`、`POST /admin/models/{id}/rollback`、`POST /admin/models/{id}/drain/{workerId}` 等。

### 数据库设计

核心四张表：

| 数据表 | 主要字段 |
| --- | --- |
| `model` | `model_id`、`model_name`、`description` |
| `model_version` | `version`、`model_path`、`engine`、`quantization` |
| `deployment` | `model_id`、`replicas`、`gpu_count`、`status` |
| `worker_instance` | `worker_id`、`model_id`、`pod_ip`、`health_status` |

建议的字段细化（初始设计）：

```sql
-- 模型
CREATE TABLE model (
    model_id     VARCHAR(64) PRIMARY KEY,
    model_name   VARCHAR(128) NOT NULL,
    description  TEXT,
    created_at   TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at   TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 模型版本
CREATE TABLE model_version (
    id            BIGSERIAL PRIMARY KEY,
    model_id      VARCHAR(64) NOT NULL REFERENCES model(model_id),
    version       VARCHAR(32) NOT NULL,
    model_path    VARCHAR(512) NOT NULL,
    engine        VARCHAR(32) NOT NULL,          -- 例如 vllm
    quantization  VARCHAR(32),                   -- 例如 awq / gptq / fp16
    max_model_len INT,
    created_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (model_id, version)
);

-- 部署（期望状态 + 执行状态）
CREATE TABLE deployment (
    deployment_id         VARCHAR(64) PRIMARY KEY,
    model_id              VARCHAR(64) NOT NULL REFERENCES model(model_id),
    model_version         VARCHAR(32) NOT NULL,
    desired_replicas      INT NOT NULL,
    gpu_count             INT NOT NULL DEFAULT 1,
    status                VARCHAR(32) NOT NULL,  -- PENDING / DEPLOYING / RUNNING / DEGRADED / FAILED / DELETING
    k8s_namespace         VARCHAR(64),
    k8s_deployment_name   VARCHAR(128),
    created_at            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Worker 实例（实际状态缓存 / 注册信息）
CREATE TABLE worker_instance (
    worker_id       VARCHAR(128) PRIMARY KEY,
    deployment_id   VARCHAR(64) REFERENCES deployment(deployment_id),
    model_id        VARCHAR(64) NOT NULL,
    model_version   VARCHAR(32) NOT NULL,
    pod_name        VARCHAR(128),
    pod_ip          VARCHAR(64),
    node_name       VARCHAR(128),
    endpoint        VARCHAR(256),
    state           VARCHAR(32) NOT NULL,        -- STARTING / READY / DRAINING / UNHEALTHY / TERMINATED
    health_status   VARCHAR(32) NOT NULL,
    last_heartbeat  TIMESTAMP,
    created_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
```

**重要细节**：数据库保存的是期望配置和管理信息，而 Kubernetes 中的实际 Pod 状态才是部署执行情况。二者需要通过定期对账和状态同步保持一致。

### 部署状态

| 状态 | 含义 |
| --- | --- |
| `PENDING` | 已保存部署请求，尚未创建资源 |
| `DEPLOYING` | 已创建 Kubernetes 资源，等待模型加载与 Readiness |
| `RUNNING` | 期望副本均已 Ready 并注册为 Worker |
| `DEGRADED` | 部分副本可用，但少于期望副本数（如 GPU 不足导致 Pending） |
| `FAILED` | 部署失败且无法自动恢复，需要人工介入或修正配置 |
| `DELETING` | 正在删除资源与注销 Worker |

## 4.4 Kubernetes 资源设计

以单个模型 Deployment 为例，建议创建以下资源：

| 资源 | 作用 | 关键配置 |
| --- | --- | --- |
| `Deployment` | 管理 vLLM Pod 副本 | `replicas`、镜像、启动参数、GPU 资源、三类 Probe、标签 |
| `Service` | 集群内服务发现 | ClusterIP 或 Headless，暴露 vLLM 8000 端口 |
| `PodDisruptionBudget`（可选） | 保护在途推理请求 | 限制同时被驱逐的副本数 |
| `PVC` / 节点缓存（可选） | 模型权重缓存 | 避免每个 Pod 重复下载大模型权重 |
| `Secret`（可选） | 模型仓库凭据 | Hugging Face Token 等 |
| `ServiceAccount` + `Role` / `RoleBinding` | Control Plane 访问 K8s API | 最小权限：Deployment、Pod、Service、EndpointSlice、Event |

### 示例 Deployment（示意）

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: vllm-qwen-7b
  labels:
    app: infermesh-worker
    infermesh.io/model: qwen-7b
    infermesh.io/version: v1
spec:
  replicas: 2
  selector:
    matchLabels:
      app: infermesh-worker
      infermesh.io/model: qwen-7b
  template:
    metadata:
      labels:
        app: infermesh-worker
        infermesh.io/model: qwen-7b
        infermesh.io/version: v1
    spec:
      containers:
        - name: vllm
          image: vllm/vllm-openai:latest   # 实际使用应固定版本标签
          args:
            - "--model"
            - "/models/qwen"
            - "--served-model-name"
            - "qwen-7b"
            - "--host"
            - "0.0.0.0"
            - "--port"
            - "8000"
            - "--max-model-len"
            - "8192"
          ports:
            - containerPort: 8000
              name: http
          resources:
            limits:
              nvidia.com/gpu: "1"
            requests:
              nvidia.com/gpu: "1"
          startupProbe:
            httpGet:
              path: /health
              port: 8000
            periodSeconds: 10
            failureThreshold: 60        # 为模型下载与加载预留时间
          readinessProbe:
            httpGet:
              path: /health
              port: 8000
            periodSeconds: 5
            failureThreshold: 3
          livenessProbe:
            httpGet:
              path: /health
              port: 8000
            periodSeconds: 10
            failureThreshold: 3
          terminationGracePeriodSeconds: 120
      # 可选：GPU 节点选择、容忍度、模型权重缓存卷等
```

要点：

- **Startup Probe** 为模型加载预留启动时间，避免 Liveness Probe 在加载期间误杀容器。
- **Readiness Probe** 通过后才认为实例可以接收请求。
- `nvidia.com/gpu` 依赖集群安装 NVIDIA GPU Device Plugin。
- 实际镜像、参数与探针阈值需按模型大小与集群环境调整。

## 4.5 Worker 注册与发现

### 注册来源

两种模式：

| 模式 | 适用场景 | 注册方式 |
| --- | --- | --- |
| Kubernetes 模式 | 生产 / 阶段四起 | Control Plane Watch Pod / EndpointSlice，按标签发现并注册 |
| 静态配置模式 | 本地 Docker Compose / 阶段一～三 | 配置文件或启动参数中列出 Worker 地址，定期健康检查 |

### Kubernetes 模式的注册流程

1. Control Plane 通过 Fabric8 **Watch / Informer** 监听带有 `app=infermesh-worker` 标签的 Pod 或 EndpointSlice。
2. 当 Pod 进入 `Ready` 且 `/health` 检查通过后，将其写入 Worker Registry（DB + Redis），状态置为 `READY`。
3. Gateway / Scheduler 从 Redis 或本地缓存读取 Worker 列表，将新 Worker 加入候选池。
4. 当 Pod 被删除、NotReady 或健康检查失败时，从候选池移除并更新状态。

### 注册信息要点

- `workerId` 建议使用 Pod UID 或稳定名称，避免重建后复用导致状态串扰。
- 注册信息应包含 `modelId`、`modelVersion`、`endpoint`、`maxConcurrency` 等调度所需字段。
- **只有通过 Readiness 的实例才能进入调度池**；仅仅"容器 Running"不够。
- 建议保留心跳 / 过期机制，及时清理已消失实例的残留记录。

## 4.6 期望状态与实际状态（Reconciliation）

例如：

```text
数据库：       desired_replicas = 3
Kubernetes：   当前只有 2 个正常运行的 Pod

平台需要发现： 期望 3，实际 2，差异 1
然后尝试补齐缺失的实例。
```

这本质上就是**控制循环（Reconciliation Loop）**的思想，也是 Kubernetes Controller 的核心设计方式。

### 两层对账

| 层次 | 负责方 | 对账内容 |
| --- | --- | --- |
| Pod / Replica 层 | Kubernetes Deployment Controller | 保证实际 Pod 数趋近 Deployment 的 `replicas`，处理崩溃重启 |
| 平台层 | InferMesh Control Plane Reconciler | 保证 DB 期望状态、K8s Deployment 规格、Worker Registry 三者一致 |

平台层对账的典型漂移场景：

- 有人手动修改了 Deployment 副本数。
- Pod 被驱逐或节点宕机，实际 Ready 数少于期望。
- 缩容或删除后，Worker Registry 中残留已不存在的实例。
- 模型加载失败，Pod CrashLoopBackOff。
- 集群 GPU 不足，新 Pod 长期 Pending。

### 对账循环伪代码

```java
void reconcile() {
    for (DeploymentSpec desired : repository.listDeployments()) {
        DeploymentState actual = kubernetesClient.getDeployment(desired.k8sName());

        if (actual == null) {
            kubernetesClient.createDeployment(toK8sResource(desired));
            continue;
        }

        if (actual.spec().replicas() != desired.desiredReplicas()) {
            kubernetesClient.scale(desired.k8sName(), desired.desiredReplicas());
        }

        List<Pod> readyPods = kubernetesClient.listReadyPods(desired.labels());
        workerRegistry.sync(desired, readyPods);   // 注册新 Ready、移除已消失
        updateDeploymentStatus(desired, actual, readyPods);
    }
}
```

### 实现要求

- **幂等**：重复执行对账不应产生副作用。
- **定期 + 事件驱动**：例如每 10～30 秒周期对账，同时通过 Watch 及时响应 Pod 事件。
- **单活 / 防脑裂**：如果 Control Plane 多副本部署，Reconciler 需要 Leader Election（如 Kubernetes Lease），避免多个实例同时修正同一资源。
- **退避与告警**：创建失败、长期 Pending、CrashLoopBackOff 需要事件记录与告警。
- **状态可观测**：暴露 `deployment_status`、期望副本数、Ready 副本数、Pending 副本数等指标。

### 后续演进：Operator

第一版可以在 Spring Boot 中实现简单的周期性对账任务；后续可以将其独立成 **Kubernetes Operator**（用 Go 的 `controller-runtime` 实现），把"模型部署"抽象为 CRD（例如 `ModelDeployment`），让控制器原生运行在集群内。

## 4.7 Fabric8 Kubernetes Client 使用要点

| 能力 | 用途 |
| --- | --- |
| `KubernetesClient` | 创建、更新、删除 Deployment / Service |
| `apps().deployments()` | 管理副本数、查询状态 |
| `pods()` / `endpoints()` | 查询 Pod、Endpoints 与 Ready 状态 |
| `Watch` / `Informer` | 监听 Pod 状态变化，及时注册 / 注销 Worker |
| `events()` | 记录或查询资源事件，辅助排障 |

RBAC 建议只授予所需命名空间内的最小权限，并为 Control Plane 单独创建 ServiceAccount。

## 4.8 开发模式：Docker Compose

阶段一～三尚未接入 Kubernetes 时，可以使用 Docker Compose 运行：

- `infermesh-gateway`
- 多个 `vllm-worker`（或 Mock Worker）
- Redis
- PostgreSQL
- Prometheus（可选）

Worker 列表通过静态配置或注册 API 提供。这样可以在没有 Kubernetes 和 GPU 的环境中开发和测试网关、调度算法与流式代理。

## 4.9 安全与运维注意

- **镜像版本固定**：不要在生产中使用 `latest` 标签，避免推理行为漂移。
- **命名空间隔离**：模型工作负载与平台组件分命名空间部署，配合 ResourceQuota。
- **凭据管理**：模型下载 Token、数据库密码、API Key 使用 Secret，不写入镜像或仓库。
- **模型权重缓存**：大模型权重下载耗时很长，应使用节点缓存或共享存储减少冷启动时间。
- **删除保护**：删除模型前先进入 `DRAINING`，等待在途请求完成，再删除 Deployment 与注销 Worker。

## 4.10 当前实现状态

- **已实现**：Model Registry（PostgreSQL，`schema.sql`）、管理 API（模型注册/查询、部署、扩缩、删除、Worker 列表、外部 Worker 注册）、Redis Registry 发布、周期 + 事件触发对账、本地进程编排器（`LocalProcessOrchestrator` 启动/停止 `infermesh-mock-worker` JVM）、健康检查、自动重启、优雅摘流与缩容清理。管理后台位于 `http://localhost:18081/`。
- **外部 Worker**：支持通过 `POST /admin/workers` 注册真实 vLLM 或已启动的推理服务（`managed=false`），控制面对其做健康检查并发布到 Redis；这是当前接入真实 vLLM 的方式。
- **Kubernetes**：`deploy/kubernetes/` 提供命名空间、Redis/Postgres 演示部署、控制面（含 RBAC）、网关多副本、真实 vLLM GPU Worker 模板及说明。控制面当前未直接调用 Fabric8 创建 Deployment；`KubernetesOrchestrator` 与 Leader Election 为下一步演进。
- **状态机**：Worker 状态 `STARTING → READY ↔ UNHEALTHY → DRAINING → TERMINATED`；部署状态 `DEPLOYING → RUNNING ↔ DEGRADED / STOPPED`（删除中为 `DELETING`）。
- **端口分配**：本地编排器从 `[19001, 19100]` 分配端口并为每个槽位生成稳定 `workerId = {deploymentId}-w{slot}`；缩容删除后再次扩容可复用。
