# 05 · 自动扩缩容

## 5.1 为什么不能只看 CPU

传统后端服务经常根据 CPU 使用率扩缩容，但大模型推理是特殊负载。可能出现：

- GPU 显存接近耗尽，但 CPU 使用率不高。
- KV Cache 接近满载，但 CPU 使用率不高。
- 请求等待时间很长，但 CPU 使用率不高。
- GPU 利用率很高，但模型仍然具有一定批处理吞吐空间。

因此需要结合模型运行指标进行扩缩容。

### 推荐监控指标

| 指标 | 作用 |
| --- | --- |
| Waiting Requests | 等待处理的请求 |
| Running Requests | 正在处理的请求 |
| KV Cache Usage | KV Cache 使用率 |
| TTFT | 首 Token 延迟 |
| TPOT | 每输出 Token 的耗时 |
| GPU Utilization | GPU 利用率 |
| Token Throughput | 每秒生成 Token 数量 |

vLLM 已经能够提供 Prometheus 格式的指标，例如 `vllm:num_requests_running`、`vllm:kv_cache_usage_perc`、`vllm:time_to_first_token_seconds` 和 `vllm:inter_token_latency_seconds`。没必要自己修改 vLLM 源码去采集这些基础数据。

> 指标名称随 vLLM 版本可能变化（例如部分版本使用 `vllm:num_requests_waiting`、`vllm:gpu_cache_usage_perc` 等），实现时应以实际 `/metrics` 输出为准，并在部署配置中固定镜像版本。

## 5.2 扩缩容触发逻辑

### 配置示例

```yaml
autoscaling:
  minReplicas: 1
  maxReplicas: 5

  target:
    waitingRequestsPerWorker: 5
    kvCacheUsage: 0.85

  scaleUpCooldown: 30s
  scaleDownCooldown: 180s
```

> 以上只是初始实验配置，实际阈值应根据模型、GPU 和工作负载测试确定。

### 扩容规则

```text
如果：
  等待请求数持续超过 5（每 Worker 平均值）
  或者 KV Cache 使用率持续超过 85%

那么：
  增加一个模型实例
```

### 缩容规则

```text
如果：
  等待队列为空
  KV Cache 使用率较低
  Worker 长时间没有请求

那么：
  尝试减少一个实例
```

### 扩容与缩容不应该对称

| 维度 | 扩容 | 缩容 |
| --- | --- | --- |
| 速度 | 快（尽快缓解排队与延迟） | 慢（避免抖动与误杀在途请求） |
| 冷却时间 | 较短（如 30s） | 较长（如 180s） |
| 前置条件 | 有可用 GPU 资源、未达 maxReplicas | 持续空闲超过稳定窗口、在途请求可迁移或可等待 |
| 操作方式 | 增加副本 → 等待 Ready → 注册 Worker | 先摘除调度（DRAINING）→ 等待在途请求完成 → 减少副本 |

模型加载权重需要时间，所以扩容之前最好保留预热实例（warm pool）；缩容则要先停止接收新请求，等待正在执行的请求完成。

### 控制循环伪代码（简化版）

```java
void evaluateScaling() {
    for (ModelDeployment d : deployments) {
        if (!cooldownElapsed(d)) continue;

        Metrics m = metricsCollector.aggregate(d);
        int ready = workerRegistry.countReady(d);
        int pending = k8sPendingPods(d);
        int desired = d.desiredReplicas();

        boolean scaleUp = m.avgWaitingPerWorker() > cfg.waitingThreshold()
                       || m.avgKvCacheUsage() > cfg.kvCacheThreshold();

        boolean scaleDown = m.totalWaiting() == 0
                         && m.avgKvCacheUsage() < cfg.kvLowThreshold()
                         && m.idleDuration() > cfg.idleWindow();

        if (scaleUp && desired < cfg.maxReplicas()) {
            int next = Math.min(desired + 1, cfg.maxReplicas());
            scaleDeployment(d, next, "SCALE_UP");
        } else if (scaleDown && desired > cfg.minReplicas()) {
            int next = Math.max(desired - 1, cfg.minReplicas());
            drainThenScaleDown(d, next, "SCALE_DOWN");
        }
    }
}
```

实际实现还需考虑：

- **持续时间窗口**：指标需连续多个周期满足条件（或滑动窗口均值超过阈值），避免瞬时毛刺触发。
- **最大步长**：单次最多增加 / 减少 N 个副本。
- **冷却时间**：操作后进入冷却期，防止抖动（thrashing）。
- **Pending 保护**：已有 Pending Pod 说明集群资源可能不足，不应继续盲目扩容。
- **幂等与持久化**：期望副本数写入 DB，由 Reconciler 与 K8s 保持一致。

## 5.3 自研简化扩缩容控制器

建议先自己实现一个简化的扩缩容策略，之后再接入 KEDA。这样你才能真正理解扩缩容控制逻辑。

第一版可以放在 Control Plane 中，作为周期性任务运行：

1. 每 15～30 秒从 Prometheus 查询每个部署的聚合指标。
2. 结合冷却时间、稳定窗口、min/max 副本数计算目标副本数。
3. 写入 `deployment.desired_replicas`，由 Reconciler 更新 Kubernetes Deployment。
4. 记录扩缩容事件（原因、指标快照、前后副本数），便于复盘与告警。

## 5.4 KEDA 集成

KEDA 能够基于外部指标进行扩缩容，并支持从 Prometheus 获取指标。KEDA 官方提供 Prometheus Scaler，可以使用 PromQL 查询结果作为扩缩容依据。

```mermaid
flowchart LR
    W["vLLM Workers<br/>/metrics"] --> P["Prometheus"]
    P -->|"PromQL"| K["KEDA<br/>Prometheus Scaler"]
    K --> H["HPA"]
    H --> D["Kubernetes Deployment"]
    D --> W
```

### ScaledObject 示例（示意）

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: vllm-qwen-7b-scaler
spec:
  scaleTargetRef:
    name: vllm-qwen-7b
  minReplicaCount: 1
  maxReplicaCount: 5
  pollingInterval: 15
  cooldownPeriod: 180
  advanced:
    restoreToOriginalReplicaCount: false
  triggers:
    - type: prometheus
      metadata:
        serverAddress: http://prometheus.monitoring.svc:9090
        query: |
          avg(vllm:num_requests_waiting{model_name="qwen-7b"})
        threshold: "5"
    - type: prometheus
      metadata:
        serverAddress: http://prometheus.monitoring.svc:9090
        query: |
          avg(vllm:kv_cache_usage_perc{model_name="qwen-7b"})
        threshold: "0.85"
```

注意事项：

- **KEDA 与 HPA 的关系**：KEDA 会为 ScaledObject 创建 / 管理对应的 HPA，不要对同一 Deployment 再手工创建另一个 HPA。
- **多触发器**：KEDA 默认按"最需要扩容"的触发器计算副本数（需结合版本确认具体策略），适合同时监控等待队列与 KV Cache。
- **缩容到 0 要谨慎**：大模型冷启动可能需要数分钟，通常设置 `minReplicaCount >= 1`。
- **缩容保护**：KEDA 缩容前应配合 `terminationGracePeriodSeconds`、优雅下线与 `PodDisruptionBudget`，避免中断流式请求。
- **指标标签**：PromQL 中的标签（如 `model_name`）必须与 vLLM 实际暴露的标签一致，需通过 `/metrics` 验证。

### 自研 vs KEDA

| 方式 | 优点 | 适合阶段 |
| --- | --- | --- |
| 自研简化控制器 | 理解控制逻辑、便于实验与定制（如结合调度器状态、优雅下线） | 阶段五前半 |
| KEDA + Prometheus | 成熟、声明式、减少重复造轮子 | 阶段五后半 / 生产化 |

两者可以并存：自研控制器用于理解与实验，KEDA 用于生产级扩缩容；或者将自研策略逐步迁移到 KEDA 的 PromQL 与配置中。

## 5.5 GPU 是稀缺资源

GPU 是稀缺资源。即使 Deployment 从 2 个副本扩为 4 个副本，如果集群没有多余 GPU，新 Pod 也可能一直处于 `Pending` 状态。

一定要监控 GPU 可用资源，不能把"扩副本数"等同于"成功扩容"。

需要关注：

- **Pending Pod 数量与原因**（GPU 不足、亲和性不满足、资源配额不足等）。
- **集群 GPU 总量、已分配量、可分配量**（节点资源与 Device Plugin 指标）。
- **是否需要 Cluster Autoscaler / Karpenter** 等节点级自动扩缩容来补充 GPU 节点。
- **maxReplicas 上限**应与 GPU 配额、成本预算一致。
- **告警**：扩容后长时间 Pending 应告警并停止继续扩容，避免"看似扩了、实际没容量"。

## 5.6 与调度器、控制面的联动

- **新实例加入**：扩容出的 Pod 只有通过 Readiness 并被注册为 `READY` 后，才进入调度候选池。
- **缩容摘流**：缩容时先将 Worker 标记为 `DRAINING`，调度器不再分配新请求；等待在途请求完成或超时后，再减少副本数。
- **状态一致性**：扩缩容修改的 `desired_replicas` 落库，由 Reconciler 驱动 Kubernetes；避免直接改 K8s 导致 DB 与集群漂移。
- **避免与调度冲突**：调度器看到的 Worker 列表来自注册中心，扩缩容事件应通过注册中心状态变化体现，而不是绕过注册中心直接操作。

## 5.7 监控与告警建议

| 指标 / 条件 | 建议动作 |
| --- | --- |
| `avg(waiting_requests)` 持续超过阈值 | 扩容；检查 GPU 容量 |
| `avg(kv_cache_usage_perc)` 持续超过阈值 | 扩容或检查请求长度分布 |
| 扩容后 Pod Pending 超过 N 分钟 | 告警；检查 GPU 资源与配额 |
| Ready 副本数 < 期望副本数 | 告警；检查模型加载失败、CrashLoopBackOff |
| 缩容期间出现错误率上升 | 暂停缩容；检查优雅下线与流式中断处理 |
| 扩缩容事件频繁抖动 | 调整冷却时间、稳定窗口与阈值（滞回） |

相关测试场景见 [09 · 测试与性能实验](09-testing.md)，故障处理见 [06 · 故障处理与高可用](06-fault-tolerance.md)。

## 5.8 当前实现状态

- **内置扩缩容控制器已实现**：`infermesh-control-plane/.../autoscaling/Autoscaler` 每 3 秒评估启用了 `autoscalingEnabled` 且状态为 `RUNNING/DEGRADED` 的部署。当 Ready 副本数尚未收敛时跳过评估；满足以下条件时每次 +1 副本：
  - 平均每 Worker 等待请求数超过 `waitingThresholdPerWorker`（默认 5）；
  - 或平均 KV Cache 使用率超过 `kvCacheThreshold`（默认 0.85）。
- **缩容**：当 `waiting=0`、`running=0`、平均 KV Cache 低于 `kvCacheLowThreshold`（默认 0.25）且持续空闲超过 `scaleDownCooldown` 时，每次 -1 副本（不低于 `minReplicas`），随后由 Reconciler 执行 `DRAINING` 摘流与等待在途请求。
- **冷却与边界**：`scaleUpCooldown=15s`、`scaleDownCooldown=30s`（可通过配置覆盖）；`replicas` 受 `minReplicas`/`maxReplicas` 约束；已 Ready 副本数不足期望副本数时不会继续扩容。
- **验证**：在本地 Mock 部署上实测了"1 副本 → 负载期间自动扩到 2 副本 → 空闲后缩回 1 副本"的完整过程；扩容触发来自真实抓取的 KV Cache 指标。
- **尚未接入**：KEDA ScaledObject 与 HPA 运行时集成、集群 GPU 容量检查（Cluster Autoscaler/Karpenter）以及 Pending Pod 告警；`deploy/kubernetes/` 与设计示例提供了后续接入基础。
