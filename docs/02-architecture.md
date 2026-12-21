# 02 · 系统架构

## 2.1 分层架构

InferMesh 采用经典的分层架构：

1. **Control Plane（控制平面）**：负责模型和资源管理。
2. **Data Plane（数据平面）**：负责请求路由和推理。
3. **Infrastructure（基础设施）**：提供容器、GPU、存储及监控。

```mermaid
flowchart TB
    subgraph DataPlane["Data Plane 数据平面"]
        GW["InferMesh Gateway<br/>Auth · Rate Limit · SSE"]
        RT["Request Router"]
        SC["Scheduler<br/>Filter → Score → Pick"]
        GW --> RT --> SC
    end

    subgraph ControlPlane["Control Plane 控制平面"]
        API["Management API"]
        REG["Model Registry"]
        DM["Deployment Manager"]
        REC["Reconciler"]
        API --> REG
        API --> DM
        DM --> REC
    end

    subgraph Infra["Infrastructure 基础设施"]
        K8S["Kubernetes API"]
        WA["vLLM Worker A"]
        WB["vLLM Worker B"]
        WC["vLLM Worker C"]
        K8S --> WA
        K8S --> WB
        K8S --> WC
    end

    subgraph Obs["Observability & Autoscaling"]
        PROM["Prometheus"]
        GRAF["Grafana"]
        KEDA["KEDA / HPA"]
        PROM --> GRAF
        KEDA --> K8S
    end

    CL["Clients / OpenAI SDK"] --> GW
    SC --> WA
    SC --> WB
    SC --> WC
    WA --> PROM
    WB --> PROM
    WC --> PROM
    PROM --> KEDA
    DM --> K8S
    REC --> K8S
    REG --> PG[("PostgreSQL")]
    SC --> REDIS[("Redis<br/>Quota · Queue · State")]
    GW --> REDIS
```

## 2.2 组件职责

| 组件 | 推荐技术 | 主要职责 |
| --- | --- | --- |
| API Gateway | Spring Cloud Gateway | 统一入口、认证、限流、流式转发 |
| Control Plane | Spring Boot | 模型注册、部署、实例管理 |
| Request Router | Java | 根据模型标识找到对应服务池 |
| Scheduler | Java | 计算实例负载并选择 Worker |
| Model Registry | PostgreSQL | 保存模型、版本、部署配置 |
| Coordination | Redis | 分布式限流、排队状态、临时元数据 |
| Model Server | vLLM | 模型加载和 GPU 推理 |
| Container Orchestration | Kubernetes | Pod 调度、容器重启、扩缩容 |
| Metrics | Prometheus | 采集推理和系统指标 |
| Dashboard | Grafana | 监控和可视化 |
| Autoscaling | KEDA / HPA | 根据负载动态调整实例数量 |

### 一条必须坚持的架构原则

**Spring Boot 不应该直接负责执行 GPU 推理。**

它负责管理、调度和代理；vLLM 负责计算。两者通过 HTTP 等接口通信。

## 2.3 运行单元与部署边界

第一版不要拆成十几个微服务。先保持三个清晰的运行单元：

| 运行单元 | 形态 | 职责 | 扩展方式 |
| --- | --- | --- | --- |
| `infermesh-control-plane` | Spring Boot 应用 | 模型注册、部署管理、Kubernetes 资源编排、实例注册与对账 | 先单副本；后续通过 Leader Election 支持多副本 |
| `infermesh-gateway` | Spring Cloud Gateway 应用 | OpenAI 兼容入口、认证、限流、路由、调度、SSE 流式代理 | 无状态，多副本水平扩展 |
| `vllm-worker` | 独立推理容器 | 模型加载、Continuous Batching、GPU 推理、指标暴露 | 由 Kubernetes Deployment 管理副本数 |
| `infermesh-mock-worker` | 独立 Spring WebFlux 进程（仅开发/测试） | 模拟 vLLM 的 OpenAI API、SSE、Prometheus 指标、并发排队与故障注入 | 由控制面本地编排器启动/停止，或 Compose 部署 |

配套基础设施作为独立组件部署，不视为业务微服务：

- PostgreSQL（模型与部署元数据）
- Redis（限流、并发额度、临时状态）
- Prometheus / Grafana（监控）
- Kubernetes（编排）
- KEDA / HPA（扩缩容）

> 只有当出现明确的性能瓶颈或独立部署需求时，才把 Scheduler、Autoscaler 从 Gateway / Control Plane 中拆出来。

> **实现说明**：当前代码按四个 Maven 模块组织：`infermesh-common`、`infermesh-gateway`、`infermesh-control-plane`、`infermesh-mock-worker`。网关基于 Spring WebFlux 实现动态目标代理；控制面内置本地进程编排器（启动 `infermesh-mock-worker` JVM）与外部 Worker 注册，用于在本机完整验证部署/扩缩/对账语义；Kubernetes 清单与 RBAC 位于 `deploy/kubernetes/`。详见 [13 · 实现说明与运行指南](13-implementation.md)。

### 模块化单体优先

建议在 `infermesh-gateway` 内部按模块清晰划分：

```text
infermesh-gateway
├── gateway       # 入口路由、认证、限流、SSE 代理
├── router        # model → Worker Pool 解析
├── scheduler     # Filter / Score / Pick、额度预占
├── registry      # Worker 状态缓存（本地 + Redis）
└── observability # 指标、日志、链路追踪
```

后续若需要拆分，`scheduler` 和 `registry` 的边界已经足够清晰。

## 2.4 关键架构原则

| 原则 | 含义 | 落地方式 |
| --- | --- | --- |
| 推理计算与平台控制分离 | 不重复造推理引擎 | vLLM 负责计算，Java 平台负责管理、调度与代理 |
| 控制面与数据面分离 | 管理操作不阻塞推理流量 | Control Plane 写 Kubernetes / DB；Gateway 只读缓存与 Redis |
| 期望状态驱动 | 声明"应该有几个副本"，由控制循环收敛 | DB 保存 desired state，Reconciler 对比 K8s 实际状态并修正 |
| 数据面无状态 | Gateway / Scheduler 可以随时重启和水平扩展 | 会话、配额、并发额度放在 Redis；配置从 DB / 缓存读取 |
| 先模块化单体，后按需拆分 | 控制范围，避免为拆分而拆分 | 三个运行单元起步 |
| 指标驱动决策 | 调度与扩缩容基于可观测数据 | Prometheus 采集 vLLM 指标，设置过期时间与降级策略 |
| 流式优先、非阻塞 | 大模型请求是长连接场景 | WebFlux / Reactor 非阻塞 I/O，避免阻塞线程池 |
| 渐进式容错 | 先健康检查，再熔断、隔离、降级 | Resilience4j + K8s Probe + 调度过滤 |

## 2.5 控制流与数据流

### 控制流（部署模型）

```text
管理员 → Management API → Model Registry（PostgreSQL）
                        → Deployment Manager → Kubernetes API（Deployment / Service）
                        → vLLM Pod 启动并加载模型
                        → Readiness Probe 通过
                        → Reconciler / Watcher 将 Worker 注册为 READY
                        → 进入 Scheduler 候选池
```

详细流程见 [04 · 模型实例管理](04-instance-management.md)。

### 数据流（推理请求）

```text
Client → Gateway（认证 / 限流 / 校验）
       → Router（model → Worker Pool）
       → Scheduler（Filter → Score → Pick → Redis 原子预占）
       → vLLM Worker（推理 + SSE）
       → Gateway（流式透传）
       → Client
       → 释放并发额度
```

详细算法见 [03 · 请求调度器设计](03-scheduler.md)。

## 2.6 接口与端口约定（当前实现）

> 下表为仓库默认端口（`application.yml` / Compose 宿主映射），均可按 [15 · 配置参考](15-configuration.md) 覆盖。

| 组件 | 默认端口（宿主） | 路径 | 说明 |
| --- | --- | --- | --- |
| `infermesh-gateway` | 18080 | `/v1/chat/completions`、`/v1/models`、`/v1/completions` | OpenAI 兼容推理入口，支持 SSE |
| `infermesh-gateway` | 18080 | `/internal/workers`、`/internal/scheduler/status`、`/internal/scheduler/strategy`、`/internal/circuit/reset` | 网关诊断/管理（Admin Key） |
| `infermesh-gateway` | 18080 | `/actuator/health`、`/actuator/prometheus` | 健康检查与平台自身指标 |
| `infermesh-control-plane` | 18081 | `/admin/models`、`/admin/models/{id}/deploy`、`/admin/models/{id}/scale`、`/admin/models/{id}/workers`、`/admin/workers` 等 | 管理 API 与 Dashboard `/` |
| `infermesh-control-plane` | 18081 | `/actuator/health`、`/actuator/prometheus` | 健康检查与指标 |
| `infermesh-mock-worker`（standalone） | 18001 | `/v1/*`、`/health`、`/metrics`、`/internal/status`、`/internal/fault` | 开发/测试用 Mock 推理服务 |
| 受管 Mock Worker | 19001–19100 | 同上 | 控制面本地编排器分配 |
| 真实 vLLM（示例） | 18010 / 18011 → 容器 8000 | `/v1/*`、`/health`、`/metrics` | OpenAI 兼容 API、健康检查、Prometheus 指标 |
| Prometheus（Compose） | 19090 → 容器 9090 | — | 指标采集与查询 |
| Grafana（Compose） | 13000 → 容器 3000 | — | 监控看板 |
| PostgreSQL（宿主映射） | 15432 → 容器 5432 | — | 元数据存储 |
| Redis（宿主映射） | 16380 → 容器 6379 | — | 注册表、并发租约、限流 |

完整 API 细节见 [14 · API 参考](14-api-reference.md)。

## 2.7 模块依赖关系

```text
infermesh-gateway
  ├── 依赖 PostgreSQL（只读模型/部署配置，或通过 Control Plane API 获取）
  ├── 依赖 Redis（限流、并发额度、Worker 状态缓存）
  ├── 依赖 Prometheus（读取 Worker 指标，或由本地采集器提供）
  └── 依赖 vLLM Workers（HTTP / SSE 转发）

infermesh-control-plane
  ├── 依赖 PostgreSQL（读写模型、版本、部署、实例记录）
  ├── 依赖 Kubernetes API（创建/更新/删除 Deployment、Service，Watch Pod 状态）
  ├── 依赖 Redis（更新 Worker 注册信息，通知调度层）
  └── 依赖 Prometheus（可选的部署状态与告警查询）

vllm-worker
  ├── 暴露 OpenAI 兼容 API 与 /metrics
  ├── 由 Kubernetes 管理生命周期
  └── 通过 Readiness 后才被注册为可调度实例
```

关键约束：

- **Gateway 不直接调用 Kubernetes API**，避免数据面受集群控制面抖动影响。
- **Control Plane 不在推理请求路径上**，其故障不应阻断已部署模型的推理流量。
- **Worker 只有 READY 且通过健康检查后才进入调度池**。

## 2.8 演进路径

| 阶段 | 形态 | 说明 |
| --- | --- | --- |
| 初期 | 三个运行单元 + 配套基础设施 | 模块化单体，优先跑通端到端链路 |
| 中期 | 按需拆分 Scheduler / Autoscaler | 当需要独立扩缩容或独立发布时 |
| 进阶 | 自研 Autoscaler 与 KEDA 共存 / 替换 | 先理解控制逻辑，再接入 KEDA |
| 长期（可选） | Kubernetes Operator（Go controller-runtime） | 将模型部署管理抽象为 CRD 与 Controller |
| 生态对接（可选） | Gateway API Inference Extension | 将自己的 Scheduler 接入标准扩展点，对比 llm-d EPP |

相关参考见 [10 · 开源生态对照](10-ecosystem.md)。
