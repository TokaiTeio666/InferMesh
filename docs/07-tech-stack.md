# 07 · 技术选型

结合主语言选择（Java），不建议一开始就使用 Go 重写所有模块。整体技术栈如下。

## 7.1 选型总览

| 层次 | 技术 | 主要职责 |
| --- | --- | --- |
| 核心后端 | Java 21、Spring Boot 3、Spring Cloud Gateway、WebFlux、Fabric8 | 管理平面、API Gateway、请求调度、限流和模型注册 |
| 推理引擎 | vLLM、PyTorch、OpenAI API | 模型推理、连续批处理、KV Cache 管理和 Token 流式输出 |
| 存储与协调 | PostgreSQL、Redis | 模型元数据、租户信息、限流状态和临时协调信息 |
| 云原生与部署 | Docker、Kubernetes、KEDA、NVIDIA GPU Device Plugin | 容器编排、GPU 资源管理和自动扩缩容 |
| 监控与测试 | Prometheus、Grafana、OpenTelemetry、k6 / Locust | 指标监控、分布式链路追踪和压力测试 |

## 7.2 为什么选这些技术

| 技术 | 为什么值得学 |
| --- | --- |
| Spring Cloud Gateway | 理解高并发网关和流式请求 |
| Redis | 理解分布式限流和并发协调 |
| PostgreSQL | 建立管理控制平面的数据模型 |
| Kubernetes | 理解云原生基础设施 |
| vLLM | 理解现代 LLM Serving |
| Prometheus | 理解系统监控与指标驱动决策 |
| KEDA | 理解基于外部指标的动态伸缩 |

## 7.3 关键选型说明

### Java 21 + Spring Boot 3

- Java 21 提供虚拟线程、Records、模式匹配等现代特性；核心网关仍以 Reactor / WebFlux 非阻塞模型为主。
- Spring Boot 3 生态成熟，便于实现管理 API、配置管理、Actuator 健康检查与指标暴露。
- Control Plane 使用 Spring MVC 或 WebFlux 均可，Gateway 建议使用 WebFlux。

### Spring Cloud Gateway + WebFlux

**Spring Cloud Gateway 要重点研究 WebFlux 和非阻塞 I/O。**

大模型流式请求是一个长连接场景。如果使用传统阻塞线程模型，每个 SSE 连接占用一个线程，在大量并发连接下很容易浪费线程资源。

实现要点：

- **非阻塞代理**：使用 Reactor Netty / WebClient 转发请求，避免在事件循环线程中执行阻塞调用（如同步 JDBC、阻塞 HTTP 客户端）。
- **SSE 透传**：设置正确的 `Content-Type: text/event-stream`、`Cache-Control: no-cache`，禁用会缓冲响应的压缩 / 转换，逐块 flush。
- **动态路由**：目标 Worker 由 Scheduler 在请求时决定，不适合只用静态路由表；可通过自定义 GlobalFilter / Handler 实现"先调度、再转发"。
- **超时控制**：连接超时、首 Token 超时、流空闲超时、总超时分别配置。
- **取消传播**：客户端断开连接时取消上游请求，释放并发额度。
- **背压**：使用 Reactor 背压机制，避免慢客户端导致内存堆积。
- **避免共享可变状态**：调度器本地缓存需线程安全；跨实例状态使用 Redis。
- **与数据库交互**：若使用 R2DBC 可保持全链路非阻塞；若使用 JDBC，应通过 `Schedulers.boundedElastic()` 隔离，避免阻塞事件循环。

### Fabric8 Kubernetes Client

- Java 生态访问 Kubernetes API 的常用客户端。
- 支持 Deployment 管理、Pod 查询、Watch / Informer 等能力，适合 Control Plane 实现模型部署与实例发现。
- 需要设计好 RBAC、重试与异常处理。

### Redis

- 分布式限流（如令牌桶 / 滑动窗口）。
- Worker 并发额度原子预占与释放（Lua 脚本）。
- Worker 注册状态、临时协调信息缓存。
- 需要规划高可用（Sentinel / Cluster / 托管 Redis）与降级策略。

### PostgreSQL

- 保存模型、版本、部署配置、Worker 实例等管理元数据。
- 需要事务、唯一约束与迁移脚本（如 Flyway / Liquibase）。
- 期望状态（desired state）的来源，与控制面 Reconciliation 配合。

### vLLM

- 负责模型加载、Continuous Batching、KV Cache 管理（PagedAttention）、GPU 推理。
- 提供 OpenAI 兼容 API 与 Prometheus 指标。
- 支持 Tensor Parallel / Pipeline Parallel 等分布式推理能力；InferMesh 第一版不自行实现这些能力，但可以在进阶阶段复用。
- 支持 Prefix Caching，为后续 Prefix Cache-aware Routing 提供基础。

### Kubernetes + KEDA + NVIDIA GPU Device Plugin

- Kubernetes：Deployment、Service、Probe、HPA、Pod 调度与自愈。
- NVIDIA GPU Device Plugin：让集群识别与分配 GPU（`nvidia.com/gpu`）。
- KEDA：基于 Prometheus 等外部指标驱动 HPA 扩缩容。
- 进阶可考虑 Cluster Autoscaler / Karpenter 补充 GPU 节点。

### Prometheus + Grafana + OpenTelemetry

- Prometheus 采集 vLLM 指标与平台指标，为调度与扩缩容提供数据。
- Grafana 展示延迟、吞吐、队列、Worker 状态、扩缩容事件。
- OpenTelemetry 用于请求链路追踪与指标埋点，便于定位调度与转发瓶颈。

### k6 / Locust 与 vLLM 基准工具

- k6 / Locust 用于网关与调度层的并发压测、故障演练。
- vLLM 提供 `vllm bench serve`，可用于真实模型的服务端性能测量。
- Mock Worker 用于在没有 GPU 的环境中测试网关与调度层。

## 7.4 暂不引入的技术

| 技术 | 原因 |
| --- | --- |
| Go 重写核心 | 第一版不重写所有模块；后续仅在实现 Kubernetes Operator 时可选使用 Go + controller-runtime |
| Ray | 不在第一版范围内，避免同时研究过多运行时 |
| KServe / llm-d | 作为工业界参考架构学习，不在初期直接部署替代自己的平台 |
| 自研推理引擎 / CUDA 算子 | 项目重点在调度、管理、路由、弹性伸缩与容错，不在推理计算本身 |
| 多集群 / 服务网格（初期） | 增加复杂度，待核心链路稳定后再评估 |

> 不要一开始就同时研究 Java、Python、Go、Kubernetes、Ray、KServe、llm-d，否则很容易变成搭建技术环境，而不是开发项目。

## 7.5 版本基线建议

> 以下为建议基线，具体版本以实际环境验证与兼容性为准；容器镜像应固定版本标签。

| 组件 | 建议基线 |
| --- | --- |
| JDK | Java 21 LTS |
| Spring Boot | 3.x |
| Spring Cloud Gateway | 与 Spring Boot 3 兼容的版本 |
| vLLM | 固定一个经过验证的版本（关注指标名称与 API 兼容性） |
| PostgreSQL | 15+ |
| Redis | 7.x |
| Kubernetes | 1.28+（需支持所选的 HPA / KEDA 特性） |
| KEDA | 2.x |
| Prometheus | 2.x |
| Grafana | 10+ |
| k6 | 最新稳定版 |

## 7.6 开发与运行环境

| 环境 | 组成 | 用途 |
| --- | --- | --- |
| 本地开发（无 GPU） | Docker Compose：Gateway、Control Plane、Mock Worker、Redis、PostgreSQL、Prometheus（可选） | 开发网关、调度算法、限流、管理 API；压测调度层 |
| 单机 GPU 环境 | 1 张 NVIDIA GPU、驱动、NVIDIA Container Toolkit、vLLM 容器 | 阶段一～三的真实模型推理与基础性能测试 |
| Kubernetes 集群（带 GPU 节点） | K8s、NVIDIA GPU Device Plugin、KEDA、Prometheus、Grafana | 阶段四～五的实例管理、扩缩容、故障恢复 |

Mock Worker 建议支持：

- 模拟可配置的 TTFT、生成速度与流式 Token 输出。
- 模拟错误、超时、慢响应。
- 暴露与 vLLM 同名的 Prometheus 指标（可配置 running / waiting / KV Cache）。
- 便于验证调度算法与故障处理，而不受 GPU 资源限制。

## 7.7 当前实现差异

| 技术选型项 | 实际实现 | 说明 |
| --- | --- | --- |
| Spring Cloud Gateway | Spring Boot 3.4.7 WebFlux + WebClient + Reactor Netty 自定义网关 | 需要按请求动态选择 Worker 并控制 SSE 首 Token 前故障转移，自定义代理更直接 |
| JDK / Spring Boot | Java 21 / Spring Boot 3.4.7 | 四个 Maven 模块共享父 POM |
| Fabric8 Kubernetes Client | 暂未引入 | 控制面当前使用本地进程编排器（`LocalProcessOrchestrator`）与外部 Worker 注册；K8s 清单与 RBAC 已提供 |
| Resilience4j | 自研 `WorkerCircuitBreakerService` | 以 TTFT/流式语义统计慢调用；保留未来替换为 Resilience4j 的空间 |
| PostgreSQL 访问 | Spring JDBC (`JdbcTemplate`) + `schema.sql` | 未使用 JPA；模型/版本/部署/Worker 四张表 |
| Redis 访问 | 网关使用 `ReactiveStringRedisTemplate`（Lettuce）；控制面使用 `StringRedisTemplate` | 均为 Lua 脚本原子操作 |
| 指标采集 | 网关直接抓取 Worker `/metrics`；Actuator 暴露平台 `/actuator/prometheus`；Compose 含 Prometheus + Grafana | 调度不依赖 Prometheus 可用性；Prometheus 用于外部可观测性 |
| OpenTelemetry | 尚未接入 | `requestId` 已在响应头与日志路径中透传；链路追踪作为后续工作 |
| k6 / Locust | 当前使用 Python 标准库实现 `scripts/benchmark.py`（策略对比）、`scripts/loadtest.py`（持久连接、多并发档位真实压测）与 `scripts/verify_platform.py` | 不依赖额外压测工具，便于复现；后续可替换为 k6/Locust |
| vLLM | 已验证 `vllm/vllm-openai:latest`（vLLM 0.35.0）与 Qwen2.5-0.5B-Instruct | 真实推理与 Prometheus 指标解析已实测 |
