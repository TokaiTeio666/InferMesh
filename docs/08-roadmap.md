# 08 · 实施路线图

## 8.1 分阶段总览

控制项目范围很重要。不要一开始就同时研究 Java、Python、Go、Kubernetes、Ray、KServe、llm-d，否则很容易变成搭建技术环境，而不是开发项目。

项目拆成六个里程碑：

| 阶段 | 主题 | 定位 | 关键技术 | 验收目标 |
| --- | --- | --- | --- | --- |
| 一 | 基础推理网关 | 必做 | Spring Boot、Spring Cloud Gateway、vLLM、Docker | 客户端可以通过 InferMesh 调用模型，而不是直接访问 vLLM |
| 二 | 多实例负载均衡 | 必做 | Redis、Java Concurrent、Prometheus | 三个模型实例能够共同处理请求；关闭一个实例后请求能够转移到其他可用实例 |
| 三 | 智能请求调度 | 核心亮点 | Java、Redis Lua、Prometheus | 在相同请求负载下，证明智能调度相较简单轮询改善了哪些性能指标 |
| 四 | Kubernetes 模型管理 | 必做 | Kubernetes、Fabric8、Docker | 能够通过管理 API 部署和删除模型服务 |
| 五 | 自动扩缩容和高可用 | 简历亮点 | KEDA、HPA、Resilience4j | 模拟高并发流量，观察扩容、缩容和节点异常恢复 |
| 六 | 性能优化与进阶探索 | 进阶阶段 | llm-d、KServe、vLLM、Go（可选） | 与基础调度方案进行对比，形成一份性能实验报告 |

## 8.2 阶段一：实现基础推理网关

**定位**：第一阶段 · 必做

**技术**：Spring Boot、Spring Cloud Gateway、vLLM、Docker。

**实现内容**：

- 部署一个 vLLM 模型实例。
- 实现 OpenAI 兼容 API。
- Gateway 代理 `/v1/chat/completions`。
- 支持 SSE 流式返回。
- 实现 API Key 认证。

**验收标准**：

- 客户端可以通过 InferMesh 调用模型，而不是直接访问 vLLM。
- 流式与非流式请求均能正常返回；错误码与 OpenAI 风格错误结构基本一致。

**建议任务拆分**：

1. 搭建 `infermesh-gateway`（Spring Boot 3 + WebFlux / Spring Cloud Gateway）。
2. 用 Docker Compose 启动 vLLM（或 Mock Worker）。
3. 实现 `/v1/chat/completions` 与 `/v1/models` 代理，支持 `stream=true` 的 SSE 透传。
4. 实现 API Key 认证（配置化，先不接数据库）。
5. 配置连接超时、首 Token 超时与总超时。
6. 编写端到端冒烟测试与压测脚本雏形。

**风险与注意**：

- 确认网关不会缓冲 SSE 响应（逐块 flush）。
- 不要在 WebFlux 事件循环中执行阻塞调用。
- 没有 GPU 时使用 Mock Worker 开发，保持接口与 vLLM 一致。

## 8.3 阶段二：实现多实例负载均衡

**定位**：第二阶段 · 必做

**技术**：Redis、Java Concurrent、Prometheus。

**实现内容**：

- 管理多个 Worker。
- 实现 Worker 注册与健康检查。
- 实现 Round Robin。
- 实现 Least Loaded。
- 动态维护实例状态。

**验收标准**：

- 三个模型实例能够共同处理请求。
- 关闭一个实例后，请求能够转移到其他可用实例。
- 可通过配置切换 Round Robin 与 Least Loaded 策略。

**建议任务拆分**：

1. 设计 Worker 模型与状态机（`STARTING` / `READY` / `DRAINING` / `UNHEALTHY`）。
2. 实现静态 Worker 配置与健康检查（定期探测 `/health`）。
3. 实现 Round Robin 与 Least Loaded 调度器。
4. 接入 vLLM Prometheus 指标或 Mock 指标，维护 `WorkerMetrics` 快照。
5. 实现 Worker 状态动态更新与调度池过滤。
6. 编写故障测试：停止一个 Worker，观察请求转移与错误率。

## 8.4 阶段三：实现智能请求调度

**定位**：第三阶段 · 核心亮点

**技术**：Java、Redis Lua、Prometheus。

**实现内容**：

- 实时采集 KV Cache 使用率。
- 统计 Waiting Requests 和 Running Requests。
- 根据 TTFT 计算负载压力。
- 实现 Filter–Score–Pick 调度算法。
- 实现并发额度原子预占。
- 比较轮询与智能调度的性能。

**验收标准**：

- 在相同请求负载下，证明智能调度相较简单轮询改善了哪些性能指标。
- 多 Gateway / 多线程并发调度时，Redis 预占不超卖；请求异常或取消时额度正确释放。
- 指标过期或 Redis 不可用时的降级策略可验证。

**建议任务拆分**：

1. 实现指标采集与新鲜度判断（`metricsUpdatedAt` / `staleAfter`）。
2. 实现 Filter 条件（健康、就绪、下线、模型版本、KV Cache 余量、熔断）。
3. 实现 Score 归一化与加权评分，权重可配置。
4. 实现 Pick 与有界重试。
5. 实现 Redis Lua 原子预占与释放，覆盖成功 / 失败 / 取消 / 超时路径。
6. 实现降级策略并暴露指标。
7. 设计并运行调度算法对比实验（见 [09 · 测试与性能实验](09-testing.md) 实验一）。

**风险与注意**：

- 先确保指标采集不拖慢请求路径。
- 合成指标与真实 vLLM 指标的差异要在实验中说明。
- 权重只是初始参数，不能当作"最优"结论。

## 8.5 阶段四：实现 Kubernetes 模型管理

**定位**：第四阶段 · 必做

**技术**：Kubernetes、Fabric8、Docker。

**实现内容**：

- Java 操作 Kubernetes API。
- 动态创建模型 Deployment。
- 自动注册新 Worker。
- 实现 Ready 状态检测。
- 实现实例重启与期望状态对账。

**验收标准**：

- 能够通过管理 API 部署和删除模型服务。
- 新 Worker 只有 Readiness 通过后才进入调度池。
- 删除 Deployment 或 Pod 异常后，对账能发现并修正状态差异。

**建议任务拆分**：

1. 完成 Model Registry 数据库表与管理 API。
2. 实现 Fabric8 创建 / 更新 / 删除 Deployment 与 Service。
3. 配置 Startup / Readiness / Liveness Probe 与 GPU 资源。
4. 实现 Pod Watch / Informer 与 Worker 自动注册。
5. 实现周期性 Reconciler：DB 期望状态 ↔ K8s 实际状态 ↔ Worker Registry。
6. 实现 Leader Election（如多副本部署 Control Plane）。
7. 实现删除 / 缩容前的 DRAINING 与优雅下线。

**风险与注意**：

- 集群需要 GPU 节点、NVIDIA GPU Device Plugin 与可拉取的模型权重。
- 模型加载时间可能很长，Startup Probe 阈值要合理。
- 区分 K8s 自带的 Pod 自愈与平台层的注册 / 对账。

## 8.6 阶段五：实现自动扩缩容和高可用

**定位**：第五阶段 · 简历亮点

**技术**：KEDA、HPA、Resilience4j。

**实现内容**：

- 根据请求队列自动扩容。
- 实现缩容冷却机制。
- 实现熔断与健康隔离。
- 实现 Worker 优雅下线。
- 实现 Gateway 多副本部署。

**验收标准**：

- 模拟高并发流量，观察扩容、缩容和节点异常恢复。
- 故障 Worker 被及时摘除；恢复后重新加入。
- 流式请求中断语义正确，不发生透明重试导致的内容重复。
- 扩缩容不会因 GPU 不足而无限扩容；Pending 状态可观测并告警。

**建议任务拆分**：

1. 实现简化扩缩容控制器（基于等待队列 / KV Cache 指标 + 冷却时间）。
2. 接入 KEDA Prometheus Scaler，编写 ScaledObject 与 PromQL。
3. 接入 Resilience4j 熔断器（按 Worker 维度）并与 Filter 联动。
4. 实现完整优雅下线：DRAINING → 等待在途请求 → 终止。
5. 实现 Gateway 多副本与负载均衡。
6. 实现 Redis / Prometheus / Control Plane 故障降级。
7. 运行故障与恢复实验（实验三）与高并发压测（实验二）。

## 8.7 阶段六：性能优化与进阶探索

**定位**：进阶阶段

**技术**：llm-d、KServe、vLLM、Go（可选）。

**实现内容**：

- Prefix Cache-aware Routing。
- 模型预热和权重缓存。
- 多租户公平调度。
- 模型灰度发布。
- P/D Disaggregation（Prefill / Decode 分离）。

**验收标准**：

- 与基础调度方案进行对比，形成一份性能实验报告。
- 每项优化都有明确的实验设计、基线、指标与结论（包括未达预期的结果）。

**建议探索顺序**：

1. 模型预热与权重缓存（收益直接、风险低）。
2. Prefix Cache-aware Routing（需要前缀哈希与缓存状态跟踪）。
3. 多租户公平调度（与限流 / 配额协同）。
4. 模型灰度发布（按租户 / 流量比例路由到不同版本）。
5. P/D Disaggregation（复杂度高，可作为长期研究方向）。
6. 可选：将 Scheduler 接入 Gateway API Inference Extension，与 llm-d EPP 对比。

## 8.8 阶段依赖关系

```mermaid
flowchart LR
    S1["阶段一<br/>基础推理网关"] --> S2["阶段二<br/>多实例负载均衡"]
    S2 --> S3["阶段三<br/>智能请求调度"]
    S2 --> S4["阶段四<br/>Kubernetes 模型管理"]
    S3 --> S5["阶段五<br/>自动扩缩容与高可用"]
    S4 --> S5
    S5 --> S6["阶段六<br/>性能优化与进阶探索"]
```

说明：阶段四依赖阶段二的多 Worker 管理与健康检查；阶段三与阶段四在阶段二之后可并行推进，但阶段五需要二者共同完成。

## 8.9 范围控制原则

1. **三个运行单元起步**：`infermesh-control-plane`、`infermesh-gateway`、`vllm-worker`。
2. **完成一个阶段再进入下一个**：每个阶段都要有可演示的验收结果。
3. **Mock Worker 先行**：没有 GPU 时也能开发网关、调度与故障逻辑。
4. **不预置 KServe / llm-d**：先自己实现，再对照学习工业界设计。
5. **不提前微服务化**：Scheduler、Autoscaler 先作为模块存在，有明确需求再拆。
6. **实验数据真实**：每个优化都用可复现实验验证。

## 8.10 每阶段完成定义（DoD）

- [ ] 代码已合并，关键路径有单元测试 / 集成测试。
- [ ] 相关配置、接口与行为已更新到技术文档。
- [ ] 有可复现的演示脚本或操作步骤。
- [ ] 关键指标已接入 Prometheus / Grafana（适用时）。
- [ ] 验收标准逐条验证通过，并记录结果。
- [ ] 已知限制与后续待办已记录。

## 8.11 当前进度（2026-12-22）

| 阶段 | 状态 | 已完成内容 | 未完成 / 后续 |
| --- | --- | --- | --- |
| 一 基础推理网关 | ✅ 已完成 | OpenAI 兼容 API（chat/completions、completions、models）、SSE 流式代理、API Key 认证、统一错误格式、真实 vLLM 验证 | API Key 动态租户表 |
| 二 多实例负载均衡 | ✅ 已完成 | 静态/Redis Worker 注册、健康检查、指标抓取、Round Robin / Least Loaded 热切换、动态上下线 | — |
| 三 智能请求调度 | ✅ 已完成 | Filter–Score–Pick、KV/TTFT/队列/运行压力、Redis ZSET 租约、pending 计数与选择锁、降级、对比实验 | 多网关共享虚拟负载快照优化 |
| 四 Kubernetes 模型管理 | 🚧 部分完成 | Model Registry、管理 API、期望状态对账、本地进程编排器、Worker 自动恢复、K8s 清单/RBAC、真实 vLLM 外部 Worker 注册 | Fabric8 原生创建/删除 Deployment、Leader Election、Operator |
| 五 自动扩缩容与高可用 | 🚧 部分完成 | 内置指标扩缩容控制器、冷却/滞回、熔断与隔离、首 Token 前故障转移、流式中断语义、优雅摘流、Gateway 多副本清单 | KEDA ScaledObject 接入、GPU 容量感知、多 Gateway 实例实测、Redis/Postgres HA 部署 |
| 六 性能优化与进阶 | 🚧 部分完成 | 真实 vLLM 集成、可复现压测脚本与实测结果、Mock 故障注入 | Prefix Cache 感知路由、模型预热、多租户公平调度、灰度发布、P/D 分离 |

验证记录：37 个单元测试、68 项端到端检查全部通过；真实 vLLM 压测与 A/B 迭代见 [09 · 测试与性能实验](09-testing.md) 9.10；详细实现状态与差异说明见 [13 · 实现说明与运行指南](13-implementation.md)。

**V2 规划**：下一阶段聚焦“分布式请求调度”，包括请求优先级、全局动态队列、分层并发限制、故障节点剔除、分级降级与基于 GPU 显存/队列长度的路由；完整技术方案、选型与实施计划见 [18 · V2 技术方案](18-v2-distributed-scheduling.md)。

