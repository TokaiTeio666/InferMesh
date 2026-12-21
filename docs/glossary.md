# 术语表

| 术语 | 英文 | 说明 |
| --- | --- | --- |
| TTFT | Time To First Token | 从请求提交到收到第一个 Token 的时间，反映排队与 Prefill 延迟 |
| TPOT | Time Per Output Token | 首 Token 之后平均每个输出 Token 的耗时，反映 Decode 阶段速度 |
| SSE | Server-Sent Events | 服务端推送流式文本的标准，OpenAI 兼容接口的流式响应格式 |
| Continuous Batching | 连续批处理 | vLLM 在请求级别动态组成批次、提高 GPU 利用率的技术 |
| Prefill | 预填充 | 处理输入 Prompt、计算并缓存 KV 的阶段 |
| Decode | 解码 | 逐 Token 生成输出的阶段 |
| KV Cache | KV 缓存 | 注意力计算中缓存的 Key / Value 张量，占用大量 GPU 显存 |
| Prefix Cache | 前缀缓存 | 对相同 Prompt 前缀复用已计算的 KV Cache，减少重复 Prefill |
| PagedAttention | 分页注意力 | vLLM 借鉴虚拟内存分页管理 KV Cache 的技术 |
| Replica Scaling | 模型副本扩展 | 部署同一模型的多个独立副本以提升吞吐与可用性 |
| Tensor Parallelism（TP） | 张量并行 | 把单层内的矩阵计算切分到多张 GPU |
| Pipeline Parallelism（PP） | 流水线并行 | 把不同层放到不同 GPU 上按流水线执行 |
| P/D Disaggregation | Prefill / Decode 分离 | 将 Prefill 与 Decode 阶段部署在不同实例上，分别优化资源利用 |
| OpenAI 兼容 API | OpenAI-compatible API | 与 OpenAI 请求 / 响应格式兼容的推理接口，如 `/v1/chat/completions` |
| Filter–Score–Pick | 过滤–打分–选择 | LLM-aware 调度的三步流程：过滤不合格实例、计算负载分数、选最低分实例 |
| Least Loaded | 最小负载调度 | 选择当前负载最低的 Worker，按运行请求数或虚拟并发计数 |
| Round Robin | 轮询调度 | 按顺序轮流分配请求的基础调度策略 |
| Endpoint Picker（EPP） | 端点选择器 | llm-d 中根据实时指标、KV Cache 状态与路由策略选择推理实例的组件 |
| 虚拟并发计数 | Virtual Inflight | 平台侧预占但尚未释放的请求计数，存放在 Redis，用于并发竞争控制 |
| Lua 脚本原子预占 | Atomic Reservation | 通过 Redis `EVAL` 原子执行检查上限与计数 +1，避免超卖 |
| 租约（Lease） | Lease | 带过期时间的占用记录，用于防止进程崩溃后额度永久占用 |
| 熔断器 | Circuit Breaker | CLOSED / OPEN / HALF_OPEN 三态，在连续失败或超时后临时摘除实例 |
| 优雅下线 | Graceful Shutdown | 先从调度池移除，等待在途请求完成，再终止实例 |
| DRAINING | 摘流中 | Worker 不再接收新请求，等待在途请求完成的状态 |
| Reconciliation Loop | 对账控制循环 | 对比期望状态与实际状态并驱动系统收敛的设计模式 |
| 期望状态 / 实际状态 | Desired State / Actual State | 期望状态来自 DB 配置，实际状态来自 Kubernetes 与 Worker Registry |
| Startup Probe | 启动探针 | 为模型加载预留启动时间，期间不触发 Liveness 误杀 |
| Readiness Probe | 就绪探针 | 判断实例是否可以接收请求，未通过不加入调度池 |
| Liveness Probe | 存活探针 | 判断容器是否需要重启 |
| HPA | Horizontal Pod Autoscaler | Kubernetes 水平自动扩缩容控制器 |
| KEDA | Kubernetes Event-Driven Autoscaling | 基于 Prometheus 等外部指标驱动 HPA 扩缩容的组件 |
| ScaledObject | KEDA 资源 | 声明扩缩容目标、触发器、min / max 副本与冷却参数的 CRD |
| PDB | PodDisruptionBudget | 限制同时被驱逐的 Pod 数量，保护服务可用性 |
| PromQL | Prometheus Query Language | Prometheus 查询语言，用于 KEDA 触发条件与监控 |
| Leader Election | 选主 | 多个 Control Plane 副本中只有一个执行对账 / 扩缩容，避免脑裂 |
| 降级 | Fallback / Degradation | 依赖（如 Redis、Prometheus）故障时切换到受限但可控的运行模式 |
| 背压 | Backpressure | 客户端消费慢时限制上游生产速度，避免内存堆积 |
| 非阻塞 I/O | Non-blocking I/O | 基于 Reactor / Netty 的事件驱动 I/O，适合大量长连接流式场景 |
| Fabric8 | Fabric8 Kubernetes Client | Java 访问 Kubernetes API 的客户端库 |
| OpenTelemetry | — | 可观测性标准，用于指标、日志与链路追踪埋点 |
| Mock Worker | — | 模拟 vLLM 行为的测试用 Worker，用于无 GPU 环境开发与压测 |
