# 13 · 实现说明与运行指南

> 本文档描述当前仓库中**已经实现并验证**的系统，而不是设计目标。设计文档（01–12）保留原始规划；两者有差异的地方以本文档为准。

## 13.1 当前状态一览

| 能力 | 状态 | 说明 |
| --- | --- | --- |
| OpenAI 兼容网关 (`/v1/chat/completions`, `/v1/completions`, `/v1/models`) | 已实现 | 基于 Spring Boot 3 + WebFlux + Reactor Netty，非阻塞流式代理 |
| SSE 流式返回、逐 Token 透传 | 已实现 | 支持真实 vLLM 与 mock worker |
| API Key 认证 | 已实现 | `Authorization: Bearer` 或 `x-api-key`；管理接口使用 `X-Admin-Key` |
| 多租户限流 | 已实现 | Redis Lua 令牌桶 + 本地降级桶；响应带 `X-RateLimit-*` |
| 统一错误格式 | 已实现 | OpenAI 风格 `{"error": {...}}`，含 `code` / `type` |
| Worker 注册与健康检查 | 已实现 | 控制面写 Redis registry；网关节流式读取并周期抓取 `/health`、`/metrics` |
| Round Robin / Least Loaded / LLM-aware 调度 | 已实现 | 可运行时热切换；LLM-aware 为 Filter–Score–Pick；近等分候选轮转；标签感知指标解析 + MetricState；直方图增量 EWMA；陈旧/缺失指标惩罚；默认权重 0.20/0.15/0.20/0.45 |
| 请求优先级 | 已实现（V2） | P0–P3；API Key 租户策略 + `X-InferMesh-Priority`（含别名）；越权降级；队列按有效优先级（Aging）排序；headroom 仅原始 P0/P1 可用 |
| 动态等待队列 | 已实现（V2） | Redis 每模型优先级 ZSET + 租户 ZSET + expiry 索引 + meta；Leader CAS 选主 Dispatcher；受控 lookahead + 租户轮转 + Aging；Owner 轮询 meta；NACK/取消/过期清理；队列上限、TTL、指标 |
| 分层并发限制 | 已实现（V2） | 租户 in-flight → 模型 in-flight → Worker 租约，单 Lua 原子获取；P0/P1 headroom；租约续租；`InflightInspector` 仍读 V1 Worker 键 |
| 降级阶梯 | 已实现（V2） | L0–L3 本地评估 + 迟滞 + 手动覆盖 TTL（Admin API）；L1 拒绝 P3，L2 拒绝 P2/P3，L3 仅 P0；`degraded_l*` 错误码 |
| 过载有界准入等待 | 已实现 | 队列开启时进入全局优先队列；队列关闭时回退 V1 50ms 重试 `capacity-wait-ms`；无合格 Worker 立即 503 |
| Redis 原子并发额度预占 | 已实现 | ZSET 租约（requestId 幂等、逐请求 TTL）+ 本地 pending 计数 + 同网关选择锁；Redis 不可用时本地降级 |
| 熔断与健康隔离 | 已实现 | 自研三态熔断器（可替换为 Resilience4j），按 Worker 维度统计失败率/慢调用率 |
| 流式故障语义 | 已实现 | 首个 Token 前失败自动重试其他 Worker；已输出 Token 后返回 SSE `stream_interrupted` 事件，不透明重试 |
| 优雅下线 / 缩容摘流 | 已实现 | `DRAINING` → 从调度池移除 → 等待 Redis 租约归零或超时 → 停止进程 |
| Model Registry + 管理 API | 已实现 | PostgreSQL 持久化，模型/版本/部署/实例表；创建、查询、部署、扩缩、删除、外部 Worker 注册 |
| 期望状态对账（Reconciliation） | 已实现 | 周期 + 事件触发对账，自动拉起缺失 Worker、重启死亡进程、清理已缩容 Worker |
| 本地进程编排器 | 已实现 | 控制面启动/停止 `infermesh-mock-worker` JVM，演示完整生命周期 |
| 真实 vLLM Worker 接入 | 已实现并实测 | 通过 `POST /admin/workers` 注册外部 vLLM 端点；真实 Qwen2.5-0.5B 推理通过网关验证 |
| 自动扩缩容 | 已实现 | 控制面内置扩缩容控制器：等待队列/KV Cache 指标 + 冷却时间 + 稳定窗口 + min/max |
| 管理后台 | 已实现 | 控制面 `/` 静态 Dashboard：模型部署、扩缩容、实时 Worker 分数、策略切换 |
| Mock Worker | 已实现 | OpenAI 兼容 SSE、Prometheus 指标、并发/排队模拟、故障/延迟注入 |
| 单元测试 | 37 个全部通过 | common 6、gateway 27、control-plane 4 |
| 端到端验证脚本 | 68 项检查全部通过 | `scripts/verify_platform.py` |
| 压测与调度对比 | 已实现并运行 | `scripts/benchmark.py`（单档位调度策略对比）与 `scripts/loadtest.py`（持久连接、多并发档位、固定 Token 数）；两轮实测与 A/B 见 [09 · 测试与性能实验](09-testing.md) 9.9 / 9.10 |
| Docker Compose 开发者栈 | 已实测核心服务 | `deploy/docker-compose.yml`：Redis / PostgreSQL / 控制面（容器内运行 mock worker 进程）/ 网关已启动并完成部署与流式调用验证；Prometheus / Grafana 配置已校验并构建镜像 |
| Kubernetes 清单 | 已提供 | `deploy/kubernetes/`：演示栈 + 真实 vLLM GPU Worker 模板 |
| Fabric8 Kubernetes 原生编排 | 规划中 | 当前控制面使用本地进程编排 + 外部 Worker 注册；RBAC / Manifest 已就绪 |
| KEDA 集成 | 规划中 | 当前使用内置扩缩容控制器；设计中的 KEDA ScaledObject 尚未接入运行时 |
| Prefix Cache-aware Routing / 多租户公平调度 | 规划中 | 阶段六进阶方向，未在代码中实现 |

## 13.2 代码结构

```text
InferMesh/
├── pom.xml                                # Maven 父工程（Spring Boot 3.4.7, Java 21）
├── infermesh-common/                      # 共享指标快照、Prometheus 解析、注册模型
├── infermesh-gateway/                     # WebFlux 网关 + 调度器 + SSE 代理 + 限流 + 熔断
│   ├── src/main/java/io/infermesh/gateway/
│   │   ├── auth/                          # API Key 过滤、请求属性
│   │   ├── ratelimit/                     # Redis Lua + 本地降级限流
│   │   ├── registry/                      # 静态配置 + Redis registry 合并
│   │   ├── metrics/                       # 周期性抓取 /health 与 /metrics
│   │   ├── scheduler/                     # 三种策略、Filter–Score–Pick、评估快照
│   │   ├── reservation/                   # Redis ZSET 租约（预占/释放/计数/降级）
│   │   ├── circuit/                       # 自研三态熔断器
│   │   ├── proxy/                         # 首 Token 前故障转移、SSE 代理、流式中断语义
│   │   └── web/                           # OpenAI 兼容 Controller、/internal/* 诊断
│   └── src/main/resources/application.yml
├── infermesh-control-plane/               # 控制面：管理 API、对账、扩缩容、Dashboard
│   ├── src/main/java/io/infermesh/control/
│   │   ├── api/                           # 管理 API DTO
│   │   ├── registry/                      # JDBC Repository、实体、Redis 注册发布
│   │   ├── orchestrator/                  # 本地进程编排器、租约检查
│   │   ├── reconcile/                     # Reconciler（扩缩/健康/重启/摘流）
│   │   ├── autoscaling/                   # 指标驱动扩缩容控制器
│   │   ├── manage/                        # 模型/部署/Worker 管理服务
│   │   ├── support/                       # Worker HTTP 客户端、Gateway 代理客户端
│   │   └── web/                           # AdminController、鉴权过滤器、异常处理
│   ├── src/main/resources/schema.sql      # PostgreSQL 表结构
│   └── src/main/resources/static/index.html  # 管理 Dashboard
├── infermesh-mock-worker/                 # vLLM 兼容 Mock Worker
├── scripts/                               # 构建、启动、停止、演示、验证、压测
├── deploy/
│   ├── docker-compose.yml                 # 开发者全栈
│   ├── docker/                            # 服务 Dockerfile
│   ├── prometheus/prometheus.yml
│   ├── grafana/provisioning/
│   └── kubernetes/                        # K8s 清单（演示栈 + 真实 vLLM Worker）
├── benchmarks/results/                    # 实测压测结果 JSON
└── docs/                                  # 本文档集
```

## 13.3 快速开始（本机）

### 前置条件

- Java 21（`java -version` 验证）
- Maven 3.9+（`mvn` 可在 PATH 中找到；脚本会自动定位 `JAVA_HOME`）
- Docker（用于 Redis、PostgreSQL；可选 vLLM 容器）
- 可选：NVIDIA GPU + NVIDIA Container Toolkit（用于真实 vLLM）

### 一键启动

```powershell
# 构建并运行单元测试（跳过测试可加 -SkipTests）
.\scripts\build.ps1

# 启动 Redis(16380) / PostgreSQL(15432)，再启动控制面与网关
.\scripts\start-local.ps1

# 注册模型、部署 2 副本、发起一次流式请求
.\scripts\demo.ps1
```

启动后可访问：

| 入口 | 地址 | 说明 |
| --- | --- | --- |
| 管理后台 | http://localhost:18081 | Dashboard（默认 Admin Key 见下） |
| 网关 API | http://localhost:18080 | OpenAI 兼容入口 |
| Prometheus | http://localhost:19090 | 仅在 Compose / 自行启动时可用 |
| Grafana | http://localhost:13000 | 仅在 Compose 启动时可用；admin/admin |

默认本地凭据（仅用于开发，**生产请覆盖**）：

| 配置 | 默认值 | 覆盖方式 |
| --- | --- | --- |
| Admin Key | `infermesh-admin-key` | `INFERMESH_ADMIN_KEY` |
| 普通 API Key | `infermesh-local-key`（600 rpm） | `INFERMESH_API_KEY` |
| 限流测试 Key | `infermesh-burst-key`（20 rpm） | 修改网关 `application.yml` |
| DB 密码 | `infermesh` | `CONTROL_PLANE_DB_PASSWORD` |

### 调用示例

```bash
curl -N http://localhost:18080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer infermesh-local-key" \
  -d '{
    "model": "qwen-7b",
    "stream": true,
    "max_tokens": 32,
    "messages": [{"role": "user", "content": "介绍一下分布式系统"}]
  }'
```

响应头会包含：

- `X-InferMesh-Request-Id`
- `X-InferMesh-Worker`（选中的 Worker）
- `X-InferMesh-Strategy`
- `X-InferMesh-Attempt`（`1` 表示首次尝试，`2` 表示故障转移后的重试）

### 停止

```powershell
.\scripts\stop-local.ps1              # 停止 Java 进程并移除 Redis/Postgres 容器
.\scripts\stop-local.ps1 -AppsOnly    # 只停止应用，保留基础设施容器
.\scripts\stop-local.ps1 -AppsOnly -Vllm   # 同时移除真实 vLLM 容器
```

## 13.4 验证与测试

```powershell
# 单元测试
.\scripts\test.ps1 -NoE2E

# 单元测试 + 端到端验证（需要 start-local 已运行）
.\scripts\test.ps1

# 仅端到端验证
python .\scripts\verify_platform.py
```

端到端脚本覆盖：

1. 网关/控制面健康检查、API Key 认证与错误格式
2. 模型注册、重复注册冲突
3. 部署 2 副本 → 对账拉起 Worker → Ready → Redis 注册 → 网关可见
4. 非流式推理、SSE 流式推理、响应头与用量
5. 10 并发请求的 Worker 分布与 Redis 租约释放（无扎堆、无泄漏）
6. 三种调度策略切换（Round Robin 交替、Least Loaded 并发分散、LLM-aware）
7. 每租户 Redis 令牌桶限流（200 + 429）
8. 扩容到 3 → 缩容到 1 的摘流、等待、终止
9. Worker 返回 500 时的自动重试 + 熔断打开 + Filter 隔离 + 手动恢复
10. 首 Token 前失败的透明故障转移（Attempt=2）
11. 流式已输出 Token 后的中断语义（`stream_interrupted` SSE 错误事件，不发送 `[DONE]`）
12. 单 Worker（`maxConcurrency=8`）下 12 个并发流式请求通过有界准入等待全部成功并以 `[DONE]` 结束
13. 删除模型后的注册表、Worker、网关视图清理

额外实测：

- **多 Gateway 共享 Redis 租约**：另行启动第二个网关实例（端口 18082，`infermesh.instance-id=gateway-2`），对 2 个 Mock Worker（每个 `maxConcurrency=8`）同时经 18080 / 18082 发送 16 个并发流式请求，结果 16/16 成功，两个网关各成功 8 个，Worker 分布恰好 8/8，请求结束后 Redis 中 `infermesh:worker:*` 租约键全部清空。说明 Lua 原子预占在多个网关副本之间仍能防止超卖。
- **Docker Compose 栈**：`docker compose -f deploy/docker-compose.yml up -d --build` 启动核心服务后，通过控制面 API 注册并部署 2 个 Mock Worker，经网关完成流式调用与 `/admin/gateway/workers` 代理查询，验证了容器网络下控制面容器内编排的 Worker 端口可达。
- **真实 vLLM 压测与稳定性**：两真实副本（同一 8GB GPU）以固定 64 Token 输出压测，c=16 稳定状态下 240 请求全部成功、753.66 tok/s、TTFT P95 98.68ms、Worker 分布 120/120；c=24 超容量短突发经有界等待成功率由 16/24 提升到 24/24；详见 [09 · 测试与性能实验](09-testing.md) 9.10。

## 13.5 接入真实 vLLM

已在 RTX 4070 Laptop 8GB（Docker GPU 直通）+ `vllm/vllm-openai:latest`（vLLM 0.35.0）+ `Qwen/Qwen2.5-0.5B-Instruct` 上验证。

```powershell
docker run -d --name infermesh-vllm --gpus all --shm-size=2g `
  -p 18010:8000 -v 'D:/Models/hf-cache:/root/.cache/huggingface' `
  vllm/vllm-openai:latest `
  --model Qwen/Qwen2.5-0.5B-Instruct `
  --served-model-name qwen-real `
  --max-model-len 2048 --gpu-memory-utilization 0.55 --enforce-eager

# 等待 /health 返回 200 后注册为外部 Worker
curl -X POST http://localhost:18081/admin/workers `
  -H "X-Admin-Key: infermesh-admin-key" -H "Content-Type: application/json" `
  -d '{"id":"vllm-real-1","url":"http://127.0.0.1:18010","model":"qwen-real","modelVersion":"v1","maxConcurrency":8,"queueCapacity":8}'
```

随后即可通过网关调用 `qwen-real`。网关直接解析 vLLM 原生 Prometheus 指标
（`vllm:num_requests_running`、`vllm:num_requests_waiting`、`vllm:kv_cache_usage_perc`、
`vllm:time_to_first_token_seconds`、`vllm:inter_token_latency_seconds`），对真实 Worker 与
Mock Worker 使用同一套调度逻辑。实测中还启动了第二个真实 vLLM 副本（`--gpu-memory-utilization 0.3`，端口 18011，注册为 `vllm-real-2`），
网关在 16 请求 / 4 并发下将流量分布到 `vllm-real-1=10` 与 `vllm-real-2=6`，全部成功，验证了真实多副本调度路径。

## 13.6 实现细节与设计文档的差异

| 设计文档 | 当前实现 | 原因 |
| --- | --- | --- |
| Spring Cloud Gateway 静态路由 | Spring Boot WebFlux + WebClient + Reactor Netty 自定义代理 | 目标 Worker 必须在请求时动态决定；纯 WebFlux 对 SSE 字节透传、首 Token 前故障转移更直接可控 |
| 设计中的并发计数器 + TTL | Redis ZSET 租约（requestId 为成员、过期时间为分值） | 天然支持逐请求 TTL 与幂等释放；避免长请求混合场景计数漂移 |
| 熔断使用 Resilience4j | 自研 `WorkerCircuitBreakerService`（CLOSED/OPEN/HALF_OPEN、窗口、慢调用） | 流式请求需要以 TTFT/首 Token 语义统计慢调用，自定义实现更精确且零额外依赖 |
| Kubernetes Fabric8 模型编排 | `LocalProcessOrchestrator`（本地 mock-worker JVM）+ `POST /admin/workers` 外部 Worker 注册；提供 K8s 清单与 RBAC | 当前开发机没有可用 Kubernetes 集群；本地编排可完整验证部署/扩缩/对账/恢复语义，接口与 K8s 模式一致 |
| KEDA Prometheus Scaler | 内置 `Autoscaler`（周期评估等待队列与 KV Cache，冷却/滞回控制） | 先自研以验证控制逻辑；KEDA 集成留作生产化演进 |
| 指标先经 Prometheus | 调度器直接周期抓取各 Worker `/metrics`（已暴露 Actuator Prometheus + Compose Prometheus） | 去掉请求路径对监控系统的依赖；同时保留 Prometheus 作为外部观测与告警数据源 |
| 设计中的 `maxConcurrency` 仅表示并发上限 | 网关预占上限；LLM-aware 的 `R` 压力取 `max(running, virtualInflight)`；同网关选择锁 + pending 计数 | 解决多个同网关请求在 Redis 往返期间同时选到"看起来空闲"的同一 Worker 的竞争问题 |
| 设计初始权重 0.35/0.25/0.25/0.15 | 默认权重 0.20/0.15/0.20/0.45；近等分候选轮转 `tie-break-epsilon=0.01` | 第二轮压测显示提高 TTFT 权重可避开慢副本，近等分轮转改善低并发公平性，见 9.10 |
| 过载立即返回 503 | 队列开启时进入 Redis 全局优先队列（V2），队列关闭时回退 `capacity-wait-ms` 轮询 | V2 压测：c=32 超容量 4× 时 160/160 成功；优先级隔离 P0 平均 TTFT 125ms vs P3 574ms |
| 设计中的共享 Leader 队列 + Pub/Sub 通知 | 已实现 Leader CAS 选主 + Redis 优先队列 + Owner 轮询 meta（50ms）；通知走轮询而非 Pub/Sub | 降低实现复杂度并容忍丢通知；后续可加 Pub/Sub 低延迟提示 |
| 设计中共享降级状态/多网关剔除 | 当前降级为单网关本地评估（L0–L3 + 手动覆盖）；多网关剔除共享 Hash 未实现，依赖现有健康检查/熔断/Redis 注册表 | 单网关/演示与压测已验证；多网关共享状态列入 V3 观测/控制面 |
| 设计中 DCGM/KV 池绝对显存可行性 | 当前路由使用 vLLM `kv_cache_usage_perc`（GPU KV 显存压力）、waiting 队列长度、EWMA TTFT/TPOT；未接入 DCGM 绝对显存 | vLLM 预分配 KV 池下设备 free 不代表请求可用显存；DCGM 与显式 KV 池字段列入 V3/后续 |

## 13.7 已知限制与下一步

1. **Kubernetes 原生模型编排**：当前控制面不直接创建 Kubernetes Deployment；需要补 `KubernetesOrchestrator`（Fabric8）与 Leader Election。
2. **KEDA**：当前扩缩容由内置控制器执行；可将阈值迁移为 ScaledObject + PromQL，或保留自研控制器。
3. **多副本网关的调度竞争**：单网关已用选择锁 + pending 计数消除扎堆；多网关仍可能在 Redis 往返窗口内同时选中同一 Worker，依赖 Lua 回退重选，后续可增加共享虚拟负载快照或随机化 tie-break。
4. **流式总时长超时**：当前强制首 Token 超时与流空闲超时；总请求超时对非流式生效，对长流式请求未强制截断。
5. **阶段六进阶能力**：Prefix Cache-aware Routing、多租户公平队列、模型灰度、P/D 分离尚未实现。
6. **Gateway 过载排队**：已实现固定等待预算的容量等待；更复杂的优先级队列、按租户背压与队列长度控制尚未实现，`capacity-wait-ms` 需按 SLO 调整。
7. **认证与密钥管理**：API Key 与 Admin Key 为配置文件明文默认值；生产应接入密钥管理、动态租户表与 Scope 控制。

相关实测数据见 [09 · 测试与性能实验](09-testing.md)。

