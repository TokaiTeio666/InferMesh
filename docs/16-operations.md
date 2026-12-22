# 16 · 运维手册

> 面向运行、部署、监控、故障处理与升级的实操文档。
> 架构与实现细节见 [13 · 实现说明与运行指南](13-implementation.md)；API 见 [14 · API 参考](14-api-reference.md)；配置见 [15 · 配置参考](15-configuration.md)。

## 16.1 部署形态

| 形态 | 适用场景 | 启动方式 | 验证程度 |
| --- | --- | --- | --- |
| 本机脚本（推荐开发/演示） | 本机 Java + Docker 基础设施，控制面以本地进程编排器管理 Mock Worker | `scripts/start-local.ps1` | 已完整实测（37 单测 + 68 项端到端） |
| Docker Compose | 单机容器化演示栈；控制面容器内启动 Mock Worker 子进程 | `scripts/build.ps1 -SkipTests` 后 `docker compose -f deploy/docker-compose.yml up -d --build` | 核心服务已实测；Prometheus/Grafana 配置已校验 |
| Kubernetes（演示栈） | 集群内运行控制面/网关 + Mock Worker；用于验证对账与 API | `deploy/kubernetes/` | 清单已提供；当前开发机无 K8s 集群，未做集群内实测 |
| Kubernetes + 真实 vLLM | GPU 集群，vLLM Worker 为独立 Pod/Service，通过 `/admin/workers` 注册 | `deploy/kubernetes/40-vllm-worker.yaml` + 注册命令 | 真实 vLLM 在 Docker 下单机已实测；K8s 清单待集群验证 |

## 16.2 日常启停与检查

### 本机脚本

```powershell
# 完整构建 + 单元测试 + 打包
.\scripts\build.ps1

# 仅打包，跳过测试
.\scripts\build.ps1 -SkipTests

# 启动基础设施（Redis:16380, PostgreSQL:15432）与平台
.\scripts\start-local.ps1

# 重启应用（保留基础设施容器）
.\scripts\start-local.ps1 -Restart

# 演示：注册模型 + 部署 2 副本 + 流式请求
.\scripts\demo.ps1

# 仅单测
.\scripts\test.ps1 -NoE2E

# 单测 + 端到端验证（平台需已启动）
.\scripts\test.ps1

# 停止应用但保留基础设施
.\scripts\stop-local.ps1 -AppsOnly

# 停止应用 + 移除 Redis/Postgres/真实 vLLM 容器
.\scripts\stop-local.ps1 -Vllm
```

### 启动后最小检查清单

```powershell
# 1. 健康检查
curl.exe -s http://127.0.0.1:18080/actuator/health
curl.exe -s http://127.0.0.1:18081/actuator/health

# 2. 控制面总览
curl.exe -s http://127.0.0.1:18081/admin/status -H "X-Admin-Key: infermesh-admin-key"

# 3. 网关实时 Worker 视图
curl.exe -s http://127.0.0.1:18081/admin/gateway/workers -H "X-Admin-Key: infermesh-admin-key"

# 4. 模型列表
curl.exe -s http://127.0.0.1:18080/v1/models -H "Authorization: Bearer infermesh-local-key"
```

### Docker Compose

```powershell
.\scripts\build.ps1 -SkipTests
docker compose -f deploy/docker-compose.yml up -d --build

# 仅启动核心服务（跳过 Prometheus/Grafana）
docker compose -f deploy/docker-compose.yml up -d --build infermesh-redis infermesh-postgres infermesh-control-plane infermesh-gateway

docker compose -f deploy/docker-compose.yml ps
docker compose -f deploy/docker-compose.yml logs -f infermesh-control-plane infermesh-gateway
docker compose -f deploy/docker-compose.yml down -v
```

> Compose 中的 PostgreSQL/Redis 使用容器临时数据（无持久卷，`down -v` 会删除数据），仅用于开发演示。生产请使用持久卷或托管服务。

### 优雅停机

- **网关**：Spring Boot 收到终止信号后会停止接收新请求并在宽限期内完成在途响应；如使用 Docker/K8s，确保 `terminationGracePeriodSeconds` 足够覆盖最长流式请求。
- **控制面**：本地编排器通过 `@PreDestroy` 停止其管理的 Worker 子进程；Reconciler 会在下次启动时根据数据库期望副本恢复 Worker。
- **缩容/删除模型**：遵循 `DRAINING` → 从 Redis 注册表摘流 → 等待租约归零或达到 `drain-max-wait-ms` → 终止进程，客户端在途流可继续完成。
- **强杀风险**：`Stop-Process -Force` 或 `kill -9` 不会执行 `@PreDestroy`，可能留下孤儿 Mock Worker 进程占用 `19001-19100` 端口；清理方式见 16.7。

## 16.3 接入真实 vLLM

### 单机 Docker 示例

```powershell
# 1. 启动 vLLM（需要 NVIDIA GPU + NVIDIA Container Toolkit）
docker run -d --name infermesh-vllm --gpus all --shm-size=2g `
  -p 18010:8000 `
  -v 'D:/Models/hf-cache:/root/.cache/huggingface' `
  vllm/vllm-openai:latest `
  --model Qwen/Qwen2.5-0.5B-Instruct `
  --served-model-name qwen-real `
  --max-model-len 2048 --gpu-memory-utilization 0.55 --enforce-eager

# 2. 等待就绪
curl.exe -s -o NUL -w "%{http_code}" http://127.0.0.1:18010/health

# 3. 注册为外部 Worker（控制面会探测 /health 并写入 Redis）
curl.exe -X POST http://127.0.0.1:18081/admin/workers `
  -H "X-Admin-Key: infermesh-admin-key" -H "Content-Type: application/json" `
  -d '{"id":"vllm-real-1","url":"http://127.0.0.1:18010","model":"qwen-real","modelVersion":"v1","maxConcurrency":8,"queueCapacity":8}'

# 4. 可选：注册模型元数据，便于 Dashboard 展示
curl.exe -X POST http://127.0.0.1:18081/admin/models `
  -H "X-Admin-Key: infermesh-admin-key" -H "Content-Type: application/json" `
  -d '{"modelId":"qwen-real","modelName":"Qwen2.5-0.5B (real vLLM)","version":"v1","modelPath":"Qwen/Qwen2.5-0.5B-Instruct","maxModelLen":2048}'

# 5. 等待网关刷新后调用
curl.exe -N http://localhost:18080/v1/chat/completions `
  -H "Content-Type: application/json" `
  -H "Authorization: Bearer infermesh-local-key" `
  -d '{"model":"qwen-real","stream":true,"max_tokens":32,"messages":[{"role":"user","content":"你好"}]}'
```

**多副本**：在第二块 GPU 或同一 GPU 剩余显存足够时，用另一宿主端口（如 `18011:8000`）启动第二个 vLLM，注册为 `vllm-real-2`。网关按 `max(running, virtualInflight)` / KV / TTFT 在其间调度。实测中同一 8GB GPU 以 `gpu-memory-utilization 0.3` 运行第二个副本可行，但需关注显存余量与 OOM。

### vLLM 指标要求

网关通过 `/metrics` 解析以下指标（不同 vLLM 版本名称可能略有差异，以实际输出为准）：

- `vllm:num_requests_running`
- `vllm:num_requests_waiting`
- `vllm:kv_cache_usage_perc`（旧版本可能为 `vllm:gpu_cache_usage_perc`，解析器已兼容）
- `vllm:time_to_first_token_seconds_sum` / `_count`
- `vllm:inter_token_latency_seconds_sum` / `_count`（也可能为 `vllm:time_per_output_token_seconds_*`）

若升级 vLLM 后发现调度分数异常，先访问 `http://<worker>/metrics | grep '^vllm:'` 核对名称，再调整 `infermesh-common/.../PrometheusMetricsParser`。

### 真实 Worker 的启停与故障

- 外部 Worker 不由控制面管理进程：vLLM 容器重启后保持相同 URL 即可自动恢复（Reconciler 会更新健康状态）。
- 变更端口/URL：先 `DELETE /admin/workers/{id}`，再以新 URL 重新 `POST /admin/workers`。
- vLLM 容器挂掉时，控制面会把 Worker 标记为 `UNHEALTHY` 并发布到 Redis；网关 Filter 会排除该实例。

## 16.4 监控与可观测性

### 采集端点

| 目标 | 端点 | 说明 |
| --- | --- | --- |
| 网关 | `:18080/actuator/prometheus` | 平台请求、调度、租约、熔断、限流指标 + JVM/HTTP 指标 |
| 控制面 | `:18081/actuator/prometheus` | JVM/HTTP 指标（当前无自定义业务 Counter） |
| Mock Worker | `:190xx/metrics` | vLLM 风格指标 |
| 真实 vLLM | `:18010/metrics`（或 K8s Service `/metrics`） | vLLM 原生指标 |
| Prometheus（Compose） | `:19090` | 配置见 `deploy/prometheus/prometheus.yml` |

Prometheus 配置中的 Mock Worker 目标覆盖 `19001–19005`；Worker 更多时扩展目标列表或改用 file_sd。

### 网关关键指标

| 指标 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `infermesh_proxy_requests_total` | Counter | `model`, `worker`, `stream`, `outcome` | 请求结果计数；outcome 含 `success`、`client_error`、`failure`、`timeout`、`stream_error`、`cancelled`、`no_worker`、`gateway_error` 等 |
| `infermesh_proxy_request_duration_seconds` | Timer | `model`, `worker`, `stream`, `outcome` | 请求端到端耗时 |
| `infermesh_ttft_seconds` | Timer | `model`, `worker` | 流式首帧到达耗时 |
| `infermesh_scheduler_decisions_total` | Counter | `strategy`, `result`, `worker` | 调度结果：`selected`、`reserve_conflict`、`reservation_exhausted`、`no_candidate` |
| `infermesh_scheduler_decision_latency_seconds` | Timer | — | 调度决策耗时 |
| `infermesh_reservation_total` | Counter | `result` | `acquired`、`conflict`、`acquired_fallback` 等 |
| `infermesh_retries_total` | Counter | `reason` | 故障转移重试原因（`upstream_500`、`first_token_timeout` 等） |
| `infermesh_stream_interrupted_total` | Counter | `worker` | 已开始流式后中断次数 |
| `infermesh_circuit_transitions_total` | Counter | `state` | 熔断状态迁移次数 |
| `infermesh_rate_limit_decisions_total` | Counter | `tenant`, `result`, `fallback` | 限流放行/拒绝 |
| `infermesh_capacity_wait_total` | Counter | — | 因合格 Worker 并发租约已满而进入容量等待的调度次数（队列关闭回退路径） |
| `infermesh_capacity_wait_exhausted_total` | Counter | — | 容量等待超过 `capacity-wait-ms` 后仍无槽位并返回 503 的次数 |
| `infermesh_queue_enqueued_total` | Counter | `result` | 入队结果计数 |
| `infermesh_queue_admitted_total` | Counter | `model` | 队列准入成功次数 |
| `infermesh_queue_rejected_total` | Counter | `reason` | `queue_full`/`tenant_queue_full`/`duplicate` 等拒绝 |
| `infermesh_queue_timeout_total` | Counter | `model` | 排队超时次数 |
| `infermesh_queue_expired_total` | Counter | `model` | Expiry 清理的过期队列入队项 |
| `infermesh_queue_wait_seconds` | Timer | `model` | 队列等待耗时 |
| `infermesh_degradation_level` | Gauge | — | 当前降级级别 0–3 |
| `infermesh_degradation_transitions_total` | Counter | `from`, `to` | 降级级别迁移次数 |
| `infermesh_degradation_rejections_total` | Counter | `level`, `priority` | 降级策略拒绝次数 |
| `infermesh_proxy_requests_total` 等 | — | `application=infermesh-gateway` | 公共标签 |

### 常用 PromQL

```promql
# 各 Worker 请求速率
sum by (worker) (rate(infermesh_proxy_requests_total[1m]))

# 失败率（排除客户端错误）
sum(rate(infermesh_proxy_requests_total{outcome=~"failure|timeout|stream_error"}[5m]))
  / sum(rate(infermesh_proxy_requests_total[5m]))

# 流式 TTFT P95（按 Worker）
histogram_quantile(0.95, sum by (le, worker) (rate(infermesh_ttft_seconds_bucket[5m])))

# 重试速率
sum by (reason) (rate(infermesh_retries_total[5m]))

# 熔断打开次数
increase(infermesh_circuit_transitions_total{state="OPEN"}[15m])

# Worker 等待队列与 KV Cache
sum by (model_name) (vllm:num_requests_waiting)
avg by (model_name) (vllm:kv_cache_usage_perc)
```

### 日志

| 文件 / 来源 | 位置 | 关注内容 |
| --- | --- | --- |
| 控制面 | `.run/control-plane.log`、`.run/control-plane.err.log`（脚本启动）；Compose `docker compose logs` | 模型注册/部署、Reconciler 状态变化、扩缩容事件、Redis 发布告警 |
| 网关 | `.run/gateway.log`、`.run/gateway.err.log` | 启动配置、调度 debug 日志（需 DEBUG）、流式中断告警、降级告警 |
| Mock Worker | `logs/workers/{workerId}.log`（脚本）；`/app/logs/workers/*.log`（Compose） | 启动、就绪、fault 配置、异常 |
| 真实 vLLM | `docker logs infermesh-vllm` | 模型下载/加载、显存、请求日志 |
| 验证 / 压测 | 控制台输出 + `benchmarks/results/*.json` | 实验结果 |

默认日志不记录 Prompt 与生成内容；排障时建议结合 `X-InferMesh-Request-Id` 与网关响应头中的 Worker ID 定位。

### Grafana（Compose）

Compose 已通过 `deploy/grafana/provisioning/datasources/prometheus.yml` 自动配置 Prometheus 数据源。
访问 `http://localhost:13000`（admin/admin），可导入或手工创建以下面板：

- 请求速率 / 错误率 / 重试速率（按 Worker、模型）
- TTFT P50/P95/P99 与 TPOT
- 各 Worker `vllm:num_requests_running` / `waiting` / `kv_cache_usage_perc`
- `infermesh_circuit_transitions_total`、`infermesh_stream_interrupted_total`、`infermesh_rate_limit_decisions_total`

## 16.5 扩缩容与容量管理

- **触发条件**：仅 `autoscalingEnabled=true` 的部署参与；平均等待请求 > 5/Worker 或平均 KV Cache > 0.85 触发 +1；完全空闲且 KV < 0.25 持续超过 `scaleDownCooldown` 触发 -1。
- **手动触发评估**：`POST /admin/autoscaling/evaluate`（通过 `GET /admin/autoscaling/status` 查看冷却与最近动作）。
- **过载准入**：当所有合格 Worker 的并发租约已满时，网关默认按 50ms 轮询等待最多 `infermesh.proxy.capacity-wait-ms=3000` 再返回 503（可通过环境变量 `INFERMESH_CAPACITY_WAIT_MS` 或启动参数覆盖）。该值越大，突发时成功率越高但排队尾延迟越大，需按业务 SLO 调整；过载行为压测数据见 [09 · 测试与性能实验](09-testing.md) 9.10。
- **扩缩边界**：`minReplicas` / `maxReplicas`；Ready 副本数未追上期望副本时不会继续扩容。
- **Mock 环境注意**：网关预占并发上限等于 Worker `maxConcurrency`，因此等待队列通常不会增长；Mock 场景下扩缩容主要由 KV Cache 指标驱动。真实 vLLM 可通过调高网关侧 `maxConcurrency`（若希望允许在推理引擎内排队）来观察等待队列指标。
- **GPU 资源**：本地编排器不具备 GPU 调度能力；K8s 生产环境需监控 GPU 可分配量、Pending Pod 与 `nvidia.com/gpu` 配额，不能把"副本数增加"等同于"容量增加"。
- **控制面副本**：当前 Reconciler 仅进程内互斥（`AtomicBoolean`），**不要同时运行多个控制面实例对同一数据库进行对账**；如需控制面多副本，需先实现 Leader Election（K8s Lease）。
- **网关副本**：网关无状态，可水平扩展；多网关共享 Redis 注册表、限流桶与租约。实测两网关 + Redis Lua 在 16 并发下无超卖。

## 16.6 配置变更与升级流程

1. **备份数据库**（开发容器）：

   ```powershell
   docker exec infermesh-postgres pg_dump -U infermesh infermesh > backup.sql
   ```

2. **停止应用**（保留基础设施）：

   ```powershell
   .\scripts\stop-local.ps1 -AppsOnly
   ```

3. **拉取/更新代码并构建测试**：

   ```powershell
   .\scripts\build.ps1
   ```

4. **启动并确认对账恢复**：

   ```powershell
   .\scripts\start-local.ps1 -SkipInfra
   ```

   - `schema.sql` 使用 `CREATE TABLE IF NOT EXISTS` / `CREATE [UNIQUE] INDEX IF NOT EXISTS`，幂等执行。
   - Reconciler 会按数据库中的部署记录重新拉起 Mock Worker 进程并刷新 Redis 注册表。
   - 外部 vLLM Worker 记录仍在数据库中，若服务地址不变会自动恢复为 `READY`。

5. **回归验证**：

   ```powershell
   python .\scripts\verify_platform.py
   ```

6. **回滚**：停止应用，切回上一版 jar / 镜像后启动；如数据库结构有破坏性变更，用 `backup.sql` 恢复（`psql -U infermesh -d infermesh -f backup.sql`）。当前 schema 为追加式，通常无需回滚数据。

升级真实 vLLM 时：

- 先 `docker pull` 新镜像，保留旧容器用于回滚；
- 确认 `/metrics` 指标名与 `/v1/chat/completions` 行为兼容；
- 逐副本替换或临时移除旧外部 Worker 注册，再注册新 Worker。

## 16.7 故障排查

| 现象 | 可能原因 | 排查 / 处理 |
| --- | --- | --- |
| 端口被占用（18080/18081/16380/15432/190xx） | 上一次应用/容器未退出，或其他服务占用 | `Get-NetTCPConnection -State Listen -LocalPort <port>`；`scripts/stop-local.ps1`；检查 `java.exe` 命令行；更换端口或清理进程 |
| 控制面启动失败：`worker jar not found` | 未构建 `infermesh-mock-worker`，或 `INFERMESH_WORKER_JAR` 路径错误 | 执行 `scripts/build.ps1`；确认相对路径基于启动工作目录；或显式设置 `INFERMESH_WORKER_JAR` |
| Worker 一直 `STARTING` | 子进程未启动/端口冲突/启动较慢 | 查看 `logs/workers/{workerId}.log`；`curl http://127.0.0.1:190xx/health`；确认端口范围空闲 |
| Worker `UNHEALTHY` | 健康检查失败、进程死亡、Mock 处于 `NOT_READY` | `curl <endpoint>/health` 与 `/internal/status`；重置 Mock 故障 `POST /internal/fault {"mode":"NORMAL"}`；查看控制面日志是否自动重启 |
| 网关日志警告无法刷新 Registry | Redis 不可达或键前缀不一致 | 确认 Redis 容器/端口；对齐 `infermesh.redis.key-prefix` 与 `infermesh.control-plane.registry.key-prefix`、`registry-key` 与 `registry.key` |
| 请求返回 `404 model_not_found` | 模型未注册/没有 Worker 使用该模型/网关注册表尚未刷新 | 检查 `/admin/models/{id}` 与 `/admin/gateway/workers`；等待 2–4 秒注册表刷新；确认 Worker 的 `modelId` 与请求 `model` 一致 |
| 请求返回 `503 no_available_worker` | 没有合格 Worker（全部 DRAINING/UNHEALTHY/熔断/被过滤），或合格 Worker 的并发租约在等待 `capacity-wait-ms` 后仍满 | 查 `/admin/gateway/workers` 的 `filterReason`、`circuitState`、`virtualInflight` 与 `infermesh_capacity_wait_exhausted_total`；扩容；重置熔断 `/internal/circuit/reset?workerId=...`；必要时增大 `proxy.capacity-wait-ms` |
| 请求返回 `503 no_workers` | Redis 中没有任何 Worker 注册 | 确认控制面已启动且 Redis 发布成功；`GET /admin/status` 查看 `redisAvailable` / `publishedWorkers` |
| 请求返回 `503 circuit_open` | 所有候选 Worker 均被熔断打开 | 查控制面 Worker 日志/指标；修复慢/错 Worker；等待 `open-duration-ms` 半开探测或手动 reset |
| 请求返回 `429 rate_limit_exceeded` | 令牌桶耗尽 | 等待 `X-RateLimit-*` 恢复；换用其他 API Key；调整 `infermesh.auth.api-keys[].rpm`；Redis 不可用时检查本地回退与 `rate-limit.local-fallback-enabled` |
| 请求返回 `502 upstream_error` / `504 upstream_timeout` | Worker 返回 5xx/429/408、连接失败或首 Token 超时且重试耗尽 | 查 Worker `/health`、`/metrics`、日志；`/admin/gateway/workers` 查看 attempt/熔断；检查 `proxy.first-token-timeout-ms` 与 Worker 负载 |
| 流式输出中途收到 `stream_interrupted` 且连接关闭 | 上游在已输出 Token 后断开/超时（设计不支持透明重试） | 查 Worker 日志与网络；客户端可用 `request_id` 重新发起；mock 场景检查是否遗留 `FAIL_AFTER_N_TOKENS` 故障模式 |
| 请求随机落到慢 Worker | Round Robin 不看负载；或 LLM-aware 指标过期/权重不适合 | 切换 `least-loaded` / `llm-aware`；查看 `/internal/workers` 的 `score` 与 `staleMetrics`；检查 Prometheus 指标抓取 |
| Dashboard 显示 Gateway unreachable | 网关未启动、`INFERMESH_GATEWAY_URL` 错误、Admin Key 不一致 | 检查 `infermesh.control-plane.gateway-url`；确认两端 `INFERMESH_ADMIN_KEY` 一致；直接 `curl http://127.0.0.1:18080/actuator/health` |
| Redis 容器挂了 | 容器退出、端口冲突、Docker 异常 | `docker ps -a`；`docker logs infermesh-redis`；重启容器。网关会进入本地限流/租约降级；控制面注册表无法发布，恢复后自动继续 |
| PostgreSQL 挂了 | 容器退出/连接失败 | 控制面健康变 DOWN、`/admin/**` 失败；已部署模型的数据面推理不受影响（网关读 Redis）。重启容器；开发容器无持久卷，重启后需重新注册模型/部署 |
| 真实 vLLM 请求 500 / 启动失败 | 模型加载失败、显存不足、GPU 设备插件问题、参数错误 | `docker logs infermesh-vllm`；`nvidia-smi`；降低 `gpu-memory-utilization` 或 `max-model-len`；K8s 查 `kubectl describe pod` 与 Pending 事件 |
| 控制面重复/僵死 Worker 且端口被占 | 强杀控制面后遗留子进程，或数据库/注册表不一致 | `Get-CimInstance Win32_Process -Filter "Name='java.exe'"` 找到 `infermesh-mock-worker` 进程并结束；`DELETE /admin/models/{id}` 后重新部署 |
| 对账状态不收敛 | 本地编排进程存活但 `/health` 持续失败；端口不可达；`worker-host` 配置在容器内不可解析 | 查看控制面日志中 `UNHEALTHY`/`RESTARTING`；确认 `INFERMESH_WORKER_HOST` 可从控制面与网关访问（Compose 用服务名，K8s 用 `POD_IP`） |
| `verify_platform.py` 某步超时 | 平台未启动/模型未就绪/配置被修改（如 `auth.enabled=false` 或限流阈值） | 先看脚本输出中第一条 `[FAIL]`；对照 `GET /admin/status`、`/admin/gateway/workers`；确保用默认 keys 启动或传入 `--admin-key` / `--api-key` / `--burst-key` |
| 请求 `503 queue_full` / `queue_timeout` | 队列深度达到上限或超过 `queue.max-wait-ms` | 查看 `/internal/degradation` 的 `queueDepth` 与 Redis `queue:*` 键；扩容；增大 `queue.max-wait-ms`/`model-max-depth`；检查是否有 Worker 变慢 |
| 请求 `503 degraded_l1/l2/l3` | 自动/手动降级策略拒绝当前优先级 | 查看 `GET /internal/degradation`；确认是否因 Worker 不可用/队列过深/EWMA TTFT 超阈值；必要时 `POST /internal/degradation/clear` 或调整优先级；修复 Worker 后被拒请求重试 |
| 队列模型一直不消费 | 没有 Leader、所有 Worker 不可用或 Owner 心跳缺失 | 检查 `dispatch:leader` 键与网关日志 `wait-queue ownerId`；确认 `gateway:alive:*` 心跳；确认 `GET /internal/workers` 有 eligible=true 的 Worker；检查 `queue:meta:*` 状态 |

### 快速复位命令

```powershell
# 清除所有 Mock Worker 故障模式（受管 Worker 端口范围 19001-19100）
19001..19100 | ForEach-Object {
  try { Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:$_/internal/fault" -ContentType 'application/json' -Body '{"mode":"NORMAL"}' -TimeoutSec 1 | Out-Null } catch {}
}

# 将调度策略切回 llm-aware
curl.exe -s -X POST "http://127.0.0.1:18081/admin/gateway/strategy?strategy=llm-aware" -H "X-Admin-Key: infermesh-admin-key"

# 重启全部应用（保留 Redis/Postgres）
.\scripts\start-local.ps1 -Restart

# 手动设置/清除降级级别（示例：L2 持续 60s）
curl.exe -X POST "http://localhost:18080/internal/degradation/override?level=2&ttlMs=60000" `
  -H "X-Admin-Key: infermesh-admin-key" -H "Content-Type: application/json" -d '{"level":2,"ttlMs":60000}'
curl.exe -X POST "http://localhost:18080/internal/degradation/clear" -H "X-Admin-Key: infermesh-admin-key"
```

## 16.8 安全清单

> 当前实现面向本地开发/演示，以下项目在生产环境必须落实。

- [ ] **替换默认密钥**：`INFERMESH_ADMIN_KEY`、`INFERMESH_API_KEY`、数据库密码、Grafana 密码；使用 Secret/密钥管理服务，不提交到 Git（`.gitignore` 已忽略常见本地覆盖文件）。
- [ ] **TLS 与入口**：在网关前部署反向代理/Ingress 终止 TLS；限制管理端口（18081）与内部端口（18080 `/internal/**`、Mock Worker `/internal/**`）仅内网可达。
- [ ] **网关 Admin Key 与控制面 Admin Key**：分别设置为不同强密钥；`/internal/**` 的 reset/strategy 接口仅运维可用。
- [ ] **Mock Worker 故障注入接口**：`/internal/fault` 无鉴权，生产环境不要部署 Mock Worker 或将其限制在隔离网络。
- [ ] **租户与配额**：API Key 存于配置明文；生产应接入动态租户/密钥表、按租户配额与配额审计。
- [ ] **数据库与 Redis**：启用认证与 TLS，避免公网暴露；生产使用主从/集群与备份。
- [ ] **Kubernetes RBAC**：`deploy/kubernetes/20-control-plane.yaml` 中的 Role 仅授予必要资源；`infermesh-secrets` 登录后立即替换。
- [ ] **日志脱敏**：当前平台日志不记录 Prompt/输出；如开启调试/访问日志，需避免泄露敏感内容。
- [ ] **镜像与依赖**：固定 vLLM 及基础镜像版本，定期扫描漏洞；Java 依赖由 Maven 管理，注意升级安全公告。

## 16.9 备份、恢复与数据生命周期

| 数据 | 存储位置 | 是否关键 | 备份 / 恢复 |
| --- | --- | --- | --- |
| 模型、版本、部署期望状态 | PostgreSQL `model` / `model_version` / `deployment` | 是（控制面恢复依赖） | `pg_dump` / `psql` 恢复；恢复后启动控制面由 Reconciler 重建 Mock Worker |
| Worker 实例实际状态 | PostgreSQL `worker_instance` | 派生数据 | 可随 `pg_dump` 一起备份；也可删除后由对账重建（受管 Worker） |
| Worker 注册表、并发租约、限流桶 | Redis | 否（临时协调态） | 无需备份；控制面/网关启动后自动重建（租约/限流桶短暂清零） |
| 模型权重 | 外部路径/卷（如 `D:/Models/hf-cache`） | 可选 | 大文件可重新下载；如需离线部署，备份缓存卷 |
| 压测结果 | `benchmarks/results/*.json` | 是（实验记录） | 随 Git 仓库版本管理 |
| Worker 运行日志 | `logs/workers/`、`.run/` | 否 | 按保留策略轮转/清理；已加入 `.gitignore` |

## 16.10 已知运维限制

1. 控制面不支持多活（无 Leader Election）；同一时刻只运行一个对账控制面。
2. 本地编排器的 Worker 进程生命周期与控制面进程绑定；强杀控制面会留下孤儿进程。
3. Kubernetes 清单为演示/模板，尚未经过集群内端到端验证；Fabric8 Kubernetes 原生编排未接入。
4. KEDA 尚未接入，扩缩容使用控制面内置控制器；无 GPU 资源容量感知。
5. Redis / PostgreSQL Compose 配置为单副本无持久卷，仅适合开发。
6. 流式请求未强制总时长上限（仅首 Token 超时与帧间空闲超时）；长流式请求需结合客户端超时与限流控制。

