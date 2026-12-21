# 15 · 配置参考

> 本文档列出当前实现中所有可配置项、默认值与环境变量覆盖方式。
> 配置定义来源：`infermesh-gateway/src/main/resources/application.yml`、
> `infermesh-control-plane/src/main/resources/application.yml`、
> `infermesh-mock-worker/src/main/resources/application.yml` 及对应 `*Properties` 类。

## 15.1 配置优先级

Spring Boot 标准优先级（高 → 低）：

1. 命令行参数：`--infermesh.scheduler.strategy=round-robin`
2. 环境变量（见各表中的 `环境变量` 列；Spring relaxed binding 也支持部分属性的大写下划线形式）
3. `application.yml`

启动脚本会设置 `JAVA_HOME`；其余参数通过继承的环境变量或追加到 `java -jar` 命令行传入。

示例：临时开启回调调试（PowerShell）

```powershell
$env:INFERMESH_SCHEDULER_STRATEGY = 'least-loaded'
$env:INFERMESH_AUTOSCALING_ENABLED = 'false'
.\scripts\start-local.ps1 -Restart
```

示例：直接传 JVM/应用参数

```powershell
java -jar infermesh-gateway/target/infermesh-gateway-0.1.0-SNAPSHOT.jar `
  --server.port=18080 `
  --infermesh.scheduler.strategy=llm-aware `
  --infermesh.proxy.max-retries=3
```

## 15.2 端口与默认凭据

| 服务 / 组件 | 默认端口 | 说明 |
| --- | --- | --- |
| `infermesh-gateway` | `18080` | OpenAI 兼容 API + `/internal/**` + `/actuator/**` |
| `infermesh-control-plane` | `18081` | `/admin/**` + Dashboard `/` + `/actuator/**` |
| `infermesh-mock-worker`（standalone） | `18001` | 仅手动启动时；受管 Worker 使用 `19001-19100` |
| 受管 Mock Worker 端口范围 | `19001` – `19100` | 控制面本地编排器分配 |
| Redis（宿主映射） | `16380` → 容器 `6379` | Compose / `start-infra.ps1` |
| PostgreSQL（宿主映射） | `15432` → 容器 `5432` | Compose / `start-infra.ps1` |
| 真实 vLLM 示例映射 | `18010`、`18011` → 容器 `8000` | 通过 `POST /admin/workers` 注册 |
| Prometheus（Compose） | `19090` → 容器 `9090` | 仅 Compose 启动时 |
| Grafana（Compose） | `13000` → 容器 `3000` | 仅 Compose 启动时 |

### 本地开发默认凭据

| 凭据 | 默认值 | 配置位置 | 说明 |
| --- | --- | --- | --- |
| Admin Key | `infermesh-admin-key` | Gateway `INFERMESH_ADMIN_KEY` / Control-plane `INFERMESH_ADMIN_KEY` | 两端必须一致，Dashboard 与 `/internal/**`、`/admin/**` 使用 |
| 普通 API Key | `infermesh-local-key` | Gateway `INFERMESH_API_KEY` | 租户 `demo`，600 rpm |
| 限流测试 Key | `infermesh-burst-key` | Gateway `infermesh.auth.api-keys[1]` | 租户 `burst-test`，20 rpm |
| PostgreSQL 用户/库/密码 | `infermesh` / `infermesh` / `infermesh` | Control-plane `CONTROL_PLANE_DB_*` | 开发容器默认值 |
| Grafana | `admin` / `admin` | Compose `GF_SECURITY_ADMIN_*` | 仅 Compose |

> **生产环境必须覆盖所有默认凭据**，并限制 `/internal/**`、Mock Worker `/internal/**` 的访问范围。

## 15.3 网关配置（`infermesh-gateway`）

前缀：`infermesh.*`。对应类：`io.infermesh.gateway.config.GatewayProperties`。

### 基础与认证

| 属性 | 默认值 | 环境变量 | 说明 |
| --- | --- | --- | --- |
| `server.port` | `18080` | — | HTTP 端口 |
| `infermesh.instance-id` | `gateway-1` | `GATEWAY_INSTANCE_ID` | 实例标识 |
| `infermesh.auth.enabled` | `true` | `INFERMESH_AUTH_ENABLED` | 是否校验 API Key / Admin Key |
| `infermesh.auth.admin-key` | `infermesh-admin-key` | `INFERMESH_ADMIN_KEY` | 管理接口密钥 |
| `infermesh.auth.api-keys[].key` | `infermesh-local-key` | `INFERMESH_API_KEY`（仅第一项） | API Key |
| `infermesh.auth.api-keys[].tenant` | `demo` | — | 租户名（限流维度） |
| `infermesh.auth.api-keys[].rpm` | `600` | — | 每租户每分钟请求上限；≤0 时取 `rate-limit.default-rpm` |

### Redis 与 Worker 注册

| 属性 | 默认值 | 环境变量 | 说明 |
| --- | --- | --- | --- |
| `spring.data.redis.host` | `127.0.0.1` | `REDIS_HOST` | Redis 地址 |
| `spring.data.redis.port` | `16380` | `REDIS_PORT` | Redis 端口 |
| `spring.data.redis.timeout` | `800ms` | — | 命令超时 |
| `spring.data.redis.connect-timeout` | `500ms` | — | 连接超时 |
| `infermesh.redis.enabled` | `true` | `INFERMESH_REDIS_ENABLED` | 关闭后使用静态 Worker + 本地限流/租约 |
| `infermesh.redis.key-prefix` | `infermesh:` | — | 租约键前缀，必须与控制面一致 |
| `infermesh.redis.registry-key` | `infermesh:registry:workers` | — | 控制面发布的注册表 Hash 键 |
| `infermesh.redis.registry-refresh-ms` | `2000` | — | 从 Redis 刷新注册表周期 |
| `infermesh.redis.inflight-refresh-ms` | `500` | — | 刷新共享并发租约计数的周期 |
| `infermesh.workers[]` | 空 | — | 静态 Worker 列表；每项：`id`、`url`、`model`、`model-version`、`max-concurrency`、`queue-capacity` |

静态 Worker YAML 示例：

```yaml
infermesh:
  workers:
    - id: worker-a
      url: http://127.0.0.1:19001
      model: qwen-7b
      model-version: v1
      max-concurrency: 8
      queue-capacity: 16
```

### 调度器

| 属性 | 默认值 | 环境变量 | 说明 |
| --- | --- | --- | --- |
| `infermesh.scheduler.strategy` | `llm-aware` | `INFERMESH_SCHEDULER_STRATEGY` | `round-robin` / `least-loaded` / `llm-aware`；运行时可热切换 |
| `infermesh.scheduler.waiting-weight` | `0.20` | — | 等待队列压力权重 `Q`（第二轮压测后由 0.35 调整） |
| `infermesh.scheduler.running-weight` | `0.15` | — | 运行/虚拟并发压力权重 `R`（由 0.25 调整） |
| `infermesh.scheduler.kv-cache-weight` | `0.20` | — | KV Cache 压力权重 `K`（由 0.25 调整） |
| `infermesh.scheduler.ttft-weight` | `0.45` | — | TTFT 压力权重 `T`（由 0.15 调整，提高慢副本规避能力） |
| `infermesh.scheduler.max-kv-cache-usage` | `0.95` | — | LLM-aware 过滤阈值；超过则 `FILTERED_KV_SATURATED` |
| `infermesh.scheduler.ttft-target-seconds` | `2.0` | — | 归一化 `T = min(1, avgTtft / target)` 的目标值 |
| `infermesh.scheduler.max-pick-attempts` | `3` | — | 预占冲突时最多尝试的候选 Worker 数 |
| `infermesh.scheduler.tie-break-epsilon` | `0.01` | `INFERMESH_SCHEDULER_TIE_EPSILON` | LLM-aware 近等分候选轮转阈值；`0` 关闭近等分轮转 |

### 指标采集

| 属性 | 默认值 | 说明 |
| --- | --- | --- |
| `infermesh.metrics.scrape-interval-ms` | `2000` | 周期抓取各 Worker `/health` 与 `/metrics` 的间隔 |
| `infermesh.metrics.stale-after-ms` | `10000` | 指标超过该时长视为过期，LLM-aware 进入基于虚拟并发的降级评分 |
| `infermesh.metrics.scrape-timeout-ms` | `1500` | 单次抓取超时 |

### 并发租约预占

| 属性 | 默认值 | 说明 |
| --- | --- | --- |
| `infermesh.reservation.enabled` | `true` | 关闭后不预占并发额度（仅调试用） |
| `infermesh.reservation.default-max-concurrency` | `16` | Worker 未配置并发上限时使用 |
| `infermesh.reservation.lease-ttl-ms` | `120000` | 单次租约 TTL（应大于最长请求耗时）；ZSET 键 TTL = TTL + 5s |
| `infermesh.reservation.local-fallback-enabled` | `true` | Redis 不可用时回退本地租约表；`false` 表示 fail-closed |

### 代理、超时与重试

| 属性 | 默认值 | 说明 |
| --- | --- | --- |
| `infermesh.proxy.connect-timeout-ms` | `3000` | 连接 Worker 超时 |
| `infermesh.proxy.response-timeout-ms` | `60000` | Reactor Netty 响应超时（等待响应头） |
| `infermesh.proxy.first-token-timeout-ms` | `15000` | 流式首帧超时；超时可在未向客户端提交响应头前故障转移 |
| `infermesh.proxy.stream-idle-timeout-ms` | `60000` | 流式首帧后的帧间空闲超时 |
| `infermesh.proxy.total-timeout-ms` | `300000` | 非流式总超时 / 建立流式前的总超时 |
| `infermesh.proxy.max-retries` | `2` | 失败后的最大重试次数（总尝试数 = 1 + max-retries）；仅限首 Token 前失败 |
| `infermesh.proxy.capacity-wait-ms` | `3000` | 合格 Worker 的并发租约已满时，最多等待槽位的时长；`0` 表示立即返回 503 |
| `infermesh.proxy.capacity-retry-interval-ms` | `50` | 容量等待期间重新调度的间隔 |

### 熔断器

| 属性 | 默认值 | 说明 |
| --- | --- | --- |
| `infermesh.circuit-breaker.enabled` | `true` | 是否启用 |
| `infermesh.circuit-breaker.window-size` | `10` | 滑动窗口调用数 |
| `infermesh.circuit-breaker.minimum-calls` | `5` | 评估前最小调用数 |
| `infermesh.circuit-breaker.failure-rate-threshold` | `0.5` | 失败率阈值 |
| `infermesh.circuit-breaker.slow-call-threshold-ms` | `8000` | 慢调用判定阈值（流式以 TTFT、非流式以总耗时计） |
| `infermesh.circuit-breaker.slow-call-rate-threshold` | `0.5` | 慢调用率阈值 |
| `infermesh.circuit-breaker.open-duration-ms` | `15000` | OPEN 持续时间，到期转 HALF_OPEN |
| `infermesh.circuit-breaker.half-open-max-calls` | `2` | HALF_OPEN 最大探测并发 |

### 限流

| 属性 | 默认值 | 说明 |
| --- | --- | --- |
| `infermesh.rate-limit.enabled` | `true` | 是否启用 |
| `infermesh.rate-limit.default-rpm` | `600` | 默认每分钟额度 & 令牌桶容量 |
| `infermesh.rate-limit.local-fallback-enabled` | `true` | Redis 不可用时回退本地令牌桶；`false` 表示拒绝请求 |

### 网关 Actuator

| 配置 | 默认值 | 说明 |
| --- | --- | --- |
| `management.endpoints.web.exposure.include` | `health,info,prometheus` | 暴露端点 |
| `management.health.redis.enabled` | `false` | Redis 不可用不应让网关健康检查失败（平台进入本地降级） |

## 15.4 控制面配置（`infermesh-control-plane`）

前缀：`infermesh.control-plane.*`。对应类：`io.infermesh.control.config.ControlPlaneProperties`。

### 数据源与 Redis

| 属性 / 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `server.port` | `18081` | HTTP 端口 |
| `spring.datasource.url` / `CONTROL_PLANE_DB_URL` | `jdbc:postgresql://127.0.0.1:15432/infermesh` | JDBC URL |
| `spring.datasource.username` / `CONTROL_PLANE_DB_USER` | `infermesh` | DB 用户 |
| `spring.datasource.password` / `CONTROL_PLANE_DB_PASSWORD` | `infermesh` | DB 密码 |
| `spring.datasource.driver-class-name` / `CONTROL_PLANE_DB_DRIVER` | `org.postgresql.Driver` | 驱动 |
| `spring.sql.init.mode` | `always` | 每次启动执行幂等 `schema.sql` |
| `spring.data.redis.host` / `REDIS_HOST` | `127.0.0.1` | Redis 地址 |
| `spring.data.redis.port` / `REDIS_PORT` | `16380` | Redis 端口 |

### 控制面基础

| 属性 | 默认值 | 环境变量 | 说明 |
| --- | --- | --- | --- |
| `infermesh.control-plane.instance-id` | `control-plane-1` | `CONTROL_PLANE_INSTANCE_ID` | 实例标识 |
| `infermesh.control-plane.admin-key` | `infermesh-admin-key` | `INFERMESH_ADMIN_KEY` | `/admin/**` 鉴权；与网关 Admin Key 一致 |
| `infermesh.control-plane.gateway-url` | `http://127.0.0.1:18080` | `INFERMESH_GATEWAY_URL` | Dashboard 代理网关的地址 |
| `infermesh.control-plane.registry.key` | `infermesh:registry:workers` | — | 发布到 Redis 的注册表 Hash 键 |
| `infermesh.control-plane.registry.key-prefix` | `infermesh:` | — | 读取租约键用前缀，必须与网关一致 |
| `infermesh.control-plane.reconcile.interval-ms` | `1500` | — | Reconciler 调度周期（`@Scheduled fixedDelay`） |

### 本地编排器（`orchestrator`）

| 属性 | 默认值 | 环境变量 | 说明 |
| --- | --- | --- | --- |
| `mode` | `local` | `INFERMESH_ORCHESTRATOR_MODE` | `local` 启停 Mock Worker 子进程；`external` 只做健康检查与注册（用于手工启动 Worker） |
| `worker-host` | `127.0.0.1` | `INFERMESH_WORKER_HOST` | 写入 Worker endpoint 的主机名；Compose 中为 `infermesh-control-plane`，K8s 中为 `$(POD_IP)` |
| `worker-port-min` / `worker-port-max` | `19001` / `19100` | `INFERMESH_WORKER_PORT_MIN` / `INFERMESH_WORKER_PORT_MAX` | 受管 Worker 端口分配范围 |
| `worker-jar` | `./infermesh-mock-worker/target/infermesh-mock-worker-0.1.0-SNAPSHOT.jar` | `INFERMESH_WORKER_JAR` | Mock Worker jar 路径（Compose 镜像内为 `/app/infermesh-mock-worker.jar`） |
| `java-executable` | 空（使用当前 JVM 的 `java.home/bin/java`） | — | 自定义 Java 可执行文件路径 |
| `log-dir` | `./logs/workers` | `INFERMESH_WORKER_LOG_DIR` | Worker 子进程日志目录（每个 Worker 一个 `<workerId>.log`） |
| `startup-timeout-ms` | `60000` | — | 新 Worker 从 STARTING 到 READY 的容忍时间 |
| `stop-timeout-ms` | `5000` | — | 优雅停止子进程的超时，超时后强杀 |
| `default-ttft-ms` | `120` | — | Mock Worker 默认模拟 TTFT（部署配置未指定时使用） |
| `default-tokens-per-second` | `40` | — | Mock Worker 默认生成速度 |
| `default-max-concurrency` | `8` | — | 默认并发上限 |
| `default-queue-capacity` | `16` | — | 默认等待队列容量 |
| `default-kv-cache-base` | `0.05` | — | Mock Worker 空闲 KV Cache 使用率基数 |

### 对账与摘流（`reconcile`）

| 属性 | 默认值 | 说明 |
| --- | --- | --- |
| `drain-timeout-ms` | `3000` | Worker 进入 `DRAINING` 后至少等待该时长再停止（并检查租约归零） |
| `drain-max-wait-ms` | `15000` | 在途租约仍未归零时的最大等待时间，到期强制停止 |

### 自动扩缩容（`autoscaling`）

| 属性 | 默认值 | 环境变量 | 说明 |
| --- | --- | --- | --- |
| `enabled` | `true` | `INFERMESH_AUTOSCALING_ENABLED` | 全局开关；仅对 `autoscalingEnabled=true` 的部署生效 |
| `interval-ms` | `3000` | `INFERMESH_AUTOSCALING_INTERVAL_MS` | 评估周期 |
| `waiting-threshold-per-worker` | `5` | — | 平均每 Worker 等待请求超过该值触发扩容 |
| `kv-cache-threshold` | `0.85` | — | 平均 KV Cache 使用率超过该值触发扩容 |
| `kv-cache-low-threshold` | `0.25` | — | 低于该值且完全空闲才考虑缩容 |
| `scale-up-cooldown-ms` | `15000` | — | 两次扩容之间的冷却时间 |
| `scale-down-cooldown-ms` | `30000` | — | 缩容冷却 / 空闲持续时间要求 |
| `metrics-timeout-ms` | `1500` | — | 抓取 Worker `/metrics` 与 `/health` 的超时 |

## 15.5 Mock Worker 配置（`infermesh-mock-worker`）

前缀：`infermesh.worker.*`。对应类：`io.infermesh.mock.WorkerProperties`。
受管模式由控制面通过命令行参数覆盖（如 `--infermesh.worker.ttft-ms=60`）。

| 属性 | 默认值 | 说明 |
| --- | --- | --- |
| `server.port` | `18001` | 端口（受管 Worker 由编排器传入 `--server.port=190xx`） |
| `infermesh.worker.id` | `mock-worker-a` | Worker 标识（受管 Worker 为 `{deploymentId}-w{slot}`） |
| `infermesh.worker.model-name` | `qwen-7b` | 提供的模型名 |
| `infermesh.worker.startup-delay-ms` | `0` | 模拟模型加载时间；期间 `/health` 返回 503 |
| `infermesh.worker.ttft-ms` | `120` | 首个内容 Token 延迟（ms） |
| `infermesh.worker.tokens-per-second` | `40` | 每个内容 Token 的发送速度 |
| `infermesh.worker.max-concurrency` | `8` | 内部并发信号量上限 |
| `infermesh.worker.queue-capacity` | `16` | 超过并发后允许等待的请求数，超出返回 503 |
| `infermesh.worker.max-queue-wait-ms` | `30000` | 等待可用并发槽位的最长时间 |
| `infermesh.worker.max-tokens-default` | `64` | 请求未指定 `max_tokens` 时的默认输出 Token 数 |
| `infermesh.worker.max-tokens-limit` | `512` | 单次请求最大输出 Token 数上限 |
| `infermesh.worker.kv-cache-base` | `0.05` | 空闲 KV Cache 使用率基数 |
| `infermesh.worker.max-model-len` | `8192` | 仅作标识配置 |

## 15.6 Docker Compose 环境变量

`deploy/docker-compose.yml` 中对服务显式设置了以下环境变量：

| 服务 | 环境变量 | 值 |
| --- | --- | --- |
| `infermesh-control-plane` | `CONTROL_PLANE_DB_URL` | `jdbc:postgresql://infermesh-postgres:5432/infermesh` |
| | `CONTROL_PLANE_DB_USER` / `CONTROL_PLANE_DB_PASSWORD` | `infermesh` / `infermesh` |
| | `REDIS_HOST` / `REDIS_PORT` | `infermesh-redis` / `6379` |
| | `INFERMESH_ADMIN_KEY` | `infermesh-admin-key` |
| | `INFERMESH_GATEWAY_URL` | `http://infermesh-gateway:18080` |
| | `INFERMESH_WORKER_JAR` | `/app/infermesh-mock-worker.jar` |
| | `INFERMESH_WORKER_HOST` | `infermesh-control-plane` |
| | `INFERMESH_WORKER_LOG_DIR` | `/app/logs/workers` |
| | `INFERMESH_AUTOSCALING_ENABLED` | `true` |
| `infermesh-gateway` | `REDIS_HOST` / `REDIS_PORT` | `infermesh-redis` / `6379` |
| | `INFERMESH_ADMIN_KEY` | `infermesh-admin-key` |
| | `INFERMESH_API_KEY` | `infermesh-local-key` |

Kubernetes 中的环境变量见 `deploy/kubernetes/*.yaml`（主要是 `POD_IP`、DB/Redis 服务名、Secret 引用与 `INFERMESH_ORCHESTRATOR_MODE=local`）。

## 15.7 配置修改后的生效方式

| 组件 | 修改后如何生效 |
| --- | --- |
| 网关 | 重启网关（或滚动发布）；调度策略无需重启，可运行时热切换；租户 API Key 需重启 |
| 控制面 | 重启控制面；`schema.sql` 每次启动自动执行（幂等）；编排器/扩缩容参数重启生效 |
| Mock Worker | 重启对应 Worker（缩容后扩容、删除模型重部署，或直接重启控制面触发 Reconciler 重建） |
| 数据库 / Redis 连接 | 修改环境变量后重启对应应用 |

更多运行、部署、监控与故障处理内容见 [16 · 运维手册](16-operations.md)。
