# 14 · API 参考

> 本文档对应当前仓库实现（v0.1.0-SNAPSHOT）。默认地址与凭据见 [15 · 配置参考](15-configuration.md)。

## 14.1 通用约定

| 项目 | 说明 |
| --- | --- |
| 网关 Base URL | `http://localhost:18080` |
| 控制面 Base URL | `http://localhost:18081` |
| 请求 / 响应编码 | `application/json`（推理流式响应为 `text/event-stream`） |
| 网关认证 | `Authorization: Bearer <api-key>` 或 `X-Api-Key: <api-key>` |
| 控制面认证 | `X-Admin-Key: <admin-key>` 或 `Authorization: Bearer <admin-key>` |
| 网关内部诊断认证 | 同 Admin Key（`/internal/**`） |
| 请求 ID | 网关为每个请求生成服务端内部 ID（`req-...`）用于租约/队列键与响应头；客户端 `X-InferMesh-Request-Id` / `X-Request-Id` 仅作为 `clientRequestId` 追踪，不参与协调键（避免复用 ID 互相覆盖） |
| 时间格式 | 管理 API 中使用 epoch 毫秒（`*Millis` 字段） |

### 统一错误格式

网关与控制面均返回 OpenAI 风格的错误信封：

```json
{
  "error": {
    "message": "Missing or invalid API key. Pass 'Authorization: Bearer <key>' or 'x-api-key'.",
    "type": "authentication_error",
    "param": null,
    "code": "invalid_api_key"
  }
}
```

---

## 14.2 推理网关 API（`infermesh-gateway`）

### `POST /v1/chat/completions`

OpenAI Chat Completions 兼容入口。网关只解析 `model` 与 `stream` 用于路由/代理，其余字段原样透传给选中的 Worker（vLLM 或 Mock Worker）。

**请求头**（除认证外均可选）：

| 请求头 | 说明 |
| --- | --- |
| `Content-Type: application/json` | 必填 |
| `Authorization: Bearer <api-key>` | 或使用 `X-Api-Key` |
| `X-InferMesh-Request-Id` / `X-Request-Id` | 客户端请求追踪 ID（不用于租约/队列键） |
| `X-InferMesh-Priority` | 可选，`0`–`3` 或别名 `critical/high/normal/low/bulk`；受 API Key 的 `allowed-priorities` 限制，越权按租户默认优先级处理 |

**请求体字段**：

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `model` | string | 是 | 模型 ID，需与已注册 Worker 的模型匹配 |
| `messages` | array | 是 | OpenAI chat messages；Mock Worker 取最后一条 user 内容生成模拟输出 |
| `stream` | boolean | 否 | `true` 时返回 SSE；默认 `false` |
| `max_tokens` / `max_completion_tokens` | integer | 否 | 最大输出 Token；Mock Worker 默认 64、上限 512 |
| 其他 | — | 否 | `temperature`、`top_p` 等透传给 vLLM |

**非流式响应（200）**：

```json
{
  "id": "chatcmpl-...",
  "object": "chat.completion",
  "created": 1797873145,
  "model": "qwen-7b",
  "choices": [
    {
      "index": 0,
      "message": {"role": "assistant", "content": "..."},
      "logprobs": null,
      "finish_reason": "stop"
    }
  ],
  "usage": {"prompt_tokens": 3, "completion_tokens": 5, "total_tokens": 8}
}
```

**流式响应（200，`Content-Type: text/event-stream`）**：逐帧透传上游 SSE：

```text
data: {"id":"chatcmpl-...","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"["},"finish_reason":null}]}

data: {"id":"chatcmpl-...","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"..."},"finish_reason":null}]}

data: {"id":"chatcmpl-...","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]
```

**响应头（成功时）**：

| 响应头 | 说明 |
| --- | --- |
| `X-InferMesh-Request-Id` | 本次请求 ID |
| `X-InferMesh-Worker` | 最终选中的 Worker ID |
| `X-InferMesh-Strategy` | `round-robin` / `least-loaded` / `llm-aware` |
| `X-InferMesh-Attempt` | 第几次尝试（`1` 首次；`2+` 表示故障转移重试后成功） |
| `X-RateLimit-Limit` | 当前租户每分钟限额 |
| `X-RateLimit-Remaining` | 当前令牌桶剩余量 |
| `Cache-Control: no-cache` | 仅流式响应 |
| `X-Accel-Buffering: no` | 仅流式响应，提示反向代理关闭缓冲 |

**过载排队行为**：当模型存在合格 Worker 但所有候选的并发租约都已满时，V2 默认将请求放入 Redis 全局优先队列（优先级 + Aging + 租户轮转），在 `infermesh.queue.max-wait-ms`（默认 30000ms）内等待容量释放；队列满返回 `503 queue_full`，超时返回 `503 queue_timeout`。关闭 `infermesh.queue.enabled` 时回退到 `capacity-wait-ms`（默认 3000ms）轮询重试后返回 `503 no_available_worker`。没有合格 Worker（全部不健康、下线、被过滤）时仍立即返回 503。降级期间被拒绝的请求返回 `503 degraded_l1` / `degraded_l2` / `degraded_l3`。

**流式中断语义**：如果上游在已经输出 Token 后失败，网关**不会**透明切换到其他 Worker，而是在已输出的帧之后追加：

```text
data: {"error":{"message":"The upstream worker stream was interrupted. The request cannot be transparently retried because tokens have already been delivered.","type":"stream_error","param":null,"code":"stream_interrupted","request_id":"req-...","worker":"worker-id"}}
```

随后关闭连接，不发送 `data: [DONE]`。客户端可凭 `request_id` 重新发起请求。

**示例**：

```bash
curl -N http://localhost:18080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer infermesh-local-key" \
  -d '{"model":"qwen-7b","stream":true,"max_tokens":32,
       "messages":[{"role":"user","content":"介绍一下分布式系统"}]}'
```

**相关错误码**：

| HTTP | code | 触发条件 |
| --- | --- | --- |
| 400 | `invalid_json` / `invalid_request` / `missing_model` | JSON 无法解析、body 不是对象、缺少 `model` |
| 401 | `invalid_api_key` | 缺少或错误的 API Key |
| 404 | `model_not_found` | `model` 不在 Worker Registry 中 |
| 429 | `rate_limit_exceeded` | 超出当前租户的令牌桶额度 |
| 502 | `upstream_error` / `upstream_unreachable` | Worker 返回 5xx/429/408 或无法连接，且重试耗尽 |
| 503 | `no_available_worker` / `no_workers` / `circuit_open` | 无合格 Worker、尚未注册任何 Worker、候选均被熔断，或容量等待/队列等待超时 |
| 503 | `queue_full` / `queue_timeout` / `queue_expired` / `queue_cancelled` | 队列容量满、排队超时、queued meta 过期或客户端取消 |
| 503 | `degraded_l1` / `degraded_l2` / `degraded_l3` | 服务降级策略拒绝当前优先级（L1 拒 P3；L2 拒 P2/P3；L3 仅允许 P0） |
| 504 | `upstream_timeout` / `first_token_timeout` | 连接/首 Token 超时且重试耗尽 |

### `POST /v1/completions`

OpenAI Completions 兼容入口，转发到 Worker 的 `/v1/completions`。认证、请求头、响应头、错误格式与 `/v1/chat/completions` 相同。

| 请求体字段 | 类型 | 说明 |
| --- | --- | --- |
| `model` | string | 模型 ID |
| `prompt` | string \| string[] | 输入提示（Mock Worker 支持两者） |
| `stream` | boolean | 是否流式返回 SSE |
| `max_tokens` | integer | 最大输出 Token |

### `GET /v1/models`

返回当前 Worker Registry 中出现过的模型列表（不区分模型是否已部署，只看是否有注册 Worker）。

```json
{
  "object": "list",
  "data": [
    {"id": "qwen-7b", "object": "model", "created": 1797874043, "owned_by": "infermesh"}
  ]
}
```

### `GET /`

网关自身信息，便于健康探测与快速确认策略：

```json
{
  "service": "infermesh-gateway",
  "instanceId": "gateway-1",
  "strategy": "llm-aware",
  "models": ["qwen-7b"],
  "endpoints": ["/v1/chat/completions", "/v1/completions", "/v1/models",
                "/internal/workers", "/internal/scheduler/status", "/actuator/health"]
}
```

### 网关内部诊断 / 管理接口

以下接口需要 Admin Key（`X-Admin-Key` 或 Bearer）。

#### `GET /internal/workers`

返回网关视角的所有 Worker 及其实时评分、指标与熔断状态：

```json
{
  "service": "infermesh-gateway",
  "instanceId": "gateway-1",
  "timestamp": 1797873763705,
  "strategy": "llm-aware",
  "redisAvailable": true,
  "reservationDegraded": false,
  "workerCount": 1,
  "workers": [
    {
      "id": "dep-a25d26f9-w0",
      "url": "http://127.0.0.1:19001",
      "model": "qwen-7b",
      "modelVersion": "v1",
      "deploymentId": "dep-a25d26f9",
      "state": "READY",
      "managed": true,
      "maxConcurrency": 8,
      "queueCapacity": 16,
      "eligible": true,
      "filterReason": null,
      "score": {
        "workerId": "dep-a25d26f9-w0",
        "score": 0.0125,
        "waitingPressure": 0.0,
        "runningPressure": 0.0,
        "kvCachePressure": 0.05,
        "ttftPressure": 0.0,
        "staleMetrics": false,
        "virtualInflight": 0,
        "runningRequests": 0,
        "waitingRequests": 0,
        "kvCacheUsage": 0.05,
        "avgTtftSeconds": 0.0,
        "avgTpotSeconds": 0.0,
        "effectiveLoad": 0,
        "metricsAgeMillis": 849
      },
      "metricsAvailable": true,
      "metricState": "OK",
      "ewmaTtftMs": 58,
      "circuitState": "CLOSED",
      "circuitFailures": 0,
      "circuitSlowCalls": 0,
      "circuitWindowCalls": 0,
      "circuitOpenUntilMillis": 0,
      "virtualInflight": 0
    }
  ]
}
```

`filterReason` 取值：`FILTERED_NOT_READY`、`FILTERED_DRAINING`、`FILTERED_UNHEALTHY`、`FILTERED_CIRCUIT_OPEN`、`FILTERED_KV_SATURATED`（仅 LLM-aware）。

#### `GET /internal/scheduler/status`

```json
{
  "strategy": "llm-aware",
  "availableStrategies": ["round-robin", "least-loaded", "llm-aware"],
  "weights": {"waiting": 0.20, "running": 0.15, "kvCache": 0.20, "ttft": 0.45},
  "maxKvCacheUsage": 0.95,
  "ttftTargetSeconds": 2.0,
  "maxPickAttempts": 0,
  "models": ["qwen-7b"]
}
```

#### `POST /internal/scheduler/strategy`

热切换调度策略。参数可通过 query 或 JSON body 传入：

```bash
curl -X POST 'http://localhost:18080/internal/scheduler/strategy?strategy=least-loaded' \
  -H 'X-Admin-Key: infermesh-admin-key'
# 或
curl -X POST http://localhost:18080/internal/scheduler/strategy \
  -H 'X-Admin-Key: infermesh-admin-key' -H 'Content-Type: application/json' \
  -d '{"strategy":"llm-aware"}'
```

合法值：`round-robin`、`least-loaded`、`llm-aware`（大小写不敏感，`_` 等价于 `-`）。成功返回同 `/internal/scheduler/status`；未知值返回 `{"error":"..."}`。

#### `POST /internal/circuit/reset?workerId={id}`

手动把指定 Worker 的熔断器重置为 `CLOSED` 并清空滑动窗口：

```bash
curl -X POST 'http://localhost:18080/internal/circuit/reset?workerId=dep-a25d26f9-w0' \
  -H 'X-Admin-Key: infermesh-admin-key'
# {"workerId":"dep-a25d26f9-w0","circuitState":"CLOSED"}
```

#### `GET /internal/degradation`

返回当前降级级别（L0–L3）、原因、迟滞计数、手动覆盖状态、队列深度与平均 EWMA TTFT。

```bash
curl -s http://localhost:18080/internal/degradation -H 'X-Admin-Key: infermesh-admin-key'
# {"level":"L0","code":"degraded_l0","lastReason":"normal","enterStreak":0,"exitStreak":0,
#  "manualOverride":false,"manualLevel":null,"manualUntilMillis":0,"queueDepth":0,"avgEwmaTtftMs":58}
```

#### `POST /internal/degradation/override`

手动设置降级级别（`level` 0–3，`ttlMs` 到期自动恢复；支持 query 或 JSON body）：

```bash
curl -X POST 'http://localhost:18080/internal/degradation/override?level=2&ttlMs=60000' \
  -H 'X-Admin-Key: infermesh-admin-key' -H 'Content-Type: application/json' -d '{"level":2,"ttlMs":60000}'
```

#### `POST /internal/degradation/clear`

清除手动覆盖，回到自动评估级别。

#### 健康检查与指标

- `GET /actuator/health`（公开）— 网关存活健康检查。
- `GET /actuator/prometheus`（公开）— Prometheus 指标，指标目录见 [16 · 运维手册](16-operations.md)。

---

## 14.3 控制面 API（`infermesh-control-plane`）

以下接口位于 `http://localhost:18081`，除 `/actuator/**` 与 Dashboard 静态页外均需要 Admin Key。

### 模型管理

#### `POST /admin/models`

注册模型与版本 `v1`。请求字段：

| 字段 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `modelId` | string | 是 | — | 字母数字及 `._-`，最大 64 字符 |
| `modelName` | string | 否 | 同 `modelId` | 展示名 |
| `description` | string | 否 | null | 描述 |
| `version` | string | 否 | `v1` | 版本，字母数字及 `._-`，最大 32 字符 |
| `modelPath` | string | 否 | `/models/{modelId}` | vLLM 模型路径/仓库 |
| `engine` | string | 否 | `vllm` | 引擎标识 |
| `quantization` | string | 否 | null | 量化方式 |
| `maxModelLen` | integer | 否 | `8192` | 最大上下文长度 |

```bash
curl -X POST http://localhost:18081/admin/models \
  -H 'X-Admin-Key: infermesh-admin-key' -H 'Content-Type: application/json' \
  -d '{"modelId":"qwen-7b","modelName":"Qwen 7B","version":"v1","maxModelLen":8192}'
```

**成功**：`201`，返回与 `GET /admin/models/{modelId}` 相同的模型详情（含 `model`、`versions`、`deployment`、`workers`）。重复注册返回 `409 model_already_exists`。

#### `GET /admin/models`

返回模型详情数组（每项包含模型、版本、部署、Worker 列表）。

#### `GET /admin/models/{modelId}`

```json
{
  "model": {"modelId": "qwen-7b", "modelName": "Qwen 7B", "description": "...",
            "createdAtMillis": 1797873730163, "updatedAtMillis": 1797873730163},
  "versions": [{"version": "v1", "modelPath": "/models/qwen", "engine": "vllm",
                "quantization": null, "maxModelLen": 8192, "createdAtMillis": 1797873730163}],
  "deployment": { "...见下方部署视图..." },
  "workers": [ { "...见下方 Worker 视图..." } ]
}
```

未注册返回 `404 model_not_found`。

#### `POST /admin/models/{modelId}/deploy`

创建或更新部署（期望状态）。请求字段均可选：

| 字段 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `version` | string | 已有部署版本或最新版本 | 已有 Worker 时不允许切换版本（`409 version_change_not_supported`） |
| `replicas` | integer | 已有部署保留；新建为 `1` | 期望副本数；必须满足 `minReplicas <= replicas <= maxReplicas` |
| `gpuCount` | integer | `1` | 每副本 GPU 数（当前本地编排仅记录展示） |
| `autoscalingEnabled` | boolean | 已有部署保留；新建 `false` | 是否启用内置扩缩容 |
| `minReplicas` | integer | `min(1, replicas)` | 扩缩容下限 |
| `maxReplicas` | integer | `max(replicas, 5)` | 扩缩容上限 |
| `ttftMs` | integer | 控制面默认 120 | 传给 Mock Worker 的模拟 TTFT（真实 vLLM 不使用） |
| `tokensPerSecond` | number | 控制面默认 40 | 传给 Mock Worker 的模拟生成速度 |
| `maxConcurrency` | integer | 控制面默认 8 | 网关预占并发上限 & Mock Worker 内部并发 |
| `queueCapacity` | integer | 控制面默认 16 | 等待队列容量 |

```bash
curl -X POST http://localhost:18081/admin/models/qwen-7b/deploy \
  -H 'X-Admin-Key: infermesh-admin-key' -H 'Content-Type: application/json' \
  -d '{"replicas":2,"autoscalingEnabled":true,"minReplicas":1,"maxReplicas":4}'
```

**返回**：部署视图（同 `GET /admin/deployments/{id}`）。

**部署视图字段**：

```json
{
  "deploymentId": "dep-a25d26f9",
  "modelId": "qwen-7b",
  "modelVersion": "v1",
  "desiredReplicas": 2,
  "gpuCount": 1,
  "status": "DEPLOYING",
  "autoscalingEnabled": false,
  "minReplicas": 1,
  "maxReplicas": 5,
  "workerProfile": {"ttftMs": null, "tokensPerSecond": null,
                    "maxConcurrency": null, "queueCapacity": null},
  "readyReplicas": 0,
  "startingReplicas": 0,
  "drainingReplicas": 0,
  "unhealthyReplicas": 0,
  "createdAtMillis": 1797873738658,
  "updatedAtMillis": 1797873738658
}
```

`status`：`PENDING` / `DEPLOYING` / `RUNNING` / `DEGRADED` / `STOPPED` / `DELETING`。

部署调用会立即返回期望状态，实际 Worker 由 Reconciler 异步创建/停止；轮询 `GET /admin/models/{modelId}` 直到 `readyReplicas == desiredReplicas`。

#### `POST /admin/models/{modelId}/scale` 与 `PATCH /admin/models/{modelId}/scale`

调整期望副本数。支持 JSON `{"replicas": N}` 或 query `?replicas=N`：

```bash
curl -X PATCH http://localhost:18081/admin/models/qwen-7b/scale \
  -H 'X-Admin-Key: infermesh-admin-key' -H 'Content-Type: application/json' \
  -d '{"replicas":3}'
```

- `replicas >= 0`。
- 启用自动扩缩容时必须落在 `[minReplicas, maxReplicas]` 内，否则 `400 replicas_out_of_bounds`。
- 扩容由 Reconciler 创建缺失槽位；缩容先标记 `DRAINING`，摘流并等待租约清空后终止进程。

#### `GET /admin/models/{modelId}/workers`

返回该模型的所有 Worker 视图数组。

#### `DELETE /admin/models/{modelId}`

删除模型：标记 `DELETING` 与 `DRAINING` → 发布注册表摘流 → 短暂等待在途租约 → 停止受管进程 → 删除 Worker/部署/版本/模型记录 → 同步 Redis 注册表。

```json
{"deleted": true, "modelId": "qwen-7b", "removedWorkers": 2}
```

### Worker 管理

#### `GET /admin/workers`

返回所有 Worker 视图数组（含受管与外部 Worker）。

**Worker 视图字段**：

```json
{
  "workerId": "dep-a25d26f9-w0",
  "deploymentId": "dep-a25d26f9",
  "modelId": "qwen-7b",
  "modelVersion": "v1",
  "endpoint": "http://127.0.0.1:19001",
  "state": "READY",
  "healthStatus": "HEALTHY",
  "managed": true,
  "maxConcurrency": 8,
  "queueCapacity": 16,
  "slot": 0,
  "port": 19001,
  "nodeName": "local",
  "pid": 46320,
  "lastHeartbeatMillis": 1797873743825,
  "createdAtMillis": 1797873738679,
  "updatedAtMillis": 1797873743825
}
```

`state`：`STARTING` / `READY` / `DRAINING` / `UNHEALTHY` / `TERMINATED`；`healthStatus`：`STARTING` / `HEALTHY` / `UNHEALTHY` / `DRAINING` / `RESTARTING` / `PROCESS_DEAD` / `START_ERROR`。

#### `POST /admin/workers`

注册外部 Worker（真实 vLLM 或独立启动的 Mock Worker）。字段：

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `id` | string | 是 | Worker 唯一 ID，最大 96 字符 |
| `url` | string | 是 | 绝对 http(s) URL，末尾斜杠会去掉 |
| `model` | string | 是 | 提供的模型 ID |
| `modelVersion` | string | 否 | 默认 `v1` |
| `maxConcurrency` | integer | 否 | 默认控制面 `defaultMaxConcurrency`（8） |
| `queueCapacity` | integer | 否 | 默认控制面 `defaultQueueCapacity`（16） |

注册时会立即探测 `/health`，健康则状态为 `READY`，否则为 `UNHEALTHY`（后续由 Reconciler 周期刷新）；返回 `201` 与 Worker 视图。重复 ID 返回 `409 worker_already_exists`。

```bash
curl -X POST http://localhost:18081/admin/workers \
  -H 'X-Admin-Key: infermesh-admin-key' -H 'Content-Type: application/json' \
  -d '{"id":"vllm-real-1","url":"http://127.0.0.1:18010","model":"qwen-real",
       "modelVersion":"v1","maxConcurrency":8,"queueCapacity":8}'
```

#### `DELETE /admin/workers/{workerId}`

移除 Worker：受管 Worker 先 `DRAINING` 并停止进程；外部 Worker 从注册表与数据库删除。

### 部署、扩缩容与状态

| 方法与路径 | 说明 |
| --- | --- |
| `GET /admin/deployments` | 所有部署视图数组 |
| `GET /admin/deployments/{deploymentId}` | 单个部署视图（含 Worker 统计） |
| `GET /admin/autoscaling/status` | 扩缩容配置、冷却状态与最近动作 |
| `POST /admin/autoscaling/evaluate` | 立即执行一轮扩缩容评估，返回每个部署的评估结果与动作 |
| `GET /admin/status` | 控制面总览：实例、编排模式、Redis 状态、模型/部署/Worker 计数、扩缩容状态 |
| `GET /admin/gateway/workers` | 代理网关 `/internal/workers`（Dashboard 使用） |
| `GET /admin/gateway/scheduler` | 代理网关 `/internal/scheduler/status` |
| `POST /admin/gateway/strategy?strategy={name}` | 代理网关策略热切换 |
| `GET /actuator/health` | 控制面健康检查（含 PostgreSQL 健康） |
| `GET /actuator/prometheus` | 控制面 Prometheus 指标 |

### 控制面错误码

| HTTP | code | 说明 |
| --- | --- | --- |
| 400 | `invalid_request` / `invalid_json` / `invalid_parameter` | 请求体缺失、JSON 非法或参数类型错误 |
| 400 | `invalid_model_id` / `invalid_version` / `invalid_max_model_len` | 模型注册字段校验失败 |
| 400 | `invalid_replicas` / `invalid_replica_bounds` / `replicas_out_of_bounds` | 副本参数非法或超出扩缩容边界 |
| 400 | `invalid_gpu_count` / `invalid_ttft` / `invalid_tokens_per_second` / `invalid_max_concurrency` / `invalid_queue_capacity` | Worker Profile 参数非法 |
| 400 | `invalid_worker_id` / `invalid_worker_url` / `invalid_worker_model` | 外部 Worker 注册字段非法 |
| 404 | `model_not_found` / `version_not_found` / `deployment_not_found` / `worker_not_found` | 资源不存在 |
| 409 | `model_already_exists` / `worker_already_exists` / `version_change_not_supported` | 冲突 |
| 500 | `internal_error` | 未预期异常 |

---

## 14.4 Mock Worker 内部接口

> 仅用于开发、测试与故障演练，**不要暴露到不可信网络**。默认 standalone 端口 `18001`；控制面启动的受管 Worker 端口从 `19001` 起分配。

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 就绪/存活检查；`200` 表示可服务，`503` 表示启动中或故障模式 `NOT_READY` |
| `GET /metrics` | vLLM 风格 Prometheus 文本指标 |
| `GET /v1/models` | 返回 Mock 模型 |
| `POST /v1/chat/completions` | OpenAI 兼容 chat；支持 `stream`、`max_tokens` |
| `POST /v1/completions` | OpenAI 兼容 completions |
| `GET /internal/status` | JSON 状态：id、model、ready、faultMode、running、waiting、kvCacheUsage、avgTtftSeconds、avgTpotSeconds、maxConcurrency、ttftMs、tokensPerSecond、累计计数 |
| `POST /internal/fault` | 注入/清除故障模式（见下表） |

### `POST /internal/fault`

任意字段可省略（省略表示保持当前值）：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `mode` | string | `NORMAL` / `ERROR` / `TIMEOUT` / `SLOW` / `NOT_READY` / `FAIL_BEFORE_FIRST_TOKEN` / `FAIL_AFTER_N_TOKENS` |
| `errorStatus` | integer | `ERROR` 或 `FAIL_BEFORE_FIRST_TOKEN` 返回的 HTTP 状态，默认 `500` |
| `delayMs` | integer | `TIMEOUT` 的等待时间（默认 30000）；`SLOW` 模式下叠加到 TTFT 的延迟 |
| `failAfterTokens` | integer | `FAIL_AFTER_N_TOKENS` 在输出多少帧内容后中断流，默认 `3` |

| 模式 | 行为 |
| --- | --- |
| `NORMAL` | 正常流式/非流式输出 |
| `ERROR` | 请求直接返回 `errorStatus`（用于测试重试与熔断） |
| `TIMEOUT` | 延迟 `delayMs` 后返回 504（用于测试首 Token 超时） |
| `SLOW` | 在正常 TTFT 上增加 `delayMs` |
| `NOT_READY` | `/health` 返回 503，或请求返回 503 `worker_not_ready` |
| `FAIL_BEFORE_FIRST_TOKEN` | 等待 TTFT 后返回 `errorStatus`（用于测试首 Token 前故障转移） |
| `FAIL_AFTER_N_TOKENS` | 流式输出 N 帧后触发连接错误（用于测试流式中断语义） |

示例：

```bash
curl -X POST http://127.0.0.1:19001/internal/fault \
  -H 'Content-Type: application/json' -d '{"mode":"FAIL_AFTER_N_TOKENS","failAfterTokens":3}'
curl -X POST http://127.0.0.1:19001/internal/fault \
  -H 'Content-Type: application/json' -d '{"mode":"NORMAL"}'
```

### Mock Worker 指标

| 指标 | 类型 | 说明 |
| --- | --- | --- |
| `vllm:num_requests_running` | gauge | 当前执行中请求数 |
| `vllm:num_requests_waiting` | gauge | 等待队列请求数 |
| `vllm:kv_cache_usage_perc` | gauge | KV Cache 使用率（0~1） |
| `vllm:time_to_first_token_seconds_sum/count` | counter | TTFT 累计值/次数 |
| `vllm:inter_token_latency_seconds_sum/count` | counter | TPOT 累计值/次数 |
| `infermesh_mock_worker_running_avg_ttft_seconds` | gauge | 平均 TTFT（辅助排查） |
| `infermesh_mock_worker_running_avg_tpot_seconds` | gauge | 平均 TPOT（辅助排查） |

---

## 14.5 Redis 键约定

| 键 | 类型 | 写入方 | 读取方 | 说明 |
| --- | --- | --- | --- | --- |
| `infermesh:registry:workers` | Hash | 控制面 `WorkerRegistryPublisher` | 网关 `WorkerRegistryService` | field=`workerId`，value=`WorkerRegistration` JSON（含 state、endpoint、maxConcurrency、queueCapacity 等）；删除 Worker 时对应 field 被移除 |
| `infermesh:worker:{workerId}:leases` | ZSET | 网关 `ReservationService` | 网关预占、控制面 `InflightInspector` | member=`requestId`，score=租约过期时间戳（ms）；Lua 原子维护；键 TTL 为 lease TTL + 5s |
| `infermesh:ratelimit:{tenant}` | Hash | 网关 `RateLimitService` | 网关限流 | fields：`tokens`、`ts`；TTL 120s；Lua 原子令牌桶 |

> 键前缀由 `infermesh.redis.key-prefix`（网关）与 `infermesh.control-plane.registry.key-prefix`（控制面）控制，两端必须一致；注册表 Hash 键名由 `registry-key` / `registry.key` 控制。
