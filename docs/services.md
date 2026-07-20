# 服务与 API 参考

本文档汇总 OCRmq 项目中三个核心服务（上传、管理后台、Worker）的能力、关键接口与排查要点，便于团队成员在运维与二次开发时快速定位所需信息。

## 上传服务 (`upload_service.py`, 端口 8080)

### 服务概览

- 框架：FastAPI
- 功能：简历上传、队列状态监控、结果查询、历史记录与全量清除
- 数据存储：Redis（上传历史、处理结果、锁）、RabbitMQ（处理队列、结果队列）、本地 `data/uploads`（临时文件）

### 主要 REST 接口

| 方法 | 路径 | 描述 | 备注 |
| --- | --- | --- | --- |
| `POST` | `/upload` | 单个 URL 上传任务 | 立即返回 `message_id` |
| `POST` | `/upload/batch` | 批量 URL 上传任务 | 限制最多 50 条 |
| `POST` | `/upload/batch-with-callback` | 批量上传并注册回调 | 回调地址与 Token 必填 |
| `GET` | `/messages/{message_id}` | 查询单条任务状态 | 支持实时状态、历史缓存 |
| `POST` | `/messages/batch` | 批量查询任务状态 | body 中传 `message_ids` |
| `GET` | `/queue/status` | 查看队列堆积和消费者数量 | 结合前端实时展示 |
| `GET` | `/stats/summary` | 上传、处理中、完成统计 | Redis 聚合 |
| `POST` | `/messages/clear-all` | 清空历史、缓存及 MQ 消息 | 需 `confirm=true`，慎用 |

完整交互可通过 `http://localhost:8080` 的前端页面体验。

### 回调处理

- 控制开关：`.env` 中 `callback_enabled`
- 目标地址：`callback_url`（支持 https/http）
- 认证方式：`callback_token` 放在 `Authorization: Bearer <token>` Header
- 重试策略：`callback_max_retries` 次，每次间隔 `callback_retry_delay` 秒，失败会记录在日志中

### Redis Key 约定

- `upload_history:{message_id}`：上传记录（URL、原始文件名、提交时间等）
- `processed:{message_id}`：LLM 结构化结果与 OCR 文本缓存
- `lock:resume:{message_id}`：分布式锁，防止重复消费
- `result:pending_callbacks`：待回调任务队列（若启用回调）

### 常见排错

- **上传 URL 失败**：检查 URL 可访问性；若为内网资源，可在服务器上 `curl` 验证。
- **OCR 超时**：调高 `ocr_timeout` 或确认 OCR 服务带宽；日志关键字 `node_ocr_failed`。
- **回调失败**：检查目标服务是否收到了 HTTP 请求，关注日志 `callback_failed` 与 `callback_retry_scheduled`。

## 管理后台 (`admin_service.py`, 端口 9090)

### 服务概览

- 框架：FastAPI
- 功能：RabbitMQ 队列管理、消息巡检、死信处理
- 数据存储：RabbitMQ、Redis

### 主要 REST 接口

| 方法 | 路径 | 描述 | 备注 |
| --- | --- | --- | --- |
| `GET` | `/api/queues/list` | 列出处理、结果、死信队列 | 包含消息数、消费者数 |
| `POST` | `/api/queues/create` | 新建队列 | 支持 TTL / max-length 参数 |
| `DELETE` | `/api/queues/{queue_name}` | 删除队列 | 需谨慎操作 |
| `POST` | `/api/queues/{queue_name}/purge` | 清空队列消息 | 常用于死信清理 |
| `GET` | `/api/messages/{queue_name}` | 浏览队列消息 | 可分页、过滤状态 |
| `DELETE` | `/api/messages/{queue_name}/{message_id}` | 删除或转移消息 | 可将消息转存至死信 |
| `POST` | `/api/messages/{queue_name}/{message_id}/requeue` | 重投消息到处理队列 | 适合重新触发处理 |

后台页面位于 `http://localhost:9090`，提供队列状态面板与操作按钮，内部接口即上述 REST API。

### 常见排错

- **无法连接 MQ**：核对 `.env` 中 MQ 主机与账号是否允许远程访问；日志关键字 `list_queues_failed`。
- **死信堆积**：可使用 `/api/messages/dead_letter/requeue` 或导出排查失败原因。
- **权限问题**：RabbitMQ 若启用了虚拟主机（vhost），需在 `.env` 中补充 `mq_vhost`（扩展字段，可在 `settings.py` 中添加）。

## Worker 服务 (`main.py`)

### 职责

- 监听 `resume_processing_queue`
- 控制线程池并确保最大并发
- 执行 LangGraph 工作流：下载 → OCR → LLM → 结构化抽取 → 结果发送
- 维护回调发送与失败重试

### 关键模块

| 模块 | 路径 | 说明 |
| --- | --- | --- |
| 线程池管理 | `src/core/thread_pool_manager.py` | 提供限流、统计、Redis 上报 |
| 队列消费者 | `src/mq/consumer.py` | 负责 MQ 连接、自动重连、确认机制 |
| 工作流管理 | `src/core/workflow_manager.py` | 组装 LangGraph，处理状态机 |
| 工作流节点 | `src/workflow/nodes.py` | 下载、OCR、LLM、抽取、结果发送 |
| 处理器 | `src/processors/` | OCR 与 LLM 的具体实现 |

### Redis 与 MQ

- 线程池状态：`system:thread_pool_status`（10 秒刷新一次）
- 并发控制：Redis 分布式锁 + LLM 会话队列（`LLMSessionManager`）
- 消息确认：处理成功后 ACK，失败/锁冲突则拒绝 ACK 以便重新消费

### 常见排错

- **锁冲突导致任务重试**：日志关键字 `lock_acquisition_failed` / `lock_stolen_*`。可检查是否有多个 Worker 同时处理。
- **LLM 接口异常**：关注 `llm_failed` / `callback_failed` 日志，检查出站请求与响应体。
- **结果未写入 Redis**：确认 `RedisClient` 是否可连接；日志关键字 `redis_set_failed`。

---

如需扩展新的节点或接入额外的消息流，可在 `src/workflow` 中添加节点，并在 `create_resume_processing_workflow` 中定义有向边。若新增依赖，请同步更新根目录 `requirements.txt`。

