# OCRmq · 智能简历处理平台

OCRmq 是一套基于 FastAPI、RabbitMQ、Redis 与 LangGraph 的自动化简历解析平台，覆盖上传入口、异步处理流水线、结果回调和可视化运维后台，适用于批量化解析结构化简历数据的业务场景。

## 功能亮点

1. **多入口上传**：单 URL、批量 URL、批量 + 回调、内置 Web 表单等多种方式同时支持。
2. **LangGraph 工作流**：下载 → OCR → 大模型解析 → 结构化抽取 → 结果推送，全链路具备分布式锁、心跳守护与失败重试。
3. **可视化管理**：上传服务与管理后台提供实时队列状态、任务检索、死信处理与全量清空能力。
4. **全链路可观测性**：结构化日志、Redis 状态快照、线程池指标和任务缓存，便于排障与自愈。
5. **易扩展**：模块化的 `processors/`、`workflow/`、`core/` 目录方便替换 OCR、大模型、回调或消息通道实现。

## 仓库布局

```text
OCRmq/
├─ main.py                 # Worker 入口，消费队列并执行工作流
├─ upload_service.py       # 上传服务 + 前端页面（端口 8080）
├─ admin_service.py        # RabbitMQ 管理后台 API + 前端（端口 9090）
├─ templates/              # Upload/Admin 对应的 HTML 页面
├─ data/                   # 运行期持久化目录（uploads、缓存文件）
├─ logs/                   # structlog JSON 日志，按服务拆分
├─ docs/                   # 额外的服务与部署说明
├─ src/
│   ├─ config/             # `.env` 配置加载（Pydantic Settings）
│   ├─ cache/              # Redis 客户端、分布式锁
│   ├─ core/               # 线程池、队列监控、工作流管理器、消息发送
│   ├─ mq/                 # MQ 连接池、消费者、生产者
│   ├─ processors/         # OCR、LLM、会话管理器、提示词
│   ├─ utils/              # 日志、重试等通用工具
│   └─ workflow/           # LangGraph 节点、状态、管线装配
└─ requirements.txt        # 依赖清单
```

## 技术栈与架构概览

- **Web 层**：FastAPI + Jinja 模板，提供上传入口与运维后台。
- **消息中枢**：RabbitMQ，处理队列默认为 `resume_processing_queue`，结果队列为 `resume_result_queue`，支持连接池与心跳守护。
- **缓存与幂等**：Redis 用于上传历史、处理中结果、锁、线程池状态等（见 `src/cache/`）。
- **工作流框架**：LangGraph（`src/workflow/graph.py`），以 `StateGraph` 串联节点函数。
- **处理引擎**：
  - `download_resume_node`：下载/校验文件并写入临时目录。
  - `ocr_processing_node`：通过 `OCRProcessor` 对接外部 OCR API。
  - `llm_analysis_node`：`LLMProcessor` 使用 AsyncOpenAI/自定义 HTTP 接口 + `LLMSessionManager` 控制并发。
  - `structure_extraction_node`：对 LLM 输出做 Schema 校验与补洞。
  - `send_result_node`：由 `MessageSender` 持久化、推送到结果队列并触发 HTTP 回调。
- **Worker 运行时**：`main.py` 组合 `MQConsumer`、`ThreadPoolManager`、`WorkflowManager`，并通过 Redis 锁 (`DistributedLock`) 保证同一消息仅处理一次。

### 数据流（高层）

1. **上传**：`upload_service` 生成 `message_id`，写 Redis 历史记录并推入 `mq_queue`。
2. **消费**：`main.py` 中的 `MQConsumer` 把消息交给线程池，线程通过 Redis 锁抢占处理权。
3. **LangGraph 执行**：节点顺序依次运行，`ResumeProcessingState` 在节点间传递 OCR 文本、结构化结果和错误状态。
4. **结果下行**：`MessageSender.send_result` 将统一格式的 JSON 写入结果队列并缓存到 Redis，同时依据配置执行 HTTP 回调。
5. **回调/查询**：业务方可监听结果队列、接收回调或通过上传服务的查询接口取回同一份结果。

## 环境准备

```bash
# 1. 创建虚拟环境（推荐 Conda）
conda create -n ocrmq python=3.9 pip -y
conda activate ocrmq

# 2. （可选）使用 environment.yml
conda env create -f environment.yml
conda activate ocrmq

# 3. 安装依赖
pip install -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple
```

## 配置说明（`.env`）

```bash
# 从模板创建本地配置（勿将 .env 提交到仓库）
cp .env.example .env
# Windows: copy .env.example .env
```

`src/config/settings.py` 定义了全部配置项，常用分组如下：

| 分类 | 关键字段 | 说明 |
| --- | --- | --- |
| 消息队列 | `mq_host`, `mq_port`, `mq_user`, `mq_password`, `mq_queue`, `mq_result_queue`, `mq_connection_pool_*` | MQ 连接、处理/结果队列与连接池参数 |
| Redis | `redis_host`, `redis_port`, `redis_password`, `redis_db`, `redis_message_ttl` | 上传历史、处理中结果、锁、线程池状态等都存这里 |
| OCR | `ocr_api_url`, `ocr_timeout`, `ocr_lang`, `ocr_use_gpu` | 对接外部 OCR 服务，支持超时与语言配置 |
| 大模型 | `openai_base_url`, `openai_model`, `openai_api_key`, `llm_max_workers` | 兼容 OpenAI/自建推理服务，支持自定义 `/v1/models` 端点 |
| Worker | `worker_id`, `max_workers`, `log_level`, `lock_snapshot_refresh_interval` 等 | 线程池、日志、锁扫描等运行参数 |
| 回调 | `callback_url`, `callback_token`, `callback_enabled`, `callback_max_retries`, `callback_retry_delay` | 控制 HTTP 回调行为与重试策略 |
| 目录 | `data_dir`, `log_dir` | 运行期文件及日志目录 |

> ⚠️ **建议**：生产环境务必提供独立的 `.env`，并确认 MQ/Redis 账号具备远程访问权限。

## 启动方式

1. **一键脚本**：运行根目录 `启动所有服务.bat`（按需调整脚本内容）。
2. **手动启动**：

```bash
# Worker（消费队列 + 工作流执行）
python main.py

# 上传服务 + Web 前端（默认 8080）
uvicorn upload_service:app --host 0.0.0.0 --port 8080

# 管理后台（默认 9090）
uvicorn admin_service:app --host 0.0.0.0 --port 9090
```

## 服务与 API 摘要

### 上传服务 (`upload_service.py`)

- **上传入口**：`POST /upload`（单个 URL）、`POST /upload/batch`、`POST /upload/batch-with-callback`。
- **查询接口**：`GET /messages/{message_id}`、`POST /messages/batch`、`POST /messages/clear-all`、`GET /stats/summary`、`GET /queue/status`。
- **内置页面**：访问 `http://<host>:8080/`，可上传、查看历史、实时轮询进度卡片。
- **消息生产**：通过 `get_connection_pool` 维护 MQ 连接池，失败自动降级为直连。

### 管理后台 (`admin_service.py`)

- 提供 RabbitMQ 队列列表、队列 CRUD、消息浏览/删除/重投、死信处理等 REST 接口。
- 前端页面 `http://<host>:9090/`，适用于日常运维与排障。

### Worker (`main.py`)

- `ThreadPoolManager`：管理最大并发、线程池指标并周期性写入 Redis。
- `MQConsumer`：处理连接、自动重连、ACK/NACK、心跳等细节。
- `WorkflowManager`：初始化 LangGraph、拉起 `WorkflowNodes`，最终返回结构化结果 + OCR 原文。
- `MessageSender`：将结果写入 MQ + Redis，并根据 `callback_enabled` 触发 HTTP 回调。

## LangGraph 工作流

```
download_resume → ocr_processing → llm_analysis → structure_extraction → send_result → END
```

- **状态对象**：`ResumeProcessingState`（`src/workflow/state.py`）带有 `message_id`、`ocr_text`、`structured_data`、`status`、`error_type` 等字段，节点间传值。
- **OCR 节点**：在默认线程池执行 `OCRProcessor.extract_text`，支持重试（`retry_on_exception` 装饰器）。
- **LLM 节点**：通过 `LLMSessionManager` 实现 FIFO 并发控制，若模型返回结构缺陷会自动重试。
- **结果节点**：在状态中携带 `ocr_text`、`structured_data`、`error_type`，`WorkflowManager.execute` 会始终返回 `ocr_text`（缺省为空串）。

## 队列/回调消息体

`MessageSender.send_result` 统一输出如下 JSON（字段在任意状态下都会存在）：

```json
{
  "message_id": "<uuid>",
  "success": true,
  "message": "简历解析成功",
  "data": { /* 结构化结果，失败时为空对象 */ },
  "processed_time": "2024-11-25T10:00:00.123456",
  "ocr_text": "<md 文本或空串>",
  "file_format": "pdf",
  "error": "<错误描述，可选>",
  "error_type": "llm_failed | ocr_failed | download_failed | ...",
  "status": "success | failed | sending"
}
```

- 结果会发送到 `mq_result_queue`，并同步缓存到 Redis（默认 7 天）。
- 若启用回调，会以 `POST` 请求将同一 JSON 发往 `callback_url`，Header 中附带 `Authorization: Bearer <callback_token>`。

## 运维与可观测性

- **Redis Key 约定**：
  - `upload_history:{message_id}`：上传记录元信息。
  - `processed:{message_id}`：结构化结果、副本 OCR 文本、最终状态。
  - `lock:resume:{message_id}`：分布式锁，防止并发消费。
  - `system:thread_pool_status`：线程池运行快照（10 秒刷新）。
  - `result:pending_callbacks`：待回调任务队列（回调开启时）。
- **日志**：位于 `logs/<service>/`，使用 `structlog` JSON，便于集中检索。
- **临时文件**：下载文件保存在 `data/uploads`，工作流的 `finally` 块确保处理后清理。
- **心跳/连接**：`_heartbeat_guard` 保证长耗时任务仍向 RabbitMQ 发送心跳帧，避免被断连。

## 常见问题排查

| 场景 | 处理建议 |
| --- | --- |
| MQ/Redis 连接失败 | 检查 `.env` 中的地址/账号、确认端口对部署机器开放；关注 `list_queues_failed`、`redis_connection_error` 日志。 |
| OCR 超时或无返回 | 提升 `ocr_timeout`、确认外部 OCR 服务健康，查看 `node_ocr_failed` 日志。 |
| LLM 结果缺字段 | 观察 `llm_result_missing_core_sections`、`invalid_json_response`，必要时调整提示词 `src/processors/prompts.py`。 |
| 回调失败 | 确认 `callback_enabled`、`callback_url`、`callback_token`，关注 `callback_failed`/`callback_retry_scheduled` 日志以及目标服务响应。 |
| 线程池/会话堵塞 | 调整 `max_workers`、`llm_max_workers`，观察 Redis 中 `system:thread_pool_status` 与 LLMSessionManager 日志。 |
| 死信堆积 | 登录管理后台 `http://localhost:9090`，查看死信队列，必要时 `requeue` 或 `purge`。 |

## 开发与扩展指引

1. **新增工作流节点**：在 `src/workflow/nodes.py` 中实现节点函数，并在 `create_resume_processing_workflow` 中注册节点与边。
2. **替换 OCR/LLM**：在 `src/processors/` 内新增实现并注入 `WorkflowNodes`。保留统一的异常与日志，确保状态机能捕获错误类型。
3. **扩展配置**：在 `src/config/settings.py` 中追加字段即可，无需改动加载逻辑。
4. **依赖更新**：修改 `requirements.txt` 后记得在 README 与 `docs/` 中同步说明。

如需更细致的 API 描述与运维手册，请参考 `docs/services.md`、`docs/ENV配置说明.md` 与 `docs/RabbitMQ通信模式分析.md`。

