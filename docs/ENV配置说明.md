# .env 配置文件说明

## 一、新增连接池配置项

在本次改进中，新增了以下连接池相关的配置项，需要在 `.env` 文件中添加：

```bash
# ============================================
# 连接池配置（新增）
# ============================================
# MessageSender 连接池最大连接数（用于发送结果）
# 建议值：max_workers + 5（为上传服务预留）
MQ_CONNECTION_POOL_MAX_CONNECTIONS=10

# 连接池连接最大空闲时间（秒），超过此时间未使用会被关闭
MQ_CONNECTION_POOL_MAX_IDLE_TIME=300

# 连接池获取连接超时时间（秒）
MQ_CONNECTION_POOL_TIMEOUT=5

# 上传服务连接池最大连接数（用于发送上传消息）
# 建议值：5（上传服务并发度较低）
MQ_UPLOAD_SERVICE_POOL_MAX_CONNECTIONS=5
```

## 二、完整 .env 文件示例

```bash
# ============================================
# 简历处理系统配置文件
# ============================================

# ============================================
# 消息队列配置 (RabbitMQ)
# ============================================
MQ_HOST=127.0.0.1
MQ_PORT=5672
MQ_USER=guest
MQ_PASSWORD=guest
MQ_QUEUE=resume_processing_queue
MQ_RESULT_QUEUE=resume_result_queue

# RabbitMQ 连接参数
MQ_HEARTBEAT=30
MQ_BLOCKED_TIMEOUT=300
MQ_CONNECTION_TIMEOUT=15
MQ_RETRY_DELAY=2

# TCP Keepalive 配置
MQ_TCP_KEEPALIVE_IDLE=120
MQ_TCP_KEEPALIVE_INTERVAL=30
MQ_TCP_KEEPALIVE_COUNT=5
MQ_HEARTBEAT_GUARD_INTERVAL=10

# ============================================
# 连接池配置（新增 - 本次改进）
# ============================================
# MessageSender 连接池最大连接数（用于发送结果）
# 建议值：max_workers + 5（为上传服务预留）
MQ_CONNECTION_POOL_MAX_CONNECTIONS=10

# 连接池连接最大空闲时间（秒），超过此时间未使用会被关闭
MQ_CONNECTION_POOL_MAX_IDLE_TIME=300

# 连接池获取连接超时时间（秒）
MQ_CONNECTION_POOL_TIMEOUT=5

# 上传服务连接池最大连接数（用于发送上传消息）
# 建议值：5（上传服务并发度较低）
MQ_UPLOAD_SERVICE_POOL_MAX_CONNECTIONS=5

# ============================================
# Redis 配置
# ============================================
REDIS_HOST=127.0.0.1
REDIS_PORT=6379
REDIS_PASSWORD=
REDIS_DB=0
REDIS_MESSAGE_TTL=86400

# ============================================
# OpenAI 配置（兼容 OpenAI 的 HTTP 接口）
# ============================================
OPENAI_API_KEY=not-needed
OPENAI_MODEL=Qwen2.5-72B-Instruct
OPENAI_BASE_URL=http://127.0.0.1:8000/v1

# ============================================
# OCR 配置
# ============================================
OCR_USE_GPU=false
OCR_LANG=ch
OCR_API_URL=http://127.0.0.1:8700/file_parse
OCR_TIMEOUT=60

# ============================================
# 服务配置
# ============================================
WORKER_ID=worker-1
LOG_LEVEL=INFO

# 最大工作线程数（处理消息的线程数）
MAX_WORKERS=10

# LLM 最大并发数（使用Semaphore控制）
# 注意：这是LLM处理的并发数，不是线程数
LLM_MAX_WORKERS=5

# ============================================
# 回调配置
# ============================================
CALLBACK_URL=https://example.com/api/resume/callback
CALLBACK_TOKEN=your-callback-token
CALLBACK_TIMEOUT=30
CALLBACK_MAX_RETRIES=3
CALLBACK_RETRY_DELAY=5
CALLBACK_ENABLED=true

# ============================================
# 目录配置
# ============================================
DATA_DIR=./data
LOG_DIR=./logs
```

## 三、配置项说明

### 3.1 连接池配置（新增）

| 配置项 | 默认值 | 说明 | 建议值 |
|--------|--------|------|--------|
| `MQ_CONNECTION_POOL_MAX_CONNECTIONS` | 10 | MessageSender连接池最大连接数 | `MAX_WORKERS + 5` |
| `MQ_CONNECTION_POOL_MAX_IDLE_TIME` | 300 | 连接最大空闲时间（秒） | 300-600 |
| `MQ_CONNECTION_POOL_TIMEOUT` | 5 | 获取连接超时时间（秒） | 3-10 |
| `MQ_UPLOAD_SERVICE_POOL_MAX_CONNECTIONS` | 5 | 上传服务连接池最大连接数 | 5-10 |

### 3.2 其他重要配置

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `MAX_WORKERS` | 10 | 最大工作线程数 |
| `LLM_MAX_WORKERS` | 5 | LLM最大并发数（已经是5，无需修改） |

## 四、快速配置指南

### 4.1 如果已有 .env 文件

只需在 `.env` 文件末尾添加以下4行：

```bash
# 连接池配置（新增）
MQ_CONNECTION_POOL_MAX_CONNECTIONS=10
MQ_CONNECTION_POOL_MAX_IDLE_TIME=300
MQ_CONNECTION_POOL_TIMEOUT=5
MQ_UPLOAD_SERVICE_POOL_MAX_CONNECTIONS=5
```

### 4.2 如果没有 .env 文件

1. 在项目根目录创建 `.env` 文件
2. 复制上面的完整配置示例
3. 根据实际情况修改配置值

### 4.3 配置建议

**单机部署（推荐）**：
```bash
MAX_WORKERS=10
LLM_MAX_WORKERS=5
MQ_CONNECTION_POOL_MAX_CONNECTIONS=15  # MAX_WORKERS + 5
MQ_UPLOAD_SERVICE_POOL_MAX_CONNECTIONS=5
```

**高并发场景**：
```bash
MAX_WORKERS=20
LLM_MAX_WORKERS=5
MQ_CONNECTION_POOL_MAX_CONNECTIONS=30  # MAX_WORKERS + 10
MQ_UPLOAD_SERVICE_POOL_MAX_CONNECTIONS=10
```

## 五、验证配置

启动服务后，查看日志确认配置是否生效：

```bash
# 查看连接池初始化日志
grep "connection_pool_initialized" logs/main/main.log

# 应该看到类似输出：
# connection_pool_initialized max_connections=10 max_idle_time=300
```

## 六、注意事项

1. **LLM并发数已经是5**：`LLM_MAX_WORKERS=5` 已经是默认值，无需修改
2. **连接池配置是新增的**：如果不配置，会使用默认值
3. **配置修改后需要重启服务**：修改 `.env` 后需要重启服务才能生效

## 七、常见问题

### Q: 不配置连接池参数可以吗？
A: 可以，会使用默认值。但建议根据实际并发量调整。

### Q: 如何知道连接池配置是否生效？
A: 查看日志中的 `connection_pool_initialized` 信息，会显示实际使用的配置值。

### Q: 连接池配置错误会怎样？
A: 如果配置值不合理，系统会自动降级为直接创建连接，不会影响功能，但性能会下降。

