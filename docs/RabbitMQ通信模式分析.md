# RabbitMQ 通信模式与流程分析

## 一、整体架构概述

系统采用**多线程 + 独立连接**的架构模式，主要包含以下组件：

1. **消费者（MQConsumer）**：从处理队列拉取消息
2. **消息发送器（MessageSender）**：向结果队列发送处理结果
3. **上传服务（upload_service.py）**：向处理队列发送任务
4. **管理服务（admin_service.py）**：队列管理和监控

---

## 二、消费者模式（MQConsumer）

### 2.1 设计模式：每线程独立连接

**核心设计理念**：
- 每个工作线程拥有**完全独立**的 RabbitMQ 连接和通道
- 线程之间互不干扰，避免连接竞争
- 使用 `basic_get` 主动拉取模式（非阻塞）

**代码位置**：`src/mq/consumer.py`

```python
class _Worker(threading.Thread):
    """每线程独立RabbitMQ连接与会话的工作线程"""
    def __init__(self, name: str, parent: "MQConsumer"):
        self.connection: Optional[pika.BlockingConnection] = None
        self.channel: Optional[BlockingChannel] = None
```

### 2.2 连接建立流程

**每个工作线程的连接建立过程**：

1. **线程启动** → `_Worker.run()`
2. **检查连接状态** → 如果连接不存在或已关闭，调用 `_connect()`
3. **建立连接**：
   ```python
   parameters = pika.ConnectionParameters(
       host=self.parent.settings.mq_host,
       port=self.parent.settings.mq_port,
       credentials=credentials,
       heartbeat=self.parent.settings.mq_heartbeat,  # 默认600秒
       blocked_connection_timeout=self.parent.settings.mq_blocked_timeout,
       connection_attempts=5,
       retry_delay=self.parent.settings.mq_retry_delay,
       socket_timeout=self.parent.settings.mq_connection_timeout,
       tcp_options={
           "keepalive": True,
           "keepalive_idle": self.parent.settings.mq_tcp_keepalive_idle,
           "keepalive_interval": self.parent.settings.mq_tcp_keepalive_interval,
           "keepalive_count": self.parent.settings.mq_tcp_keepalive_count,
       }
   )
   self.connection = pika.BlockingConnection(parameters)
   self.channel = self.connection.channel()
   ```
4. **队列声明与QoS设置**：
   ```python
   self.channel.queue_declare(queue=self.parent.settings.mq_queue, durable=True)
   self.channel.basic_qos(prefetch_count=1)  # 每个线程只预取1条消息
   ```

### 2.3 消息拉取与处理流程

**"空闲时拉取"模式**：

```
线程启动
  ↓
检查连接（如无则建立）
  ↓
basic_get() 拉取消息（非阻塞）
  ↓
队列为空？ → 等待0.2秒 → 继续检查
  ↓
有消息 → 解析消息
  ↓
检查Redis锁（是否已被其他线程处理）
  ↓
有锁？ → NACK并重新入队 → 继续拉取下一条
  ↓
无锁 → 注入channel和delivery_tag到消息
  ↓
调用 message_handler(message) 处理
  ↓
处理完成 → 根据结果ACK/NACK
  ↓
线程空闲 → 继续拉取下一条消息
```

**关键代码**：
```python
# 空闲时拉取模式
method, properties, body = self.channel.basic_get(
    queue=self.parent.settings.mq_queue,
    auto_ack=False
)
if method is None:
    # 队列为空，线程空闲，稍等后继续检查
    time.sleep(0.2)
    continue
```

### 2.4 为什么采用这种设计？

**优势**：
1. **线程隔离**：每个线程独立连接，避免连接竞争和死锁
2. **故障隔离**：一个线程的连接故障不影响其他线程
3. **公平分发**：每个线程 prefetch=1，确保消息公平分发
4. **简单可靠**：不需要复杂的连接池管理

**劣势**：
1. **连接数多**：高并发时连接数 = 线程数（如10个线程 = 10个连接）
2. **资源消耗**：每个连接占用TCP端口和内存
3. **连接管理复杂**：需要处理每个线程的连接重连

---

## 三、消息发送模式（MessageSender）

### 3.1 设计模式：每次发送创建新连接

**核心设计**：
- **每次发送都创建新连接，发送后立即关闭**
- 不维护长连接，避免连接泄漏

**代码位置**：`src/core/message_sender.py`

```python
def _get_connection(self):
    """获取 RabbitMQ 连接（每次都创建新连接）"""
    credentials = pika.PlainCredentials(...)
    parameters = pika.ConnectionParameters(...)
    return pika.BlockingConnection(parameters)

def send_message(self, queue_name: str, message: Dict[str, Any]) -> bool:
    connection = self._get_connection()  # 创建新连接
    channel = connection.channel()
    # ... 发送消息 ...
    connection.close()  # 立即关闭
```

### 3.2 发送流程

**处理结果发送流程**（在 `main.py` 的 `process_message_async` 中）：

```
处理完成
  ↓
先ACK消息（从等待队列移除）
  ↓
创建MessageSender实例
  ↓
调用 send_result() → send_message()
  ↓
_get_connection() 创建新连接
  ↓
发送结果到结果队列
  ↓
connection.close() 关闭连接
```

**关键代码**（`main.py:490`）：
```python
# 步骤2: 推送结果到结果队列
# 在ACK之后发送结果，即使发送结果时创建新连接也不会影响已完成的ACK
message_sender.send_result(
    message_id=message_id,
    status=result['status'],
    structured_data=result.get('structured_data', {}),
    error=result.get('error'),
    ocr_text=ocr_text,
    file_format=file_format
)
```

### 3.3 为什么采用这种设计？

**优势**：
1. **简单可靠**：不需要连接池管理，避免连接泄漏
2. **故障隔离**：发送失败不影响其他操作
3. **资源释放及时**：发送完立即关闭，不占用资源

**劣势**：
1. **连接开销大**：每次发送都要建立TCP连接（三次握手）
2. **高并发时压力大**：大量短连接可能导致：
   - TCP端口耗尽
   - RabbitMQ连接数激增
   - 连接建立延迟增加

---

## 四、上传服务模式（upload_service.py）

### 4.1 设计模式：每次上传创建新连接

**代码位置**：`upload_service.py:128`

```python
def send_to_mq(message: dict) -> bool:
    """发送消息到 RabbitMQ（每次创建新连接）"""
    credentials = pika.PlainCredentials(...)
    parameters = pika.ConnectionParameters(heartbeat=600)
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    # ... 发送消息 ...
    connection.close()  # 立即关闭
```

**特点**：
- 与 MessageSender 相同的模式
- 每次上传都创建新连接
- 批量上传时会创建多个连接（每个文件一个连接）

---

## 五、完整消息流转流程

### 5.1 端到端流程

```
1. 用户上传简历（upload_service.py）
   ↓
2. send_to_mq() 创建新连接 → 发送到处理队列 → 关闭连接
   ↓
3. Worker线程（MQConsumer._Worker）拉取消息
   ↓
4. 在线程池中处理（process_message_sync）
   ↓
5. 在线程内异步处理（process_message_async）
   ↓
6. 获取Redis锁（防止重复处理）
   ↓
7. 执行工作流（OCR → LLM → 结构化）
   ↓
8. 先ACK消息（从等待队列移除）
   ↓
9. 创建新连接 → 发送结果到结果队列 → 关闭连接
   ↓
10. 释放Redis锁
```

### 5.2 关键时序图

```
上传服务               处理队列              Worker线程              结果队列
   |                     |                      |                      |
   |--[创建连接]--------->|                      |                      |
   |--[发送消息]--------->|                      |                      |
   |--[关闭连接]          |                      |                      |
   |                      |                      |                      |
   |                      |<--[basic_get]--------|                      |
   |                      |--[消息]------------->|                      |
   |                      |                      |                      |
   |                      |                      |--[处理中...]         |
   |                      |                      |                      |
   |                      |                      |--[ACK]-------------->|
   |                      |                      |                      |
   |                      |                      |--[创建连接]--------->|
   |                      |                      |--[发送结果]--------->|
   |                      |                      |--[关闭连接]          |
```

---

## 六、高并发问题分析

### 6.1 连接数激增问题

**单进程场景**：
- Worker线程数：10个 → 10个长连接（消费者）
- 发送结果：每次创建新连接 → 短连接
- 上传服务：每次创建新连接 → 短连接

**高并发场景**（假设同时处理100个任务）：
- Worker线程：10个长连接（固定）
- **发送结果**：100个短连接（同时创建）
- **上传服务**：可能还有更多短连接

**问题**：
1. **TCP端口耗尽**：Windows默认临时端口范围有限（约16384个）
2. **RabbitMQ连接数限制**：默认最大连接数可能不够
3. **连接建立延迟**：大量连接同时建立导致延迟增加
4. **连接关闭不及时**：连接关闭需要时间，可能导致连接泄漏

### 6.2 Windows环境特殊问题

**Windows下的连接管理问题**：

1. **连接创建影响现有连接**：
   - 在 `main.py:383-470` 中，先ACK消息，再发送结果
   - 发送结果时创建新连接，在Windows环境下可能影响原始消费连接
   - 导致ACK时连接已关闭

2. **TCP Keepalive配置**：
   - 虽然配置了TCP keepalive，但Windows下的行为可能不同
   - 短连接模式下，keepalive可能来不及生效

3. **连接复用问题**：
   - 每次创建新连接，无法复用TCP连接
   - 高并发时，连接建立和关闭的开销很大

### 6.3 具体问题场景

**场景1：ACK时连接已关闭**

```python
# main.py:418-470
# 先ACK消息
ack_success = await asyncio.to_thread(do_ack)  # 使用原始channel

# 然后发送结果（创建新连接）
message_sender.send_result(...)  # 创建新连接
```

**问题**：
- 在Windows环境下，创建新连接可能触发网络栈重新初始化
- 导致原始消费连接的channel失效
- ACK时可能报错：`ChannelClosed` 或 `ConnectionClosed`

**场景2：高并发时连接数过多**

```python
# 假设同时处理100个任务
for i in range(100):
    # 每个任务都会创建新连接发送结果
    message_sender.send_result(...)  # 创建100个连接
```

**问题**：
- 100个连接同时建立，可能导致：
  - TCP端口耗尽
  - RabbitMQ连接数超限
  - 连接建立超时

**场景3：连接关闭不及时**

```python
def send_message(self, ...):
    connection = self._get_connection()
    # ... 发送消息 ...
    connection.close()  # 关闭连接
```

**问题**：
- `connection.close()` 是同步操作，需要等待TCP关闭
- 高并发时，大量连接同时关闭，可能导致：
  - 关闭延迟
  - TIME_WAIT状态积累
  - 端口占用时间过长

---

## 七、设计原因总结

### 7.1 为什么采用"每线程独立连接"？

1. **简化设计**：不需要复杂的连接池管理
2. **故障隔离**：一个线程的连接故障不影响其他线程
3. **公平分发**：每个线程独立prefetch，确保消息公平分发
4. **易于调试**：每个线程的连接状态清晰可见

### 7.2 为什么采用"每次发送创建新连接"？

1. **避免连接泄漏**：不维护长连接，避免连接泄漏
2. **简单可靠**：不需要连接池的复杂管理
3. **故障隔离**：发送失败不影响其他操作

### 7.3 设计权衡

**优点**：
- 设计简单，易于理解和维护
- 故障隔离好，单点故障不影响整体
- 资源释放及时，不占用长期资源

**缺点**：
- 高并发时连接数激增
- 连接建立和关闭开销大
- Windows环境下可能出现连接竞争问题

---

## 八、高并发问题的根本原因

### 8.1 核心问题

1. **连接管理策略不适合高并发**：
   - 每次发送都创建新连接，高并发时连接数激增
   - 没有连接复用机制，无法利用TCP连接复用

2. **Windows环境下的连接竞争**：
   - 创建新连接可能影响现有连接
   - TCP栈的行为可能与Linux不同

3. **连接关闭不及时**：
   - 大量短连接同时关闭，导致TIME_WAIT积累
   - 端口占用时间过长

### 8.2 单进程为什么没问题？

**单进程场景**：
- 并发度低，连接数少
- 连接建立和关闭的间隔足够长
- 不会触发连接数限制

**高并发场景**：
- 并发度高，连接数激增
- 连接建立和关闭几乎同时发生
- 容易触发连接数限制和端口耗尽

---

## 九、改进建议

### 9.1 连接池化

**建议**：为 MessageSender 和 upload_service 实现连接池

```python
class ConnectionPool:
    """RabbitMQ连接池"""
    def __init__(self, max_connections=10):
        self.pool = queue.Queue(maxsize=max_connections)
        # 预创建连接
    
    def get_connection(self):
        """从池中获取连接"""
        return self.pool.get(timeout=5)
    
    def return_connection(self, conn):
        """归还连接到池中"""
        self.pool.put(conn)
```

### 9.2 异步发送

**建议**：使用异步方式发送结果，避免阻塞

```python
# 使用线程池异步发送
executor.submit(message_sender.send_result, ...)
```

### 9.3 批量发送

**建议**：批量发送结果，减少连接数

```python
# 收集多个结果，批量发送
results_batch = []
# ... 收集结果 ...
message_sender.send_batch_messages(queue_name, results_batch)
```

### 9.4 连接复用

**建议**：在Worker线程中复用连接发送结果

```python
# 在Worker线程中，使用现有连接发送结果
# 而不是创建新连接
self.channel.basic_publish(...)  # 使用现有channel
```

---

## 十、配置参数说明

### 10.1 关键配置参数

**位置**：`src/config/settings.py`

```python
# RabbitMQ连接配置
mq_heartbeat: int = 30  # 心跳间隔30秒（消费者使用）
mq_blocked_timeout: int = 300  # 阻塞连接超时300秒
mq_connection_timeout: int = 15  # 连接超时15秒
mq_retry_delay: int = 2  # 重试间隔2秒

# TCP Keepalive配置
mq_tcp_keepalive_idle: int = 120  # 空闲120秒后开始keepalive
mq_tcp_keepalive_interval: int = 30  # 每30秒探测一次
mq_tcp_keepalive_count: int = 5  # 最多探测5次

# 心跳守护配置
mq_heartbeat_guard_interval: int = 10  # 长耗时处理期间，每10秒检查一次心跳
```

### 10.2 配置差异

**消费者连接**（`consumer.py`）：
- 使用完整配置：heartbeat、keepalive、超时等
- 长连接，需要保持心跳

**发送者连接**（`message_sender.py`、`upload_service.py`）：
- 仅配置 `heartbeat=600`（10分钟）
- 短连接，发送完即关闭，心跳意义不大

### 10.3 心跳守护机制

**目的**：在长耗时处理期间，确保连接不会因为心跳超时而断开

**实现**（`main.py:23-42`）：
```python
async def _heartbeat_guard(connection, interval: int, message_id: str):
    """内部心跳守护协程，确保长时间处理期间仍然向 RabbitMQ 发送心跳帧"""
    while True:
        await asyncio.sleep(interval)
        if connection is None or connection.is_closed:
            break
        try:
            # 调用 process_data_events 以驱动底层 I/O，确保心跳正常发送
            connection.process_data_events(time_limit=0)
        except Exception as hb_err:
            logger.warning("heartbeat_guard_failed", ...)
            break
```

**使用场景**：
- 处理时间超过心跳间隔（30秒）的消息
- 在 `process_message_async` 中启动守护任务
- 处理完成后自动取消

---

## 十一、总结

### 11.1 当前系统的RabbitMQ通信模式

1. **消费者**：
   - 每线程独立连接（长连接）
   - 使用 `basic_get` 主动拉取（非阻塞）
   - 配置完整的心跳和keepalive机制
   - 心跳守护机制确保长耗时处理期间连接不断

2. **发送者**：
   - 每次发送创建新连接（短连接）
   - 发送后立即关闭
   - 配置简单，仅设置基本heartbeat

3. **设计理念**：
   - 简单可靠，故障隔离
   - 避免连接泄漏
   - 线程隔离，互不干扰

### 11.2 高并发问题分析

**问题表现**：
- 连接数激增（Worker线程数 + 并发发送数）
- Windows环境下连接竞争
- 连接关闭不及时，TIME_WAIT积累
- ACK时连接已关闭

**根本原因**：
1. **连接管理策略不适合高并发**：
   - 每次发送都创建新连接，高并发时连接数 = 线程数 + 并发发送数
   - 没有连接复用机制，无法利用TCP连接复用

2. **Windows环境下的特殊行为**：
   - 创建新连接可能触发网络栈重新初始化
   - 影响现有连接的稳定性
   - TCP栈行为与Linux不同

3. **连接关闭不及时**：
   - 大量短连接同时关闭，导致TIME_WAIT积累
   - 端口占用时间过长（Windows默认2分钟）
   - 可能触发端口耗尽

### 11.3 单进程 vs 高并发

**单进程场景**：
- 并发度低（1-10个任务）
- 连接数少（10个Worker + 少量发送连接）
- 连接建立和关闭的间隔足够长
- 不会触发连接数限制和端口耗尽

**高并发场景**：
- 并发度高（100+个任务）
- 连接数激增（10个Worker + 100+个发送连接）
- 连接建立和关闭几乎同时发生
- 容易触发：
  - TCP端口耗尽（Windows约16384个临时端口）
  - RabbitMQ连接数限制（默认可能较低）
  - 连接建立超时
  - 连接关闭延迟

### 11.4 改进方向

1. **连接池化**：
   - 为 MessageSender 实现连接池
   - 复用连接，减少连接建立开销
   - 控制最大连接数

2. **异步发送**：
   - 使用线程池异步发送结果
   - 避免阻塞主处理流程
   - 批量发送，减少连接数

3. **连接复用**：
   - 在Worker线程中复用现有连接发送结果
   - 避免创建新连接
   - 减少连接数

4. **批量发送**：
   - 收集多个结果，批量发送
   - 一次连接发送多条消息
   - 显著减少连接数

5. **连接管理优化**：
   - 实现连接健康检查
   - 自动重连机制
   - 连接泄漏检测

---

## 十二、关键代码位置索引

### 12.1 消费者相关
- `src/mq/consumer.py`：MQConsumer类，每线程独立连接
- `main.py:50-143`：process_message_sync，同步处理入口
- `main.py:145-762`：process_message_async，异步处理逻辑
- `main.py:23-42`：_heartbeat_guard，心跳守护机制

### 12.2 发送者相关
- `src/core/message_sender.py`：MessageSender类，每次创建新连接
- `upload_service.py:128-169`：send_to_mq，上传服务发送消息
- `main.py:490-519`：发送结果到结果队列

### 12.3 配置相关
- `src/config/settings.py`：所有RabbitMQ配置参数

### 12.4 关键问题点
- `main.py:383-470`：先ACK再发送结果，Windows下可能有问题
- `src/mq/consumer.py:118-288`：Worker线程主循环，连接管理
- `src/core/message_sender.py:29-48`：每次创建新连接

