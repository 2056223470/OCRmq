"""
RabbitMQ 消费者 - 带线程池控制
负责从消息队列中接收简历处理任务
"""
import json
import asyncio
import threading
import time
from typing import Callable, Optional, List
import pika
from pika.adapters.blocking_connection import BlockingChannel

from ..config import get_settings
from ..utils import get_logger

logger = get_logger(__name__)

class MQConsumer:
    """RabbitMQ 消费者类 - 带智能流控"""
    
    def __init__(self, message_handler: Callable, max_workers: int = 10, per_thread_consumer: bool = True):
        """
        初始化消费者
        
        Args:
            message_handler: 消息处理回调函数
            max_workers: 最大并发处理数
            per_thread_consumer: 是否使用“每线程独立连接/通道”的工作线程模式
        """
        self.settings = get_settings()
        self.message_handler = message_handler
        self.connection: Optional[pika.BlockingConnection] = None
        self.channel: Optional[BlockingChannel] = None
        self.per_thread_consumer = per_thread_consumer
        
        # 工作线程模式配置
        self.max_workers = max_workers
        self._should_stop = False  # 停止标志
        self._consuming = False  # 是否正在消费
        
        logger.info(
            "mq_consumer_initialized",
            host=self.settings.mq_host,
            port=self.settings.mq_port,
            queue=self.settings.mq_queue,
            max_workers=max_workers,
            per_thread_consumer=per_thread_consumer
        )
    
    class _Worker(threading.Thread):
        """
        每线程独立RabbitMQ连接与会话的工作线程
        - 独立 BlockingConnection/Channel
        - 独立 basic_qos(prefetch=1) + basic_get 拉取与 ACK
        - 遇到异常自动重连
        """
        def __init__(self, name: str, parent: "MQConsumer"):
            super().__init__(name=name, daemon=True)
            self.parent = parent
            self._stop_event = threading.Event()
            self.connection: Optional[pika.BlockingConnection] = None
            self.channel: Optional[BlockingChannel] = None
            self._lock_snapshot = {
                "timestamp": 0.0,
                "message_count": 0,
                "checked_ids": set()
            }
        
        def stop(self):
            self._stop_event.set()
        
        def _connect(self):
            credentials = pika.PlainCredentials(
                self.parent.settings.mq_user,
                self.parent.settings.mq_password
            )
            parameters = pika.ConnectionParameters(
                host=self.parent.settings.mq_host,
                port=self.parent.settings.mq_port,
                credentials=credentials,
                heartbeat=self.parent.settings.mq_heartbeat,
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
            # 队列声明与QoS
            self.channel.queue_declare(
                queue=self.parent.settings.mq_queue,
                durable=True,
                arguments={
                    'x-message-ttl': 3600000,
                    'x-max-length': 10000
                }
            )
            # 每线程各自prefetch，确保公平分发
            self.channel.basic_qos(prefetch_count=1)
        
        def _disconnect_safely(self):
            try:
                if self.channel and not self.channel.is_closed:
                    try:
                        self.channel.close()
                    except:
                        pass
            finally:
                try:
                    if self.connection and not self.connection.is_closed:
                        self.connection.close()
                except:
                    pass
            self.channel = None
            self.connection = None
        
        def _probe_queue_message_count(self) -> int:
            if not self.channel:
                return 0
            try:
                method = self.channel.queue_declare(
                    queue=self.parent.settings.mq_queue,
                    durable=True,
                    passive=True
                )
                return method.method.message_count
            except Exception as e:
                logger.warning(
                    "worker_queue_probe_failed",
                    worker=self.name,
                    error=str(e)
                )
                return 0
        
        def _refresh_lock_snapshot(self, force: bool = False) -> int:
            now = time.time()
            interval = self.parent.settings.lock_snapshot_refresh_interval
            if force or (now - self._lock_snapshot["timestamp"]) >= interval:
                count = self._probe_queue_message_count()
                self._lock_snapshot = {
                    "timestamp": now,
                    "message_count": count,
                    "checked_ids": set()
                }
                return count
            return self._lock_snapshot["message_count"]
        
        def _record_locked_message(self, message_id: Optional[str]):
            if not message_id:
                return
            snapshot_count = self._refresh_lock_snapshot()
            self._lock_snapshot["checked_ids"].add(message_id)
            checked_size = len(self._lock_snapshot["checked_ids"])
            if snapshot_count and checked_size >= snapshot_count:
                pause = max(self.parent.settings.locked_queue_pause_seconds, 0)
                logger.info(
                    "locked_snapshot_cycle_completed",
                    worker=self.name,
                    snapshot_count=snapshot_count,
                    checked=checked_size,
                    pause_seconds=pause
                )
                if pause:
                    time.sleep(pause)
                self._refresh_lock_snapshot(force=True)
        
        def _clear_locked_record(self, message_id: Optional[str]):
            if not message_id:
                return
            self._lock_snapshot["checked_ids"].discard(message_id)
        
        def run(self):
            """
            工作线程主循环
            实现真正的"空闲时拉取"模式：
            1. 线程启动后，检查是否有空闲槽位
            2. 如果有空闲，从MQ队列拉取一条消息
            3. 处理消息（下载 → OCR → LLM → 结构化）
            4. 处理完成后，释放线程，回到步骤1
            """
            logger.info("worker_started", worker=self.name)
            backoff = 1
            # 针对锁失败场景的 message_id -> 回退秒数
            lock_backoff: dict = {}
            
            while not self._stop_event.is_set():
                try:
                    # 确保连接
                    if self.connection is None or self.connection.is_closed:
                        self._connect()
                        backoff = 1
                        logger.info("worker_connected", worker=self.name)
                    
                    # 【关键改进】空闲时拉取模式：线程处理完上一条消息后，才去拉取下一条
                    # 使用 basic_get 主动拉取（非阻塞，如果队列为空立即返回 None）
                    method, properties, body = self.channel.basic_get(
                        queue=self.parent.settings.mq_queue,
                        auto_ack=False
                    )
                    if method is None:
                        # 队列为空，线程空闲，稍等后继续检查
                        # 这是"空闲时拉取"的关键：线程不会阻塞，而是定期检查队列
                        time.sleep(0.2)
                        continue
                    
                    # 解析并处理
                    message_id = None
                    try:
                        message = json.loads(body.decode('utf-8'))
                        message_id = message.get('message_id', 'unknown')
                    except Exception as e:
                        logger.error("worker_message_parse_failed", worker=self.name, error=str(e))
                        # 不可解析，直接reject不入队
                        try:
                            self.channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                        except Exception as nack_e:
                            logger.error("worker_nack_failed", worker=self.name, error=str(nack_e))
                        continue
                    
                    # 【关键优化】在调用handler之前，先检查redis锁
                    # 如果有锁，说明其他线程/机器正在处理，直接跳过，不ACK，取下一个消息
                    from ..cache import RedisClient, DistributedLock
                    redis_client = RedisClient()
                    lock = DistributedLock(redis_client)
                    lock_key = f"lock:resume:{message_id}"
                    
                    # 检查锁是否存在
                    if lock.check_lock_exists(lock_key):
                        logger.info(
                            "message_locked_skipping",
                            worker=self.name,
                            message_id=message_id,
                            note="检测到redis锁，跳过此消息，取下一个"
                        )
                        self._record_locked_message(message_id)
                        try:
                            # 遇到锁冲突时明确退回消息，避免长时间挂起
                            self.channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                        except Exception as nack_err:
                            logger.warning(
                                "worker_lock_nack_failed",
                                worker=self.name,
                                message_id=message_id,
                                error=str(nack_err)
                            )
                            self._disconnect_safely()
                        continue
                    
                    self._clear_locked_record(message_id)
                    
                    # 没有锁，可以处理，将当前线程的channel与delivery_tag注入
                    message['_channel'] = self.channel
                    message['_delivery_tag'] = method.delivery_tag
                    message['_connection'] = self.connection
                    
                    # 在线程内处理：独立事件循环
                    try:
                        result = self.parent.message_handler(message)
                    except Exception as e:
                        logger.error("worker_handler_failed", worker=self.name, message_id=message_id, error=str(e))
                        result = {
                            'message_id': message_id or 'unknown',
                            'status': 'failed',
                            'error': str(e),
                            '_should_ack': False
                        }
                    
                    # 根据处理结果ACK/NACK（同一线程同一channel）
                    # 检查是否已经ACK（在process_message_async中已ACK）
                    already_acked = bool(result.get('_already_acked', False))
                    should_ack = bool(result.get('_should_ack', False))
                    reason = result.get('reason') or result.get('error')
                    msg_id_for_backoff = message_id or 'unknown'
                    
                    try:
                        if already_acked:
                            # 已经在process_message_async中ACK了，不需要再次ACK
                            logger.info(
                                "worker_already_acked",
                                worker=self.name,
                                message_id=message_id,
                                note="消息已在process_message_async中ACK，跳过"
                            )
                        elif should_ack:
                            self.channel.basic_ack(delivery_tag=method.delivery_tag)
                            logger.info("worker_ack", worker=self.name, message_id=message_id)
                        else:
                            # 失败重试：不ACK，重新入队（对锁相关原因进行指数回退+抖动，降低热循环）
                            is_lock_related = False
                            if isinstance(reason, str):
                                rl = reason.lower()
                                is_lock_related = (
                                    'lock' in rl or
                                    rl in ('lock_acquisition_failed', 'lock_stolen_by_another', 'lock_stolen_before_processing')
                                )
                            if is_lock_related:
                                base = lock_backoff.get(msg_id_for_backoff, 0.5)
                                # 指数回退，最大5秒
                                next_sleep = min(base * 2 if base > 0 else 0.5, 5.0)
                                # 抖动 ±20%
                                import random, time as _t
                                jitter = next_sleep * (0.8 + 0.4 * random.random())
                                _t.sleep(jitter)
                                lock_backoff[msg_id_for_backoff] = next_sleep
                            else:
                                # 非锁相关失败，清理回退记录
                                if msg_id_for_backoff in lock_backoff:
                                    del lock_backoff[msg_id_for_backoff]
                            self.channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                            logger.warning("worker_nack_requeue", worker=self.name, message_id=message_id)
                    except Exception as ack_err:
                        # ACK/NACK阶段异常，多为短暂断线，降级为warning
                        logger.warning("worker_ack_nack_error", worker=self.name, error=str(ack_err))
                        # 尝试重建连接，避免通道失效造成卡死
                        self._disconnect_safely()
                        time.sleep(backoff)
                        backoff = min(backoff * 2, 5)
                    
                    # 【关键改进】消息处理完成后，线程变为空闲状态
                    # 循环会继续，线程会再次检查队列并拉取下一条消息
                    # 这实现了"处理完一条消息后，才拉取下一条"的拉取模式
                    logger.debug(
                        "worker_message_processed",
                        worker=self.name,
                        message_id=message_id,
                        note="消息处理完成，线程空闲，准备拉取下一条消息"
                    )
                
                except (pika.exceptions.AMQPConnectionError,
                        pika.exceptions.ChannelClosedByBroker,
                        pika.exceptions.StreamLostError,
                        pika.exceptions.ConnectionClosedByBroker) as e:
                    logger.warning("worker_connection_issue", worker=self.name, error=str(e))
                    self._disconnect_safely()
                    time.sleep(backoff)
                    backoff = min(backoff * 2, 5)
                except Exception as e:
                    logger.error("worker_unexpected_error", worker=self.name, error=str(e))
                    # 轻微退避，继续
                    time.sleep(backoff)
                    backoff = min(backoff * 2, 5)
            
            # 退出前清理
            self._disconnect_safely()
            logger.info("worker_stopped", worker=self.name)
    
    def connect(self):
        """增强版连接方法（仅保留以兼容可能的复用场景）"""
        retry_count = 0
        max_retries = 3
        base_delay = 1
        
        while retry_count < max_retries:
            try:
                credentials = pika.PlainCredentials(
                    self.settings.mq_user,
                    self.settings.mq_password
                )
                
                parameters = pika.ConnectionParameters(
                    host=self.settings.mq_host,
                    port=self.settings.mq_port,
                    credentials=credentials,
                    heartbeat=self.settings.mq_heartbeat,
                    blocked_connection_timeout=self.settings.mq_blocked_timeout,
                    connection_attempts=5,
                    retry_delay=self.settings.mq_retry_delay,
                    socket_timeout=self.settings.mq_connection_timeout,  # 新增socket超时
                    tcp_options={
                        "keepalive": True,
                        "keepalive_idle": self.settings.mq_tcp_keepalive_idle,
                        "keepalive_interval": self.settings.mq_tcp_keepalive_interval,
                        "keepalive_count": self.settings.mq_tcp_keepalive_count,
                    }
                )
                
                # 使用自动重连的适配器
                self.connection = pika.BlockingConnection(parameters)
                self.channel = self.connection.channel()
                
                # 声明队列时增加异常检测
                self.channel.queue_declare(
                    queue=self.settings.mq_queue,
                    durable=True,
                    arguments={
                        'x-message-ttl': 3600000,
                        'x-max-length': 10000
                    }
                )
                
                # 设置更保守的QoS
                self.channel.basic_qos(prefetch_count=min(10, self.max_workers))  # 限制prefetch
                
                logger.info("rabbitmq_connection_established")
                return
                
            except pika.exceptions.AMQPConnectionError as e:
                retry_count += 1
                delay = base_delay * (2 ** retry_count)  # 指数退避
                logger.warning(
                    "connection_attempt_failed",
                    attempt=retry_count,
                    max_attempts=max_retries,
                    retry_delay=delay,
                    error=str(e)
                )
                time.sleep(delay)
        
        raise Exception(f"Failed to connect after {max_retries} attempts")
    
    def start_consuming(self):
        """开始消费消息 - 每线程独立连接/通道的工作线程模式"""
        # 新模式：每线程独立连接/通道的工作线程模式
        if self.per_thread_consumer:
            self._should_stop = False
            self._workers: List[MQConsumer._Worker] = []
            logger.info(
                "start_per_thread_workers",
                workers=self.max_workers,
                queue=self.settings.mq_queue
            )
            for i in range(self.max_workers):
                worker = MQConsumer._Worker(name=f"Worker-{i+1}", parent=self)
                worker.start()
                self._workers.append(worker)
            # 主线程等待停止信号
            try:
                while not self._should_stop:
                    time.sleep(0.5)
            except KeyboardInterrupt:
                logger.info("consumer_interrupted")
                self.stop_consuming()
            return
    
    
    def stop_consuming(self):
        """停止消费"""
        logger.info("stopping_consumer")
        self._should_stop = True
        self._consuming = False
        
        # 停止所有工作线程
        if getattr(self, "_workers", None):
            for w in self._workers:
                try:
                    w.stop()
                except:
                    pass
            for w in self._workers:
                try:
                    w.join(timeout=3)
                except:
                    pass
            self._workers = []
        
        if self.connection and self.connection.is_open:
            try:
                self.connection.close()
            except Exception as e:
                logger.warning("error_closing_connection", error=str(e))
        
        logger.info("consumer_stopped")
    
    def __enter__(self):
        """上下文管理器入口"""
        # 不在 __enter__ 中连接，让 start_consuming() 处理初始连接和重连
        # 这样可以避免连接失败导致程序直接退出
        logger.info("consumer_context_entered", note="连接将在start_consuming()中建立")
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器退出"""
        self.stop_consuming()

