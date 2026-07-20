"""
RabbitMQ 连接池
提供连接复用机制，减少高并发时的连接数
"""
import threading
import queue
import time
from typing import Optional
import pika
from pika.adapters.blocking_connection import BlockingChannel, BlockingConnection
from pika.exceptions import (
    AMQPConnectionError,
    ChannelClosedByBroker,
    StreamLostError,
    ConnectionClosedByBroker
)

from ..config import get_settings
from ..utils import get_logger

logger = get_logger(__name__)


class ConnectionWrapper:
    """连接包装类，包含连接、通道和最后使用时间"""
    
    def __init__(self, connection: BlockingConnection, channel: BlockingChannel):
        self.connection = connection
        self.channel = channel
        self.last_used = time.time()
        self.use_count = 0
        self.lock = threading.Lock()
    
    def is_valid(self) -> bool:
        """检查连接是否有效"""
        try:
            return (
                self.connection is not None and
                not self.connection.is_closed and
                self.channel is not None and
                not self.channel.is_closed
            )
        except Exception:
            return False
    
    def mark_used(self):
        """标记为已使用"""
        with self.lock:
            self.last_used = time.time()
            self.use_count += 1


class ConnectionPool:
    """RabbitMQ 连接池（线程安全）"""
    
    def __init__(
        self,
        max_connections: int = 10,
        max_idle_time: int = 300,
        connection_timeout: int = 5
    ):
        """
        初始化连接池
        
        Args:
            max_connections: 最大连接数
            max_idle_time: 连接最大空闲时间（秒），超过此时间未使用会被关闭
            connection_timeout: 获取连接的超时时间（秒）
        """
        self.settings = get_settings()
        self.max_connections = max_connections
        self.max_idle_time = max_idle_time
        self.connection_timeout = connection_timeout
        
        # 连接池（线程安全的队列）
        self._pool: queue.Queue = queue.Queue(maxsize=max_connections)
        self._lock = threading.Lock()
        self._active_connections = 0  # 当前活跃连接数
        self._closed = False
        
        logger.info(
            "connection_pool_initialized",
            max_connections=max_connections,
            max_idle_time=max_idle_time
        )
    
    def _create_connection(self) -> Optional[ConnectionWrapper]:
        """创建新连接"""
        try:
            credentials = pika.PlainCredentials(
                self.settings.mq_user,
                self.settings.mq_password
            )
            
            parameters = pika.ConnectionParameters(
                host=self.settings.mq_host,
                port=self.settings.mq_port,
                credentials=credentials,
                heartbeat=600,  # 10分钟心跳
                blocked_connection_timeout=300,
                connection_attempts=3,
                retry_delay=2,
                socket_timeout=15
            )
            
            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()
            
            logger.debug("connection_created", pool_size=self._active_connections)
            return ConnectionWrapper(connection, channel)
            
        except Exception as e:
            logger.error("create_connection_failed", error=str(e))
            return None
    
    def _cleanup_idle_connections(self):
        """清理空闲连接"""
        current_time = time.time()
        connections_to_remove = []
        
        # 检查池中的连接
        temp_connections = []
        while not self._pool.empty():
            try:
                conn_wrapper = self._pool.get_nowait()
                if conn_wrapper.is_valid():
                    idle_time = current_time - conn_wrapper.last_used
                    if idle_time > self.max_idle_time:
                        # 连接空闲时间过长，关闭它
                        connections_to_remove.append(conn_wrapper)
                    else:
                        temp_connections.append(conn_wrapper)
                else:
                    # 连接无效，关闭它
                    connections_to_remove.append(conn_wrapper)
            except queue.Empty:
                break
        
        # 将有效连接放回池中
        for conn in temp_connections:
            self._pool.put(conn)
        
        # 关闭需要移除的连接
        for conn in connections_to_remove:
            self._close_connection(conn)
            with self._lock:
                self._active_connections -= 1
    
    def _close_connection(self, conn_wrapper: ConnectionWrapper):
        """关闭连接"""
        try:
            if conn_wrapper.channel and not conn_wrapper.channel.is_closed:
                conn_wrapper.channel.close()
        except Exception:
            pass
        
        try:
            if conn_wrapper.connection and not conn_wrapper.connection.is_closed:
                conn_wrapper.connection.close()
        except Exception:
            pass
    
    def get_connection(self, timeout: Optional[float] = None) -> Optional[ConnectionWrapper]:
        """
        从池中获取连接
        
        Args:
            timeout: 超时时间（秒），None表示使用默认超时
            
        Returns:
            ConnectionWrapper: 连接包装对象，失败返回None
        """
        if self._closed:
            logger.warning("connection_pool_closed")
            return None
        
        if timeout is None:
            timeout = self.connection_timeout
        
        # 定期清理空闲连接
        if self._active_connections > 0:
            self._cleanup_idle_connections()
        
        # 尝试从池中获取连接
        try:
            conn_wrapper = self._pool.get(timeout=timeout)
            
            # 检查连接是否有效
            if conn_wrapper.is_valid():
                conn_wrapper.mark_used()
                return conn_wrapper
            else:
                # 连接无效，关闭它并创建新连接
                logger.warning("connection_invalid_creating_new")
                self._close_connection(conn_wrapper)
                with self._lock:
                    self._active_connections -= 1
                
                # 创建新连接
                new_conn = self._create_connection()
                if new_conn:
                    with self._lock:
                        self._active_connections += 1
                    new_conn.mark_used()
                    return new_conn
                return None
                
        except queue.Empty:
            # 池为空，尝试创建新连接
            with self._lock:
                if self._active_connections < self.max_connections:
                    new_conn = self._create_connection()
                    if new_conn:
                        self._active_connections += 1
                        new_conn.mark_used()
                        return new_conn
            
            # 无法创建新连接（达到上限或创建失败）
            logger.warning(
                "connection_pool_exhausted",
                active_connections=self._active_connections,
                max_connections=self.max_connections
            )
            return None
    
    def return_connection(self, conn_wrapper: ConnectionWrapper):
        """
        归还连接到池中
        
        Args:
            conn_wrapper: 连接包装对象
        """
        if self._closed:
            self._close_connection(conn_wrapper)
            with self._lock:
                self._active_connections -= 1
            return
        
        # 检查连接是否有效
        if not conn_wrapper.is_valid():
            logger.warning("returning_invalid_connection")
            self._close_connection(conn_wrapper)
            with self._lock:
                self._active_connections -= 1
            return
        
        # 尝试放回池中
        try:
            self._pool.put_nowait(conn_wrapper)
        except queue.Full:
            # 池已满，关闭连接
            logger.warning("connection_pool_full_closing_connection")
            self._close_connection(conn_wrapper)
            with self._lock:
                self._active_connections -= 1
    
    def close_all(self):
        """关闭所有连接"""
        self._closed = True
        
        # 关闭池中的所有连接
        while not self._pool.empty():
            try:
                conn_wrapper = self._pool.get_nowait()
                self._close_connection(conn_wrapper)
            except queue.Empty:
                break
        
        with self._lock:
            self._active_connections = 0
        
        logger.info("connection_pool_closed_all")
    
    def get_stats(self) -> dict:
        """获取连接池统计信息"""
        with self._lock:
            return {
                "active_connections": self._active_connections,
                "pool_size": self._pool.qsize(),
                "max_connections": self.max_connections,
                "is_closed": self._closed
            }


# 全局连接池实例（单例模式）
_global_pool: Optional[ConnectionPool] = None
_pool_lock = threading.Lock()


def get_connection_pool(
    max_connections: int = 10,
    max_idle_time: int = 300,
    connection_timeout: int = 5
) -> ConnectionPool:
    """
    获取全局连接池实例（单例模式）
    
    Args:
        max_connections: 最大连接数
        max_idle_time: 连接最大空闲时间（秒）
        connection_timeout: 获取连接的超时时间（秒）
        
    Returns:
        ConnectionPool: 连接池实例
    """
    global _global_pool
    
    with _pool_lock:
        if _global_pool is None:
            _global_pool = ConnectionPool(
                max_connections=max_connections,
                max_idle_time=max_idle_time,
                connection_timeout=connection_timeout
            )
        return _global_pool


def close_connection_pool():
    """关闭全局连接池"""
    global _global_pool
    
    with _pool_lock:
        if _global_pool is not None:
            _global_pool.close_all()
            _global_pool = None

