"""
线程池管理器
负责管理消息处理的线程池，控制并发数和资源
"""
import threading
from concurrent.futures import ThreadPoolExecutor, Future
from typing import Callable, Optional, Any
from ..utils import get_logger

logger = get_logger(__name__)


class ThreadPoolManager:
    """线程池管理器类"""
    
    def __init__(self, max_workers: int = 10, thread_name_prefix: str = "Worker"):
        """
        初始化线程池管理器
        
        Args:
            max_workers: 最大工作线程数
            thread_name_prefix: 线程名称前缀
        """
        self.max_workers = max_workers
        self.thread_pool = ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix=thread_name_prefix
        )
        self.active_threads = 0
        self.thread_lock = threading.Lock()
        self.total_submitted = 0
        self.total_completed = 0
        self.total_failed = 0
        
        logger.info(
            "thread_pool_manager_initialized",
            max_workers=max_workers,
            thread_name_prefix=thread_name_prefix
        )
    
    def has_available_slot(self) -> bool:
        """
        检查是否有可用的线程槽位
        
        Returns:
            bool: 是否有空闲线程
        """
        with self.thread_lock:
            available = self.active_threads < self.max_workers
            if not available:
                logger.warning(
                    "thread_pool_full",
                    active_threads=self.active_threads,
                    max_workers=self.max_workers
                )
            return available
    
    def get_utilization(self) -> float:
        """
        获取线程池利用率
        
        Returns:
            float: 利用率百分比（0-100）
        """
        with self.thread_lock:
            if self.max_workers == 0:
                return 0.0
            return (self.active_threads / self.max_workers) * 100
    
    def get_stats(self) -> dict:
        """
        获取线程池统计信息
        
        Returns:
            dict: 统计信息
        """
        with self.thread_lock:
            return {
                "max_workers": self.max_workers,
                "active_threads": self.active_threads,
                "available_slots": self.max_workers - self.active_threads,
                "utilization": f"{self.get_utilization():.1f}%",
                "total_submitted": self.total_submitted,
                "total_completed": self.total_completed,
                "total_failed": self.total_failed
            }
    
    def update_status_to_redis(self, redis_client):
        """
        更新线程池状态到 Redis
        
        Args:
            redis_client: Redis 客户端
        """
        try:
            import json
            status = self.get_stats()
            status['timestamp'] = __import__('datetime').datetime.now().isoformat()
            
            redis_client.set(
                "system:thread_pool_status",
                json.dumps(status),
                ttl=10  # 10秒过期，需要定期更新
            )
        except Exception as e:
            logger.error("update_status_to_redis_failed", error=str(e))
    
    def submit(
        self,
        func: Callable,
        *args,
        on_complete: Optional[Callable[[Future], None]] = None,
        **kwargs
    ) -> Future:
        """
        提交任务到线程池
        
        Args:
            func: 要执行的函数
            *args: 函数参数
            on_complete: 完成回调函数
            **kwargs: 函数关键字参数
            
        Returns:
            Future: Future 对象
            
        Raises:
            RuntimeError: 如果没有可用槽位
        """
        if not self.has_available_slot():
            raise RuntimeError("Thread pool is full, no available slots")
        
        # 增加活跃线程计数
        with self.thread_lock:
            self.active_threads += 1
            self.total_submitted += 1
        
        logger.info(
            "task_submitted",
            active_threads=self.active_threads,
            total_submitted=self.total_submitted,
            utilization=f"{self.get_utilization():.1f}%"
        )
        
        # 提交任务
        future = self.thread_pool.submit(func, *args, **kwargs)
        
        # 添加默认完成回调
        def default_callback(f: Future):
            with self.thread_lock:
                self.active_threads -= 1
                
                try:
                    result = f.result()
                    self.total_completed += 1
                    logger.info(
                        "task_completed",
                        active_threads=self.active_threads,
                        total_completed=self.total_completed
                    )
                except Exception as e:
                    self.total_failed += 1
                    logger.error(
                        "task_failed",
                        error=str(e),
                        total_failed=self.total_failed
                    )
            
            # 调用用户提供的回调
            if on_complete:
                on_complete(f)
        
        future.add_done_callback(default_callback)
        
        return future
    
    def shutdown(self, wait: bool = True):
        """
        关闭线程池
        
        Args:
            wait: 是否等待所有任务完成
        """
        logger.info(
            "shutting_down_thread_pool",
            active_threads=self.active_threads,
            wait=wait
        )
        
        self.thread_pool.shutdown(wait=wait)
        
        logger.info(
            "thread_pool_shutdown_complete",
            total_submitted=self.total_submitted,
            total_completed=self.total_completed,
            total_failed=self.total_failed
        )
    
    def __enter__(self):
        """上下文管理器入口"""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器退出"""
        self.shutdown(wait=True)

