"""
LLM 会话管理器
管理活跃会话列表和等待队列，实现FIFO顺序的会话分配
"""
import asyncio
import threading
import time
from typing import Dict, Any, Optional, Callable
from collections import deque
from dataclasses import dataclass, field
from ..config import get_settings
from ..utils import get_logger

logger = get_logger(__name__)


@dataclass
class LLMSession:
    """LLM会话信息"""
    session_id: str
    message_id: str
    start_time: float
    resume_text: str
    future: asyncio.Future = field(default=None)
    callback: Optional[Callable] = field(default=None)


class LLMSessionManager:
    """
    LLM会话管理器
    - 维护活跃会话列表（最多max_workers个）
    - 维护等待队列（FIFO顺序）
    - 会话释放时，从等待队列按顺序取下一个任务
    """
    
    # 类级别的单例
    _instance: Optional['LLMSessionManager'] = None
    
    def __new__(cls):
        """单例模式"""
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance
    
    def __init__(self):
        """初始化会话管理器"""
        if hasattr(self, '_initialized'):
            return
        
        settings = get_settings()
        self.max_workers = settings.llm_max_workers
        self._active_sessions: Dict[str, LLMSession] = {}  # session_id -> LLMSession
        self._waiting_queue: deque = deque()  # FIFO等待队列
        self._session_counter = 0  # 会话ID计数器
        # 【关键修复】不在初始化时创建asyncio.Lock，而是在使用时动态获取
        # 因为多线程环境中，每个线程都有自己的事件循环
        self._locks: Dict[int, asyncio.Lock] = {}  # 存储每个线程的锁（使用线程ID作为key）
        self._lock_creation_lock = threading.Lock()  # 用于保护锁创建的线程安全锁
        self._initialized = True
        
        logger.info(
            "llm_session_manager_initialized",
            max_workers=self.max_workers,
            note="会话管理器已初始化，支持FIFO等待队列"
        )
    
    def _get_lock(self) -> asyncio.Lock:
        """
        获取当前事件循环的锁（延迟初始化）
        在多线程环境中，每个线程都有自己的事件循环，需要为每个事件循环创建独立的锁
        
        Returns:
            asyncio.Lock: 当前事件循环的锁
        """
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            # 如果没有运行中的事件循环，尝试获取当前事件循环
            loop = asyncio.get_event_loop()
        
        # 使用事件循环的ID作为key（每个事件循环都有唯一的ID）
        loop_id = id(loop)
        
        # 如果该事件循环的锁已存在，直接返回
        if loop_id in self._locks:
            return self._locks[loop_id]
        
        # 使用线程安全锁保护锁的创建过程
        with self._lock_creation_lock:
            # 双重检查，避免重复创建
            if loop_id in self._locks:
                return self._locks[loop_id]
            
            # 在当前事件循环中创建锁
            lock = asyncio.Lock()
            self._locks[loop_id] = lock
            return lock
    
    async def acquire_session(
        self,
        message_id: str,
        resume_text: str,
        callback: Optional[Callable] = None
    ) -> str:
        """
        获取LLM会话（如果已满，加入等待队列）
        
        Args:
            message_id: 消息ID
            resume_text: 简历文本
            callback: 可选的回调函数
            
        Returns:
            str: 会话ID
        """
        async with self._get_lock():
            # 检查是否有空闲槽位
            if len(self._active_sessions) < self.max_workers:
                # 有空闲槽位，直接创建会话
                session_id = self._create_session(message_id, resume_text, callback)
                logger.info(
                    "llm_session_acquired_immediately",
                    session_id=session_id,
                    message_id=message_id,
                    active_sessions=len(self._active_sessions),
                    waiting_queue_size=len(self._waiting_queue)
                )
                return session_id
            else:
                # 已满，加入等待队列
                session_id = f"waiting_{self._session_counter}_{int(time.time() * 1000)}"
                self._session_counter += 1
                
                session = LLMSession(
                    session_id=session_id,
                    message_id=message_id,
                    start_time=time.time(),
                    resume_text=resume_text,
                    callback=callback
                )
                self._waiting_queue.append(session)
                
                logger.info(
                    "llm_session_added_to_waiting_queue",
                    session_id=session_id,
                    message_id=message_id,
                    active_sessions=len(self._active_sessions),
                    waiting_queue_size=len(self._waiting_queue),
                    position_in_queue=len(self._waiting_queue)
                )
                return session_id
    
    def _create_session(
        self,
        message_id: str,
        resume_text: str,
        callback: Optional[Callable] = None
    ) -> str:
        """
        创建新的活跃会话
        
        Args:
            message_id: 消息ID
            resume_text: 简历文本
            callback: 可选的回调函数
            
        Returns:
            str: 会话ID
        """
        session_id = f"active_{self._session_counter}_{int(time.time() * 1000)}"
        self._session_counter += 1
        
        session = LLMSession(
            session_id=session_id,
            message_id=message_id,
            start_time=time.time(),
            resume_text=resume_text,
            callback=callback
        )
        self._active_sessions[session_id] = session
        
        return session_id
    
    async def release_session(self, session_id: str) -> Optional[LLMSession]:
        """
        释放会话，并从等待队列中取下一个任务
        
        Args:
            session_id: 会话ID
            
        Returns:
            Optional[LLMSession]: 从等待队列中取出的下一个会话，如果没有则返回None
        """
        async with self._get_lock():
            # 移除活跃会话
            if session_id in self._active_sessions:
                session = self._active_sessions.pop(session_id)
                wait_time = time.time() - session.start_time
                logger.info(
                    "llm_session_released",
                    session_id=session_id,
                    message_id=session.message_id,
                    wait_time=f"{wait_time:.2f}s",
                    active_sessions=len(self._active_sessions),
                    waiting_queue_size=len(self._waiting_queue)
                )
            else:
                logger.warning(
                    "llm_session_not_found_in_active",
                    session_id=session_id,
                    note="会话不在活跃列表中，可能已被释放"
                )
                session = None
            
            # 从等待队列中取下一个任务
            if self._waiting_queue:
                next_session = self._waiting_queue.popleft()
                # 计算等待时间（从加入等待队列到被提升为活跃会话）
                wait_duration = time.time() - next_session.start_time
                # 将等待队列中的会话转为活跃会话
                old_session_id = next_session.session_id
                next_session.session_id = f"active_{self._session_counter}_{int(time.time() * 1000)}"
                self._session_counter += 1
                next_session.start_time = time.time()  # 更新为活跃会话的开始时间
                self._active_sessions[next_session.session_id] = next_session
                
                logger.info(
                    "llm_session_promoted_from_waiting",
                    old_session_id=old_session_id,
                    new_session_id=next_session.session_id,
                    message_id=next_session.message_id,
                    wait_duration=f"{wait_duration:.2f}s",
                    active_sessions=len(self._active_sessions),
                    waiting_queue_size=len(self._waiting_queue),
                    note="等待队列中的会话已提升为活跃会话"
                )
                return next_session
            
            return None
    
    def get_session(self, session_id: str) -> Optional[LLMSession]:
        """
        获取会话信息
        
        Args:
            session_id: 会话ID
            
        Returns:
            Optional[LLMSession]: 会话信息，如果不存在则返回None
        """
        # 检查活跃会话
        if session_id in self._active_sessions:
            return self._active_sessions[session_id]
        
        # 检查等待队列
        for session in self._waiting_queue:
            if session.session_id == session_id:
                return session
        
        return None
    
    def get_stats(self) -> Dict[str, Any]:
        """
        获取会话管理器统计信息
        
        Returns:
            Dict[str, Any]: 统计信息
        """
        return {
            "max_workers": self.max_workers,
            "active_sessions": len(self._active_sessions),
            "waiting_queue_size": len(self._waiting_queue),
            "active_session_ids": list(self._active_sessions.keys()),
            "waiting_session_ids": [s.session_id for s in self._waiting_queue]
        }
    
    async def wait_for_session(
        self,
        session_id: str,
        message_id: str,
        timeout: Optional[float] = None
    ) -> Optional[str]:
        """
        等待会话变为活跃状态（用于等待队列中的会话）
        
        Args:
            session_id: 会话ID
            message_id: 消息ID（用于在会话ID发生变化时定位目标会话）
            timeout: 超时时间（秒），None表示无限等待
            
        Returns:
            Optional[str]: 激活后的会话ID，若等待失败返回None
        """
        start_time = time.time()
        check_interval = 0.1  # 100ms检查一次
        
        while True:
            async with self._get_lock():
                # 先检查原始 session_id 是否已成为活跃会话
                if session_id in self._active_sessions:
                    return session_id
                
                # 会话ID在晋升过程中会发生变化，尝试通过 message_id 查找最新的活跃会话
                for active_id, active_session in self._active_sessions.items():
                    if active_session.message_id == message_id:
                        return active_id
                
                # 判断是否仍在等待队列（若不在，则说明会话已消失，直接返回失败）
                in_waiting = any(s.message_id == message_id for s in self._waiting_queue)
                if not in_waiting:
                    logger.warning(
                        "llm_session_missing_during_wait",
                        session_id=session_id,
                        message_id=message_id,
                        note="会话不在等待队列也不在活跃列表，可能已被取消"
                    )
                    return None
            
            # 检查超时
            if timeout is not None:
                elapsed = time.time() - start_time
                if elapsed >= timeout:
                    logger.warning(
                        "llm_session_wait_timeout",
                        session_id=session_id,
                        timeout=timeout
                    )
                    return None
            
            # 等待一段时间后再次检查
            await asyncio.sleep(check_interval)

