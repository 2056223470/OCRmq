"""
分布式锁实现
使用 Redis 实现分布式锁机制
"""
import time
import uuid
from typing import Optional
from ..cache.redis_client import RedisClient
from ..utils import get_logger

logger = get_logger(__name__)


class DistributedLock:
    """分布式锁类"""
    
    def __init__(self, redis_client: RedisClient):
        """
        初始化分布式锁
        
        Args:
            redis_client: Redis 客户端
        """
        self.redis_client = redis_client
    
    def acquire(
        self,
        lock_key: str,
        timeout: int = 10,
        lock_ttl: int = 60
    ) -> Optional[str]:
        """
        获取分布式锁
        
        Args:
            lock_key: 锁的键名
            timeout: 获取锁的超时时间（秒）
            lock_ttl: 锁的生存时间（秒）
            
        Returns:
            Optional[str]: 锁 ID，获取失败返回 None
        """
        lock_id = str(uuid.uuid4())
        end_time = time.time() + timeout
        
        logger.debug(
            "acquiring_lock",
            lock_key=lock_key,
            lock_id=lock_id,
            timeout=timeout
        )
        
        while time.time() < end_time:
            # 尝试获取锁
            result = self.redis_client.client.set(
                lock_key,
                lock_id,
                nx=True,  # 只在键不存在时设置
                ex=lock_ttl  # 设置过期时间
            )
            
            if result:
                logger.info(
                    "lock_acquired",
                    lock_key=lock_key,
                    lock_id=lock_id,
                    lock_ttl=lock_ttl
                )
                return lock_id
            
            # 短暂等待后重试
            time.sleep(0.1)
        
        logger.warning(
            "lock_acquisition_timeout",
            lock_key=lock_key,
            timeout=timeout
        )
        return None
    
    def verify_lock(self, lock_key: str, lock_id: str) -> bool:
        """
        验证锁是否仍然由当前持有者拥有
        
        Args:
            lock_key: 锁的键名
            lock_id: 锁 ID
            
        Returns:
            bool: 如果锁仍然由当前持有者拥有返回 True，否则返回 False
        """
        try:
            current_lock_id = self.redis_client.client.get(lock_key)
            if current_lock_id is None:
                # 锁不存在
                logger.warning(
                    "lock_not_exists",
                    lock_key=lock_key,
                    lock_id=lock_id,
                    reason="锁已不存在（可能已过期或被释放）"
                )
                return False
            
            current_lock_id = current_lock_id.decode('utf-8') if isinstance(current_lock_id, bytes) else current_lock_id
            
            if current_lock_id == lock_id:
                # 锁仍然由当前持有者拥有
                return True
            else:
                # 锁已被其他人持有
                logger.warning(
                    "lock_owned_by_another",
                    lock_key=lock_key,
                    expected_lock_id=lock_id,
                    actual_lock_id=current_lock_id,
                    reason="锁已被其他进程/线程持有，应该主动放弃处理"
                )
                return False
        except Exception as e:
            logger.error(
                "lock_verify_error",
                lock_key=lock_key,
                lock_id=lock_id,
                error=str(e)
            )
            # 验证失败时，为了安全起见，假设锁已被抢走
            return False
    
    def check_lock_exists(self, lock_key: str) -> bool:
        """
        检查锁是否存在（快速检查，用于判断是否已有进程在处理）
        
        Args:
            lock_key: 锁的键名
            
        Returns:
            bool: 如果锁存在返回 True，否则返回 False
        """
        try:
            exists = self.redis_client.client.exists(lock_key)
            return bool(exists)
        except Exception as e:
            logger.error(
                "lock_check_error",
                lock_key=lock_key,
                error=str(e)
            )
            # 检查失败时，为了安全起见，假设锁存在（避免重复处理）
            return True
    
    def release(self, lock_key: str, lock_id: str) -> bool:
        """
        释放分布式锁
        
        Args:
            lock_key: 锁的键名
            lock_id: 锁 ID
            
        Returns:
            bool: 是否成功释放
        """
        # Lua 脚本确保原子性：只有持有锁的才能释放
        lua_script = """
        if redis.call("get", KEYS[1]) == ARGV[1] then
            return redis.call("del", KEYS[1])
        else
            return 0
        end
        """
        
        try:
            result = self.redis_client.client.eval(
                lua_script,
                1,
                lock_key,
                lock_id
            )
            
            if result:
                logger.info(
                    "lock_released",
                    lock_key=lock_key,
                    lock_id=lock_id
                )
                return True
            else:
                logger.warning(
                    "lock_release_failed",
                    lock_key=lock_key,
                    lock_id=lock_id,
                    reason="lock_not_owned"
                )
                return False
        except Exception as e:
            logger.error(
                "lock_release_error",
                lock_key=lock_key,
                lock_id=lock_id,
                error=str(e)
            )
            return False
    
    def __enter__(self):
        """上下文管理器入口"""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器退出"""
        pass

