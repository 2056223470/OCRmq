"""
Redis 客户端封装
提供消息去重和缓存功能
"""
from typing import Optional
import redis
from ..config import get_settings
from ..utils import get_logger

logger = get_logger(__name__)


class RedisClient:
    """Redis 客户端类"""
    
    def __init__(self):
        """初始化 Redis 客户端"""
        settings = get_settings()
        self.client = redis.Redis(
            host=settings.redis_host,
            port=settings.redis_port,
            password=settings.redis_password,
            db=settings.redis_db,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_keepalive=True
        )
        self.message_ttl = settings.redis_message_ttl
        logger.info(
            "redis_connected",
            host=settings.redis_host,
            port=settings.redis_port,
            db=settings.redis_db
        )
    
    def is_message_processed(self, message_id: str) -> bool:
        """
        检查消息是否已处理
        
        Args:
            message_id: 消息 ID
            
        Returns:
            bool: 是否已处理
        """
        key = f"processed:{message_id}"
        exists = self.client.exists(key)
        
        if exists:
            logger.info("message_already_processed", message_id=message_id)
        
        return bool(exists)
    
    def mark_message_processed(self, message_id: str, ttl: Optional[int] = None) -> bool:
        """
        标记消息已处理，并设置过期时间
        
        Args:
            message_id: 消息 ID
            ttl: 过期时间（秒），None 则使用默认值
            
        Returns:
            bool: 是否成功
        """
        key = f"processed:{message_id}"
        ttl = ttl or self.message_ttl
        
        result = self.client.setex(key, ttl, "1")
        
        if result:
            logger.info(
                "message_marked_processed",
                message_id=message_id,
                ttl=ttl,
                expire_at=f"{ttl}秒后过期"
            )
        
        return bool(result)
    
    def delete_processed_mark(self, message_id: str) -> bool:
        """
        删除消息的已处理标记（消费完成后调用）
        
        Args:
            message_id: 消息 ID
            
        Returns:
            bool: 是否成功
        """
        key = f"processed:{message_id}"
        result = self.delete(key)
        
        if result:
            logger.info(
                "processed_mark_deleted",
                message_id=message_id
            )
        
        return bool(result)
    
    def get(self, key: str) -> Optional[str]:
        """
        获取缓存值
        
        Args:
            key: 键名
            
        Returns:
            Optional[str]: 缓存值
        """
        return self.client.get(key)
    
    def set(self, key: str, value: str, ttl: Optional[int] = None) -> bool:
        """
        设置缓存值
        
        Args:
            key: 键名
            value: 值
            ttl: 过期时间（秒）
            
        Returns:
            bool: 是否成功
        """
        if ttl:
            return bool(self.client.setex(key, ttl, value))
        return bool(self.client.set(key, value))
    
    def delete(self, key: str) -> bool:
        """
        删除缓存
        
        Args:
            key: 键名
            
        Returns:
            bool: 是否成功
        """
        return bool(self.client.delete(key))
    
    def ping(self) -> bool:
        """
        测试连接
        
        Returns:
            bool: 是否连接成功
        """
        try:
            return self.client.ping()
        except Exception as e:
            logger.error("redis_ping_failed", error=str(e))
            return False
    
    def save_upload_history(self, message_id: str, upload_info: dict, ttl: Optional[int] = None) -> bool:
        """
        保存上传历史记录（URL信息）
        
        Args:
            message_id: 消息 ID
            upload_info: 上传信息（包含 file_url, original_filename, upload_time 等）
            ttl: 过期时间（秒），None 则使用默认值
            
        Returns:
            bool: 是否成功
        """
        import json
        key = f"upload_history:{message_id}"
        ttl = ttl or self.message_ttl
        
        try:
            value = json.dumps(upload_info, ensure_ascii=False)
            result = self.client.setex(key, ttl, value)
            
            if result:
                logger.info(
                    "upload_history_saved",
                    message_id=message_id,
                    ttl=ttl
                )
            
            return bool(result)
        except Exception as e:
            logger.error("save_upload_history_failed", message_id=message_id, error=str(e))
            return False
    
    def get_upload_history(self, message_id: str) -> Optional[dict]:
        """
        获取上传历史记录
        
        Args:
            message_id: 消息 ID
            
        Returns:
            Optional[dict]: 上传信息，不存在返回 None
        """
        import json
        key = f"upload_history:{message_id}"
        
        try:
            value = self.client.get(key)
            if value:
                return json.loads(value)
            return None
        except Exception as e:
            logger.error("get_upload_history_failed", message_id=message_id, error=str(e))
            return None
    
    def get_all_upload_history_keys(self) -> list:
        """
        获取所有上传历史记录的 key
        
        Returns:
            list: message_id 列表
        """
        try:
            pattern = "upload_history:*"
            keys = self.client.keys(pattern)
            # 提取 message_id
            message_ids = [key.replace("upload_history:", "") for key in keys]
            return message_ids
        except Exception as e:
            logger.error("get_all_upload_history_keys_failed", error=str(e))
            return []
    
    def save_result(self, message_id: str, result_data: dict, ttl: Optional[int] = None) -> bool:
        """
        保存处理结果到 Redis（用于查询，避免队列消息被消费后无法查询）
        
        Args:
            message_id: 消息 ID
            result_data: 结果数据
            ttl: 过期时间（秒），None 则使用默认值
            
        Returns:
            bool: 是否成功
        """
        import json
        key = f"result:{message_id}"
        ttl = ttl or self.message_ttl
        
        try:
            value = json.dumps(result_data, ensure_ascii=False)
            result = self.client.setex(key, ttl, value)
            
            if result:
                logger.info(
                    "result_saved_to_redis",
                    message_id=message_id,
                    ttl=ttl
                )
            
            return bool(result)
        except Exception as e:
            logger.error("save_result_failed", message_id=message_id, error=str(e))
            return False
    
    def get_result(self, message_id: str) -> Optional[dict]:
        """
        从 Redis 获取处理结果
        
        Args:
            message_id: 消息 ID
            
        Returns:
            Optional[dict]: 结果数据，不存在返回 None
        """
        import json
        key = f"result:{message_id}"
        
        try:
            value = self.client.get(key)
            if value:
                return json.loads(value)
            return None
        except Exception as e:
            logger.error("get_result_failed", message_id=message_id, error=str(e))
            return None

