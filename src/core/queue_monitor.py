"""
队列监控器
负责监控队列状态、获取队列信息
"""
from typing import Dict, List, Optional, Any
import pika
from pika.exceptions import AMQPError

from ..config import get_settings
from ..utils import get_logger

logger = get_logger(__name__)


class QueueMonitor:
    """队列监控器类"""
    
    def __init__(self):
        """初始化队列监控器"""
        self.settings = get_settings()
        logger.info(
            "queue_monitor_initialized",
            mq_host=self.settings.mq_host,
            mq_port=self.settings.mq_port
        )
    
    def _get_connection(self):
        """
        获取 RabbitMQ 连接
        
        Returns:
            pika.BlockingConnection: 连接对象
        """
        credentials = pika.PlainCredentials(
            self.settings.mq_user,
            self.settings.mq_password
        )
        
        parameters = pika.ConnectionParameters(
            host=self.settings.mq_host,
            port=self.settings.mq_port,
            credentials=credentials,
            heartbeat=600
        )
        
        return pika.BlockingConnection(parameters)
    
    def get_queue_info(self, queue_name: str) -> Optional[Dict[str, Any]]:
        """
        获取队列信息
        
        Args:
            queue_name: 队列名称
            
        Returns:
            dict: 队列信息，失败返回 None
        """
        try:
            connection = self._get_connection()
            channel = connection.channel()
            
            # 声明队列（passive=True 表示只查询，不创建）
            method = channel.queue_declare(
                queue=queue_name,
                durable=True,
                passive=True
            )
            
            connection.close()
            
            info = {
                "name": queue_name,
                "message_count": method.method.message_count,
                "consumer_count": method.method.consumer_count,
                "status": "active"
            }
            
            logger.info(
                "queue_info_retrieved",
                queue_name=queue_name,
                messages=info["message_count"],
                consumers=info["consumer_count"]
            )
            
            return info
            
        except AMQPError as e:
            logger.error(
                "queue_info_failed",
                queue_name=queue_name,
                error=str(e)
            )
            return None
    
    def get_all_queues_info(self, queue_names: List[str]) -> List[Dict[str, Any]]:
        """
        获取多个队列的信息
        
        Args:
            queue_names: 队列名称列表
            
        Returns:
            list: 队列信息列表
        """
        queues_info = []
        
        for queue_name in queue_names:
            info = self.get_queue_info(queue_name)
            if info:
                queues_info.append(info)
            else:
                # 队列不存在
                queues_info.append({
                    "name": queue_name,
                    "message_count": 0,
                    "consumer_count": 0,
                    "status": "not_exist"
                })
        
        return queues_info
    
    def get_queue_messages(
        self,
        queue_name: str,
        limit: int = 10,
        consume: bool = False
    ) -> List[Dict[str, Any]]:
        """
        获取队列中的消息
        
        Args:
            queue_name: 队列名称
            limit: 获取消息数量限制
            consume: 是否消费消息（默认 False，不消费）
            
        Returns:
            list: 消息列表
        """
        messages = []
        
        try:
            connection = self._get_connection()
            channel = connection.channel()
            
            for i in range(limit):
                method_frame, properties, body = channel.basic_get(
                    queue=queue_name,
                    auto_ack=False
                )
                
                if method_frame:
                    try:
                        import json
                        message_data = json.loads(body.decode('utf-8'))
                        
                        messages.append({
                            "delivery_tag": method_frame.delivery_tag,
                            "message_data": message_data,
                            "raw_body": body.decode('utf-8')
                        })
                        
                        if consume:
                            # 消费消息
                            channel.basic_ack(delivery_tag=method_frame.delivery_tag)
                        else:
                            # 放回队列
                            channel.basic_nack(
                                delivery_tag=method_frame.delivery_tag,
                                requeue=True
                            )
                    except Exception as e:
                        logger.error("parse_message_failed", error=str(e))
                        channel.basic_nack(
                            delivery_tag=method_frame.delivery_tag,
                            requeue=True
                        )
                else:
                    break
            
            connection.close()
            
            logger.info(
                "queue_messages_retrieved",
                queue_name=queue_name,
                count=len(messages),
                consumed=consume
            )
            
        except Exception as e:
            logger.error(
                "get_queue_messages_failed",
                queue_name=queue_name,
                error=str(e)
            )
        
        return messages
    
    def purge_queue(self, queue_name: str) -> bool:
        """
        清空队列
        
        Args:
            queue_name: 队列名称
            
        Returns:
            bool: 是否成功
        """
        try:
            connection = self._get_connection()
            channel = connection.channel()
            
            channel.queue_purge(queue=queue_name)
            
            connection.close()
            
            logger.info("queue_purged", queue_name=queue_name)
            
            return True
            
        except Exception as e:
            logger.error(
                "purge_queue_failed",
                queue_name=queue_name,
                error=str(e)
            )
            return False
    
    def create_queue(
        self,
        queue_name: str,
        ttl: int = 3600000,
        max_length: int = 10000
    ) -> bool:
        """
        创建队列
        
        Args:
            queue_name: 队列名称
            ttl: 消息 TTL（毫秒）
            max_length: 队列最大长度
            
        Returns:
            bool: 是否成功
        """
        try:
            connection = self._get_connection()
            channel = connection.channel()
            
            channel.queue_declare(
                queue=queue_name,
                durable=True,
                arguments={
                    'x-message-ttl': ttl,
                    'x-max-length': max_length
                }
            )
            
            connection.close()
            
            logger.info(
                "queue_created",
                queue_name=queue_name,
                ttl=ttl,
                max_length=max_length
            )
            
            return True
            
        except Exception as e:
            logger.error(
                "create_queue_failed",
                queue_name=queue_name,
                error=str(e)
            )
            return False
    
    def delete_queue(self, queue_name: str) -> bool:
        """
        删除队列
        
        Args:
            queue_name: 队列名称
            
        Returns:
            bool: 是否成功
        """
        try:
            connection = self._get_connection()
            channel = connection.channel()
            
            channel.queue_delete(queue=queue_name)
            
            connection.close()
            
            logger.info("queue_deleted", queue_name=queue_name)
            
            return True
            
        except Exception as e:
            logger.error(
                "delete_queue_failed",
                queue_name=queue_name,
                error=str(e)
            )
            return False

