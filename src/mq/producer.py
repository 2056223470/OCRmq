"""
RabbitMQ 生产者
负责将处理结果发送到结果队列
"""
import json
from typing import Dict, Any
import pika

from ..config import get_settings
from ..utils import get_logger

logger = get_logger(__name__)


class MQProducer:
    """RabbitMQ 生产者类"""
    
    def __init__(self):
        """初始化生产者"""
        self.settings = get_settings()
        self.connection = None
        self.channel = None
        
        logger.info(
            "mq_producer_initialized",
            host=self.settings.mq_host,
            port=self.settings.mq_port
        )
    
    def connect(self):
        """连接到 RabbitMQ"""
        logger.info("producer_connecting_to_rabbitmq")
        
        try:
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
            
            self.connection = pika.BlockingConnection(parameters)
            self.channel = self.connection.channel()
            
            # 声明结果队列
            self.channel.queue_declare(
                queue=self.settings.mq_result_queue,
                durable=True
            )
            
            logger.info("producer_rabbitmq_connected")
            
        except Exception as e:
            logger.error("producer_connection_failed", error=str(e))
            raise
    
    def send_result(self, result: Dict[str, Any]) -> bool:
        """
        发送处理结果
        
        Args:
            result: 处理结果字典
            
        Returns:
            bool: 是否成功发送
        """
        if not self.channel:
            self.connect()
        
        try:
            message = json.dumps(result, ensure_ascii=False)
            
            self.channel.basic_publish(
                exchange='',
                routing_key=self.settings.mq_result_queue,
                body=message.encode('utf-8'),
                properties=pika.BasicProperties(
                    delivery_mode=2,  # 持久化消息
                    content_type='application/json'
                )
            )
            
            logger.info(
                "result_sent",
                message_id=result.get('message_id', 'unknown'),
                queue=self.settings.mq_result_queue
            )
            
            return True
            
        except Exception as e:
            logger.error(
                "result_send_failed",
                message_id=result.get('message_id', 'unknown'),
                error=str(e)
            )
            return False
    
    def close(self):
        """关闭连接"""
        if self.connection and self.connection.is_open:
            self.connection.close()
            logger.info("producer_connection_closed")
    
    def __enter__(self):
        """上下文管理器入口"""
        self.connect()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器退出"""
        self.close()

