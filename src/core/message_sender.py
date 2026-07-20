"""
消息发送器
负责向队列发送各种类型的消息
使用连接池复用连接，减少高并发时的连接数
"""
import json
import uuid
import threading
from datetime import datetime
from typing import Dict, Any, Optional, List
import pika

from ..config import get_settings
from ..utils import get_logger
from ..mq.connection_pool import get_connection_pool

logger = get_logger(__name__)


class MessageSender:
    """消息发送器类（使用连接池）"""
    
    def __init__(self, use_pool: bool = True, max_connections: Optional[int] = None):
        """
        初始化消息发送器
        
        Args:
            use_pool: 是否使用连接池（默认True）
            max_connections: 连接池最大连接数（None时使用配置文件的默认值）
        """
        self.settings = get_settings()
        self.use_pool = use_pool
        
        if self.use_pool:
            # 使用连接池（从配置文件读取参数）
            if max_connections is None:
                max_connections = self.settings.mq_connection_pool_max_connections
            
            self.pool = get_connection_pool(
                max_connections=max_connections,
                max_idle_time=self.settings.mq_connection_pool_max_idle_time,
                connection_timeout=self.settings.mq_connection_pool_timeout
            )
            logger.info(
                "message_sender_initialized_with_pool",
                mq_host=self.settings.mq_host,
                mq_port=self.settings.mq_port,
                max_connections=max_connections
            )
        else:
            # 不使用连接池（兼容旧模式）
            self.pool = None
            logger.info(
                "message_sender_initialized_without_pool",
                mq_host=self.settings.mq_host,
                mq_port=self.settings.mq_port
            )
    
    def _get_connection(self):
        """
        获取 RabbitMQ 连接（兼容旧模式）
        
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
    
    def _get_connection_from_pool(self):
        """
        从连接池获取连接
        
        Returns:
            ConnectionWrapper: 连接包装对象，失败返回None
        """
        if not self.use_pool or self.pool is None:
            return None
        
        return self.pool.get_connection(timeout=5)
    
    def send_message(
        self,
        queue_name: str,
        message: Dict[str, Any],
        ensure_queue: bool = True
    ) -> bool:
        """
        发送消息到队列（使用连接池）
        
        Args:
            queue_name: 队列名称
            message: 消息内容（字典）
            ensure_queue: 是否确保队列存在
            
        Returns:
            bool: 是否成功
        """
        conn_wrapper = None
        
        try:
            # 尝试从连接池获取连接
            if self.use_pool:
                conn_wrapper = self._get_connection_from_pool()
                if conn_wrapper:
                    connection = conn_wrapper.connection
                    channel = conn_wrapper.channel
                else:
                    # 连接池获取失败，降级为直接创建连接
                    logger.warning("connection_pool_unavailable_falling_back")
                    connection = self._get_connection()
                    channel = connection.channel()
            else:
                # 不使用连接池，直接创建连接
                connection = self._get_connection()
                channel = connection.channel()
            
            # 确保队列存在
            if ensure_queue:
                channel.queue_declare(
                    queue=queue_name,
                    durable=True,
                    arguments={
                        'x-message-ttl': 3600000,
                        'x-max-length': 10000
                    }
                )
            
            # 发送消息
            channel.basic_publish(
                exchange='',
                routing_key=queue_name,
                body=json.dumps(message, ensure_ascii=False),
                properties=pika.BasicProperties(
                    delivery_mode=2,  # 持久化
                    content_type='application/json'
                )
            )
            
            # 归还连接到池中（如果使用连接池）
            if conn_wrapper:
                self.pool.return_connection(conn_wrapper)
            else:
                # 不使用连接池，直接关闭连接
                connection.close()
            
            logger.info(
                "message_sent",
                queue_name=queue_name,
                message_id=message.get('message_id', 'unknown'),
                used_pool=self.use_pool
            )
            
            return True
            
        except Exception as e:
            # 发生异常时，如果使用连接池，需要处理连接
            if conn_wrapper:
                # 连接可能已损坏，不归还到池中
                try:
                    if not conn_wrapper.is_valid():
                        # 连接无效，关闭它
                        if self.pool:
                            self.pool._close_connection(conn_wrapper)
                            with self.pool._lock:
                                self.pool._active_connections -= 1
                except Exception:
                    pass
            
            logger.error(
                "send_message_failed",
                queue_name=queue_name,
                error=str(e),
                used_pool=self.use_pool
            )
            return False
    
    def send_resume_task(
        self,
        file_path: str,
        message_id: Optional[str] = None,
        original_filename: Optional[str] = None,
        source: str = "api",
        queue_name: Optional[str] = None
    ) -> Optional[str]:
        """
        发送简历处理任务
        
        Args:
            file_path: 文件路径或 URL
            message_id: 消息 ID（可选，不提供则自动生成）
            original_filename: 原始文件名
            source: 消息来源
            queue_name: 队列名称（可选，不提供则使用默认队列）
            
        Returns:
            str: 消息 ID，失败返回 None
        """
        if not message_id:
            message_id = str(uuid.uuid4())
        
        if not queue_name:
            queue_name = self.settings.mq_queue
        
        message = {
            "message_id": message_id,
            "file_path": file_path,
            "original_filename": original_filename or "",
            "upload_time": datetime.now().isoformat(),
            "source": source,
            "file_size": 0
        }
        
        if self.send_message(queue_name, message):
            return message_id
        else:
            return None
    
    def send_result(
        self,
        message_id: str,
        status: str,
        structured_data: Dict[str, Any],
        error: Optional[str] = None,
        error_type: Optional[str] = None,
        ocr_text: Optional[str] = None,
        file_format: Optional[str] = None,
        queue_name: Optional[str] = None
    ) -> bool:
        """
        发送处理结果（对齐 api3.7.3 的返回格式）
        
        Args:
            message_id: 消息 ID
            status: 处理状态（success/failed）
            structured_data: 结构化数据（符合 RESUME_SCHEMA_PROMPT 的格式）
            error: 错误信息
            ocr_text: OCR 识别的原始文本（可选）
            file_format: 文件格式（可选）
            queue_name: 结果队列名称
            
        Returns:
            bool: 是否成功
        """
        if not queue_name:
            queue_name = self.settings.mq_result_queue
        
        # 构造结果消息，格式对齐 api3.7.3
        # 判断是否成功：必须是 success 状态，且没有错误，且有结构化数据
        # 即使 status == 'sending'，如果有错误或数据为空，也应该标记为失败
        has_error = bool(error or error_type)
        has_data = bool(structured_data and len(structured_data) > 0)
        
        # 成功条件：状态为 success 或 sending，且没有错误，且有数据
        success = (status == 'success' or status == 'sending') and not has_error and has_data
        
        # 根据错误类型设置不同的错误消息
        # 优先使用传入的 error_type 参数
        if has_error and not error_type:
            # 如果 error_type 参数未提供，从 error 字符串判断
            if error:
                if 'download' in error.lower() or 'url' in error.lower():
                    error_type = 'download_failed'
                elif 'ocr' in error.lower():
                    error_type = 'ocr_failed'
                elif 'llm' in error.lower() or 'connection error' in error.lower():
                    error_type = 'llm_failed'
        
        # 根据错误类型设置消息
        if success:
            message = "简历解析成功"
        elif error_type == 'download_failed':
            message = "简历下载失败，请确保URL有效"
        elif error_type == 'ocr_failed':
            message = "OCR解析失败"
        elif error_type == 'llm_failed':
            message = "llm解析失败"
        elif has_error:
            message = f"简历解析失败: {error or 'Unknown error'}"
        elif not has_data:
            message = "简历解析失败: 未提取到结构化数据"
        else:
            message = "简历解析失败"
        
        result_message = {
            "message_id": message_id,
            "success": success,
            "message": message,
            "data": structured_data if success else {},  # 失败时为空字典，确保字段存在
            "processed_time": datetime.now().isoformat()
        }
        
        # 添加可选字段
        # 要求：无论走到哪一步，都要和解析成功有相同的字段结构
        # 1. data字段：失败时为空字典{}，确保字段存在
        # 2. ocr_text字段：如果OCR执行了，必须包含（即使为空字符串）
        #    - 如果error_type是'llm_failed'，说明OCR成功了，必须包含
        #    - 如果error_type是'ocr_failed'，说明OCR失败了，ocr_text应该是空字符串
        #    - 如果error_type是'download_failed'，说明OCR没有执行，ocr_text应该是空字符串
        
        # 判断是否应该包含ocr_text：
        # 1. 如果error_type是'llm_failed'，说明OCR成功了，必须包含
        # 2. 如果error_type是'ocr_failed'，说明OCR执行了但失败了，应该包含（空字符串）
        # 3. 如果error_type是'download_failed'，说明OCR没有执行，应该包含（空字符串）
        # 4. 如果ocr_text不是None，说明OCR执行了，应该包含
        
        # 无论什么情况，都要包含ocr_text字段（确保字段结构一致）
        # 如果ocr_text是None，设置为空字符串
        if ocr_text is None:
            # 根据error_type判断ocr_text的值
            if error_type == 'download_failed':
                # 下载失败，OCR没有执行，ocr_text为空字符串
                ocr_text = ''
            elif error_type == 'ocr_failed':
                # OCR失败，ocr_text为空字符串
                ocr_text = ''
            elif error_type == 'llm_failed':
                # LLM失败，OCR应该成功了，但ocr_text是None，可能是状态丢失
                ocr_text = ''
                logger.warning(
                    "ocr_text_missing_for_llm_failed",
                    message_id=message_id,
                    note="LLM失败但ocr_text为None，设置为空字符串"
                )
            else:
                # 其他情况，设置为空字符串
                ocr_text = ''
        
        # 无论什么情况，都包含ocr_text字段（确保字段结构一致）
        result_message["ocr_text"] = ocr_text
        logger.info(
            "ocr_text_included_in_result",
            message_id=message_id,
            ocr_text_length=len(ocr_text) if ocr_text else 0,
            success=success,
            error_type=error_type,
            note="OCR文本已包含在结果中（确保字段结构一致）"
        )
        
        if file_format:
            result_message["file_format"] = file_format
        
        if error:
            result_message["error"] = error
        
        # 添加处理状态
        result_message["status"] = status
        
        logger.info(
            "sending_result_to_queue",
            message_id=message_id,
            success=success,
            has_data=bool(structured_data),
            queue_name=queue_name
        )
        
        # 同时保存到 Redis，避免队列消息被消费后无法查询
        try:
            from ..cache import RedisClient
            redis_client = RedisClient()
            redis_client.save_result(message_id, result_message, ttl=86400 * 7)  # 保存7天
        except Exception as e:
            logger.warning("save_result_to_redis_failed", message_id=message_id, error=str(e))
            # Redis 保存失败不影响队列发送
        
        return self.send_message(queue_name, result_message)
    
    def send_batch_messages(
        self,
        queue_name: str,
        messages: List[Dict[str, Any]]
    ) -> Dict[str, int]:
        """
        批量发送消息（优化版：复用连接）
        
        Args:
            queue_name: 队列名称
            messages: 消息列表
            
        Returns:
            dict: 发送统计 {"success": 10, "failed": 2}
        """
        stats = {"success": 0, "failed": 0}
        
        if not messages:
            return stats
        
        conn_wrapper = None
        
        try:
            # 批量发送时，复用同一个连接
            if self.use_pool:
                conn_wrapper = self._get_connection_from_pool()
                if conn_wrapper:
                    connection = conn_wrapper.connection
                    channel = conn_wrapper.channel
                else:
                    logger.warning("connection_pool_unavailable_falling_back")
                    connection = self._get_connection()
                    channel = connection.channel()
            else:
                connection = self._get_connection()
                channel = connection.channel()
            
            # 确保队列存在
            channel.queue_declare(
                queue=queue_name,
                durable=True,
                arguments={
                    'x-message-ttl': 3600000,
                    'x-max-length': 10000
                }
            )
            
            # 批量发送消息（复用同一个连接）
            for message in messages:
                try:
                    channel.basic_publish(
                        exchange='',
                        routing_key=queue_name,
                        body=json.dumps(message, ensure_ascii=False),
                        properties=pika.BasicProperties(
                            delivery_mode=2,
                            content_type='application/json'
                        )
                    )
                    stats["success"] += 1
                except Exception as e:
                    logger.error(
                        "batch_send_message_failed",
                        message_id=message.get('message_id', 'unknown'),
                        error=str(e)
                    )
                    stats["failed"] += 1
            
            # 归还连接到池中
            if conn_wrapper:
                self.pool.return_connection(conn_wrapper)
            else:
                connection.close()
            
            logger.info(
                "batch_send_complete",
                queue_name=queue_name,
                total=len(messages),
                success=stats["success"],
                failed=stats["failed"],
                used_pool=self.use_pool
            )
            
        except Exception as e:
            # 发生异常时处理连接
            if conn_wrapper:
                try:
                    if not conn_wrapper.is_valid():
                        if self.pool:
                            self.pool._close_connection(conn_wrapper)
                            with self.pool._lock:
                                self.pool._active_connections -= 1
                except Exception:
                    pass
            
            logger.error(
                "batch_send_failed",
                queue_name=queue_name,
                error=str(e)
            )
            # 如果批量发送失败，尝试逐个发送
            for message in messages:
                if self.send_message(queue_name, message, ensure_queue=False):
                    stats["success"] += 1
                else:
                    stats["failed"] += 1
        
        return stats

