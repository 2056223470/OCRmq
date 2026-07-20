"""
管理后台服务
提供队列管理、消息监控、消费者管理等功能
"""
import json
from pathlib import Path
from datetime import datetime
from typing import List, Dict, Any, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
import pika
from pika.exceptions import AMQPError

from src.config import get_settings
from src.utils import setup_logger, get_logger
from src.cache import RedisClient

# 初始化日志
setup_logger(log_level="INFO", log_dir="./logs", worker_id="admin-service")
logger = get_logger(__name__)

# 创建 FastAPI 应用
app = FastAPI(
    title="简历处理系统 - 管理后台",
    description="队列管理、消息监控、消费者管理",
    version="1.0.0"
)

# 配置 CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# 加载配置
settings = get_settings()


def get_rabbitmq_connection():
    """获取 RabbitMQ 连接"""
    credentials = pika.PlainCredentials(settings.mq_user, settings.mq_password)
    parameters = pika.ConnectionParameters(
        host=settings.mq_host,
        port=settings.mq_port,
        credentials=credentials,
        heartbeat=600
    )
    return pika.BlockingConnection(parameters)


@app.get("/", response_class=HTMLResponse)
async def index():
    """返回管理界面"""
    try:
        with open("templates/admin.html", "r", encoding="utf-8") as f:
            return HTMLResponse(content=f.read())
    except FileNotFoundError:
        return HTMLResponse(
            content="<h1>模板文件未找到</h1><p>请确保 templates/admin.html 存在</p>",
            status_code=404
        )


@app.get("/api/queues/list")
async def list_queues():
    """
    获取所有队列列表
    
    Returns:
        dict: 队列列表
    """
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        # 获取主要队列信息
        queues_info = []
        
        queue_names = [
            settings.mq_queue,
            settings.mq_result_queue,
            'dead_letter_queue'  # 死信队列
        ]
        
        for queue_name in queue_names:
            try:
                method = channel.queue_declare(queue=queue_name, durable=True, passive=True)
                queues_info.append({
                    "name": queue_name,
                    "messages": method.method.message_count,
                    "consumers": method.method.consumer_count,
                    "status": "active"
                })
            except AMQPError:
                # 队列不存在
                queues_info.append({
                    "name": queue_name,
                    "messages": 0,
                    "consumers": 0,
                    "status": "not_exist"
                })
        
        connection.close()
        
        return {
            "total": len(queues_info),
            "queues": queues_info
        }
        
    except Exception as e:
        logger.error("list_queues_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/queues/create")
async def create_queue(queue_name: str, ttl: int = 3600000, max_length: int = 10000):
    """
    创建新队列
    
    Args:
        queue_name: 队列名称
        ttl: 消息TTL（毫秒）
        max_length: 队列最大长度
        
    Returns:
        dict: 创建结果
    """
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        # 创建队列
        channel.queue_declare(
            queue=queue_name,
            durable=True,
            arguments={
                'x-message-ttl': ttl,
                'x-max-length': max_length
            }
        )
        
        connection.close()
        
        logger.info("queue_created", queue_name=queue_name)
        
        return {
            "status": "success",
            "queue_name": queue_name,
            "ttl": ttl,
            "max_length": max_length
        }
        
    except Exception as e:
        logger.error("create_queue_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.delete("/api/queues/{queue_name}")
async def delete_queue(queue_name: str):
    """
    删除队列
    
    Args:
        queue_name: 队列名称
        
    Returns:
        dict: 删除结果
    """
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        # 删除队列
        channel.queue_delete(queue=queue_name)
        
        connection.close()
        
        logger.info("queue_deleted", queue_name=queue_name)
        
        return {
            "status": "success",
            "queue_name": queue_name,
            "message": "队列已删除"
        }
        
    except Exception as e:
        logger.error("delete_queue_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/queues/{queue_name}/purge")
async def purge_queue(queue_name: str):
    """
    清空队列中的所有消息
    
    Args:
        queue_name: 队列名称
        
    Returns:
        dict: 清空结果
    """
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        # 清空队列
        channel.queue_purge(queue=queue_name)
        
        connection.close()
        
        logger.info("queue_purged", queue_name=queue_name)
        
        return {
            "status": "success",
            "queue_name": queue_name,
            "message": "队列已清空"
        }
        
    except Exception as e:
        logger.error("purge_queue_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/messages/send")
async def send_test_message(
    queue_name: str,
    file_path: str,
    message_id: Optional[str] = None
):
    """
    手动发送测试消息（简单版本）
    
    Args:
        queue_name: 队列名称
        file_path: 文件路径
        message_id: 消息ID（可选）
        
    Returns:
        dict: 发送结果
    """
    try:
        if not message_id:
            import uuid
            message_id = str(uuid.uuid4())
        
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        # 构建消息
        message = {
            "message_id": message_id,
            "file_path": file_path,
            "upload_time": datetime.now().isoformat(),
            "source": "admin_manual"
        }
        
        # 发送消息
        channel.basic_publish(
            exchange='',
            routing_key=queue_name,
            body=json.dumps(message, ensure_ascii=False),
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type='application/json'
            )
        )
        
        connection.close()
        
        logger.info("test_message_sent", queue_name=queue_name, message_id=message_id)
        
        return {
            "status": "success",
            "message_id": message_id,
            "queue_name": queue_name,
            "message": "测试消息已发送"
        }
        
    except Exception as e:
        logger.error("send_test_message_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/messages/send/custom")
async def send_custom_message(request: Dict[str, Any]):
    """
    发送自定义消息（支持完整字段）
    
    Args:
        request: 包含 queue_name 和 message 的字典
        
    Returns:
        dict: 发送结果
    """
    try:
        queue_name = request.get('queue_name')
        message = request.get('message')
        
        if not queue_name or not message:
            raise HTTPException(status_code=400, detail="缺少 queue_name 或 message")
        
        # 确保有 message_id
        if 'message_id' not in message or not message['message_id']:
            import uuid
            message['message_id'] = str(uuid.uuid4())
        
        # 确保有 upload_time
        if 'upload_time' not in message:
            message['upload_time'] = datetime.now().isoformat()
        
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        # 声明队列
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
                delivery_mode=2,
                content_type='application/json'
            )
        )
        
        connection.close()
        
        logger.info(
            "custom_message_sent",
            queue_name=queue_name,
            message_id=message.get('message_id'),
            file_path=message.get('file_path')
        )
        
        return {
            "status": "success",
            "message_id": message.get('message_id'),
            "queue_name": queue_name,
            "message": "自定义消息已发送",
            "data": message
        }
        
    except Exception as e:
        logger.error("send_custom_message_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/consumers/list")
async def list_consumers():
    """
    获取消费者列表
    注意：此功能需要 RabbitMQ Management Plugin
    
    Returns:
        dict: 消费者列表
    """
    try:
        # 这里使用队列声明的方式获取消费者数量
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        queues_consumers = []
        queue_names = [settings.mq_queue, settings.mq_result_queue]
        
        for queue_name in queue_names:
            try:
                method = channel.queue_declare(queue=queue_name, durable=True, passive=True)
                queues_consumers.append({
                    "queue_name": queue_name,
                    "consumer_count": method.method.consumer_count,
                    "message_count": method.method.message_count
                })
            except:
                pass
        
        connection.close()
        
        return {
            "total_consumers": sum(q["consumer_count"] for q in queues_consumers),
            "queues": queues_consumers
        }
        
    except Exception as e:
        logger.error("list_consumers_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/redis/stats")
async def get_redis_stats():
    """
    获取 Redis 统计信息
    
    Returns:
        dict: Redis 统计
    """
    try:
        redis_client = RedisClient()
        
        # 获取所有处理过的消息 key
        processed_keys = redis_client.client.keys("processed:*")
        
        # 获取所有锁 key
        lock_keys = redis_client.client.keys("lock:*")
        
        # Redis 信息
        info = redis_client.client.info()
        
        return {
            "connected": redis_client.ping(),
            "processed_messages": len(processed_keys),
            "active_locks": len(lock_keys),
            "total_keys": info.get('db0', {}).get('keys', 0),
            "memory_used": info.get('used_memory_human', 'N/A'),
            "uptime_days": info.get('uptime_in_days', 0)
        }
        
    except Exception as e:
        logger.error("redis_stats_failed", error=str(e))
        return {
            "connected": False,
            "error": str(e)
        }


@app.get("/api/queues/{queue_name}/messages")
async def get_queue_messages(queue_name: str, limit: int = 10):
    """
    查看队列中的消息（不消费）
    
    Args:
        queue_name: 队列名称
        limit: 获取消息数量限制
        
    Returns:
        dict: 消息列表
    """
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        # 先检查队列是否存在
        try:
            # 尝试声明队列（如果不存在则创建）
            method = channel.queue_declare(queue=queue_name, durable=True, passive=False)
            logger.info("queue_checked", queue_name=queue_name, messages=method.method.message_count)
        except Exception as e:
            logger.error("queue_declare_failed", queue_name=queue_name, error=str(e))
            connection.close()
            return {
                "queue_name": queue_name,
                "total": 0,
                "messages": [],
                "error": f"队列访问失败: {str(e)}"
            }
        
        messages = []
        
        # 使用 basic_get 获取消息但不确认（可以放回队列）
        for i in range(limit):
            try:
                method_frame, properties, body = channel.basic_get(queue=queue_name, auto_ack=False)
                
                if method_frame:
                    try:
                        message_data = json.loads(body.decode('utf-8'))
                        messages.append({
                            "delivery_tag": method_frame.delivery_tag,
                            "message_id": message_data.get('message_id', 'unknown'),
                            "file_path": message_data.get('file_path', ''),
                            "original_filename": message_data.get('original_filename', ''),
                            "upload_time": message_data.get('upload_time', ''),
                            "source": message_data.get('source', ''),
                            "raw_body": body.decode('utf-8')
                        })
                        
                        # 拒绝消息并重新入队（不消费）
                        channel.basic_nack(delivery_tag=method_frame.delivery_tag, requeue=True)
                        
                    except Exception as e:
                        logger.error("parse_message_failed", error=str(e))
                        if method_frame:
                            channel.basic_nack(delivery_tag=method_frame.delivery_tag, requeue=True)
                else:
                    # 没有更多消息
                    break
            except Exception as e:
                logger.error("get_message_failed", error=str(e))
                break
        
        connection.close()
        
        return {
            "queue_name": queue_name,
            "total": len(messages),
            "messages": messages
        }
        
    except Exception as e:
        logger.error("get_queue_messages_failed", queue_name=queue_name, error=str(e))
        # 返回空列表而不是错误，避免前端显示问题
        return {
            "queue_name": queue_name,
            "total": 0,
            "messages": [],
            "error": str(e)
        }


@app.post("/api/queues/{queue_name}/consume")
async def consume_message(queue_name: str, message_id: str):
    """
    手动消费指定消息（从队列中取出）
    
    Args:
        queue_name: 队列名称
        message_id: 消息ID
        
    Returns:
        dict: 消费结果
    """
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        consumed = False
        found_message = None
        
        # 遍历队列查找指定消息
        while True:
            method_frame, properties, body = channel.basic_get(queue=queue_name, auto_ack=False)
            
            if not method_frame:
                break
            
            try:
                message_data = json.loads(body.decode('utf-8'))
                
                if message_data.get('message_id') == message_id:
                    # 找到目标消息，确认消费
                    channel.basic_ack(delivery_tag=method_frame.delivery_tag)
                    consumed = True
                    found_message = message_data
                    logger.info("message_consumed_manually", message_id=message_id)
                    break
                else:
                    # 不是目标消息，放回队列
                    channel.basic_nack(delivery_tag=method_frame.delivery_tag, requeue=True)
                    
            except Exception as e:
                logger.error("consume_parse_failed", error=str(e))
                channel.basic_nack(delivery_tag=method_frame.delivery_tag, requeue=True)
        
        connection.close()
        
        if consumed:
            return {
                "status": "success",
                "message": "消息已消费",
                "message_id": message_id,
                "data": found_message
            }
        else:
            return {
                "status": "not_found",
                "message": "未找到指定消息",
                "message_id": message_id
            }
        
    except Exception as e:
        logger.error("consume_message_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/thread_pool/status")
async def get_thread_pool_status():
    """
    获取线程池状态（通过 Redis 共享）
    
    Returns:
        dict: 线程池状态
    """
    try:
        redis_client = RedisClient()
        
        # 从 Redis 获取线程池状态（Worker 会定期更新）
        status_key = "system:thread_pool_status"
        status_data = redis_client.get(status_key)
        
        if status_data:
            import json
            status = json.loads(status_data)
            return status
        else:
            return {
                "available": False,
                "message": "Worker 未运行或未更新状态",
                "max_workers": 0,
                "active_threads": 0,
                "available_slots": 0,
                "utilization": "0.0%"
            }
            
    except Exception as e:
        logger.error("get_thread_pool_status_failed", error=str(e))
        return {
            "available": False,
            "error": str(e)
        }


@app.get("/api/system/health")
async def system_health():
    """
    系统健康检查
    
    Returns:
        dict: 系统状态
    """
    health = {
        "redis": False,
        "rabbitmq": False,
        "services": [],
        "mq_host": f"{settings.mq_host}:{settings.mq_port}",
        "redis_host": f"{settings.redis_host}:{settings.redis_port}",
        "ocr_api": settings.ocr_api_url,
    }
    
    # 检查 Redis
    try:
        redis_client = RedisClient()
        health["redis"] = redis_client.ping()
    except:
        pass
    
    # 检查 RabbitMQ
    try:
        connection = get_rabbitmq_connection()
        health["rabbitmq"] = connection.is_open
        connection.close()
    except:
        pass
    
    # 服务信息
    health["services"] = [
        {
            "name": "Worker 处理服务",
            "type": "consumer",
            "queue": settings.mq_queue
        },
        {
            "name": "Web 上传服务",
            "type": "producer",
            "port": 8080
        },
        {
            "name": "管理后台",
            "type": "admin",
            "port": 9090
        }
    ]
    
    return health


if __name__ == "__main__":
    import uvicorn
    
    # 确保模板目录存在
    Path("templates").mkdir(exist_ok=True)
    
    print("=" * 60)
    print("简历处理系统 - 管理后台")
    print("=" * 60)
    print(f"📱 管理界面: http://localhost:9090")
    print(f"📚 API 文档: http://localhost:9090/docs")
    print(f"🔗 RabbitMQ: {settings.mq_host}:{settings.mq_port}")
    print(f"💾 Redis: {settings.redis_host}:{settings.redis_port}")
    print("=" * 60)
    print("\n功能列表:")
    print("  ✅ 队列管理 - 创建、删除、清空队列")
    print("  ✅ 消息监控 - 查看队列消息、发送测试消息")
    print("  ✅ 消费者状态 - 查看消费者列表和状态")
    print("  ✅ Redis 统计 - 查看缓存统计信息")
    print("  ✅ 系统健康检查")
    print("=" * 60)
    
    uvicorn.run(app, host="0.0.0.0", port=9090, log_level="info")

