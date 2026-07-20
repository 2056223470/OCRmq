"""
简历上传服务 V2 - 增强版
提供 Web 界面、队列状态、历史记录查询
"""
import os
import uuid
import json
import threading
from pathlib import Path
from datetime import datetime, timezone, timedelta
from typing import Optional

from fastapi import FastAPI, File, UploadFile, HTTPException, Request
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import List, Optional
import pika
import requests

from src.config import get_settings
from src.utils import setup_logger, get_logger
from src.cache import RedisClient
from src.mq.connection_pool import get_connection_pool

# 初始化日志
setup_logger(log_level="INFO", log_dir="./logs", worker_id="upload-service")
logger = get_logger(__name__)

# 结果存储：直接使用 Redis（不再提供内存降级）
_redis_client_for_results = RedisClient()

# 创建 FastAPI 应用
app = FastAPI(
    title="简历上传处理系统 API",
    description="""
    ## 简历上传处理系统 API 文档
    
    这是一个基于 LangGraph 的智能简历解析系统，提供以下功能：
    
    ### 主要功能
    
    1. **简历上传**：支持通过 URL 方式上传简历文件（单个或批量）
    2. **结果查询**：查询简历处理结果（单个或批量）
    3. **历史记录**：查看上传历史和处理状态
    4. **统计信息**：查看系统统计信息和队列状态
    5. **数据管理**：清除历史记录和缓存数据
    
    ### 工作流程
    
    1. 上传简历 URL → 生成 message_id → 发送到处理队列
    2. Worker 处理 → OCR 识别 → LLM 解析 → 结构化数据提取
    3. 结果保存到结果队列和 Redis 缓存
    4. 通过 message_id 查询结果
    
    ### 技术栈
    
    - **后端框架**：FastAPI
    - **消息队列**：RabbitMQ
    - **缓存**：Redis
    - **工作流**：LangGraph
    - **OCR**：外部 OCR 服务
    - **LLM**：OpenAI 兼容 API
    
    ### 返回格式
    
    所有结果都遵循统一的格式：
    ```json
    {
      "message_id": "uuid",
      "success": true/false,
      "message": "处理消息",
      "data": {},  // 结构化数据（失败时为空字典）
      "ocr_text": "",  // OCR 文本（如果 OCR 成功）
      "file_format": "pdf",
      "error": "",  // 错误信息（如果有）
      "status": "sending",
      "processed_time": "ISO 时间戳"
    }
    ```
    """,
    version="2.0.0",
    contact={
        "name": "简历处理系统",
        "url": "http://localhost:8080",
    },
    license_info={
        "name": "MIT",
    },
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

# 确保数据目录存在
DATA_DIR = Path(settings.data_dir)
DATA_DIR.mkdir(parents=True, exist_ok=True)
UPLOAD_DIR = DATA_DIR / "uploads"
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)


# Pydantic 模型定义
class UploadRequest(BaseModel):
    """单个文件上传请求"""
    file_url: str
    original_filename: Optional[str] = None


class BatchUploadRequest(BaseModel):
    """批量文件上传请求"""
    file_urls: List[str]
    original_filenames: Optional[List[str]] = None

class BatchUploadWithCallbackRequest(BaseModel):
    """批量上传（带回调）请求"""
    file_urls: List[str]
    original_filenames: Optional[List[str]] = None
    callback_url: str


# 全局连接池（单例）
_upload_service_pool = None
_pool_lock = threading.Lock()

def _get_upload_pool():
    """获取上传服务的连接池（单例）"""
    global _upload_service_pool
    with _pool_lock:
        if _upload_service_pool is None:
            _upload_service_pool = get_connection_pool(
                max_connections=settings.mq_upload_service_pool_max_connections,
                max_idle_time=settings.mq_connection_pool_max_idle_time,
                connection_timeout=settings.mq_connection_pool_timeout
            )
        return _upload_service_pool

def send_to_mq(message: dict) -> bool:
    """发送消息到 RabbitMQ（使用连接池）"""
    conn_wrapper = None
    try:
        # 从连接池获取连接
        pool = _get_upload_pool()
        conn_wrapper = pool.get_connection(timeout=5)
        
        if conn_wrapper:
            connection = conn_wrapper.connection
            channel = conn_wrapper.channel
        else:
            # 连接池获取失败，降级为直接创建连接
            logger.warning("upload_service_connection_pool_unavailable_falling_back")
            credentials = pika.PlainCredentials(settings.mq_user, settings.mq_password)
            parameters = pika.ConnectionParameters(
                host=settings.mq_host,
                port=settings.mq_port,
                credentials=credentials,
                heartbeat=600
            )
            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()
        
        # 声明队列
        channel.queue_declare(
            queue=settings.mq_queue,
            durable=True,
            arguments={
                'x-message-ttl': 3600000,
                'x-max-length': 10000
            }
        )
        
        # 发送消息
        channel.basic_publish(
            exchange='',
            routing_key=settings.mq_queue,
            body=json.dumps(message, ensure_ascii=False),
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type='application/json'
            )
        )
        
        # 归还连接到池中
        if conn_wrapper:
            pool.return_connection(conn_wrapper)
        else:
            connection.close()
        
        logger.info("message_sent_to_mq", message_id=message.get('message_id'), used_pool=True)
        return True
        
    except Exception as e:
        # 发生异常时处理连接
        if conn_wrapper:
            try:
                pool = _get_upload_pool()
                if not conn_wrapper.is_valid():
                    pool._close_connection(conn_wrapper)
                    with pool._lock:
                        pool._active_connections -= 1
            except Exception:
                pass
        
        logger.error("failed_to_send_to_mq", error=str(e))
        return False


@app.get(
    "/",
    response_class=HTMLResponse,
    tags=["Web 界面"],
    summary="上传页面",
    description="返回简历上传的 Web 界面，支持 URL 方式上传和查看历史记录"
)
async def index():
    """返回增强版上传页面"""
    try:
        with open("templates/index.html", "r", encoding="utf-8") as f:
            return HTMLResponse(content=f.read())
    except FileNotFoundError:
        return HTMLResponse(content="<h1>模板文件未找到</h1><p>请确保 templates/index.html 存在</p>", status_code=404)


@app.post(
    "/upload",
    tags=["简历上传"],
    summary="上传单个简历（URL）",
    description="""
    通过 URL 方式上传单个简历文件。
    
    **工作流程**：
    1. 验证 URL 格式
    2. 生成 message_id
    3. 保存上传历史到 Redis
    4. 发送任务到处理队列
    5. 立即返回 message_id
    
    **返回**：
    - message_ids: 消息 ID 列表（单个文件）
    - processing_queue: 处理队列名称
    - result_queue: 结果队列名称
    """
)
async def upload_file(request: UploadRequest):
    """
    上传简历文件（单个）- 接受 URL 地址
    
    请求体：
    {
      "file_url": "https://example.com/resume.pdf",
      "original_filename": "resume.pdf"  // 可选
    }
    """
    logger.info("file_upload_request")
    
    try:
        file_url = request.file_url
        
        # 验证 URL 格式
        if not (file_url.startswith('http://') or file_url.startswith('https://')):
            raise HTTPException(status_code=400, detail="file_url 必须是有效的 HTTP/HTTPS URL")
        
        message_id = str(uuid.uuid4())
        
        # 从 URL 推断文件名（可选）
        original_filename = request.original_filename
        if not original_filename:
            try:
                from urllib.parse import urlparse
                parsed_url = urlparse(file_url)
                original_filename = Path(parsed_url.path).name or "resume.pdf"
            except:
                original_filename = "resume.pdf"
        
        # 创建消息（只包含 URL，不下载文件）
        local_tz = timezone(timedelta(hours=8))  # 中国时区
        upload_time = datetime.now(local_tz).isoformat()
        
        message = {
            "message_id": message_id,
            "file_path": file_url,  # 直接使用 URL
            "original_filename": original_filename,
            "upload_time": upload_time,
            "source": "api_upload"
        }
        
        # 保存上传历史到 Redis（用于历史记录展示）
        try:
            redis_client = RedisClient()
            upload_info = {
                "message_id": message_id,
                "file_url": file_url,
                "original_filename": original_filename,
                "upload_time": upload_time,
                "source": "api_upload"
            }
            redis_client.save_upload_history(message_id, upload_info, ttl=86400 * 7)  # 保存7天
        except Exception as e:
            logger.warning("save_upload_history_failed", message_id=message_id, error=str(e))
            # 历史记录保存失败不影响上传
        
        # 发送到 MQ 等待队列
        if not send_to_mq(message):
            raise HTTPException(status_code=500, detail="Failed to send message to queue")
        
        logger.info("upload_success", message_id=message_id, file_url=file_url, queue=settings.mq_queue)
        
        # 立即返回 message_id 列表（单个文件）
        return {
            "status": "success",
            "message_ids": [message_id],  # 返回列表格式，方便批量查询
            "queue": settings.mq_queue,
            "processing_queue": settings.mq_queue,
            "result_queue": settings.mq_result_queue,
            "upload_time": message["upload_time"]
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error("upload_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.post(
    "/upload/batch",
    tags=["简历上传"],
    summary="批量上传简历（URL）",
    description="""
    通过 URL 方式批量上传多个简历文件。
    
    **工作流程**：
    1. 验证所有 URL 格式
    2. 为每个文件生成 message_id
    3. 保存上传历史到 Redis
    4. 发送任务到处理队列
    5. 返回所有成功的 message_ids
    
    **限制**：
    - 最多 50 个文件
    - 每个 URL 必须是有效的 HTTP/HTTPS 地址
    
    **返回**：
    - message_ids: 所有成功的消息 ID 列表
    - total: 总文件数
    - success: 成功数量
    - failed: 失败数量
    """
)
async def upload_files(request: BatchUploadRequest):
    """
    批量上传简历文件 - 接受 URL 地址列表
    
    请求体：
    {
      "file_urls": [
        "https://example.com/resume1.pdf",
        "https://example.com/resume2.pdf"
      ],
      "original_filenames": ["resume1.pdf", "resume2.pdf"]  // 可选
    }
    """
    logger.info("batch_upload_request")
    
    try:
        file_urls = request.file_urls
        
        if len(file_urls) == 0:
            raise HTTPException(status_code=400, detail="file_urls 不能为空")
        
        if len(file_urls) > 50:  # 限制最大批量上传数量
            raise HTTPException(status_code=400, detail="Too many files. Maximum 50 files per batch.")
        
        # 验证所有 URL
        for url in file_urls:
            if not (url.startswith('http://') or url.startswith('https://')):
                raise HTTPException(status_code=400, detail=f"无效的 URL: {url}")
        
        message_ids = []  # 收集所有成功的 message_id
        local_tz = timezone(timedelta(hours=8))  # 中国时区
        original_filenames = request.original_filenames or []
        
        for idx, file_url in enumerate(file_urls):
            try:
                message_id = str(uuid.uuid4())
                
                # 获取原始文件名
                original_filename = ""
                if idx < len(original_filenames) and original_filenames[idx]:
                    original_filename = original_filenames[idx]
                else:
                    try:
                        from urllib.parse import urlparse
                        parsed_url = urlparse(file_url)
                        original_filename = Path(parsed_url.path).name or f"resume_{idx+1}.pdf"
                    except:
                        original_filename = f"resume_{idx+1}.pdf"
                
                # 创建消息（只包含 URL，不下载文件）
                upload_time = datetime.now(local_tz).isoformat()
                message = {
                    "message_id": message_id,
                    "file_path": file_url,  # 直接使用 URL
                    "original_filename": original_filename,
                    "upload_time": upload_time,
                    "source": "api_batch_upload"
                }
                
                # 保存上传历史到 Redis（用于历史记录展示）
                try:
                    redis_client = RedisClient()
                    upload_info = {
                        "message_id": message_id,
                        "file_url": file_url,
                        "original_filename": original_filename,
                        "upload_time": upload_time,
                        "source": "api_batch_upload"
                    }
                    redis_client.save_upload_history(message_id, upload_info, ttl=86400 * 7)  # 保存7天
                except Exception as e:
                    logger.warning("save_upload_history_failed", message_id=message_id, error=str(e))
                    # 历史记录保存失败不影响上传
                
                # 发送到 MQ 等待队列
                if send_to_mq(message):
                    message_ids.append(message_id)
                    logger.info("upload_success", message_id=message_id, file_url=file_url)
                else:
                    logger.error("upload_failed", file_url=file_url, error="Failed to send to MQ")
                
            except Exception as e:
                logger.error("upload_failed", file_url=file_url, error=str(e))
        
        # 立即返回所有成功的 message_ids 列表
        return {
            "status": "success",
            "message_ids": message_ids,  # 返回所有成功的 message_id 列表
            "total": len(file_urls),
            "success": len(message_ids),
            "failed": len(file_urls) - len(message_ids),
            "processing_queue": settings.mq_queue,
            "result_queue": settings.mq_result_queue,
            "upload_time": datetime.now(local_tz).isoformat()
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error("batch_upload_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


async def _wait_and_callback_group(group_id: str, message_ids: List[str], callback_url: str, timeout_seconds: int = 1800, poll_interval: float = 2.0):
    """
    后台任务：等待分组内所有 message_id 的结果进入Redis，然后一次性回调
    - 仅轮询Redis缓存（结果由Worker侧已写入Redis）
    """
    logger.info("group_wait_start", group_id=group_id, total=len(message_ids), timeout_seconds=timeout_seconds)
    redis_client = RedisClient()
    import time, json
    start_time = time.time()
    pending = set(message_ids)
    results = {}
    
    # 将分组状态写入Redis
    meta_key = f"group:{group_id}"
    result_key = f"group_result:{group_id}"
    try:
        meta = {
            "group_id": group_id,
            "message_ids": message_ids,
            "callback_url": callback_url,
            "status": "pending",
            "created_at": __import__('datetime').datetime.now().isoformat()
        }
        redis_client.set(meta_key, json.dumps(meta), ttl=timeout_seconds + 3600)
    except Exception as e:
        logger.warning("group_meta_write_failed", group_id=group_id, error=str(e))
    
    try:
        while pending and (time.time() - start_time) < timeout_seconds:
            # 尝试从Redis获取已完成结果
            finished_now = []
            for mid in list(pending):
                try:
                    r = redis_client.get_result(mid)
                    if r:
                        results[mid] = r
                        finished_now.append(mid)
                except Exception as e:
                    logger.warning("group_check_result_failed", group_id=group_id, message_id=mid, error=str(e))
            for mid in finished_now:
                pending.discard(mid)
            
            if pending:
                await __import__('asyncio').sleep(poll_interval)
        
        # 汇总结果与状态
        all_done = len(pending) == 0
        status = "completed" if all_done else "timeout"
        ordered_results = [results.get(mid) for mid in message_ids if mid in results]
        payload = {
            "group_id": group_id,
            "status": status,
            "total": len(message_ids),
            "done": len(message_ids) - len(pending),
            "pending": list(pending),
            "results": ordered_results
        }
        
        # 保存结果到Redis
        try:
            redis_client.set(result_key, json.dumps(payload), ttl=86400 * 7)
            # 更新元数据状态
            try:
                meta["status"] = status
                redis_client.set(meta_key, json.dumps(meta), ttl=86400 * 7)
            except:
                pass
        except Exception as e:
            logger.warning("group_result_save_failed", group_id=group_id, error=str(e))
        
        # 回调（仅当提供callback_url）
        if callback_url:
            try:
                resp = requests.post(callback_url, json=payload, timeout=15)
                logger.info("group_callback_done", group_id=group_id, status_code=resp.status_code)
            except Exception as e:
                logger.error("group_callback_failed", group_id=group_id, error=str(e))
    except Exception as e:
        logger.error("group_wait_unexpected_error", group_id=group_id, error=str(e))


@app.post(
    "/upload/batch-with-callback",
    tags=["简历上传"],
    summary="批量上传并在全部完成后回调",
    description="""
    批量上传一组URL，生成一个group_id。服务端后台轮询Redis结果，当该组内所有message_id均有结果后，
    一次性向callback_url POST回调结果。
    返回：group_id、message_ids。
    """
)
async def upload_files_with_callback(request: BatchUploadWithCallbackRequest):
    logger.info("batch_upload_with_callback_request")
    try:
        # 复用现有批量逻辑的输入校验
        file_urls = request.file_urls
        if len(file_urls) == 0:
            raise HTTPException(status_code=400, detail="file_urls 不能为空")
        if len(file_urls) > 50:
            raise HTTPException(status_code=400, detail="Too many files. Maximum 50 files per batch.")
        for url in file_urls:
            if not (url.startswith('http://') or url.startswith('https://')):
                raise HTTPException(status_code=400, detail=f"无效的 URL: {url}")
        
        # 发送消息到队列（基本复制 upload_files，但收集 message_ids）
        message_ids = []
        local_tz = timezone(timedelta(hours=8))
        original_filenames = request.original_filenames or []
        
        for idx, file_url in enumerate(file_urls):
            try:
                message_id = str(uuid.uuid4())
                if idx < len(original_filenames) and original_filenames[idx]:
                    original_filename = original_filenames[idx]
                else:
                    try:
                        from urllib.parse import urlparse
                        parsed_url = urlparse(file_url)
                        original_filename = Path(parsed_url.path).name or f"resume_{idx+1}.pdf"
                    except:
                        original_filename = f"resume_{idx+1}.pdf"
                upload_time = datetime.now(local_tz).isoformat()
                message = {
                    "message_id": message_id,
                    "file_path": file_url,
                    "original_filename": original_filename,
                    "upload_time": upload_time,
                    "source": "api_batch_upload_callback"
                }
                # 保存上传历史（可选）
                try:
                    redis_client = RedisClient()
                    upload_info = {
                        "message_id": message_id,
                        "file_url": file_url,
                        "original_filename": original_filename,
                        "upload_time": upload_time,
                        "source": "api_batch_upload_callback"
                    }
                    redis_client.save_upload_history(message_id, upload_info, ttl=86400 * 7)
                except Exception as e:
                    logger.warning("save_upload_history_failed", message_id=message_id, error=str(e))
                # 发送到队列
                if send_to_mq(message):
                    message_ids.append(message_id)
                    logger.info("upload_success", message_id=message_id, file_url=file_url)
                else:
                    logger.error("upload_failed", file_url=file_url, error="Failed to send to MQ")
            except Exception as e:
                logger.error("upload_failed", file_url=file_url, error=str(e))
        
        if not message_ids:
            raise HTTPException(status_code=500, detail="消息发送失败")
        
        # 生成 group_id 并启动后台轮询
        group_id = str(uuid.uuid4())
        # 异步后台轮询任务
        __import__('asyncio').create_task(_wait_and_callback_group(group_id, message_ids, request.callback_url))
        
        return {
            "status": "success",
            "group_id": group_id,
            "message_ids": message_ids,
            "result_queue": settings.mq_result_queue
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error("batch_upload_with_callback_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.get(
    "/upload/group/{group_id}",
    tags=["结果查询"],
    summary="查询分组状态与结果",
    description="返回分组当前状态（pending/completed/timeout）以及已汇总的结果（若已生成）。"
)
async def get_group_status(group_id: str):
    try:
        redis_client = RedisClient()
        import json
        meta_key = f"group:{group_id}"
        result_key = f"group_result:{group_id}"
        meta_raw = redis_client.get(meta_key)
        result_raw = redis_client.get(result_key)
        meta = json.loads(meta_raw) if meta_raw else None
        result = json.loads(result_raw) if result_raw else None
        return {
            "group": meta,
            "result": result
        }
    except Exception as e:
        logger.error("get_group_status_failed", group_id=group_id, error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.get(
    "/stats",
    tags=["统计信息"],
    summary="获取统计信息",
    description="""
    获取系统统计信息，包括总上传数、已处理数、处理中数。
    
    **数据来源**：基于 Redis 历史记录（7天有效期）
    
    **返回**：
    - total_uploads: 总上传数
    - processed: 已处理数
    - processing: 处理中数
    """
)
async def get_stats():
    """获取统计信息（基于 Redis 历史记录）"""
    try:
        redis_client = RedisClient()
        
        # 从 Redis 获取所有上传历史记录的 message_id
        message_ids = redis_client.get_all_upload_history_keys()
        total_uploads = len(message_ids)
        
        # 统计已处理的数量
        processed_count = 0
        for message_id in message_ids:
            if redis_client.is_message_processed(message_id):
                processed_count += 1
        
        return {
            "total_uploads": total_uploads,
            "processed": processed_count,
            "processing": total_uploads - processed_count,
            "note": "统计基于 Redis 历史记录（7天有效期）"
        }
    except Exception as e:
        logger.error("stats_failed", error=str(e))
        return {"total_uploads": 0, "processed": 0, "processing": 0, "error": str(e)}


@app.get(
    "/queue/status",
    tags=["统计信息"],
    summary="获取队列状态",
    description="""
    获取 RabbitMQ 队列的实时状态。
    
    **返回**：
    - queue_name: 队列名称
    - message_count: 待处理消息数
    - consumer_count: 消费者数量
    - status: 队列状态
    - host: 服务器地址
    """
)
async def get_queue_status():
    """获取队列状态"""
    import logging
    
    # 临时降低pika的日志级别，减少连接日志
    pika_logger = logging.getLogger('pika')
    original_level = pika_logger.level
    pika_logger.setLevel(logging.WARNING)  # 只显示警告和错误
    
    try:
        credentials = pika.PlainCredentials(settings.mq_user, settings.mq_password)
        parameters = pika.ConnectionParameters(
            host=settings.mq_host,
            port=settings.mq_port,
            credentials=credentials
        )
        
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()
        
        method = channel.queue_declare(queue=settings.mq_queue, durable=True, passive=True)
        connection.close()
        
        return {
            "queue_name": settings.mq_queue,
            "message_count": method.method.message_count,
            "consumer_count": method.method.consumer_count,
            "status": "active",
            "host": settings.mq_host
        }
        
    except Exception as e:
        return {
            "queue_name": settings.mq_queue,
            "error": str(e),
            "status": "error"
        }
    finally:
        # 恢复pika的日志级别
        pika_logger.setLevel(original_level)


@app.get(
    "/messages/history",
    tags=["历史记录"],
    summary="获取上传历史",
    description="""
    获取所有上传历史记录，包括文件名、URL、上传时间、处理状态等。
    
    **数据来源**：基于 Redis 历史记录（7天有效期）
    
    **参数**：
    - limit: 返回数量限制（默认 100）
    
    **返回**：
    - total: 总记录数
    - history: 历史记录列表（按上传时间倒序）
    """
)
async def get_message_history(limit: int = 100):
    """获取消息处理历史（基于 Redis 历史记录）"""
    try:
        redis_client = RedisClient()
        
        # 获取所有上传历史记录的 message_id
        message_ids = redis_client.get_all_upload_history_keys()
        
        # 获取每个 message_id 的详细信息
        history_items = []
        for message_id in message_ids:
            try:
                upload_info = redis_client.get_upload_history(message_id)
                if not upload_info:
                    continue
                
                # 检查处理状态
                is_processed = redis_client.is_message_processed(message_id)
                status = "已处理" if is_processed else "处理中"
                
                # 解析上传时间
                upload_time_str = upload_info.get('upload_time', '')
                try:
                    upload_time = datetime.fromisoformat(upload_time_str.replace('Z', '+00:00'))
                    upload_time_display = upload_time.strftime("%Y-%m-%d %H:%M:%S")
                except:
                    upload_time_display = upload_time_str
                
                history_items.append({
                    "message_id": message_id,
                    "filename": upload_info.get('original_filename', '未知文件'),
                    "file_url": upload_info.get('file_url', ''),
                    "upload_time": upload_time_display,
                    "status": status
                })
            except Exception as e:
                logger.warning("get_history_item_failed", message_id=message_id, error=str(e))
                continue
        
        # 按上传时间倒序排序
        history_items.sort(key=lambda x: x.get('upload_time', ''), reverse=True)
        
        # 限制返回数量
        history = history_items[:limit]
        
        return {
            "total": len(history_items),
            "history": history,
            "note": "历史记录基于 Redis（7天有效期）"
        }
        
    except Exception as e:
        logger.error("history_failed", error=str(e))
        return {"total": 0, "history": [], "error": str(e)}


@app.get(
    "/message/{message_id}",
    tags=["历史记录"],
    summary="查询消息状态",
    description="""
    查询指定 message_id 的处理状态和文件信息。
    
    **返回**：
    - message_id: 消息 ID
    - status: 处理状态（已处理/处理中）
    - is_processed: 是否已处理
    - file_info: 文件信息（文件名、URL、大小、上传时间）
    """
)
async def get_message_status(message_id: str):
    """查询消息处理状态（基于 Redis 历史记录）"""
    try:
        redis_client = RedisClient()
        is_processed = redis_client.is_message_processed(message_id)
        
        # 从 Redis 获取上传历史记录
        upload_info = redis_client.get_upload_history(message_id)
        
        if not upload_info:
            raise HTTPException(status_code=404, detail="Message not found")
        
        # 构造文件信息
        file_info = {
            "filename": upload_info.get('original_filename', '未知文件'),
            "file_url": upload_info.get('file_url', ''),
            "upload_time": upload_info.get('upload_time', '')
        }
        
        return {
            "message_id": message_id,
            "status": "已处理" if is_processed else "处理中",
            "is_processed": is_processed,
            "file_info": file_info
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error("get_message_status_failed", message_id=message_id, error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.delete(
    "/message/{message_id}",
    tags=["数据管理"],
    summary="删除历史记录",
    description="""
    删除指定 message_id 的历史记录（从 Redis 删除）。
    
    **注意**：删除历史记录后，历史记录中将不再显示该消息，但处理结果仍可通过 message_id 查询。
    """
)
async def delete_message(message_id: str):
    """
    删除指定消息的历史记录（从 Redis 删除）
    
    注意：删除历史记录后，历史记录中将不再显示该消息
    """
    logger.info("delete_message_request", message_id=message_id)
    
    try:
        redis_client = RedisClient()
        
        # 删除 Redis 中的历史记录
        key = f"upload_history:{message_id}"
        deleted = redis_client.delete(key)
        
        if not deleted:
            raise HTTPException(status_code=404, detail=f"未找到 message_id={message_id} 对应的历史记录")
        
        logger.info("history_record_deleted", message_id=message_id)
        
        return {
            "status": "success",
            "message_id": message_id,
            "message": "历史记录已删除"
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error("delete_message_failed", message_id=message_id, error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.post(
    "/messages/history/clear",
    tags=["数据管理"],
    summary="清理历史记录",
    description="""
    清理上传历史记录（从 Redis 删除）。
    
    **参数**：
    - days: 删除多少天前的记录（如果为 None，则删除所有记录）
    - keep_processed: 是否保留已处理完成的记录（默认 False，即全部删除）
    - confirm: 确认删除（必须为 True 才能执行删除）
    
    **注意**：此操作不可恢复，请谨慎使用。
    """
)
async def clear_history(
    days: Optional[int] = None,
    keep_processed: bool = False,
    confirm: bool = False
):
    """
    清理历史记录（从 Redis 删除）
    
    Args:
        days: 删除多少天前的记录（如果为None，则删除所有记录）
        keep_processed: 是否保留已处理完成的记录（默认False，即全部删除）
        confirm: 确认删除（必须为True才能执行删除）
        
    Returns:
        dict: 清理结果
    """
    if not confirm:
        raise HTTPException(
            status_code=400,
            detail="请设置 confirm=true 来确认删除操作"
        )
    
    logger.info("clear_history_request", days=days, keep_processed=keep_processed)
    
    try:
        redis_client = RedisClient()
        
        # 获取所有上传历史记录的 message_id
        message_ids = redis_client.get_all_upload_history_keys()
        
        deleted_count = 0
        skipped_count = 0
        deleted_message_ids = []
        current_time = datetime.now()
        
        for message_id in message_ids:
            try:
                # 获取上传信息
                upload_info = redis_client.get_upload_history(message_id)
                if not upload_info:
                    # 记录不存在，跳过
                    continue
                
                # 检查是否要保留已处理的记录
                if keep_processed:
                    if redis_client.is_message_processed(message_id):
                        skipped_count += 1
                        continue
                
                # 检查时间限制
                if days is not None:
                    upload_time_str = upload_info.get('upload_time', '')
                    try:
                        upload_time = datetime.fromisoformat(upload_time_str.replace('Z', '+00:00'))
                        if (current_time - upload_time.replace(tzinfo=None)).days < days:
                            skipped_count += 1
                            continue
                    except:
                        # 时间解析失败，跳过
                        skipped_count += 1
                        continue
                
                # 删除历史记录
                key = f"upload_history:{message_id}"
                if redis_client.delete(key):
                    deleted_count += 1
                    deleted_message_ids.append(message_id)
                    logger.info("history_record_deleted", message_id=message_id)
                
            except Exception as e:
                logger.error("delete_history_failed", message_id=message_id, error=str(e))
                skipped_count += 1
        
        logger.info(
            "history_cleared",
            deleted_count=deleted_count,
            skipped_count=skipped_count
        )
        
        return {
            "status": "success",
            "deleted_count": deleted_count,
            "skipped_count": skipped_count,
            "message": f"已删除 {deleted_count} 条历史记录，跳过 {skipped_count} 条记录",
            "deleted_message_ids": deleted_message_ids[:10]  # 只返回前10个 message_id
        }
        
    except Exception as e:
        logger.error("clear_history_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.get(
    "/result/{message_id}",
    tags=["结果查询"],
    summary="查询单个结果",
    description="""
    从结果队列或 Redis 缓存中查询并获取处理结果。
    
    **查询顺序**：
    1. 优先从 Redis 缓存获取（快速）
    2. 如果 Redis 中没有，从结果队列查找（最多检查 50 条）
    3. 如果队列中也没有，检查处理状态
    
    **返回格式**：
    - 成功：包含完整的处理结果（data、ocr_text 等）
    - 处理中：status="processing"
    - 已处理但结果不在队列中：status="processed_no_result"
    
    **注意**：从队列获取的结果会被消费（ACK），但会保存到 Redis 缓存中，后续查询会更快。
    """
)
async def get_result(message_id: str):
    """
    从结果队列中查询并消费处理结果（对齐 api3.7.3 返回格式）
    
    通过message_id从RabbitMQ结果队列中查找并消费消息
    取走后会ACK消息，从队列中删除
    
    返回格式：
    {
      "message_id": "...",
      "success": true/false,
      "message": "简历解析成功/失败",
      "data": { /* 符合 RESUME_SCHEMA_PROMPT 的数据 */ },
      "ocr_text": "...",  // 可选
      "file_format": "pdf",  // 可选
      "processed_time": "..."
    }
    
    如果未找到：
    {
      "status": "processing",
      "message": "任务正在处理中",
      "message_id": "..."
    }
    """
    logger.info("result_query_request", message_id=message_id)
    
    try:
        import pika
        
        # 连接到 RabbitMQ
        credentials = pika.PlainCredentials(settings.mq_user, settings.mq_password)
        parameters = pika.ConnectionParameters(
            host=settings.mq_host,
            port=settings.mq_port,
            credentials=credentials,
            heartbeat=60
        )
        
        connection = None
        channel = None
        
        try:
            # 优先从 Redis 获取结果（避免遍历队列，提高性能）
            redis_client = RedisClient()
            cached_result = redis_client.get_result(message_id)
            if cached_result:
                logger.info(
                    "result_found_in_redis",
                    message_id=message_id,
                    success=cached_result.get('success', False)
                )
                return cached_result
            
            # Redis 中没有，尝试从队列获取
            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()
            
            # 声明结果队列
            channel.queue_declare(
                queue=settings.mq_result_queue,
                durable=True,
                passive=True  # 只检查队列是否存在
            )
            
            # 设置QoS，只获取一条消息
            channel.basic_qos(prefetch_count=1)
            
            # 从队列中消费消息，查找匹配的 message_id
            result_data = None
            delivery_tag = None
            
            # 方法1: 使用 basic_get 遍历队列查找匹配的消息
            # 由于需要查找特定 message_id，我们需要遍历队列
            method_frame = None
            header_frame = None
            body = None
            
            # 尝试从队列中获取消息（最多检查50条，避免死循环和性能问题）
            # 注意：优先从 Redis 获取，这里只是作为备用方案
            max_attempts = 50  # 减少检查次数，提高性能
            attempts = 0
            found_message_id = None
            
            while attempts < max_attempts:
                method_frame, header_frame, body = channel.basic_get(
                    queue=settings.mq_result_queue,
                    auto_ack=False  # 不自动确认，找到匹配的再确认
                )
                
                if method_frame:
                    # 解析消息
                    try:
                        message = json.loads(body.decode('utf-8'))
                        found_message_id = message.get('message_id')
                        
                        if found_message_id == message_id:
                            # 找到匹配的消息
                            result_data = message
                            delivery_tag = method_frame.delivery_tag
                            logger.info(
                                "result_found_in_queue",
                                message_id=message_id,
                                delivery_tag=delivery_tag
                            )
                            break
                        else:
                            # 不是我们要找的消息，重新放回队列（requeue）
                            channel.basic_nack(
                                delivery_tag=method_frame.delivery_tag,
                                requeue=True
                            )
                            attempts += 1
                    except json.JSONDecodeError as e:
                        logger.error("invalid_message_format", error=str(e))
                        # 拒绝无效消息，不重新入队
                        channel.basic_nack(
                            delivery_tag=method_frame.delivery_tag,
                            requeue=False
                        )
                        attempts += 1
                else:
                    # 队列为空，没有更多消息
                    logger.info("queue_empty", message_id=message_id)
                    break
            
            # 如果从队列找到匹配的消息，先保存到 Redis，再ACK并返回
            if result_data and delivery_tag:
                # 找到匹配的消息，先保存到 Redis，再ACK
                try:
                    redis_client.save_result(message_id, result_data, ttl=86400 * 7)  # 保存7天
                except Exception as e:
                    logger.warning("save_result_to_redis_failed", message_id=message_id, error=str(e))
                
                channel.basic_ack(delivery_tag=delivery_tag)
                logger.info(
                    "result_consumed_and_acked",
                    message_id=message_id,
                    delivery_tag=delivery_tag,
                    success=result_data.get('success', False)
                )
                
                # 返回格式对齐 api3.7.3
                return result_data
            
            # 队列中没有找到，检查处理状态
            try:
                is_processed = redis_client.is_message_processed(message_id)
                
                if is_processed:
                    # 已处理但结果不在队列和Redis中（可能已被取走或过期）
                    logger.warning(
                        "result_not_found_but_processed",
                        message_id=message_id
                    )
                    return {
                        "status": "processed_no_result",
                        "message": "任务已处理，但结果不在队列中（可能已被取走）",
                        "message_id": message_id
                    }
                else:
                    # 还在处理中
                    logger.info("result_processing", message_id=message_id)
                    return {
                        "status": "processing",
                        "message": "任务正在处理中，请稍后查询",
                        "message_id": message_id
                    }
            except Exception as e:
                logger.error("redis_check_failed", error=str(e))
                return {
                    "status": "unknown",
                    "message": "无法确定任务状态",
                    "message_id": message_id
                }
                    
        finally:
            # 关闭连接
            if channel and not channel.is_closed:
                channel.close()
            if connection and not connection.is_closed:
                connection.close()
        
    except Exception as e:
        logger.error("get_result_failed", message_id=message_id, error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.post(
    "/results/batch",
    tags=["结果查询"],
    summary="批量查询结果",
    description="""
    批量查询多个 message_id 的处理结果。
    
    **限制**：
    - 最多查询 100 个 message_id
    - 最多检查队列中的 200 条消息
    
    **查询逻辑**（优化轮询场景）：
    1. **优先从 Redis 缓存批量获取**（快速，避免重复消费队列）
    2. 如果 Redis 中没有，从结果队列查找（最多检查 200 条）
    3. 从队列找到的消息会保存到 Redis，避免下次轮询重复消费
    4. 对于未找到的消息，检查 Redis 处理状态
    5. 返回所有结果，包括找到的、处理中的、未找到的
    
    **轮询建议**：
    - 适合轮询场景：优先从 Redis 获取，性能好，不会重复消费队列
    - 轮询间隔建议：3-5 秒
    - 轮询次数：根据业务需求，建议最多轮询 60 次（约 3-5 分钟）
    
    **返回**：
    - results: 结果列表
    - found: 找到的数量
    - processing: 处理中的数量
    - not_found: 未找到的数量
    - total: 总查询数量
    """
)
async def get_results_batch(request_data: dict):
    """
    批量查询多个 message_id 的处理结果
    
    请求体：
    {
      "message_ids": ["id1", "id2", "id3"]
    }
    
    返回：
    {
      "results": [
        {
          "message_id": "id1",
          "success": true,
          "message": "简历解析成功",
          "data": {...},
          ...
        },
        ...
      ],
      "found": 2,
      "processing": 1,
      "not_found": 0
    }
    """
    logger.info("batch_result_query_request")
    
    if not request_data or 'message_ids' not in request_data:
        raise HTTPException(status_code=400, detail="缺少 message_ids 参数")
    
    message_ids = request_data['message_ids']
    
    if not isinstance(message_ids, list):
        raise HTTPException(status_code=400, detail="message_ids 必须是数组")
    
    if len(message_ids) == 0:
        raise HTTPException(status_code=400, detail="message_ids 不能为空")
    
    if len(message_ids) > 100:
        raise HTTPException(status_code=400, detail="一次最多查询 100 个 message_id")
    
    results = []
    found_count = 0
    processing_count = 0
    not_found_count = 0
    
    try:
        # 优先从 Redis 批量获取结果（避免遍历队列，提高性能，适合轮询场景）
        redis_client = RedisClient()
        remaining_ids = set(message_ids)
        
        # 先从 Redis 获取所有可用的结果
        for msg_id in list(remaining_ids):
            cached_result = redis_client.get_result(msg_id)
            if cached_result:
                results.append(cached_result)
                remaining_ids.remove(msg_id)
                found_count += 1
                logger.info("batch_result_found_in_redis", message_id=msg_id)
        
        # 如果 Redis 中已经找到所有结果，直接返回
        if not remaining_ids:
            logger.info("batch_all_results_found_in_redis", total=len(message_ids))
            return {
                "results": results,
                "found": found_count,
                "processing": 0,
                "not_found": 0,
                "total": len(message_ids)
            }
        
        # Redis 中没有的，尝试从队列获取
        import pika
        
        # 连接到 RabbitMQ
        credentials = pika.PlainCredentials(settings.mq_user, settings.mq_password)
        parameters = pika.ConnectionParameters(
            host=settings.mq_host,
            port=settings.mq_port,
            credentials=credentials,
            heartbeat=60
        )
        
        connection = None
        channel = None
        
        try:
            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()
            
            # 声明结果队列
            channel.queue_declare(
                queue=settings.mq_result_queue,
                durable=True,
                passive=True
            )
            
            # 获取队列中的所有消息（最多检查 200 条）
            max_checks = min(200, len(remaining_ids) * 2)
            checked = 0
            temp_messages = []  # 暂存不匹配的消息
            
            while checked < max_checks and remaining_ids:
                method_frame, header_frame, body = channel.basic_get(
                    queue=settings.mq_result_queue,
                    auto_ack=False
                )
                
                if not method_frame:
                    # 队列为空
                    break
                
                try:
                    message = json.loads(body.decode('utf-8'))
                    msg_id = message.get('message_id')
                    
                    if msg_id in remaining_ids:
                        # 找到匹配的消息，先保存到 Redis，再ACK并添加到结果
                        try:
                            redis_client.save_result(msg_id, message, ttl=86400 * 7)  # 保存7天
                        except Exception as e:
                            logger.warning("batch_save_result_to_redis_failed", message_id=msg_id, error=str(e))
                        
                        channel.basic_ack(delivery_tag=method_frame.delivery_tag)
                        results.append(message)
                        remaining_ids.remove(msg_id)
                        found_count += 1
                        logger.info("batch_result_found_in_queue", message_id=msg_id)
                    else:
                        # 不匹配，暂存消息稍后放回
                        temp_messages.append((method_frame.delivery_tag, message))
                        
                except json.JSONDecodeError as e:
                    logger.error("batch_invalid_message", error=str(e))
                    # 拒绝无效消息
                    channel.basic_nack(
                        delivery_tag=method_frame.delivery_tag,
                        requeue=False
                    )
                
                checked += 1
            
            # 将不匹配的消息放回队列
            for delivery_tag, _ in temp_messages:
                channel.basic_nack(delivery_tag=delivery_tag, requeue=True)
            
            # 检查剩余的 message_id 的处理状态
            if remaining_ids:
                try:
                    for msg_id in remaining_ids:
                        is_processed = redis_client.is_message_processed(msg_id)
                        
                        if is_processed:
                            # 已处理但结果不在队列和Redis中（可能已被取走或过期）
                            results.append({
                                "message_id": msg_id,
                                "success": False,
                                "message": "结果已被取走或已过期",
                                "status": "processed_no_result",
                                "data": {}
                            })
                            not_found_count += 1
                        else:
                            # 还在处理中
                            results.append({
                                "message_id": msg_id,
                                "success": False,
                                "message": "任务正在处理中",
                                "status": "processing",
                                "data": {}
                            })
                            processing_count += 1
                except Exception as redis_error:
                    logger.error("batch_redis_check_failed", error=str(redis_error))
                    # Redis 检查失败，标记为未知状态
                    for msg_id in remaining_ids:
                        results.append({
                            "message_id": msg_id,
                            "success": False,
                            "message": "无法确定任务状态",
                            "status": "unknown",
                            "data": {}
                        })
                        not_found_count += 1
            
        finally:
            if channel and not channel.is_closed:
                channel.close()
            if connection and not connection.is_closed:
                connection.close()
        
        logger.info(
            "batch_result_query_complete",
            total=len(message_ids),
            found=found_count,
            processing=processing_count,
            not_found=not_found_count
        )
        
        return {
            "results": results,
            "found": found_count,
            "processing": processing_count,
            "not_found": not_found_count,
            "total": len(message_ids)
        }
        
    except Exception as e:
        logger.error("batch_result_query_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.post(
    "/messages/clear-all",
    tags=["数据管理"],
    summary="清除所有记录",
    description="""
    清除所有记录，包括：
    - 上传历史记录（Redis）
    - 处理记录（Redis）
    - 结果缓存（Redis）
    - 分布式锁（Redis）
    - 结果队列消息（RabbitMQ）
    - 处理队列消息（RabbitMQ）
    
    **参数**：
    - confirm: 确认清除（必须为 True 才能执行清除）
    
    **注意**：此操作不可恢复，会清除所有数据，请谨慎使用。
    """
)
async def clear_all_records(confirm: bool = False):
    """
    清除所有记录（包括上传文件、Redis记录和MQ结果队列）
    
    Args:
        confirm: 确认清除（必须为True才能执行清除）
        
    Returns:
        dict: 清除结果
    """
    if not confirm:
        raise HTTPException(
            status_code=400,
            detail="请设置 confirm=true 来确认清除操作"
        )
    
    logger.info("clear_all_records_request")
    
    results = {
        "files_deleted": 0,
        "redis_keys_deleted": 0,
        "mq_messages_deleted": 0,
        "mq_processing_deleted": 0,
        "errors": []
    }
    
    try:
        # 1. 清除所有上传历史记录（从 Redis）
        try:
            redis_client = RedisClient()
            message_ids = redis_client.get_all_upload_history_keys()
            
            for message_id in message_ids:
                try:
                    key = f"upload_history:{message_id}"
                    if redis_client.delete(key):
                        results["files_deleted"] += 1
                        logger.info("history_record_deleted_in_clear_all", message_id=message_id)
                except Exception as e:
                    results["errors"].append(f"删除历史记录失败 {message_id}: {str(e)}")
                    logger.error("delete_history_failed_in_clear_all", message_id=message_id, error=str(e))
        except Exception as e:
            results["errors"].append(f"清除历史记录失败: {str(e)}")
            logger.error("clear_history_failed", error=str(e))
        
        # 2. 清除Redis中的所有处理记录和锁记录
        try:
            redis_client = RedisClient()
            deleted_total = 0
            
            # 清除所有 processed:* 模式的key（处理记录）
            pattern1 = "processed:*"
            keys1 = redis_client.client.keys(pattern1)
            if keys1:
                deleted1 = redis_client.client.delete(*keys1)
                deleted_total += deleted1
                logger.info("redis_processed_keys_deleted", count=deleted1, pattern=pattern1)
            
            # 清除所有 lock:resume:* 模式的key（分布式锁）
            pattern2 = "lock:resume:*"
            keys2 = redis_client.client.keys(pattern2)
            if keys2:
                deleted2 = redis_client.client.delete(*keys2)
                deleted_total += deleted2
                logger.info("redis_lock_keys_deleted", count=deleted2, pattern=pattern2)
            
            # 清除所有 upload_history:* 模式的key（上传历史记录）
            pattern3 = "upload_history:*"
            keys3 = redis_client.client.keys(pattern3)
            if keys3:
                deleted3 = redis_client.client.delete(*keys3)
                deleted_total += deleted3
                logger.info("redis_upload_history_keys_deleted", count=deleted3, pattern=pattern3)
            
            # 清除所有 result:* 模式的key（结果缓存）
            pattern4 = "result:*"
            keys4 = redis_client.client.keys(pattern4)
            if keys4:
                deleted4 = redis_client.client.delete(*keys4)
                deleted_total += deleted4
                logger.info("redis_result_keys_deleted", count=deleted4, pattern=pattern4)
            
            results["redis_keys_deleted"] = deleted_total
            if deleted_total == 0:
                logger.info("no_redis_keys_to_delete")
        except Exception as e:
            results["errors"].append(f"清除Redis记录失败: {str(e)}")
            logger.error("clear_redis_failed", error=str(e))
        
        # 3. 清空RabbitMQ队列（结果队列和处理队列）
        try:
            import pika
            credentials = pika.PlainCredentials(settings.mq_user, settings.mq_password)
            parameters = pika.ConnectionParameters(
                host=settings.mq_host,
                port=settings.mq_port,
                credentials=credentials,
                heartbeat=60
            )
            
            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()
            
            # 清空结果队列
            try:
                channel.queue_declare(
                    queue=settings.mq_result_queue,
                    durable=True,
                    passive=True
                )
                purged_result = channel.queue_purge(queue=settings.mq_result_queue)
                results["mq_messages_deleted"] = purged_result.method.message_count
                logger.info("mq_result_queue_purged", queue=settings.mq_result_queue, count=purged_result.method.message_count)
            except Exception as e:
                results["errors"].append(f"清空结果队列失败: {str(e)}")
                logger.error("clear_result_queue_failed", error=str(e))
            
            # 清空处理队列（等待队列）
            try:
                channel.queue_declare(
                    queue=settings.mq_queue,
                    durable=True,
                    passive=True
                )
                purged_processing = channel.queue_purge(queue=settings.mq_queue)
                processing_deleted = purged_processing.method.message_count
                results["mq_processing_deleted"] = processing_deleted
                logger.info("mq_processing_queue_purged", queue=settings.mq_queue, count=processing_deleted)
            except Exception as e:
                results["errors"].append(f"清空处理队列失败: {str(e)}")
                logger.error("clear_processing_queue_failed", error=str(e))
            
            connection.close()
        except Exception as e:
            results["errors"].append(f"清空MQ队列失败: {str(e)}")
            logger.error("clear_mq_queue_failed", error=str(e))
        
        logger.info(
            "clear_all_records_complete",
            files_deleted=results["files_deleted"],
            redis_keys_deleted=results["redis_keys_deleted"],
            mq_messages_deleted=results["mq_messages_deleted"],
            mq_processing_deleted=results.get("mq_processing_deleted", 0),
            errors_count=len(results["errors"])
        )
        
        return {
            "status": "success",
            "message": "清除完成",
            "files_deleted": results["files_deleted"],
            "redis_keys_deleted": results["redis_keys_deleted"],
            "mq_messages_deleted": results["mq_messages_deleted"],
            "mq_processing_deleted": results.get("mq_processing_deleted", 0),
            "errors": results["errors"] if results["errors"] else None
        }
        
    except Exception as e:
        logger.error("clear_all_records_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    import uvicorn
    
    # 检查模板文件
    template_file = Path("templates/index.html")
    if not template_file.exists():
        print("⚠️  模板文件不存在，请确保 templates/index.html 存在")
    
    print("=" * 60)
    print("简历上传处理系统 V2 启动中...")
    print("=" * 60)
    print(f"📱 Web 界面: http://localhost:8080")
    print(f"📚 API 文档: http://localhost:8080/docs")
    print(f"🔗 RabbitMQ: {settings.mq_host}:{settings.mq_port}")
    print(f"💾 Redis: {settings.redis_host}:{settings.redis_port}")
    print("=" * 60)
    
    uvicorn.run(app, host="0.0.0.0", port=8080, log_level="info")

