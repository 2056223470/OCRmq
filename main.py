"""
主程序入口 - 重构版
使用模块化的核心类，易于维护和扩展
"""
import asyncio
import signal
import sys
from pathlib import Path
from contextlib import suppress

from src.config import get_settings
from src.utils import setup_logger, get_logger
from src.cache import RedisClient, DistributedLock
from src.mq import MQConsumer
from src.core import (
    ThreadPoolManager,
    QueueMonitor,
    MessageSender,
    WorkflowManager
)

# 内部心跳守护协程，确保长时间处理期间仍然向 RabbitMQ 发送心跳帧
async def _heartbeat_guard(connection, interval: int, message_id: str):
    logger = get_logger(__name__)
    try:
        while True:
            await asyncio.sleep(interval)
            if connection is None or connection.is_closed:
                break
            try:
                # 调用 process_data_events 以驱动底层 I/O，确保心跳正常发送
                connection.process_data_events(time_limit=0)
            except Exception as hb_err:
                logger.warning(
                    "heartbeat_guard_failed",
                    message_id=message_id,
                    error=str(hb_err)
                )
                break
    except asyncio.CancelledError:
        # 任务取消表示处理已结束，静默退出即可
        pass
# 全局变量
consumer = None
thread_pool_manager = None
workflow_manager = None
message_sender = None


def process_message_sync(message: dict) -> dict:
    """
    同步处理消息（在线程池中执行）
    
    Args:
        message: 接收到的消息
        
    Returns:
        dict: 处理结果
    """
    logger = get_logger(__name__)
    settings = get_settings()
    
    message_id = message.get('message_id', 'unknown')
    
    logger.info(
        "thread_processing_message",
        message_id=message_id,
        worker_id=settings.worker_id
    )
    
    try:
        # 在线程中运行异步处理
        logger.info(
            "开始创建事件循环",
            message_id=message_id,
            note="准备运行异步处理函数"
        )
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            logger.info(
                "事件循环已创建，开始运行异步处理",
                message_id=message_id,
                note="调用loop.run_until_complete"
            )
            result = loop.run_until_complete(process_message_async(message))
            logger.info(
                "异步处理完成，准备返回结果",
                message_id=message_id,
                status=result.get('status', 'unknown'),
                has_channel='_channel' in result,
                has_delivery_tag='_delivery_tag' in result,
                result_type=type(result).__name__,
                result_keys=list(result.keys()) if isinstance(result, dict) else None,
                note="结果将触发回调函数"
            )
            logger.info(
                "即将返回结果给Future",
                message_id=message_id,
                note="Future完成时回调函数将被触发"
            )
            return result
        finally:
            logger.info(
                "关闭事件循环",
                message_id=message_id,
                note="异步处理已完成"
            )
            loop.close()
    except Exception as e:
        logger.error(
            "thread_processing_failed",
            message_id=message_id,
            error=str(e),
            error_type=type(e).__name__,
            note="异常发生在process_message_sync中"
        )
        import traceback
        logger.error(
            "thread_processing_failed_traceback",
            message_id=message_id,
            traceback=traceback.format_exc()
        )
        # 确保返回所有必要的字段，以便回调函数能正确处理
        ch = message.get('_channel')
        delivery_tag = message.get('_delivery_tag')
        error_result = {
            'message_id': message_id,
            'status': 'failed',
            'error': str(e),
            '_should_ack': False,  # 失败不ACK，消息保留在队列
            '_channel': ch,
            '_delivery_tag': delivery_tag,
            '_lock_key': None,
            '_lock_id': None
        }
        logger.info(
            "返回错误结果，Future将完成",
            message_id=message_id,
            note="即使发生异常，也要返回结果以确保回调被触发"
        )
        return error_result


async def process_message_async(message: dict) -> dict:
    """
    异步处理消息（在线程内执行）
    
    流程：
    1. 在线程内获取Redis锁（获得唯一处理权，防止其他线程/机器处理）
    2. 处理业务逻辑
    3. 根据处理结果决定是否应该ACK：
       - 成功：释放锁 + 标记应该ACK（从队列移除）
       - 失败/超时：释放锁 + 标记不ACK（消息保留在队列）
    
    注意：消息仍在等待队列中，直到处理成功后才ACK移除
    
    Args:
        message: 接收到的消息（已包含 _channel 和 _delivery_tag）
        
    Returns:
        dict: 处理结果（包含 _should_ack, _channel, _delivery_tag, _lock_key, _lock_id）
    """
    import time
    logger = get_logger(__name__)
    settings = get_settings()
    
    message_id = message.get('message_id', 'unknown')
    ch = message.get('_channel')
    delivery_tag = message.get('_delivery_tag')
    connection = message.get('_connection')
    
    heartbeat_task = None
    heartbeat_interval = max(settings.mq_heartbeat_guard_interval, 0)
    if connection and heartbeat_interval > 0:
        # 创建心跳守护任务，保证长耗时操作期间连接仍保持心跳
        heartbeat_task = asyncio.create_task(
            _heartbeat_guard(connection, heartbeat_interval, message_id)
        )
    
    async def _finish_and_return(payload: dict) -> dict:
        """统一处理结果返回，确保心跳守护被正确取消"""
        if heartbeat_task:
            heartbeat_task.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat_task
        return payload
    
    # 初始化 Redis 客户端
    redis_client = RedisClient()
    lock = DistributedLock(redis_client)
    lock_key = f"lock:resume:{message_id}"
    
    logger.info(
        "在线程内开始处理消息",
        message_id=message_id,
        note="消息仍在等待队列中，将尝试获取Redis锁"
    )
    
    # 优先检查是否已处理过，避免无谓抢锁
    if redis_client.is_message_processed(message_id):
        logger.warning(
            "消息已处理过（幂等性检查）",
            message_id=message_id,
            note="锁前快速校验，直接ACK移除"
        )
        result = {
            'message_id': message_id,
            'status': 'skipped',
            'reason': 'already_processed',
            '_should_ack': True,
            '_channel': ch,
            '_delivery_tag': delivery_tag,
            '_lock_key': lock_key,
            '_lock_id': None
        }
        return await _finish_and_return(result)
    
    # 步骤1: 在线程内获取Redis锁（获得唯一处理权）
    lock_start_time = time.time()
    lock_ttl = 900  # 锁的生存时间：900秒（15分钟）
    
    logger.info(
        "尝试获取Redis锁",
        message_id=message_id,
        lock_key=lock_key,
        lock_ttl=lock_ttl,
        timeout=10
    )
    
    lock_id = lock.acquire(lock_key, timeout=10, lock_ttl=lock_ttl)
    
    if not lock_id:
        # 获取锁失败，说明其他线程/机器正在处理
        logger.warning(
            "⚠️ 获取Redis锁失败",
            message_id=message_id,
            reason="其他线程/机器可能正在处理此消息",
            note="消息将保留在队列中，等待其他线程处理完成"
        )
        return await _finish_and_return({
            'message_id': message_id,
            'status': 'skipped',
            'reason': 'lock_acquisition_failed',
            '_should_ack': False,  # 不ACK，消息保留在队列
            '_channel': ch,
            '_delivery_tag': delivery_tag,
            '_lock_key': lock_key,
            '_lock_id': None
        })
    
    logger.info(
        "✅ Redis锁获取成功（获得唯一处理权）",
        message_id=message_id,
        lock_id=lock_id,
        lock_ttl=lock_ttl,
        note="消息仍在等待队列中，处理完成后才ACK"
    )
    
    processing_success = False
    
    try:
        # 【关键验证】获取锁后，立即验证锁是否仍然由当前持有者拥有
        # 这是为了处理竞态条件：如果两个线程同时获取锁，只有一个能成功
        # 如果锁已经被别人抢走（lock_id 不匹配），应该主动放弃
        if not lock.verify_lock(lock_key, lock_id):
            logger.warning(
                "⚠️ 锁已被其他进程/线程持有，主动放弃处理",
                message_id=message_id,
                lock_key=lock_key,
                lock_id=lock_id,
                note="锁在获取后被抢走，说明其他线程已开始处理，释放当前线程"
            )
            # 主动放弃，不ACK（让其他线程处理）
            return await _finish_and_return({
                'message_id': message_id,
                'status': 'skipped',
                'reason': 'lock_stolen_by_another',
                '_should_ack': False,  # 不ACK，消息保留在队列
                '_channel': ch,
                '_delivery_tag': delivery_tag,
                '_lock_key': lock_key,
                '_lock_id': lock_id  # 虽然持有 lock_id，但锁已被抢走
            })
        
        logger.info(
            "✅ 锁验证通过，确认锁仍然由当前进程持有",
            message_id=message_id,
            lock_id=lock_id,
            note="可以安全地开始处理消息"
        )
        
        # 【关键验证】在处理前再次验证锁（防止在处理过程中锁被抢走）
        if not lock.verify_lock(lock_key, lock_id):
            logger.warning(
                "⚠️ 处理前锁验证失败，锁已被其他进程/线程持有",
                message_id=message_id,
                lock_key=lock_key,
                lock_id=lock_id,
                note="主动放弃处理，释放当前线程"
            )
            return await _finish_and_return({
                'message_id': message_id,
                'status': 'skipped',
                'reason': 'lock_stolen_before_processing',
                '_should_ack': False,  # 不ACK，消息保留在队列
                '_channel': ch,
                '_delivery_tag': delivery_tag,
                '_lock_key': lock_key,
                '_lock_id': lock_id
            })
        
        # 步骤3: 使用工作流管理器执行处理
        global workflow_manager
        result = await workflow_manager.execute(message)
        
        # 防御性检查：确保result不为None
        if result is None:
            logger.error(
                "⚠️ 工作流管理器返回了None",
                message_id=message_id,
                note="工作流执行可能失败，使用默认错误结果"
            )
            result = {
                'message_id': message_id,
                'status': 'failed',
                'error': 'workflow_execute_returned_none',
                'reason': '工作流管理器返回了None'
            }
        
        # 确保result是字典类型
        if not isinstance(result, dict):
            logger.error(
                "⚠️ 工作流管理器返回了非字典类型",
                message_id=message_id,
                result_type=type(result).__name__,
                note="转换为错误结果"
            )
            result = {
                'message_id': message_id,
                'status': 'failed',
                'error': f'workflow_execute_returned_invalid_type_{type(result).__name__}',
                'reason': f'工作流管理器返回了无效类型: {type(result).__name__}'
            }
        
        # 【关键验证】处理完成后，再次验证锁（确保处理结果有效）
        if not lock.verify_lock(lock_key, lock_id):
            logger.warning(
                "⚠️ 处理完成后锁验证失败，锁已被其他进程/线程持有",
                message_id=message_id,
                lock_key=lock_key,
                lock_id=lock_id,
                note="处理结果可能无效，不ACK消息，让其他线程重新处理"
            )
            processing_success = False
            result = {
                'message_id': message_id,
                'status': 'failed',
                'error': 'lock_stolen_during_processing',
                'reason': '处理过程中锁被抢走，结果可能无效'
            }
            # 明确：处理已完成但锁失效，仍应ACK以避免重复风暴
            result['_should_ack'] = True
        
        # 检查处理是否成功
        status = result.get('status', 'unknown')
        processing_success = (status == 'success' or status == 'sending')
        
        # 检查是否超时（锁可能已过期）
        processing_time = time.time() - lock_start_time
        is_timeout = processing_time >= lock_ttl
        
        if is_timeout:
            logger.warning(
                "⚠️ 处理超时（锁已过期）",
                message_id=message_id,
                processing_time=f"{processing_time:.2f}秒",
                lock_ttl=lock_ttl,
                note="锁可能在处理过程中已过期，其他线程可能已获取锁"
            )
            processing_success = False
        
        # 【关键修复】调整顺序：先ACK消息，再推送结果
        # 原因：在Windows环境下，发送结果时创建的新连接可能会影响原始消费连接
        # 导致ACK时连接已关闭。先ACK可以确保在连接仍然有效时完成ACK操作
        
        # 步骤1: 先ACK消息（从等待队列移除）
        # 在发送结果之前ACK，确保连接仍然有效
        ack_success = False
        channel_valid = False
        
        if ch and delivery_tag:
            # 检查channel是否仍然有效
            try:
                # 检查channel和connection的状态
                channel_valid = (
                    hasattr(ch, 'is_closed') and not ch.is_closed and
                    hasattr(ch, 'connection') and ch.connection and
                    hasattr(ch.connection, 'is_closed') and not ch.connection.is_closed
                )
                
                if not channel_valid:
                    logger.warning(
                        "⚠️ Channel已关闭，无法ACK",
                        message_id=message_id,
                        note="Channel在处理过程中已关闭，将在worker线程中处理ACK"
                    )
            except Exception as check_error:
                logger.warning(
                    "检查channel状态时发生异常",
                    message_id=message_id,
                    error=str(check_error),
                    note="将尝试ACK，如果失败将在worker线程中处理"
                )
                # 如果检查失败，仍然尝试ACK
                channel_valid = True
        
        if ch and delivery_tag and channel_valid:
            try:
                # 使用asyncio.to_thread在异步函数中执行同步的ACK操作
                def do_ack():
                    try:
                        # 再次检查channel状态（双重检查）
                        if hasattr(ch, 'is_closed') and ch.is_closed:
                            logger.warning(
                                "ACK前channel已关闭",
                                message_id=message_id,
                                note="Channel在检查后关闭，跳过ACK"
                            )
                            return False
                        
                        ch.basic_ack(delivery_tag=delivery_tag)
                        return True
                    except Exception as e:
                        logger.error(
                            "ack_failed_in_thread",
                            message_id=message_id,
                            error=str(e),
                            error_type=type(e).__name__
                        )
                        return False
                
                ack_success = await asyncio.to_thread(do_ack)
                if ack_success:
                    logger.info(
                        "✅ 消息已ACK（从等待队列移除）",
                        message_id=message_id,
                        note="消息已从等待队列移除，准备推送结果到结果队列"
                    )
                else:
                    logger.warning(
                        "⚠️ ACK失败",
                        message_id=message_id,
                        note="ACK失败，但将继续推送结果，worker线程将尝试ACK"
                    )
            except Exception as ack_error:
                logger.error(
                    "ack_exception",
                    message_id=message_id,
                    error=str(ack_error),
                    error_type=type(ack_error).__name__
                )
        elif ch and delivery_tag and not channel_valid:
            # Channel无效，不尝试ACK，让worker线程处理
            logger.warning(
                "⚠️ Channel无效，跳过ACK",
                message_id=message_id,
                note="Channel已关闭，将在worker线程中处理ACK，继续推送结果"
            )
        
        # 步骤2: 推送结果到结果队列
        # 【优化】使用连接池发送结果，减少高并发时的连接数
        # 在ACK之后发送结果，连接池复用连接，不会影响已完成的ACK
        try:
            global message_sender
            
            # 提取文件格式（从文件路径中推断）
            file_path = message.get('file_path', '')
            file_format = 'pdf'  # 默认为 pdf
            if file_path:
                import os
                ext = os.path.splitext(file_path)[1].lower()
                if ext:
                    file_format = ext.lstrip('.')
            
            # 获取OCR文本（即使失败，如果OCR成功，也要包含）
            ocr_text = result.get('ocr_text')
            # 如果ocr_text是None，说明OCR没有执行或失败了
            # 如果ocr_text不是None，说明OCR执行了，应该传递（即使为空字符串）
            
            # 【优化】使用连接池发送，复用连接，减少连接数
            message_sender.send_result(
                message_id=message_id,
                status=result['status'],
                structured_data=result.get('structured_data', {}),  # 失败时为空字典
                error=result.get('error'),
                error_type=result.get('error_type'),  # 传递错误类型
                ocr_text=ocr_text,  # 传递OCR文本（可能是None、空字符串或实际内容）
                file_format=file_format  # 添加文件格式
            )
            
            logger.info(
                "✅ 结果已推入结果队列",
                message_id=message_id,
                status=result.get('status', 'unknown'),
                ack_success=ack_success,
                note="结果已推入结果队列，ACK状态已确定"
            )
        except Exception as send_error:
            logger.error(
                "⚠️ 推送结果到结果队列失败",
                message_id=message_id,
                error=str(send_error),
                error_type=type(send_error).__name__
            )
            import traceback
            logger.error(
                "推送结果异常详情",
                message_id=message_id,
                traceback=traceback.format_exc()
            )
        
        # 标记消息已处理（设置过期时间）
        try:
            redis_client.mark_message_processed(message_id, ttl=86400)  # 24小时后过期
        except Exception as mark_error:
            logger.warning(
                "标记消息已处理失败（不影响返回结果）",
                message_id=message_id,
                error=str(mark_error)
            )
        
        if processing_success:
            logger.info(
                "✅ 消息处理成功",
                message_id=message_id,
                status=status,
                processing_time=f"{processing_time:.2f}秒",
                ack_success=ack_success,
                note="处理完成，锁将在finally块中释放"
            )
        else:
            # 处理失败或超时
            logger.warning(
                "⚠️ 消息处理失败/超时",
                message_id=message_id,
                status=status,
                processing_time=f"{processing_time:.2f}秒",
                is_timeout=is_timeout,
                ack_success=ack_success,
                note="处理失败，但已推送结果和ACK，锁将在finally块中释放"
            )
        
        # 返回结果
        # 【关键修复】根据ACK状态决定是否标记_already_acked
        # - 如果ACK成功，标记_already_acked=True，worker线程跳过ACK
        # - 如果ACK失败或channel无效，标记_already_acked=False，让worker线程尝试ACK
        #   虽然worker线程可能也会失败，但至少逻辑一致，且结果已发送，不会重复处理
        try:
            # 如果ACK成功，标记为已ACK，worker线程跳过
            # 如果ACK失败或channel无效，标记为未ACK，让worker线程尝试（虽然可能也会失败）
            if ack_success:
                result['_should_ack'] = False  # 已经ACK了，不需要再次ACK
                result['_already_acked'] = True  # 标记已经ACK，consumer回调中不需要再次ACK
            else:
                # ACK失败或channel无效，让worker线程尝试ACK
                result['_should_ack'] = True  # 需要ACK，让worker线程尝试
                result['_already_acked'] = False  # 未ACK，worker线程需要尝试ACK
            
            result['_channel'] = ch
            result['_delivery_tag'] = delivery_tag
            result['_lock_key'] = lock_key
            result['_lock_id'] = lock_id
            result['_processing_time'] = processing_time
            
            logger.info(
                "准备返回处理结果",
                message_id=message_id,
                status=result.get('status', 'unknown'),
                already_acked=ack_success,
                ack_success=ack_success,
                channel_valid=channel_valid if ch else False,
                processing_time=f"{processing_time:.2f}秒",
                note=f"结果已返回，ACK状态: {'成功' if ack_success else '失败/跳过'}，锁将在finally块中释放"
            )
            
            # 确保返回结果（这是触发回调的关键）
            return await _finish_and_return(result)
        except Exception as return_error:
            logger.error(
                "⚠️ 准备返回结果时发生异常",
                message_id=message_id,
                error=str(return_error),
                error_type=type(return_error).__name__,
                note="将返回最小结果以确保回调被触发"
            )
            import traceback
            logger.error(
                "准备返回结果异常详情",
                message_id=message_id,
                traceback=traceback.format_exc()
            )
            # 即使出现异常，也要返回一个基本结果，确保回调被触发
            # 这些变量应该在函数开始时就已经定义
            try:
                fallback_result = {
                    'message_id': message_id,
                    'status': 'failed' if not processing_success else result.get('status', 'success'),
                    'error': str(return_error) if not processing_success else result.get('error'),
                    # 已发送结果或已到达返回路径，防止重复处理造成风暴，这里统一ACK
                    '_should_ack': True,
                    '_channel': ch,
                    '_delivery_tag': delivery_tag,
                    '_lock_key': lock_key,
                    '_lock_id': lock_id,
                    '_processing_time': processing_time
                }
            except NameError:
                # 如果某些变量未定义，使用默认值
                fallback_result = {
                    'message_id': message_id,
                    'status': 'failed',
                    'error': str(return_error),
                    # 在极端异常下仍ACK，避免消息无限重取
                    '_should_ack': True,
                    '_channel': None,
                    '_delivery_tag': None,
                    '_lock_key': None,
                    '_lock_id': None,
                    '_processing_time': 0.0
                }
            logger.warning(
                "返回最小结果以确保回调被触发",
                message_id=message_id,
                result_keys=list(fallback_result.keys())
            )
            return await _finish_and_return(fallback_result)
        
    except Exception as e:
        logger.error(
            "message_processing_exception",
            message_id=message_id,
            error=str(e),
            error_type=type(e).__name__
        )
        processing_success = False
        
        # 即使发生异常，也尝试推结果和ACK，避免消息重复处理
        try:
            # 先推结果
            try:
                # 注意：message_sender 已在函数前面声明为 global（第346行），此处无需重复声明
                file_path = message.get('file_path', '')
                file_format = 'pdf'
                if file_path:
                    import os
                    ext = os.path.splitext(file_path)[1].lower()
                    if ext:
                        file_format = ext.lstrip('.')
                
                message_sender.send_result(
                    message_id=message_id,
                    status='failed',
                    structured_data={},
                    error=str(e),
                    error_type=type(e).__name__,
                    ocr_text=None,
                    file_format=file_format
                )
                logger.info(
                    "✅ 异常情况下结果已推入结果队列",
                    message_id=message_id,
                    note="结果已推入结果队列，开始ACK等待队列"
                )
            except Exception as send_error:
                logger.error(
                    "推送结果失败（异常情况）",
                    message_id=message_id,
                    error=str(send_error)
                )
            
            # 然后ACK
            ack_success = False
            if ch and delivery_tag:
                try:
                    def do_ack():
                        try:
                            ch.basic_ack(delivery_tag=delivery_tag)
                            return True
                        except Exception as e:
                            logger.error(
                                "ack_failed_in_exception",
                                message_id=message_id,
                                error=str(e)
                            )
                            return False
                    
                    ack_success = await asyncio.to_thread(do_ack)
                    if ack_success:
                        logger.info(
                            "✅ 异常情况下消息已ACK",
                            message_id=message_id
                        )
                except Exception as ack_error:
                    logger.error(
                        "ack_exception_in_exception",
                        message_id=message_id,
                        error=str(ack_error)
                    )
        except Exception as cleanup_error:
            logger.error(
                "异常处理中的清理操作失败",
                message_id=message_id,
                error=str(cleanup_error)
            )
        
        return await _finish_and_return({
            'message_id': message_id,
            'status': 'failed',
            'error': str(e),
            '_should_ack': False,  # 已经在上面ACK了
            '_already_acked': True,  # 标记已经ACK
            '_channel': ch,
            '_delivery_tag': delivery_tag,
            '_lock_key': lock_key,
            '_lock_id': lock_id
        })
    
    finally:
        # 步骤4: 释放Redis锁（无论成功还是失败都要释放）
        logger.info(
            "🔄 进入finally块，准备清理资源",
            message_id=message_id,
            note="无论处理成功还是失败，都会进入这里"
        )
        try:
            if lock_id:
                lock_released = lock.release(lock_key, lock_id)
                
                if lock_released:
                    logger.info(
                        "✅ Redis锁已释放",
                        message_id=message_id,
                        lock_key=lock_key,
                        lock_id=lock_id,
                        processing_success=processing_success,
                        note="锁已释放，其他线程可以重新获取"
                    )
                else:
                    logger.warning(
                        "⚠️ Redis锁释放失败（可能已过期）",
                        message_id=message_id,
                        lock_key=lock_key,
                        lock_id=lock_id,
                        reason="锁可能已过期或不存在"
                    )
        except Exception as lock_error:
            logger.error(
                "释放Redis锁时发生异常",
                message_id=message_id,
                lock_key=lock_key,
                error=str(lock_error)
            )


def signal_handler(signum, frame):
    """信号处理器"""
    logger = get_logger(__name__)
    logger.info("received_shutdown_signal", signal=signum)
    
    # 停止消费者
    global consumer, workflow_manager, thread_pool_manager
    
    if consumer:
        consumer.stop_consuming()
    
    if workflow_manager:
        workflow_manager.cleanup()
    
    if thread_pool_manager:
        thread_pool_manager.shutdown()
    
    sys.exit(0)


def main():
    """主函数"""
    # 加载配置
    settings = get_settings()
    
    # 创建必要的目录
    Path(settings.data_dir).mkdir(parents=True, exist_ok=True)
    Path(settings.log_dir).mkdir(parents=True, exist_ok=True)
    Path(settings.data_dir, "downloads").mkdir(parents=True, exist_ok=True)
    
    # 设置日志
    setup_logger(
        log_level=settings.log_level,
        log_dir=settings.log_dir,
        worker_id=settings.worker_id
    )
    
    logger = get_logger(__name__)
    
    logger.info(
        "starting_resume_processor_refactored",
        worker_id=settings.worker_id,
        max_workers=settings.max_workers
    )
    
    # 注册信号处理器
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        # 1. 测试 Redis 连接
        try:
            redis_client = RedisClient()
            if redis_client.ping():
                logger.info("redis_connection_ok")
            else:
                logger.warning("redis_connection_failed_but_continue")
        except Exception as e:
            logger.warning("redis_not_available_continue_anyway", error=str(e))
        
        # 2. 初始化核心组件
        global thread_pool_manager, workflow_manager, message_sender
        
        # 线程池管理器
        thread_pool_manager = ThreadPoolManager(
            max_workers=settings.max_workers,
            thread_name_prefix="MessageProcessor"
        )
        logger.info("thread_pool_manager_created")
        
        # 工作流管理器
        workflow_manager = WorkflowManager()
        workflow_manager.initialize()
        logger.info("workflow_manager_initialized")
        
        # 消息发送器（使用连接池，减少高并发时的连接数）
        # 连接池参数从配置文件读取
        message_sender = MessageSender(use_pool=True)
        logger.info(
            "message_sender_created_with_pool",
            max_connections=settings.mq_connection_pool_max_connections
        )
        
        # 3. 创建并启动消费者
        global consumer
        consumer = MQConsumer(
            message_handler=process_message_sync,
            max_workers=settings.max_workers
        )
        
        logger.info("all_components_initialized")
        logger.info("=" * 60)
        logger.info("系统组件:")
        logger.info(f"  - 线程池管理器: {settings.max_workers} 个线程")
        logger.info(f"  - 工作流管理器: LangGraph 5 节点")
        logger.info(f"  - 消息发送器: 结果队列发送")
        logger.info(f"  - 队列监听: {settings.mq_queue}")
        logger.info("=" * 60)
        
        with consumer:
            logger.info("resume_processor_started")
            consumer.start_consuming()
        
    except KeyboardInterrupt:
        logger.info("service_interrupted_by_user")
    except Exception as e:
        logger.error("service_error", error=str(e))
        import traceback
        traceback.print_exc()
        sys.exit(1)
    finally:
        logger.info("service_shutdown")
        if workflow_manager:
            workflow_manager.cleanup()
        if thread_pool_manager:
            thread_pool_manager.shutdown()
        # 关闭连接池
        try:
            from src.mq.connection_pool import close_connection_pool
            close_connection_pool()
            logger.info("connection_pool_closed")
        except Exception as e:
            logger.warning("close_connection_pool_failed", error=str(e))


if __name__ == '__main__':
    main()

