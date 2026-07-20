"""
工作流节点定义
定义简历处理工作流的各个节点
"""
import asyncio
import time
from datetime import datetime
from pathlib import Path
# OCR和LLM都不再需要ThreadPoolExecutor，OCR直接在线程中执行，LLM使用异步+Semaphore
from typing import Dict, Any, Optional

import requests

from .state import ResumeProcessingState, ProcessingStatus
from ..processors import OCRProcessor, LLMProcessor
from ..config import get_settings
from ..utils import get_logger

logger = get_logger(__name__)


class WorkflowNodes:
    """工作流节点类"""
    
    def __init__(self):
        """初始化工作流节点"""
        settings = get_settings()
        
        # 初始化处理器
        self.ocr_processor = OCRProcessor()
        self.llm_processor = LLMProcessor()
        
        # OCR不需要线程池，因为效率很高，直接在线程中同步执行即可
        # LLM使用Semaphore控制并发数（在LLMProcessor中实现）
        
        self.worker_id = settings.worker_id
        
        logger.info(
            "workflow_nodes_initialized",
            worker_id=self.worker_id,
            llm_max_workers=settings.llm_max_workers,
            note="OCR直接在线程中执行，LLM使用Semaphore控制并发"
        )
    
    async def download_resume_node(
        self,
        state: ResumeProcessingState
    ) -> ResumeProcessingState:
        """
        节点 1: 下载简历文件（从 URL 下载到临时文件，不永久保存）
        
        Args:
            state: 当前状态
            
        Returns:
            ResumeProcessingState: 更新后的状态
        """
        import tempfile
        import mimetypes
        
        logger.info(
            "node_download_start",
            message_id=state['message_id'],
            worker_id=self.worker_id,
            file_path=state['resume_file_path']
        )
        
        state['status'] = ProcessingStatus.DOWNLOADING
        state['worker_id'] = self.worker_id
        state['start_time'] = time.time()
        temp_file_path = None
        
        try:
            file_path_str = state['resume_file_path']
            
            # 检查是否是 URL
            if file_path_str.startswith('http://') or file_path_str.startswith('https://'):
                # 修复 URL 格式（将反斜杠替换为正斜杠）
                file_path_str = file_path_str.replace('\\', '/')
                
                logger.info(
                    "downloading_from_url",
                    message_id=state['message_id'],
                    url=file_path_str
                )
                
                # 下载文件
                response = requests.get(file_path_str, timeout=60, stream=True)
                response.raise_for_status()
                
                # 检查 Content-Type
                content_type = response.headers.get('Content-Type', '')
                logger.info(
                    "url_response_headers",
                    message_id=state['message_id'],
                    content_type=content_type,
                    content_length=response.headers.get('Content-Length', 'unknown')
                )
                
                # 从 URL 或 Content-Type 推断文件扩展名
                ext = Path(file_path_str).suffix
                if not ext:
                    # 尝试从 Content-Type 推断
                    guessed_ext = mimetypes.guess_extension(content_type.split(';')[0].strip())
                    ext = guessed_ext or '.pdf'
                
                # 创建临时文件（自动清理）
                temp_file = tempfile.NamedTemporaryFile(
                    mode='wb',
                    suffix=ext,
                    delete=False,  # 不自动删除，我们手动管理
                    prefix=f"resume_{state['message_id']}_"
                )
                temp_file_path = temp_file.name
                
                # 写入临时文件
                file_size = 0
                for chunk in response.iter_content(chunk_size=8192):
                    if chunk:
                        temp_file.write(chunk)
                        file_size += len(chunk)
                
                temp_file.close()
                
                # 验证文件格式（检查文件头）
                if not self._validate_file_format(temp_file_path, ext):
                    raise ValueError(f"文件格式验证失败: {ext}")
                
                # 更新状态
                state['resume_file_path'] = temp_file_path
                state['temp_file_path'] = temp_file_path  # 保存临时文件路径，用于后续清理
                
                logger.info(
                    "url_download_success",
                    message_id=state['message_id'],
                    url=file_path_str,
                    temp_file_path=temp_file_path,
                    file_size=file_size,
                    content_type=content_type
                )
            else:
                # 本地文件路径（兼容旧模式，但建议使用 URL）
                file_path = Path(file_path_str)
                
                if not file_path.exists():
                    logger.error(
                        "local_file_not_found",
                        message_id=state['message_id'],
                        file_path=str(file_path)
                    )
                    raise FileNotFoundError(f"Resume file not found: {file_path}")
                
                logger.info(
                    "local_file_verified",
                    message_id=state['message_id'],
                    file_path=str(file_path),
                    file_size=file_path.stat().st_size
                )
                # 本地文件不需要临时文件标记
                state['temp_file_path'] = None
            
            state['status'] = ProcessingStatus.DOWNLOADED
            
            logger.info(
                "node_download_success",
                message_id=state['message_id'],
                final_path=state['resume_file_path']
            )
            
        except requests.exceptions.RequestException as e:
            error_msg = f"URL download failed: {str(e)}"
            logger.error(
                "node_download_url_failed",
                message_id=state['message_id'],
                url=state['resume_file_path'],
                error=error_msg
            )
            # 清理临时文件
            if temp_file_path and Path(temp_file_path).exists():
                try:
                    Path(temp_file_path).unlink()
                    logger.info("temp_file_cleaned_on_error", path=temp_file_path)
                except:
                    pass
            state['error'] = error_msg
            state['error_type'] = 'download_failed'  # 标记错误类型
            state['status'] = ProcessingStatus.FAILED
            
        except Exception as e:
            error_msg = f"Download failed: {str(e)}"
            logger.error(
                "node_download_failed",
                message_id=state['message_id'],
                error=error_msg
            )
            # 清理临时文件
            if temp_file_path and Path(temp_file_path).exists():
                try:
                    Path(temp_file_path).unlink()
                    logger.info("temp_file_cleaned_on_error", path=temp_file_path)
                except:
                    pass
            state['error'] = error_msg
            state['error_type'] = 'download_failed'  # 标记错误类型
            state['status'] = ProcessingStatus.FAILED
        
        return state
    
    def _validate_file_format(self, file_path: str, expected_ext: str) -> bool:
        """
        验证文件格式（检查文件头）
        
        Args:
            file_path: 文件路径
            expected_ext: 期望的扩展名
            
        Returns:
            bool: 格式是否有效
        """
        try:
            with open(file_path, 'rb') as f:
                header = f.read(16)
            
            # PDF 文件头: %PDF
            if expected_ext.lower() == '.pdf':
                return header.startswith(b'%PDF')
            
            # 图片文件头
            if expected_ext.lower() in ['.jpg', '.jpeg']:
                return header.startswith(b'\xff\xd8\xff')
            
            if expected_ext.lower() == '.png':
                return header.startswith(b'\x89PNG\r\n\x1a\n')
            
            if expected_ext.lower() == '.gif':
                return header.startswith(b'GIF89a') or header.startswith(b'GIF87a')
            
            # 其他格式暂时通过
            return True
            
        except Exception as e:
            logger.warning("file_format_validation_failed", error=str(e))
            return True  # 验证失败时默认通过
    
    async def ocr_processing_node(
        self,
        state: ResumeProcessingState
    ) -> ResumeProcessingState:
        """
        节点 2: OCR 处理
        
        Args:
            state: 当前状态
            
        Returns:
            ResumeProcessingState: 更新后的状态
        """
        if state['status'] == ProcessingStatus.FAILED:
            return state
        
        logger.info(
            "node_ocr_start",
            message_id=state['message_id']
        )
        
        state['status'] = ProcessingStatus.OCR_PROCESSING
        
        try:
            # OCR直接在线程中同步执行（效率很高，不会阻塞）
            # 使用run_in_executor确保不阻塞事件循环，但不限制并发数
            loop = asyncio.get_event_loop()
            ocr_text = await loop.run_in_executor(
                None,  # 使用默认线程池，不限制并发
                self.ocr_processor.extract_text,
                state['resume_file_path']
            )
            
            state['ocr_text'] = ocr_text
            state['status'] = ProcessingStatus.OCR_COMPLETED
            
            logger.info(
                "node_ocr_success",
                message_id=state['message_id'],
                text_length=len(ocr_text)
            )
            
        except Exception as e:
            error_msg = f"OCR processing failed: {str(e)}"
            logger.error(
                "node_ocr_failed",
                message_id=state['message_id'],
                error=error_msg
            )
            state['error'] = error_msg
            state['error_type'] = 'ocr_failed'  # 标记错误类型
            state['status'] = ProcessingStatus.FAILED
        
        return state
    
    async def llm_analysis_node(self, state: ResumeProcessingState):
        """
        单次调用大模型：直接携带OCR文本与统一提示，返回结构化结果
        使用会话管理器实现FIFO等待队列，确保不超过最大并发限制
        """
        if state['status'] == ProcessingStatus.FAILED:
            return state
        
        try:
            # 使用会话管理器，如果会话已满会自动加入等待队列
            # 会话释放时会自动从等待队列中按FIFO顺序取下一个任务
            analysis_result = await self.llm_processor.analyze_resume(
                resume_text=state['ocr_text'],  # 直接传入OCR文本，由处理器携带统一提示与JSON约束
                message_id=state.get('message_id', 'unknown')  # 传递message_id用于会话管理
            )
            
            state['analysis_result'] = analysis_result
            state['status'] = ProcessingStatus.LLM_COMPLETED
            
            logger.info(
                "node_llm_success",
                message_id=state['message_id']
            )
            
        except Exception as e:
            error_msg = f"LLM analysis failed: {str(e)}"
            logger.error(
                "node_llm_failed",
                message_id=state['message_id'],
                error=error_msg
            )
            state['error'] = error_msg
            state['error_type'] = 'llm_failed'
            state['status'] = ProcessingStatus.FAILED
        
        return state
    
    async def structure_extraction_node(
        self,
        state: ResumeProcessingState
    ) -> ResumeProcessingState:
        """
        节点 4: 结构化数据提取
        
        Args:
            state: 当前状态
            
        Returns:
            ResumeProcessingState: 更新后的状态
        """
        if state['status'] == ProcessingStatus.FAILED:
            return state
        
        logger.info(
            "node_extraction_start",
            message_id=state['message_id']
        )
        
        state['status'] = ProcessingStatus.EXTRACTING
        
        try:
            # 提取结构化数据
            structured_data = self.llm_processor.extract_structured_data(
                state['analysis_result']
            )
            
            state['structured_data'] = structured_data
            state['status'] = ProcessingStatus.SUCCESS
            state['end_time'] = time.time()
            
            # 计算处理时长
            if state.get('start_time'):
                duration = state['end_time'] - state['start_time']
                logger.info(
                    "node_extraction_success",
                    message_id=state['message_id'],
                    duration=f"{duration:.2f}s"
                )
            
        except Exception as e:
            error_msg = f"Structure extraction failed: {str(e)}"
            logger.error(
                "node_extraction_failed",
                message_id=state['message_id'],
                error=error_msg
            )
            state['error'] = error_msg
            state['status'] = ProcessingStatus.FAILED
            state['end_time'] = time.time()
        
        return state
    
    async def send_result_node(
        self,
        state: ResumeProcessingState
    ) -> ResumeProcessingState:
        """
        节点 5: 发送结果 - HTTP 回调方式
        
        Args:
            state: 当前状态
            
        Returns:
            ResumeProcessingState: 更新后的状态
        """
        logger.info(
            "node_send_start",
            message_id=state['message_id'],
            status=state['status']
        )
        
        # 清理临时文件（如果存在）
        temp_file_path = state.get('temp_file_path')
        if temp_file_path:
            try:
                temp_path = Path(temp_file_path)
                if temp_path.exists():
                    temp_path.unlink()
                    logger.info(
                        "temp_file_cleaned",
                        message_id=state['message_id'],
                        path=temp_file_path
                    )
            except Exception as e:
                logger.warning(
                    "temp_file_cleanup_failed",
                    message_id=state['message_id'],
                    path=temp_file_path,
                    error=str(e)
                )
        
        # 标记状态为发送中
        # 注意：实际的结果发送由 main.py 中的 process_message_async 在工作流完成后执行
        # 这里只是标记状态，不执行实际的发送操作（已移除callback回调机制）
        state['status'] = ProcessingStatus.SENDING
        
        logger.info(
            "node_send_success",
            message_id=state['message_id'],
            note="结果将由主流程发送到结果队列"
        )
        
        return state
    
    def cleanup(self):
        """清理资源"""
        logger.info("cleaning_up_workflow_nodes")
        # OCR不再使用线程池，无需关闭
        # LLM使用Semaphore，无需关闭
        logger.info("workflow_nodes_cleanup_complete")

