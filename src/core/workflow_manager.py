"""
工作流管理器
负责管理 LangGraph 工作流的创建、执行和生命周期
"""
from typing import Dict, Any, Optional
from ..workflow import create_resume_processing_workflow, ResumeProcessingState
from ..utils import get_logger

logger = get_logger(__name__)


class WorkflowManager:
    """工作流管理器类"""
    
    def __init__(self):
        """初始化工作流管理器"""
        self.workflow_app = None
        self.workflow_nodes = None
        self._initialized = False
        
        logger.info("workflow_manager_created")
    
    def initialize(self):
        """
        初始化工作流
        
        创建 LangGraph 工作流实例
        """
        if self._initialized:
            logger.warning("workflow_already_initialized")
            return
        
        logger.info("initializing_workflow")
        
        self.workflow_app, self.workflow_nodes = create_resume_processing_workflow()
        self._initialized = True
        
        logger.info("workflow_initialized")
    
    async def execute(
        self,
        message: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        执行工作流处理消息
        
        Args:
            message: 消息数据
            
        Returns:
            dict: 处理结果
        """
        if not self._initialized:
            raise RuntimeError("Workflow not initialized. Call initialize() first.")
        
        message_id = message.get('message_id', 'unknown')
        
        logger.info(
            "workflow_execution_start",
            message_id=message_id
        )
        
        # 创建初始状态
        # 将消息中的 callback_url 也传递到状态中（用于后续回调）
        initial_state = ResumeProcessingState(
            message_id=message_id,
            resume_file_path=message.get('file_path', ''),
            ocr_text='',
            analysis_result={},
            structured_data={},
            status='pending',
            error=None,
            error_type=None,  # 错误类型，将在失败时设置
            worker_id=None,
            start_time=None,
            end_time=None,
            callback_url=message.get('callback_url', ''),  # 从消息中获取回调URL
            temp_file_path=None  # 临时文件路径，将在 download_resume_node 中设置
        )
        
        # 执行工作流
        final_state = None
        try:
            final_state = await self.workflow_app.ainvoke(initial_state)
            
            logger.info(
                "workflow_execution_complete",
                message_id=message_id,
                status=final_state.get('status', 'unknown')
            )
            
            # 获取 OCR 文本（即使失败，如果 OCR 成功，也要包含）
            # 注意：如果LLM失败，state['ocr_text']应该还在，因为LLM失败时不清除ocr_text
            ocr_text = final_state.get('ocr_text')  # 不使用默认值，保持None以便判断
            status = final_state.get('status', 'unknown')
            error_type = final_state.get('error_type')
            
            # 如果error_type是'llm_failed'，说明OCR成功了，ocr_text应该存在
            # 如果ocr_text是None，可能是OCR没有执行或失败了
            if error_type == 'llm_failed' and ocr_text is None:
                logger.warning(
                    "ocr_text_missing_for_llm_failed",
                    message_id=message_id,
                    note="LLM失败但ocr_text为None，可能OCR没有执行或状态丢失"
                )
            
            logger.info(
                "workflow_result_prepared",
                message_id=message_id,
                status=status,
                has_ocr_text=ocr_text is not None,
                ocr_text_length=len(ocr_text) if ocr_text else 0,
                has_error=bool(final_state.get('error')),
                error_type=error_type
            )
            
            return {
                'message_id': message_id,
                'status': status,
                'structured_data': final_state.get('structured_data', {}),
                'error': final_state.get('error'),
                'error_type': error_type,  # 添加错误类型
                'ocr_text': ocr_text if ocr_text is not None else ''  # 如果None则返回空字符串，确保传递
            }
        finally:
            # 确保临时文件被清理（即使工作流失败）
            # 从 final_state 获取（如果工作流执行了）或从 initial_state 获取
            temp_file_path = None
            if final_state:
                temp_file_path = final_state.get('temp_file_path')
            if not temp_file_path:
                temp_file_path = initial_state.get('temp_file_path')
            
            if temp_file_path:
                try:
                    from pathlib import Path
                    temp_path = Path(temp_file_path)
                    if temp_path.exists():
                        temp_path.unlink()
                        logger.info(
                            "temp_file_cleaned_in_finally",
                            message_id=message_id,
                            path=temp_file_path
                        )
                except Exception as e:
                    logger.warning(
                        "temp_file_cleanup_failed_in_finally",
                        message_id=message_id,
                        path=temp_file_path,
                        error=str(e)
                    )
    
    def get_stats(self) -> Dict[str, Any]:
        """
        获取工作流统计信息
        
        Returns:
            dict: 统计信息
        """
        return {
            "initialized": self._initialized,
            "has_workflow_app": self.workflow_app is not None,
            "has_workflow_nodes": self.workflow_nodes is not None
        }
    
    def cleanup(self):
        """清理工作流资源"""
        logger.info("cleaning_up_workflow")
        
        if self.workflow_nodes:
            self.workflow_nodes.cleanup()
        
        self._initialized = False
        
        logger.info("workflow_cleanup_complete")
    
    def __enter__(self):
        """上下文管理器入口"""
        self.initialize()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器退出"""
        self.cleanup()

