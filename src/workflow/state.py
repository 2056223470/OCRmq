"""
工作流状态定义
定义简历处理过程中的状态数据结构
"""
from typing import TypedDict, Dict, Any, Optional


class ResumeProcessingState(TypedDict):
    """简历处理状态"""
    
    # 基本信息
    message_id: str                      # 消息 ID
    resume_file_path: str                # 简历文件路径（URL 或临时文件路径）
    callback_url: Optional[str]          # 回调URL（从消息中获取，可选）
    temp_file_path: Optional[str]        # 临时文件路径（用于清理）
    
    # 处理结果
    ocr_text: str                        # OCR 提取的文本
    analysis_result: Dict[str, Any]      # LLM 分析结果
    structured_data: Dict[str, Any]      # 结构化数据
    
    # 状态信息
    status: str                          # 处理状态
    error: Optional[str]                 # 错误信息
    error_type: Optional[str]             # 错误类型（download_failed, ocr_failed, llm_failed）
    
    # 元数据
    worker_id: Optional[str]             # 处理的 Worker ID
    start_time: Optional[float]          # 开始处理时间
    end_time: Optional[float]            # 结束处理时间


# 状态常量
class ProcessingStatus:
    """处理状态常量"""
    PENDING = "pending"                  # 待处理
    DOWNLOADING = "downloading"          # 下载中
    DOWNLOADED = "downloaded"            # 已下载
    OCR_PROCESSING = "ocr_processing"    # OCR 处理中
    OCR_COMPLETED = "ocr_completed"      # OCR 完成
    LLM_PROCESSING = "llm_processing"    # LLM 处理中
    LLM_COMPLETED = "llm_completed"      # LLM 完成
    EXTRACTING = "extracting"            # 提取中
    SENDING = "sending"                  # 发送中
    SUCCESS = "success"                  # 成功
    FAILED = "failed"                    # 失败

