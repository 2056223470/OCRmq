"""
工作流图构建
使用 LangGraph 构建简历处理工作流
"""
from langgraph.graph import StateGraph, END

from .state import ResumeProcessingState
from .nodes import WorkflowNodes
from ..utils import get_logger

logger = get_logger(__name__)


def create_resume_processing_workflow():
    """
    创建简历处理工作流
    
    Returns:
        编译后的工作流应用
    """
    logger.info("creating_workflow")
    
    # 初始化工作流节点
    nodes = WorkflowNodes()
    
    # 创建状态图
    workflow = StateGraph(ResumeProcessingState)
    
    # 添加节点
    workflow.add_node("download_resume", nodes.download_resume_node)
    workflow.add_node("ocr_processing", nodes.ocr_processing_node)
    workflow.add_node("llm_analysis", nodes.llm_analysis_node)
    workflow.add_node("structure_extraction", nodes.structure_extraction_node)
    workflow.add_node("send_result", nodes.send_result_node)
    
    # 设置入口点
    workflow.set_entry_point("download_resume")
    
    # 定义边（工作流路径）
    workflow.add_edge("download_resume", "ocr_processing")
    workflow.add_edge("ocr_processing", "llm_analysis")
    workflow.add_edge("llm_analysis", "structure_extraction")
    workflow.add_edge("structure_extraction", "send_result")
    workflow.add_edge("send_result", END)
    
    # 编译工作流
    app = workflow.compile()
    
    logger.info("workflow_created")
    
    return app, nodes

