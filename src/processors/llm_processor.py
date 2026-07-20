"""
LLM 处理器
使用 OpenAI GPT-4 进行简历分析
使用统一的 RESUME_SCHEMA_PROMPT 进行一步解析
支持异步并发调用，使用会话管理器实现FIFO等待队列
"""
import json
import asyncio
from typing import Dict, Any, Optional
from openai import AsyncOpenAI
import httpx

from ..config import get_settings
from ..utils import get_logger, retry_on_exception
from .prompts import RESUME_SCHEMA_PROMPT
from .llm_session_manager import LLMSessionManager

logger = get_logger(__name__)


class LLMProcessor:
    """LLM 处理器类（支持异步并发，使用会话管理器实现FIFO等待队列）"""
    
    def __init__(self):
        """初始化 LLM 处理器"""
        settings = get_settings()
        
        logger.info(
            "initializing_llm",
            model=settings.openai_model,
            base_url=settings.openai_base_url,
            llm_max_workers=settings.llm_max_workers
        )
        
        # 使用异步客户端以支持真正的并发
        api_key = settings.openai_api_key or "placeholder-key"
        if not settings.openai_api_key:
            logger.warning(
                "llm_api_key_missing",
                note="使用占位 api_key 以兼容无鉴权的推理服务"
            )

        # 检查 base_url 是否包含自定义路径（如 /v1/models）
        # 如果 base_url 以 /v1/models 结尾，使用自定义端点
        self.use_custom_endpoint = settings.openai_base_url.endswith('/v1/models')
        
        if self.use_custom_endpoint:
            # 使用自定义端点，需要手动构建 URL
            # base_url 应该是完整路径，如 http://127.0.0.1:8000/v1/models
            self.base_url = settings.openai_base_url
            self.api_key = api_key
            self.client = None  # 不使用 AsyncOpenAI 客户端
        else:
            # 使用标准 OpenAI 格式
            self.client = AsyncOpenAI(
                api_key=api_key,
                base_url=settings.openai_base_url
            )
            self.base_url = settings.openai_base_url
        
        self.model = settings.openai_model
        
        # 初始化会话管理器（单例模式）
        self.session_manager = LLMSessionManager()
        
        logger.info("llm_initialized")
    
    @retry_on_exception(max_attempts=3, wait_min=2, wait_max=10)
    async def analyze_resume(self, resume_text: str, message_id: Optional[str] = None) -> Dict[str, Any]:
        """
        分析简历内容（使用 RESUME_SCHEMA_PROMPT 一步解析）
        使用会话管理器实现FIFO等待队列，确保不超过最大并发限制
        
        Args:
            resume_text: 简历文本内容
            message_id: 消息ID（用于日志和会话管理）
            
        Returns:
            Dict[str, Any]: 符合 RESUME_SCHEMA_PROMPT 的结构化数据
            
        Raises:
            Exception: 处理失败时抛出异常
        """
        message_id = message_id or "unknown"
        logger.info("llm_analysis_start", text_length=len(resume_text), message_id=message_id)
        
        # 获取会话（如果已满，会自动加入等待队列）
        session_id = await self.session_manager.acquire_session(
            message_id=message_id,
            resume_text=resume_text
        )
        
        # 如果会话在等待队列中，等待其变为活跃状态
        async with self.session_manager._get_lock():
            session = self.session_manager.get_session(session_id)
            is_in_waiting = session and session.session_id not in self.session_manager._active_sessions
        
        session = None  # 提前定义，避免后续引用未赋值
        if is_in_waiting:
            # 会话在等待队列中，等待其被提升为活跃会话
            stats_before = self.session_manager.get_stats()
            logger.info(
                "llm_session_waiting_in_queue",
                session_id=session_id,
                message_id=message_id,
                position_in_queue=stats_before["waiting_queue_size"],
                active_sessions=stats_before["active_sessions"]
            )
            # 等待会话变为活跃（通过轮询检查），返回最新的活跃session_id
            active_session_id = await self.session_manager.wait_for_session(
                session_id=session_id,
                message_id=message_id,
                timeout=None
            )
            if not active_session_id:
                raise RuntimeError(f"会话 {session_id} 等待超时或失败")
            # 如果会话ID被更新，使用新的活跃session_id
            session_id = active_session_id
            # 重新获取会话信息（在锁内确保可见性）
            async with self.session_manager._get_lock():
                session = self.session_manager.get_session(session_id)
        
        # 确保会话现在是活跃的
        async with self.session_manager._get_lock():
            if session is None:
                session = self.session_manager.get_session(session_id)
            if session is None or session.session_id not in self.session_manager._active_sessions:
                raise RuntimeError(f"会话 {session_id} 未能成功激活")
        
        stats = self.session_manager.get_stats()
        logger.info(
            "llm_session_active",
            session_id=session_id,
            message_id=message_id,
            active_sessions=stats["active_sessions"],
            waiting_queue_size=stats["waiting_queue_size"],
            note="会话已激活，开始LLM调用"
        )
        
        try:
            # 调用 OpenAI API（异步调用，支持真正的并发）
            if self.use_custom_endpoint:
                # 使用自定义端点（如 /v1/models），直接发送 HTTP 请求
                async with httpx.AsyncClient(timeout=120.0) as client:
                    headers = {}
                    if self.api_key and self.api_key != "placeholder-key":
                        headers["Authorization"] = f"Bearer {self.api_key}"
                    
                    payload = {
                        "model": self.model,
                        "messages": [
                            {"role": "system", "content": RESUME_SCHEMA_PROMPT},
                            {
                                "role": "user",
                                "content": (
                                    "以下是OCR识别后的简历全文，请严格按照系统提示词提供的JSON Schema返回结果，"
                                    "禁止输出任何多余文本或解释：\n\n"
                                    f"{resume_text}"
                                )
                            }
                        ],
                        "response_format": {"type": "json_object"},
                        "temperature": 0.1,
                        "max_tokens": 8000,
                        "top_p": 0.9
                    }
                    
                    logger.info(
                        "llm_custom_endpoint_request",
                        url=self.base_url,
                        model=self.model,
                        message_id=message_id
                    )
                    
                    response = await client.post(
                        self.base_url,
                        json=payload,
                        headers=headers
                    )
                    response.raise_for_status()
                    response_data = response.json()
                    
                    # 解析响应（兼容 OpenAI 格式）
                    if "choices" in response_data and len(response_data["choices"]) > 0:
                        result_text = response_data["choices"][0]["message"]["content"]
                        # 模拟 usage 信息（如果响应中没有）
                        usage = response_data.get("usage", {})
                        tokens_used = usage.get("total_tokens", 0)
                    else:
                        raise ValueError("响应格式不正确：缺少 choices 字段")
            else:
                # 使用标准 AsyncOpenAI 客户端
                response = await self.client.chat.completions.create(
                    model=self.model,
                    messages=[
                        {"role": "system", "content": RESUME_SCHEMA_PROMPT},
                        {
                            "role": "user",
                            "content": (
                                "以下是OCR识别后的简历全文，请严格按照系统提示词提供的JSON Schema返回结果，"
                                "禁止输出任何多余文本或解释：\n\n"
                                f"{resume_text}"
                            )
                        }
                    ],
                    response_format={"type": "json_object"},
                    temperature=0.1,
                    max_tokens=8000,
                    top_p=0.9
                )
                
                # 解析JSON结果（解析失败直接抛出异常，由重试机制处理）
                result_text = response.choices[0].message.content
                tokens_used = response.usage.total_tokens
            try:
                parsed = json.loads(result_text)
            except json.JSONDecodeError as e:
                logger.error(
                    "llm_result_parse_failed",
                    error=str(e),
                    response_preview=result_text[:500],
                    session_id=session_id,
                    message_id=message_id
                )
                raise ValueError(f"invalid_json_response: {e}")
            
            # 验证并补全结构
            structured = self._validate_result_structure(parsed)
            
            work_items = structured.get("work") or []
            project_items = structured.get("project") or []
            
            # 如果工作与项目均为空，视为模型未正确提取，触发重试
            if not work_items and not project_items:
                logger.warning(
                    "llm_result_missing_core_sections",
                    reason="work_and_project_empty",
                    session_id=session_id,
                    message_id=message_id,
                    note="触发重试，最多三次"
                )
                raise ValueError("empty_work_and_project")
            
            stats_after = self.session_manager.get_stats()
            logger.info(
                "llm_analysis_success",
                tokens_used=tokens_used,
                has_upload="upload" in structured,
                has_personal="personal" in structured,
                has_technology="technology" in structured,
                has_labels="labels" in structured,
                has_work=bool(work_items),
                has_edu="edu" in structured,
                has_project=bool(project_items),
                session_id=session_id,
                message_id=message_id,
                active_sessions=stats_after["active_sessions"],
                waiting_queue_size=stats_after["waiting_queue_size"],
                note="LLM调用完成，准备释放会话"
            )
            
            return structured
            
        except ValueError as e:
            # ValueError 由 JSON 解析失败或核心字段缺失触发
            logger.warning(
                "llm_analysis_retryable_error",
                error=str(e),
                session_id=session_id,
                message_id=message_id,
                note="将由重试机制处理"
            )
            raise
        except Exception as e:
            error_type = type(e).__name__
            error_msg = str(e)
            stats_error = self.session_manager.get_stats()
            logger.error(
                "llm_analysis_failed",
                error=error_msg,
                error_type=error_type,
                model=self.model,
                session_id=session_id,
                message_id=message_id,
                base_url=self.client.base_url if hasattr(self.client, 'base_url') else 'unknown',
                active_sessions=stats_error["active_sessions"],
                waiting_queue_size=stats_error["waiting_queue_size"],
                note="LLM调用失败，准备释放会话"
            )
            raise
        finally:
            # 释放会话，这会自动从等待队列中取下一个任务
            next_session = await self.session_manager.release_session(session_id)
            if next_session:
                logger.info(
                    "llm_next_session_ready",
                    next_session_id=next_session.session_id,
                    next_message_id=next_session.message_id,
                    note="下一个等待任务已提升为活跃会话"
                )
    
    def _validate_result_structure(self, result: Dict[str, Any]) -> Dict[str, Any]:
        """
        验证并补全结果结构，确保符合 RESUME_SCHEMA_PROMPT 的要求
        
        Args:
            result: LLM 返回的原始结果
            
        Returns:
            Dict[str, Any]: 补全后的结果
        """
        # 定义标准结构
        standard_structure = {
            "upload": {"upload_photo": ""},
            "personal": {
                "name": "",
                "gender": "",
                "birth_date": "",
                "phone": "",
                "email": "",
                "work_experience": "",
                "highest_education": "",
                "location": "",
                "recent_company": "",
                "available_time": ""
            },
            "technology": {
                "technology_skill": ""
            },
            "job": {
                "current_salary": "",
                "expected_salary": "",
                "expected_city": ""
            },
            "labels": {
                "major_skills": "",
                "work_years": "",
                "education_tier": "",
                "current_position": ""
            },
            "work": [],
            "edu": [],
            "intern": [],
            "project": [],
            "language": [],
            "self": {"self_description": ""},
            "award": []
        }
        
        # 合并结果，确保所有字段都存在
        for key, default_value in standard_structure.items():
            if key not in result:
                result[key] = default_value
                continue
            
            if isinstance(default_value, dict):
                # 对于嵌套字典，确保所有子字段都存在
                if not isinstance(result[key], dict):
                    result[key] = default_value.copy()
                    continue
                for sub_key, sub_default in default_value.items():
                    if sub_key not in result[key]:
                        result[key][sub_key] = sub_default
            elif isinstance(default_value, list):
                # 对于列表结构，确保一定是列表
                if not isinstance(result[key], list):
                    # 若模型误返回单对象，统一包裹成列表
                    result[key] = [result[key]] if result[key] else []
                # 如果列表为空但需要标准化成至少一个空模板，保持空列表即可（由上层判断）
        
        return result
    
    def extract_structured_data(self, analysis_result: Dict[str, Any]) -> Dict[str, Any]:
        """
        从 LLM 分析结果中提取结构化数据（验证并补全）
        
        Args:
            analysis_result: LLM 分析结果（已经是符合 RESUME_SCHEMA_PROMPT 的格式）
            
        Returns:
            Dict[str, Any]: 验证并补全后的结构化数据
        """
        logger.info("extracting_structured_data")
        
        try:
            # 验证并补全结构
            structured_data = self._validate_result_structure(analysis_result)
            
            logger.info(
                "structured_data_extracted",
                has_work_items=len(structured_data.get("work", [])),
                has_edu_items=len(structured_data.get("edu", [])),
                has_project_items=len(structured_data.get("project", [])),
                has_personal_name=bool(structured_data.get("personal", {}).get("name")),
                has_technology_skill=bool(structured_data.get("technology", {}).get("technology_skill")),
                has_major_skills=bool(structured_data.get("labels", {}).get("major_skills"))
            )
            
            return structured_data
            
        except Exception as e:
            logger.error("structured_data_extraction_failed", error=str(e))
            raise

