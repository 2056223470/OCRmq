"""
OCR 处理器
使用远程 API 进行文件解析
"""
import os
from typing import Optional
from pathlib import Path
import requests

from ..config import get_settings
from ..utils import get_logger, retry_on_exception

logger = get_logger(__name__)


class OCRProcessor:
    """OCR 处理器类"""
    
    def __init__(self):
        """初始化 OCR 处理器"""
        settings = get_settings()
        
        # OCR API 配置（从环境变量读取）
        self.api_url = settings.ocr_api_url
        self.timeout = settings.ocr_timeout
        
        logger.info(
            "initializing_ocr",
            api_url=self.api_url,
            timeout=self.timeout
        )
        
        logger.info("ocr_initialized")
    
    @retry_on_exception(max_attempts=3, wait_min=1, wait_max=5)
    def extract_text(self, file_path: str) -> str:
        """
        从文件中提取文字（支持图片和 PDF）
        
        Args:
            file_path: 文件路径（支持 PDF、图片等）
            
        Returns:
            str: 提取的文字内容（Markdown 格式）
            
        Raises:
            Exception: 处理失败时抛出异常
        """
        logger.info("ocr_processing_start", file_path=file_path)
        
        try:
            # 检查文件是否存在
            if not Path(file_path).exists():
                raise FileNotFoundError(f"File not found: {file_path}")
            
            # 获取文件名（用于结果查找）
            file_name = Path(file_path).stem  # 不带扩展名的文件名
            
            # 准备请求参数
            files = {
                'files': (
                    os.path.basename(file_path),
                    open(file_path, 'rb'),
                    self._get_content_type(file_path)
                )
            }
            
            # 准备表单数据
            data = {
                'return_middle_json': 'false',
                'return_model_output': 'false',
                'return_md': 'true',
                'return_images': 'false',
                'end_page_id': '99999',
                'parse_method': 'auto',
                'start_page_id': '0',
                'lang_list': 'ch',
                'output_dir': './output',
                'server_url': 'string',
                'return_content_list': 'false',
                'backend': 'pipeline',
                'table_enable': 'true',
                'response_format_zip': 'false',
                'formula_enable': 'true'
            }
            
            logger.info("sending_request_to_ocr_api", url=self.api_url)
            
            # 发送请求
            response = requests.post(
                self.api_url,
                files=files,
                data=data,
                timeout=self.timeout
            )
            
            # 关闭文件
            files['files'][1].close()
            
            # 检查响应状态
            response.raise_for_status()
            
            # 解析响应
            result = response.json()
            
            # 提取 md_content
            if 'results' not in result:
                raise ValueError("API response missing 'results' field")
            
            results = result['results']
            
            # 尝试使用文件名（不带扩展名）查找结果
            if file_name not in results:
                # 如果找不到，尝试使用第一个结果
                if results:
                    file_name = list(results.keys())[0]
                    logger.warning(
                        "file_name_not_found_using_first",
                        original_name=file_name,
                        found_name=file_name
                    )
                else:
                    raise ValueError("API response results is empty")
            
            md_content = results[file_name].get('md_content', '')
            
            if not md_content:
                logger.warning("ocr_no_text_found", file_path=file_path)
                return ""
            
            logger.info(
                "ocr_processing_success",
                file_path=file_path,
                text_length=len(md_content)
            )
            
            return md_content
            
        except requests.exceptions.RequestException as e:
            logger.error(
                "ocr_api_request_failed",
                file_path=file_path,
                error=str(e)
            )
            raise
        except Exception as e:
            logger.error(
                "ocr_processing_failed",
                file_path=file_path,
                error=str(e)
            )
            raise
    
    def _get_content_type(self, file_path: str) -> str:
        """
        根据文件扩展名获取 Content-Type
        
        Args:
            file_path: 文件路径
            
        Returns:
            str: Content-Type
        """
        ext = Path(file_path).suffix.lower()
        
        content_types = {
            '.pdf': 'application/pdf',
            '.jpg': 'image/jpeg',
            '.jpeg': 'image/jpeg',
            '.png': 'image/png',
            '.gif': 'image/gif',
            '.bmp': 'image/bmp',
            '.tiff': 'image/tiff',
            '.doc': 'application/msword',
            '.docx': 'application/vnd.openxmlformats-officedocument.wordprocessingml.document'
        }
        
        return content_types.get(ext, 'application/octet-stream')
    
    def extract_text_from_pdf(self, pdf_path: str) -> str:
        """
        从 PDF 文件中提取文字
        
        Args:
            pdf_path: PDF 文件路径
            
        Returns:
            str: 提取的文字内容（Markdown 格式）
            
        Note:
            现在使用统一的 API 接口，PDF 和图片都可以直接处理
        """
        logger.info("pdf_ocr_processing_start", pdf_path=pdf_path)
        
        # 直接调用 extract_text，API 支持 PDF
        return self.extract_text(pdf_path)

