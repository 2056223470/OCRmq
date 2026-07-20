"""
日志配置模块
使用 structlog 提供结构化日志
"""
import sys
import logging
from pathlib import Path
from typing import Optional
from datetime import timezone, timedelta
import structlog


def setup_logger(
    log_level: str = "INFO",
    log_dir: Optional[str] = None,
    worker_id: str = "worker"
) -> None:
    """
    设置日志系统
    
    Args:
        log_level: 日志级别
        log_dir: 日志目录
        worker_id: Worker ID
    """
    # 创建日志目录
    if log_dir:
        log_path = Path(log_dir)
        log_path.mkdir(parents=True, exist_ok=True)
        log_file = log_path / f"{worker_id}.log"
    else:
        log_file = None
    
    # 配置标准库日志
    # 修复Windows控制台编码问题
    if sys.platform == 'win32':
        # Windows系统，设置UTF-8编码
        import io
        sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')
        sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')
    
    logging.basicConfig(
        level=getattr(logging, log_level.upper()),
        format="%(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            *([logging.FileHandler(log_file, encoding='utf-8')] if log_file else [])
        ]
    )
    
    # 配置 structlog
    # 根据环境变量决定输出格式：JSON（生产环境）或彩色控制台（开发环境）
    import os
    log_format = os.getenv("LOG_FORMAT", "console").lower()
    
    # 使用中国时区（UTC+8）
    local_tz = timezone(timedelta(hours=8))
    
    if log_format == "json":
        # JSON 格式（适合生产环境和日志分析工具）
        processors = [
            structlog.stdlib.filter_by_level,
            structlog.stdlib.add_logger_name,
            structlog.stdlib.add_log_level,
            structlog.stdlib.PositionalArgumentsFormatter(),
            structlog.processors.TimeStamper(fmt="iso", utc=False, key="timestamp"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.UnicodeDecoder(),
            structlog.processors.JSONRenderer()
        ]
    else:
        # 传统可读格式（适合开发环境）
        processors = [
            structlog.stdlib.filter_by_level,
            structlog.stdlib.add_logger_name,
            structlog.stdlib.add_log_level,
            structlog.stdlib.PositionalArgumentsFormatter(),
            structlog.processors.TimeStamper(fmt="%Y-%m-%d %H:%M:%S", utc=False),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.UnicodeDecoder(),
            structlog.dev.ConsoleRenderer(colors=True)  # 彩色输出
        ]
    
    structlog.configure(
        processors=processors,
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str) -> structlog.BoundLogger:
    """
    获取日志记录器
    
    Args:
        name: 日志记录器名称
        
    Returns:
        structlog.BoundLogger: 日志记录器
    """
    return structlog.get_logger(name)

