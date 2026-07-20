"""
重试机制
使用 tenacity 实现自动重试
"""
from functools import wraps
from typing import Callable, Type, Tuple
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type
)


def retry_on_exception(
    max_attempts: int = 3,
    wait_min: int = 1,
    wait_max: int = 10,
    exception_types: Tuple[Type[Exception], ...] = (Exception,)
) -> Callable:
    """
    重试装饰器
    
    Args:
        max_attempts: 最大重试次数
        wait_min: 最小等待时间（秒）
        wait_max: 最大等待时间（秒）
        exception_types: 需要重试的异常类型
        
    Returns:
        装饰器函数
    """
    return retry(
        stop=stop_after_attempt(max_attempts),
        wait=wait_exponential(min=wait_min, max=wait_max),
        retry=retry_if_exception_type(exception_types),
        reraise=True
    )

