"""
系统配置管理
使用 Pydantic Settings 管理环境变量和配置
"""
from functools import lru_cache
from typing import Optional
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """系统配置类"""
    
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore"
    )
    
    # 消息队列配置
    mq_host: str = Field(default="127.0.0.1", description="RabbitMQ 主机")
    mq_port: int = Field(default=5672, description="RabbitMQ 端口")
    mq_user: str = Field(default="guest", description="RabbitMQ 用户名")
    mq_password: str = Field(default="guest", description="RabbitMQ 密码")
    mq_queue: str = Field(default="resume_processing_queue", description="处理队列名称")
    mq_result_queue: str = Field(default="resume_result_queue", description="结果队列名称")
    mq_heartbeat: int = Field(default=30, description="RabbitMQ 心跳间隔(秒)")
    mq_blocked_timeout: int = Field(default=300, description="RabbitMQ 阻塞连接超时时间(秒)")
    mq_connection_timeout: int = Field(default=15, description="RabbitMQ 连接超时(秒)")
    mq_retry_delay: int = Field(default=2, description="RabbitMQ 重试间隔(秒)")
    mq_tcp_keepalive_idle: int = Field(default=120, description="TCP Keepalive 空闲时间(秒)")
    mq_tcp_keepalive_interval: int = Field(default=30, description="TCP Keepalive 探测间隔(秒)")
    mq_tcp_keepalive_count: int = Field(default=5, description="TCP Keepalive 探测次数")
    mq_heartbeat_guard_interval: int = Field(default=10, description="阻塞处理期间心跳守护检查间隔(秒)")
    
    # Redis 配置
    redis_host: str = Field(default="127.0.0.1", description="Redis 主机")
    redis_port: int = Field(default=6379, description="Redis 端口")
    redis_password: Optional[str] = Field(default=None, description="Redis 密码")
    redis_db: int = Field(default=0, description="Redis 数据库")
    redis_message_ttl: int = Field(default=86400, description="消息 TTL（秒）")
    
    # OpenAI 配置
    openai_api_key: Optional[str] = Field(default="not-needed", description="OpenAI API Key")
    openai_model: str = Field(default="Qwen2.5-72B-Instruct", description="使用的模型")
    openai_base_url: str = Field(
        default="http://127.0.0.1:8000/v1",
        description="OpenAI API 基础 URL（如果以 /v1/models 结尾，将使用自定义端点；否则使用标准 OpenAI 格式，会自动添加 /v1/chat/completions）"
    )
    
    # OCR 配置
    ocr_use_gpu: bool = Field(default=False, description="是否使用 GPU")
    ocr_lang: str = Field(default="ch", description="OCR 语言")
    ocr_api_url: str = Field(
        default="http://127.0.0.1:8700/file_parse",
        description="OCR API URL"
    )
    ocr_timeout: int = Field(default=60, description="OCR 请求超时时间(秒)")
    
    # 服务配置
    worker_id: str = Field(default="worker-1", description="Worker ID")
    log_level: str = Field(default="INFO", description="日志级别")
    max_workers: int = Field(default=10, description="最大工作线程数")
    # OCR不需要单独的并发控制，因为效率很高，直接在线程中执行即可
    llm_max_workers: int = Field(default=5, description="LLM 最大并发数（使用Semaphore控制）")
    lock_snapshot_refresh_interval: float = Field(
        default=3.0,
        description="Redis 锁检测队列快照刷新间隔（秒）"
    )
    locked_queue_pause_seconds: float = Field(
        default=1.0,
        description="完成一轮锁检查后的暂停时长（秒）"
    )
    
    # 连接池配置
    mq_connection_pool_max_connections: int = Field(default=10, description="RabbitMQ连接池最大连接数")
    mq_connection_pool_max_idle_time: int = Field(default=300, description="连接池连接最大空闲时间(秒)")
    mq_connection_pool_timeout: int = Field(default=5, description="连接池获取连接超时时间(秒)")
    mq_upload_service_pool_max_connections: int = Field(default=5, description="上传服务连接池最大连接数")
    
    # 回调配置
    callback_url: str = Field(
        default="https://example.com/api/resume/callback",
        description="结果回调 URL（处理完成后会调用此接口推送结果）"
    )
    callback_token: Optional[str] = Field(default="your-callback-token", description="回调认证 Token")
    callback_timeout: int = Field(default=30, description="回调请求超时时间（秒）")
    callback_max_retries: int = Field(default=3, description="回调失败最大重试次数")
    callback_retry_delay: int = Field(default=5, description="回调重试延迟时间（秒）")
    callback_enabled: bool = Field(default=True, description="是否启用回调功能")
    
    # 目录配置
    data_dir: str = Field(default="./data", description="数据目录")
    log_dir: str = Field(default="./logs", description="日志目录")
    
    def get_redis_url(self) -> str:
        """获取 Redis 连接 URL"""
        if self.redis_password:
            return f"redis://:{self.redis_password}@{self.redis_host}:{self.redis_port}/{self.redis_db}"
        return f"redis://{self.redis_host}:{self.redis_port}/{self.redis_db}"


@lru_cache()
def get_settings() -> Settings:
    """获取配置单例"""
    return Settings()

