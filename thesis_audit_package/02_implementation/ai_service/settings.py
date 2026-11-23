import os
from pydantic_settings import BaseSettings
from typing import Optional

class Settings(BaseSettings):
    AI_REST_PORT: int = 8001
    AI_GRPC_PORT: int = 50051
    AI_MODEL: str = "microsoft/resnet-50"
    AI_BATCH_SIZE: int = 16
    LOG_LEVEL: str = "INFO"
    MODEL_CACHE_DIR: Optional[str] = None
    DEVICE: str = "cpu"
    
    # Shared Inference Execution Scheduler Configuration
    AI_INFERENCE_WORKERS: int = 1
    AI_QUEUE_CAPACITY: int = 100
    AI_GRPC_MAX_WORKERS: int = 50

    class Config:
        env_file = ".env"
        extra = "ignore"

settings = Settings()
