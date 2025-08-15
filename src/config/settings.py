from pydantic_settings import BaseSettings
from typing import Optional


class Settings(BaseSettings):
    temporal_host: str = "localhost:7233"
    temporal_namespace: str = "default"
    temporal_task_queue: str = "document-processing-queue"

    elasticsearch_host: str = "localhost:9200"
    redis_host: str = "localhost:6379"

    upload_dir: str = "./uploads"
    processed_dir: str = "./processed"

    openai_api_key: Optional[str] = None
    huggingface_token: Optional[str] = None

    class Config:
        env_file = ".env"


settings = Settings()
