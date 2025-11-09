from pathlib import Path

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    IN_PATH: str = "inputs"
    OUT_PATH: str = "outputs"
    KAFKA_BOOTSTRAP_SERVERS: str = "kafka:9092"
    KAFKA_TOPIC: str = "image-compression"
    KAFKA_CONSUMER_GROUP: str = "image-compressor"
    REDIS_URL: str = "redis://redis:6379"

    model_config = {
        "env_file": str(Path(__file__).parent.parent / ".env"),
        "env_file_encoding": "utf-8",
    }


settings = Settings()
