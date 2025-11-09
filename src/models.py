from enum import Enum

from pydantic import BaseModel


class JobStatus(str, Enum):
    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class RedisJob(BaseModel):
    file_path: str
    status: JobStatus
    out_file_path: str | None = None


class KafkaJob(BaseModel):
    job_id: str
    file_path: str
    file_name: str
