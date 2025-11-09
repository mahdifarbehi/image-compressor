import os
import uuid

from fastapi import HTTPException, status

from kafka_producer import kafka_client
from models import JobStatus, KafkaJob, RedisJob
from redis_client import redis_client
from settings import settings


async def upload_file_handler(contents: bytes, file_name: str) -> str:
    job_id = str(uuid.uuid4())
    file_path = os.path.join(settings.IN_PATH, f"{job_id}_{file_name}")
    with open(file_path, "wb") as f:
        f.write(contents)

    redis_job = RedisJob(file_path=file_path, status=JobStatus.QUEUED)
    await redis_client.hset(job_id, mapping=redis_job.model_dump(exclude_none=True))

    kafka_job = KafkaJob(job_id=job_id, file_path=file_path, file_name=file_name)
    await kafka_client.send(settings.KAFKA_TOPIC, kafka_job.model_dump())

    return job_id


async def get_job_handler(job_id: str) -> RedisJob:
    job = await redis_client.hgetall(job_id)
    if not job:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Job not found"
        )
    return RedisJob(**job)
