import asyncio
import json
import os
import time

from PIL import Image

from kafka_producer import kafka_client
from models import JobStatus, KafkaJob
from redis_client import redis_client
from settings import settings


async def compress_image(in_path: str, out_path: str, quality: int = 85):
    img = Image.open(in_path)
    if img.mode not in ("RGB", "RGBA"):
        img = img.convert("RGB")  # type: ignore
    img.save(out_path, format="webp", quality=quality, optimize=True, method=6)


async def compress_job(job: KafkaJob):
    print(f"job started with id: {job.job_id}")
    await redis_client.hset(job.job_id, mapping={"status": JobStatus.PROCESSING})
    try:
        out_path = os.path.join(settings.OUT_PATH, job.file_name + ".webp")
        await compress_image(in_path=job.file_path, out_path=out_path)
        print(f"job compressed with id: {job.job_id}")
        await redis_client.hset(
            job.job_id,
            mapping={"status": JobStatus.COMPLETED, "out_file_path": out_path},
        )
    except Exception as e:
        print(f"job failed with id: {job.job_id} error: {e}")
        await redis_client.hset(job.job_id, mapping={"status": JobStatus.FAILED})


async def worker():
    os.makedirs(settings.OUT_PATH, exist_ok=True)
    print(f"Connecting to Kafka at {settings.KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Consumer group: {settings.KAFKA_CONSUMER_GROUP}")
    await kafka_client.start_consumer()
    print("Worker started, waiting for messages...")
    try:
        async for msg in kafka_client.consumer:
            print(f"Received message: {msg.value.decode('utf-8')[:100]}")
            body = json.loads(msg.value.decode("utf-8"))
            job = KafkaJob(**body)
            await compress_job(job)
            print(f"Completed job: {job.job_id}")
    finally:
        await kafka_client.consumer.stop()


if __name__ == "__main__":
    asyncio.run(worker())
