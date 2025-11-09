import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, File, UploadFile, status
from fastapi.exceptions import HTTPException
from fastapi.responses import FileResponse

from handlers import get_job_handler, upload_file_handler
from kafka_producer import kafka_client
from models import JobStatus
from settings import settings

os.makedirs(settings.IN_PATH, exist_ok=True)


@asynccontextmanager
async def lifespan(_: FastAPI):
    await kafka_client.start_producer()
    yield
    await kafka_client.producer.stop()


app = FastAPI(lifespan=lifespan)


@app.get("/")
def root_api():
    return {"msg": "api is working"}


@app.post("/upload")
async def upload_api(file: UploadFile = File(...)):
    contents = await file.read()
    job_id = await upload_file_handler(
        contents=contents, file_name=file.filename or "None"
    )
    return {"job_id": job_id}


@app.get("/status/{job_id}")
async def status_api(job_id: str):
    return await get_job_handler(job_id)


@app.get("/download/{job_id}")
async def download_api(job_id: str):
    job = await get_job_handler(job_id)
    if not job.out_file_path or job.status != JobStatus.COMPLETED:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="result not ready"
        )
    return FileResponse(
        job.out_file_path,
        media_type="image/webp",
        filename=os.path.basename(job.out_file_path),
    )
