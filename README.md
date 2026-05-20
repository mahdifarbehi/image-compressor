# Image Compressor

An asynchronous image compression microservice built with **FastAPI**, **Kafka**, and **Redis**. Upload an image via a REST API, track the job status, and download the compressed result in WebP format — all handled asynchronously through a background worker.

---

## Table of Contents

- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
  - [Prerequisites](#prerequisites)
  - [Running with Docker Compose](#running-with-docker-compose)
  - [Running Locally](#running-locally)
- [Configuration](#configuration)
- [API Reference](#api-reference)
- [Job Lifecycle](#job-lifecycle)

---

## Architecture

```
Client
  │
  ▼
FastAPI Service  ──────►  Kafka (image-compression topic)
  │                                      │
  │  (stores job status)                 ▼
  └──────────────────────────►  Worker Service
                                         │
                              Pillow compresses image
                              to WebP format
                                         │
                              Redis ◄────┘
                              (updates job status & output path)
```

1. A client uploads an image to the FastAPI service.
2. The API saves the raw file, records the job as `QUEUED` in Redis, and publishes a message to a Kafka topic.
3. The background **worker** consumes the Kafka message, compresses the image to WebP using Pillow, and updates the job status in Redis to `COMPLETED` (or `FAILED`).
4. The client polls the status endpoint and, once complete, downloads the compressed image.

---

## Tech Stack

| Component | Technology |
|---|---|
| API Framework | [FastAPI](https://fastapi.tiangolo.com/) |
| Image Processing | [Pillow](https://python-pillow.org/) |
| Message Broker | [Apache Kafka](https://kafka.apache.org/) (via [aiokafka](https://aiokafka.readthedocs.io/)) |
| Job State Store | [Redis](https://redis.io/) |
| Data Validation | [Pydantic](https://docs.pydantic.dev/) |
| Package Manager | [uv](https://docs.astral.sh/uv/) |
| Containerization | [Docker](https://www.docker.com/) / [Docker Compose](https://docs.docker.com/compose/) |
| Runtime | Python 3.13+ |

---

## Project Structure

```
image-compressor/
├── src/
│   ├── main.py            # FastAPI app & route definitions
│   ├── handlers.py        # Business logic for API endpoints
│   ├── worker.py          # Kafka consumer & image compression worker
│   ├── kafka_producer.py  # Async Kafka producer/consumer client
│   ├── redis_client.py    # Async Redis client wrapper
│   ├── models.py          # Pydantic models & job status enum
│   └── settings.py        # App configuration via environment variables
├── Dockerfile             # Multi-purpose container image
├── docker-compose.yaml    # Full stack: API, Worker, Kafka, Redis
├── pyproject.toml         # Project metadata & dependencies
└── .python-version        # Pinned Python version for uv
```

---

## Getting Started

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/install/)
- *(For local development)* [uv](https://docs.astral.sh/uv/getting-started/installation/) and Python 3.13+

### Running with Docker Compose

This is the recommended way to run the full stack.

```
docker compose up --build
```

This starts four services:
- `redis` on port `6379`
- `kafka` on ports `9092` (internal) and `9094` (external/localhost)
- `fastapi` on port `8000`
- `worker` (background consumer, no exposed port)

### Running Locally

1. **Install dependencies:**
   ```
   uv sync
   ```

2. **Start Redis and Kafka** (required infrastructure):
   ```
   docker compose up redis kafka
   ```

3. **Create a `.env` file** in the project root to override service URLs for local development:
   ```
   KAFKA_BOOTSTRAP_SERVERS=localhost:9094
   REDIS_URL=redis://localhost:6379
   ```

4. **Start the API:**
   ```
   cd src
   uv run uvicorn main:app --host 0.0.0.0 --port 8000 --reload
   ```

5. **Start the Worker** (in a separate terminal):
   ```
   cd src
   uv run python worker.py
   ```

---

## Configuration

All settings are configured via environment variables or a `.env` file placed at the project root.

| Variable | Default | Description |
|---|---|---|
| `IN_PATH` | `inputs` | Directory where uploaded images are saved |
| `OUT_PATH` | `outputs` | Directory where compressed WebP images are saved |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `image-compression` | Kafka topic for compression jobs |
| `KAFKA_CONSUMER_GROUP` | `image-compressor` | Kafka consumer group ID |
| `REDIS_URL` | `redis://redis:6379` | Redis connection URL |

---

## API Reference

### `GET /`
Health check.

**Response:**
```json
{ "msg": "api is working" }
```

---

### `POST /upload`
Upload an image for compression. Accepts any image format supported by Pillow.

**Request:** `multipart/form-data` with a `file` field.

**Example (curl):**
```
curl -X POST http://localhost:8000/upload \
  -F "file=@photo.jpg"
```

**Response:**
```json
{ "job_id": "a3f1c2d4-..." }
```

---

### `GET /status/{job_id}`
Check the status of a compression job.

**Response:**
```json
{
  "file_path": "inputs/a3f1c2d4-..._photo.jpg",
  "status": "COMPLETED",
  "out_file_path": "outputs/photo.jpg.webp"
}
```

Possible `status` values: `QUEUED`, `PROCESSING`, `COMPLETED`, `FAILED`.

---

### `GET /download/{job_id}`
Download the compressed WebP image. Returns `404` if the job is not yet complete.

**Example (curl):**
```
curl -O http://localhost:8000/download/a3f1c2d4-...
```

---

## Job Lifecycle

```
QUEUED  ──►  PROCESSING  ──►  COMPLETED
                  │
                  └──────────►  FAILED
```

| Status | Description |
|---|---|
| `QUEUED` | Image uploaded, job message sent to Kafka |
| `PROCESSING` | Worker has picked up the job and is compressing |
| `COMPLETED` | Compression finished; output file is ready to download |
| `FAILED` | An error occurred during compression |
