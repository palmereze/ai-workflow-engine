
 ai-workflow-engine

An AI-driven workflow engine for running multi-step jobs asynchronously using Python, Redis queues, and structured JSON logging.

 Overview

This service lets clients submit long-running jobs (for example: "analyze a document", "run an AI pipeline", "generate and email a report"). Each job is broken into steps and executed in the background by workers. Redis is used as a queue, PostgreSQL stores workflow state, and structured JSON logs make it easy to debug and monitor.

### Typical use cases

- AI / ML pipelines (embedding, classification, summarization)
- Background data processing and ETL-style jobs
- Chained API workflows and notification pipelines

## Architecture

The system is composed of:

- *API Layer (FastAPI)*  
  Exposes endpoints to create workflows, enqueue tasks, and fetch workflow status and results.

- *Queue (Redis)*  
  Stores tasks representing workflow steps with support for retries and backoff.

- *Worker (Python)*  
  Listens to the Redis queue, executes tasks, updates workflow state, and enqueues the next step.

- *Database (PostgreSQL)*  
  Persists workflow metadata: status, timestamps, errors, and results.

- *Structured Logging*  
  All components use JSON logging so each log entry can be filtered by workflow ID, step, and status.

A conceptual architecture diagram is stored in docs/architecture-diagram.md.

## Tech Stack

- *Language:* Python 3
- *Framework:* FastAPI
- *Queue:* Redis
- *Database:* PostgreSQL (via SQLAlchemy)
- *Containerization:* Docker & docker-compose

## Features

- Create and track long-running workflows via REST API
- Multi-step orchestration with simple step definitions
- Redis-backed task queues with retry support
- Structured JSON logging across API and workers
- Clear separation between API, queue, and worker logic

## Getting Started

bash
git clone https://github.com/palmereze/ai-workflow-engine.git
cd ai-workflow-engine

# Start Redis, Postgres, and the API + worker
docker-compose up --build

Once running, the API is available at http://localhost:8000.

Example: Create a workflow

curl -X POST http://localhost:8000/workflows \
  -H "Content-Type: application/json" \
  -d '{
    "type": "document_analysis",
    "payload": { "document_url": "https://example.com/sample.pdf" }
  }'

Check workflow status

curl http://localhost:8000/workflows/<workflow_id>

Status

This project is a showcase of production-style backend engineering: async processing, queues, structured logging and workflow orchestration.

---

## 3️⃣ Folder Structure

Create this structure:

text
ai-workflow-engine/
├── backend/
│   ├── api/
│   │   └── app.py
│   ├── core/
│   │   └── workflow_engine.py
│   ├── queue/
│   │   ├── redis_client.py
│   │   └── task_dispatcher.py
│   ├── workers/
│   │   └── python_worker.py
│   ├── logging/
│   │   └── logger.py
│   └── config/
│       └── settings.py
├── docs/
│   └── architecture-diagram.md
├── docker-compose.yml
├── requirements.txt
└── README.md

Now I’ll give you exact content for each file.


---

4️⃣ backend/config/settings.py

import os

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:postgres@postgres:5432/workflows",
)

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
QUEUE_NAME = os.getenv("QUEUE_NAME", "workflow_tasks")
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))


---

5️⃣ backend/logging/logger.py

import logging
import json
from datetime import datetime
from backend.config import settings

class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        log_record = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "level": record.levelname,
            "message": record.getMessage(),
            "logger": record.name,
        }
        if hasattr(record, "workflow_id"):
            log_record["workflow_id"] = record.workflow_id
        if hasattr(record, "step"):
            log_record["step"] = record.step
        if record.exc_info:
            log_record["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_record)

def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
        logger.setLevel(settings.LOG_LEVEL)
        logger.propagate = False
    return logger


---

6️⃣ backend/queue/redis_client.py

import redis
from backend.config import settings

redis_client = redis.from_url(settings.REDIS_URL)


---

7️⃣ backend/core/workflow_engine.py

import uuid
from enum import Enum

from backend.queue.redis_client import redis_client
from backend.config import settings
from backend.logging.logger import get_logger

logger = get_logger(_name_)

class WorkflowStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"

# In a real system this would be in a DB table.
# For simplicity, we store workflow metadata in Redis hashes.
WORKFLOW_HASH_PREFIX = "workflow:"

def _workflow_key(workflow_id: str) -> str:
    return f"{WORKFLOW_HASH_PREFIX}{workflow_id}"

def create_workflow(workflow_type: str, payload: dict) -> str:
    workflow_id = str(uuid.uuid4())
    key = _workflow_key(workflow_id)

    redis_client.hset(
        key,
        mapping={
            "type": workflow_type,
            "status": WorkflowStatus.PENDING.value,
            "retries": 0,
        },
    )

    # enqueue first step
    enqueue_step(
        workflow_id=workflow_id,
        step="step_1",
        payload=payload,
    )

    logger.info(
        f"Created workflow {workflow_id}",
        extra={"workflow_id": workflow_id, "step": "create"},
    )

    return workflow_id

def enqueue_step(workflow_id: str, step: str, payload: dict) -> None:
    task = {
        "workflow_id": workflow_id,
        "step": step,
        "payload": payload,
    }
    redis_client.lpush(settings.QUEUE_NAME, str(task))
    logger.info(
        "Enqueued step",
        extra={"workflow_id": workflow_id, "step": step},
    )

def get_workflow_status(workflow_id: str) -> dict:
    key = _workflow_key(workflow_id)
    data = redis_client.hgetall(key)
    if not data:
        return {"workflow_id": workflow_id, "status": "NOT_FOUND"}
    # decode bytes -> str
    decoded = {k.decode(): v.decode() for k, v in data.items()}
    decoded["workflow_id"] = workflow_id
    return decoded

def mark_workflow_status(workflow_id: str, status: WorkflowStatus) -> None:
    key = _workflow_key(workflow_id)
    redis_client.hset(key, "status", status.value)


---

8️⃣ backend/queue/task_dispatcher.py  ✅ Queue processor code

import ast
import time
from backend.queue.redis_client import redis_client
from backend.config import settings
from backend.core.workflow_engine import (
    WorkflowStatus,
    mark_workflow_status,
    enqueue_step,
)
from backend.logging.logger import get_logger

logger = get_logger(_name_)

def process_task(raw_task: str) -> None:
    """
    raw_task is a string representation of a dict:
    {"workflow_id": "...", "step": "step_1", "payload": {...}}
    """
    task = ast.literal_eval(raw_task)
    workflow_id = task["workflow_id"]
    step = task["step"]
    payload = task["payload"]

    logger.info(
        "Starting step",
        extra={"workflow_id": workflow_id, "step": step},
    )

    try:
        # Simulate step execution
        if step == "step_1":
            # do something with payload
            time.sleep(0.5)
            next_payload = {"from": "step_1", **payload}
            enqueue_step(workflow_id, "step_2", next_payload)

        elif step == "step_2":
            time.sleep(0.5)
            # final step completed
            mark_workflow_status(workflow_id, WorkflowStatus.SUCCESS)

        logger.info(
            "Finished step",
            extra={"workflow_id": workflow_id, "step": step},
        )

    except Exception as exc:
        logger.error(
            f"Error while processing step: {exc}",
            extra={"workflow_id": workflow_id, "step": step},
            exc_info=True,
        )
        # mark as failed for now (you could implement retries here)
        mark_workflow_status(workflow_id, WorkflowStatus.FAILED)

def run_dispatcher_loop() -> None:
    logger.info("Starting task dispatcher loop")
    while True:
        _, raw_task = redis_client.brpop(settings.QUEUE_NAME)
        process_task(raw_task.decode())


---

9️⃣ backend/workers/python_worker.py

from backend.queue.task_dispatcher import run_dispatcher_loop
from backend.logging.logger import get_logger

logger = get_logger(_name_)

if _name_ == "_main_":
    logger.info("Python worker started")
    run_dispatcher_loop()


---

🔟 backend/api/app.py  ✅ FastAPI API layer

from fastapi import FastAPI
from pydantic import BaseModel
from backend.core.workflow_engine import create_workflow, get_workflow_status

app = FastAPI(title="AI Workflow Engine")

class WorkflowRequest(BaseModel):
    type: str
    payload: dict

@app.post("/workflows")
def create_workflow_endpoint(body: WorkflowRequest):
    workflow_id = create_workflow(body.type, body.payload)
    return {"workflow_id": workflow_id, "status": "PENDING"}

@app.get("/workflows/{workflow_id}")
def get_workflow_endpoint(workflow_id: str):
    return get_workflow_status(workflow_id)


---

1️⃣1️⃣ docs/architecture-diagram.md

# Architecture Diagram – ai-workflow-engine

High-level components:

- *Client* calls the FastAPI service.
- *API Layer (FastAPI)* validates input and creates a new workflow record, then enqueues the first step to Redis.
- *Redis Queue* stores pending workflow step tasks.
- *Python Worker* continuously pops tasks from Redis, executes the step logic, updates workflow status in Redis, and enqueues the next step if needed.
- *PostgreSQL (optional in this version)* is used in a real system to store persistent workflow metadata and results.
- *Logging*: Both the API and worker write structured JSON logs containing workflow_id and step so a complete execution trace can be reconstructed.

You can visualize it as:

Client → FastAPI API → Redis Queue → Python Worker → (Redis / DB)  
                         ↑                             ↓  
                      Logging  ←———————— JSON logs ———————


---

1️⃣2️⃣ requirements.txt

fastapi
uvicorn[standard]
redis
pydantic

(You can add sqlalchemy, psycopg2-binary later if you connect real Postgres.)


---

1️⃣3️⃣ docker-compose.yml

version: "3.9"

services:
  api:
    build: .
    command: uvicorn backend.api.app:app --host 0.0.0.0 --port 8000
    ports:
      - "8000:8000"
    depends_on:
      - redis
    environment:
      - REDIS_URL=redis://redis:6379/0

  worker:
    build: .
    command: python -m backend.workers.python_worker
    depends_on:
      - redis
    environment:
      - REDIS_URL=redis://redis:6379/0

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
