import json
import os
import time
import uuid
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
import redis

REDIS_HOST = os.getenv("REDIS_HOST", "redis.pipeline.svc.cluster.local")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", "")
QUEUE_NAME = os.getenv("QUEUE_NAME", "job_queue")

r = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    password=REDIS_PASSWORD,
    decode_responses=True,
)

app = FastAPI(title="KEDA Job Producer")


class JobRequest(BaseModel):
    payload: str = "process-order"
    count: int = Field(default=1, ge=1, le=500)


@app.get("/healthz")
def healthz():
    try:
        r.ping()
        return {"status": "ok"}
    except redis.RedisError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.post("/jobs")
def enqueue_jobs(req: JobRequest):
    pipe = r.pipeline()
    job_ids = []
    now = time.time()

    for _ in range(req.count):
        job_id = str(uuid.uuid4())[:8]
        job_ids.append(job_id)
        message = json.dumps({"id": job_id, "payload": req.payload, "enqueued_at": now})
        pipe.rpush(QUEUE_NAME, message)

    pipe.execute()
    depth = r.llen(QUEUE_NAME)
    return {"enqueued": len(job_ids), "queue_depth": depth, "sample_ids": job_ids[:5]}


@app.get("/queue")
def queue_stats():
    return {
        "queue_name": QUEUE_NAME,
        "queue_depth": r.llen(QUEUE_NAME),
        "jobs_processed": int(r.get("jobs_processed") or 0),
    }
