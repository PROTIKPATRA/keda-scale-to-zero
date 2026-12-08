import json
import os
import signal
import socket
import sys
import time
import redis

REDIS_HOST = os.getenv("REDIS_HOST", "redis.pipeline.svc.cluster.local")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", "")
QUEUE_NAME = os.getenv("QUEUE_NAME", "job_queue")
WORK_DURATION_SEC = float(os.getenv("WORK_DURATION_SEC", "2.0"))
WORKER_ID = socket.gethostname()

shutdown_requested = False


def handle_signal(signum, _frame):
    global shutdown_requested
    print(f"[{WORKER_ID}] Received signal {signum}. Finishing in-flight job before exit...", flush=True)
    shutdown_requested = True


signal.signal(signal.SIGTERM, handle_signal)
signal.signal(signal.SIGINT, handle_signal)


def main():
    client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        password=REDIS_PASSWORD,
        decode_responses=True,
    )
    print(f"[{WORKER_ID}] Worker started. Listening on '{QUEUE_NAME}'...", flush=True)

    while not shutdown_requested:
        try:
            item = client.blpop(QUEUE_NAME, timeout=2)
            if item is None:
                continue

            _, raw_msg = item
            job = json.loads(raw_msg)
            print(f"[{WORKER_ID}] Processing job {job['id']} ({job['payload']})", flush=True)

            # Simulate CPU/IO work; completes even if SIGTERM arrives mid-job
            time.sleep(WORK_DURATION_SEC)

            total = client.incr("jobs_processed")
            print(f"[{WORKER_ID}] Completed job {job['id']} (total processed: {total})", flush=True)
        except redis.RedisError as exc:
            print(f"[{WORKER_ID}] Redis error: {exc}. Retrying in 2s...", file=sys.stderr, flush=True)
            time.sleep(2)

    print(f"[{WORKER_ID}] Graceful shutdown complete.", flush=True)


if __name__ == "__main__":
    main()
