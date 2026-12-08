import argparse
import concurrent.futures
import json
import urllib.request

BASE_URL = "http://localhost:8000"


def get_queue_stats():
    with urllib.request.urlopen(f"{BASE_URL}/queue", timeout=5) as resp:
        return json.loads(resp.read().decode())


def send_batch(batch_num: int, count: int):
    body = json.dumps({"payload": f"order-batch-{batch_num}", "count": count}).encode()
    req = urllib.request.Request(
        f"{BASE_URL}/jobs",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode())


def main():
    parser = argparse.ArgumentParser(description="Send a burst of jobs to the KEDA producer.")
    parser.add_argument("--total", type=int, default=200, help="Total jobs to enqueue")
    parser.add_argument("--batch-size", type=int, default=20, help="Jobs per HTTP request")
    args = parser.parse_args()

    before = get_queue_stats()
    baseline = before["jobs_processed"]
    print(f"Baseline -> queue_depth={before['queue_depth']}, jobs_processed={baseline}")

    batches = [args.batch_size] * (args.total // args.batch_size)
    remainder = args.total % args.batch_size
    if remainder:
        batches.append(remainder)

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        futures = [pool.submit(send_batch, idx + 1, size) for idx, size in enumerate(batches)]
        enqueued = sum(f.result()["enqueued"] for f in concurrent.futures.as_completed(futures))

    after = get_queue_stats()
    print(f"Burst sent -> enqueued={enqueued}, current queue_depth={after['queue_depth']}")
    print(f"Expected final jobs_processed -> {baseline + enqueued}")


if __name__ == "__main__":
    main()
