import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import requests

# Usage:
#   python benchmark.py                          -> broker1 (replicated)
#   python benchmark.py http://localhost:8004    -> broker-solo (no replication)
BROKER = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8001"
TOTAL_MESSAGES = 1000
QUEUE = "bench"


def send_one(i):
    start = time.perf_counter()
    r = requests.post(
        f"{BROKER}/queues/{QUEUE}/messages", json={"body": f"msg {i}"}
    )
    r.raise_for_status()
    return (time.perf_counter() - start) * 1000  # milliseconds


def drain():
    """Consume and acknowledge every benchmark message, so the next run
    starts from an empty queue (this part is not measured)."""
    count = 0
    while True:
        r = requests.get(f"{BROKER}/queues/{QUEUE}/messages")
        if r.status_code != 200:
            break
        requests.post(f"{BROKER}/messages/{r.json()['id']}/ack")
        count += 1
    return count


def run(num_producers):
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=num_producers) as pool:
        latencies = list(pool.map(send_one, range(TOTAL_MESSAGES)))
    duration = time.perf_counter() - start

    throughput = TOTAL_MESSAGES / duration
    avg = statistics.mean(latencies)
    p95 = sorted(latencies)[int(len(latencies) * 0.95)]
    print(f"{num_producers:>3} producers | "
          f"{throughput:7.1f} msg/s | avg {avg:6.1f} ms | p95 {p95:6.1f} ms")
    return num_producers, throughput, avg, p95


if __name__ == "__main__":
    print(f"Sending {TOTAL_MESSAGES} messages to {BROKER}")
    for n in (1, 5, 10):
        run(n)
        drain()