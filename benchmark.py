import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import requests

BROKER = "http://localhost:8001"
TOTAL_MESSAGES = 1000


def send_one(i):
    start = time.perf_counter()
    r = requests.post(
        f"{BROKER}/queues/bench/messages", json={"body": f"msg {i}"}
    )
    r.raise_for_status()
    return (time.perf_counter() - start) * 1000  # milliseconds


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
    results = [run(n) for n in (1, 5, 10)]