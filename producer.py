import os
import time
import requests

BROKERS = os.getenv(
    "BROKER_URLS",
    "http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003",
).split(",")
QUEUE = "orders"


current = 0  # index of the last working broker


def send(body):
    global current
    for offset in range(len(BROKERS)):
        idx = (current + offset) % len(BROKERS)
        url = BROKERS[idx]
        try:
            r = requests.post(
                f"{url}/queues/{QUEUE}/messages",
                json={"body": body},
                timeout=2,
            )
            r.raise_for_status()
            current = idx
            return url, r.json()
        except requests.RequestException:
            print(f"Broker {url} unavailable, trying next...")
    return None, None

for i in range(1, 501):
    url, result = send(f"Order number {i}")
    print("Sent:", i, "via", url)
    time.sleep(1)