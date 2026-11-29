import os
import time
import requests

BROKERS = os.getenv(
    "BROKER_URLS",
    "http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003",
).split(",")
QUEUE = "orders"


def send(body):
    """يجرّب كل وسيط بالترتيب حتى ينجح أحدها"""
    for url in BROKERS:
        try:
            r = requests.post(
                f"{url}/queues/{QUEUE}/messages",
                json={"body": body},
                timeout=2,
            )
            r.raise_for_status()
            return url, r.json()
        except requests.RequestException:
            print(f"Broker {url} unavailable, trying next...")
    return None, None


for i in range(1, 501):
    url, result = send(f"Order number {i}")
    print("Sent:", i, "via", url)
    time.sleep(1)