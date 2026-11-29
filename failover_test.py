import time
import requests

BROKERS = [
    "http://localhost:8001",
    "http://localhost:8002",
    "http://localhost:8003",
]


current = 0   


def send(i):
    global current
    for offset in range(len(BROKERS)):
        idx = (current + offset) % len(BROKERS)
        url = BROKERS[idx]
        try:
            r = requests.post(
                f"{url}/queues/failover/messages",
                json={"body": f"msg {i}"},
                timeout=1,
            )
            r.raise_for_status()
            current = idx
            return url
        except requests.RequestException:
            continue
    return None

print("Sending for 60 seconds. Stop broker1 in another window after ~15s.")
start = time.time()
last_url = None
last_ok_on_broker1 = None
i = 0

while time.time() - start < 60:
    i += 1
    t0 = time.time()
    url = send(i)
    elapsed = time.time() - start
    took = time.time() - t0

    if url is None:
        print(f"[{elapsed:5.1f}s] FAILED: no broker answered")
    else:
        if url == BROKERS[0]:
            last_ok_on_broker1 = time.time()
        if url != last_url:
            print(f"[{elapsed:5.1f}s] now using {url} (this send took {took*1000:.0f} ms)")
            if last_url == BROKERS[0] and last_ok_on_broker1:
                gap = time.time() - last_ok_on_broker1
                print(f"        >>> failover gap: {gap:.2f} s since last success on broker1")
            last_url = url
        elif took > 0.5:
            print(f"[{elapsed:5.1f}s] slow send: {took*1000:.0f} ms")
    time.sleep(0.2)

print("Done. Total messages attempted:", i)