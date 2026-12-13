"""Checks that the three brokers hold the same pending messages.

Usage:
    python consistency_check.py

Exit code: 0 = consistent, 1 = inconsistent, 2 = cannot verify
(fewer than two brokers answer).

The check compares, for every queue, the id AND a fingerprint of the body of
each pending message, so it detects both a message that is missing on a broker
and a message whose content differs between brokers.
"""

import sys
import time

import requests

BROKERS = {
    "broker1": "http://localhost:8001",
    "broker2": "http://localhost:8002",
    "broker3": "http://localhost:8003",
}


def fetch_snapshots(brokers=BROKERS, timeout=5):
    """Ask every broker for its pending messages.
    A broker that does not answer gets None."""
    snapshots = {}

    for name, url in brokers.items():
        try:
            r = requests.get(f"{url}/snapshot", timeout=timeout)
            r.raise_for_status()
            snapshots[name] = r.json()["pending"]
        except (requests.RequestException, KeyError, ValueError):
            snapshots[name] = None

    return snapshots


def compare(snapshots, only_queues=None):
    """Compare the snapshots of the brokers.

    snapshots: {broker_name: {queue: {message_id: fingerprint}}, or None}
    only_queues: optional list of queues to look at (ignores the others).
    """
    reachable = [n for n, s in snapshots.items() if s is not None]
    unreachable = [n for n, s in snapshots.items() if s is None]

    keys = set()

    for name in reachable:
        for queue, messages in snapshots[name].items():
            if only_queues is not None and queue not in only_queues:
                continue

            for message_id in messages:
                keys.add((queue, message_id))

    missing = []
    different = []
    identical = 0

    for queue, message_id in sorted(keys):
        digests = {
            name: snapshots[name].get(queue, {}).get(message_id)
            for name in reachable
        }

        absent = [n for n, d in digests.items() if d is None]
        present = {n: d for n, d in digests.items() if d is not None}

        problem = False

        if absent:
            missing.append(
                {"queue": queue, "id": message_id, "missing_on": absent}
            )
            problem = True

        if len(set(present.values())) > 1:
            different.append(
                {"queue": queue, "id": message_id, "digests": present}
            )
            problem = True

        if not problem:
            identical += 1

    verifiable = len(reachable) >= 2

    return {
        "reachable": reachable,
        "unreachable": unreachable,
        "verifiable": verifiable,
        "total": len(keys),
        "identical": identical,
        "missing": missing,
        "different": different,
        "consistent": verifiable and not missing and not different,
    }


def verify(brokers=BROKERS, only_queues=None, attempts=4, delay=1.5):
    """Take snapshots and compare them. If they differ, wait and try again:
    a difference caused by an acknowledgement that is still travelling between
    two brokers disappears by itself, a real inconsistency does not."""
    report = None

    for attempt in range(attempts):
        report = compare(fetch_snapshots(brokers), only_queues)

        if report["consistent"] or not report["verifiable"]:
            break

        if attempt < attempts - 1:
            time.sleep(delay)

    return report


def print_report(report):
    names = ", ".join(report["reachable"]) or "(aucun)"
    down = ", ".join(report["unreachable"]) or "(aucun)"

    print("Vérification de la cohérence des brokers")
    print(f"  Brokers joignables   : {names}")
    print(f"  Brokers injoignables : {down}")

    if not report["verifiable"]:
        print("RÉSULTAT : VÉRIFICATION IMPOSSIBLE (moins de 2 brokers joignables)")
        return

    print(f"  Messages en attente (distincts)            : {report['total']}")
    print(f"    identiques sur tous les brokers joignables : {report['identical']}")
    print(f"    absents de certains brokers                : {len(report['missing'])}")
    print(f"    contenu différent d'un broker à l'autre    : {len(report['different'])}")

    for item in report["missing"][:15]:
        print(
            f"  - file '{item['queue']}', message {item['id'][:8]}... "
            f"absent de : {', '.join(item['missing_on'])}"
        )

    if len(report["missing"]) > 15:
        print(f"  ... et {len(report['missing']) - 15} autres messages absents")

    for item in report["different"][:15]:
        print(
            f"  - file '{item['queue']}', message {item['id'][:8]}... "
            "n'a pas le même contenu partout"
        )

    print("RÉSULTAT : COHÉRENT" if report["consistent"] else "RÉSULTAT : INCOHÉRENT")


def main():
    report = verify()
    print_report(report)

    if report["consistent"]:
        return 0

    return 1 if report["verifiable"] else 2


if __name__ == "__main__":
    sys.exit(main())