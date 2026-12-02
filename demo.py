"""
Interactive Concurrency Demo for Optimistic Locking.

Runs 3 live scenarios against the FastAPI + PostgreSQL service:
  1. Unsafe Update (No Locking)           -> Demonstrates the Lost Update bug.
  2. Optimistic Locking (Version Check)   -> Prevents Lost Update with HTTP 409 Conflict.
  3. Optimistic Locking + Retry Loop      -> 10 concurrent workers, 0 lost increments.

Usage:
  API_BASE_URL=http://127.0.0.1:8031 python demo.py
"""

from concurrent.futures import ThreadPoolExecutor
from os import environ
import threading

import httpx

BASE_URL = environ.get("API_BASE_URL", "http://127.0.0.1:8031")


def section(title: str) -> None:
    print(f"\n{'=' * 72}\n{title}\n{'=' * 72}")


def scenario_1_unsafe_lost_update() -> None:
    section("SCENARIO 1: Unsafe Update (No Locking) -> Lost Update Bug")
    with httpx.Client(base_url=BASE_URL, timeout=10.0) as client:
        doc = client.post(
            "/documents",
            json={"title": "Q4 Roadmap", "content": "Initial draft"},
        ).json()
        doc_id = doc["id"]
        print(f"Created document #{doc_id}: version={doc['version']}, edit_count={doc['edit_count']}")

        barrier = threading.Barrier(2)

        def edit_unsafe(user: str, content: str, delay_ms: int) -> tuple[str, int, dict]:
            with httpx.Client(base_url=BASE_URL, timeout=10.0) as c:
                # Both Alice and Bob read the same initial state before writing.
                snapshot = c.get(f"/documents/{doc_id}").json()
                print(f"  [{user}] READ  version={snapshot['version']}, content={snapshot['content']!r}")
                barrier.wait()
                resp = c.put(
                    f"/documents/{doc_id}/unsafe",
                    json={"title": "Q4 Roadmap", "content": content, "delay_ms": delay_ms},
                )
                return user, resp.status_code, resp.json()

        with ThreadPoolExecutor(max_workers=2) as pool:
            f_alice = pool.submit(edit_unsafe, "Alice", "Alice's section", 50)
            f_bob = pool.submit(edit_unsafe, "Bob  ", "Bob's section", 180)
            for fut in (f_alice, f_bob):
                user, code, payload = fut.result()
                print(f"  [{user}] WRITE HTTP {code} -> content={payload['content']!r}, edit_count={payload['edit_count']}")

        final = client.get(f"/documents/{doc_id}").json()
        print(
            f"--> RESULT: Final content is {final['content']!r} (edit_count={final['edit_count']}). "
            "Alice's update was SILENTLY OVERWRITTEN (Lost Update)!"
        )


def scenario_2_optimistic_conflict() -> None:
    section("SCENARIO 2: Optimistic Locking (Version Check) -> 409 Conflict")
    with httpx.Client(base_url=BASE_URL, timeout=10.0) as client:
        doc = client.post(
            "/documents",
            json={"title": "Release Checklist", "content": "Initial draft"},
        ).json()
        doc_id = doc["id"]
        print(f"Created document #{doc_id}: version={doc['version']}")

        barrier = threading.Barrier(2)

        def edit_optimistic(user: str, content: str, delay_ms: int) -> tuple[str, int, dict]:
            with httpx.Client(base_url=BASE_URL, timeout=10.0) as c:
                snapshot = c.get(f"/documents/{doc_id}").json()
                seen_version = snapshot["version"]
                print(f"  [{user}] READ  version={seen_version}")
                barrier.wait()
                resp = c.put(
                    f"/documents/{doc_id}/optimistic",
                    json={
                        "title": "Release Checklist",
                        "content": content,
                        "expected_version": seen_version,
                        "delay_ms": delay_ms,
                    },
                )
                return user, resp.status_code, resp.json()

        with ThreadPoolExecutor(max_workers=2) as pool:
            f_alice = pool.submit(edit_optimistic, "Alice", "Alice's approved draft", 30)
            f_bob = pool.submit(edit_optimistic, "Bob  ", "Bob's stale draft", 180)
            for fut in (f_alice, f_bob):
                user, code, payload = fut.result()
                if code == 200:
                    print(
                        f"  [{user}] WRITE HTTP 200 OK       -> version={payload['version']}, content={payload['content']!r}"
                    )
                else:
                    detail = payload["detail"]
                    print(
                        f"  [{user}] WRITE HTTP {code} CONFLICT -> {detail['error']}: {detail['message']}"
                    )

        final = client.get(f"/documents/{doc_id}").json()
        print(
            f"--> RESULT: Final version={final['version']}, content={final['content']!r}. "
            "No silent overwrite — Bob is prompted to reload version 2 and merge."
        )


def scenario_3_optimistic_retry_storm() -> None:
    section("SCENARIO 3: 10 Concurrent Workers with Optimistic Retry -> 0 Lost Increments")
    workers = 10
    with httpx.Client(base_url=BASE_URL, timeout=15.0) as client:
        doc = client.post(
            "/documents",
            json={"title": "Page View Counter", "content": "Shared metrics"},
        ).json()
        doc_id = doc["id"]
        barrier = threading.Barrier(workers)

        def worker(idx: int) -> dict:
            with httpx.Client(base_url=BASE_URL, timeout=15.0) as c:
                barrier.wait()
                resp = c.post(
                    f"/documents/{doc_id}/increment-with-retry",
                    json={"delta": 1, "max_retries": 30},
                )
                resp.raise_for_status()
                return {"worker": idx, **resp.json()}

        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(worker, range(1, workers + 1)))

        total_retries = sum(r["retries"] for r in results)
        for r in results:
            print(
                f"  [Worker {r['worker']:02d}] HTTP 200 OK -> attempts={r['attempts']} "
                f"(retries={r['retries']}), committed version={r['document']['version']}"
            )

        final = client.get(f"/documents/{doc_id}").json()
        print(
            f"--> RESULT: Expected edit_count={workers}, Actual edit_count={final['edit_count']}, "
            f"Final version={final['version']}, Total conflict retries={total_retries}."
        )


if __name__ == "__main__":
    scenario_1_unsafe_lost_update()
    scenario_2_optimistic_conflict()
    scenario_3_optimistic_retry_storm()
