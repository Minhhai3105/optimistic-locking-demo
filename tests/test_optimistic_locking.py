from concurrent.futures import ThreadPoolExecutor
import threading
import unittest

from fastapi.testclient import TestClient

from app.db import Base, engine
from app.main import app


class OptimisticLockingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        Base.metadata.create_all(bind=engine)
        cls.client = TestClient(app)

    def test_stale_version_is_rejected_with_409_conflict(self) -> None:
        created = self.client.post(
            "/documents",
            json={"title": "Design Spec", "content": "v1 content"},
        )
        self.assertEqual(created.status_code, 201)
        doc_id = created.json()["id"]
        self.assertEqual(created.json()["version"], 1)

        # Client A succeeds with expected_version=1 -> moves row to version=2.
        first = self.client.put(
            f"/documents/{doc_id}/optimistic",
            json={"title": "Design Spec", "content": "Alice edit", "expected_version": 1},
        )
        self.assertEqual(first.status_code, 200)
        self.assertEqual(first.json()["version"], 2)
        self.assertEqual(first.json()["content"], "Alice edit")

        # Client B submits stale expected_version=1 -> rejected with 409 Conflict.
        stale = self.client.put(
            f"/documents/{doc_id}/optimistic",
            json={"title": "Design Spec", "content": "Bob stale edit", "expected_version": 1},
        )
        self.assertEqual(stale.status_code, 409)
        self.assertEqual(stale.json()["detail"]["error"], "OPTIMISTIC_LOCK_CONFLICT")
        self.assertEqual(stale.json()["detail"]["current_document"]["version"], 2)
        self.assertEqual(stale.json()["detail"]["current_document"]["content"], "Alice edit")

        # Client B reloads version=2 and succeeds -> moves row to version=3.
        retried = self.client.put(
            f"/documents/{doc_id}/optimistic",
            json={"title": "Design Spec", "content": "Bob merged edit", "expected_version": 2},
        )
        self.assertEqual(retried.status_code, 200)
        self.assertEqual(retried.json()["version"], 3)

    def test_concurrent_optimistic_updates_only_one_winner(self) -> None:
        doc_id = self.client.post(
            "/documents",
            json={"title": "Concurrent Doc", "content": "base"},
        ).json()["id"]

        workers = 6
        barrier = threading.Barrier(workers)

        def try_update(i: int) -> int:
            with TestClient(app) as c:
                barrier.wait()
                resp = c.put(
                    f"/documents/{doc_id}/optimistic",
                    json={
                        "title": "Concurrent Doc",
                        "content": f"writer-{i}",
                        "expected_version": 1,
                    },
                )
                return resp.status_code

        with ThreadPoolExecutor(max_workers=workers) as pool:
            statuses = list(pool.map(try_update, range(workers)))

        self.assertEqual(statuses.count(200), 1)
        self.assertEqual(statuses.count(409), workers - 1)

        final = self.client.get(f"/documents/{doc_id}").json()
        self.assertEqual(final["version"], 2)
        self.assertEqual(final["edit_count"], 1)

    def test_concurrent_increments_with_retry_lose_zero_updates(self) -> None:
        doc_id = self.client.post(
            "/documents",
            json={"title": "Counter Doc", "content": "metrics"},
        ).json()["id"]

        workers = 10
        barrier = threading.Barrier(workers)

        def increment(_: int) -> int:
            with TestClient(app) as c:
                barrier.wait()
                resp = c.post(
                    f"/documents/{doc_id}/increment-with-retry",
                    json={"delta": 1, "max_retries": 30},
                )
                return resp.status_code

        with ThreadPoolExecutor(max_workers=workers) as pool:
            statuses = list(pool.map(increment, range(workers)))

        self.assertTrue(all(code == 200 for code in statuses))
        final = self.client.get(f"/documents/{doc_id}").json()
        self.assertEqual(final["edit_count"], workers)
        self.assertEqual(final["version"], workers + 1)


if __name__ == "__main__":
    unittest.main()
