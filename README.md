# Optimistic Locking Demo (FastAPI + PostgreSQL 18)

A hands-on, runnable concurrency demonstration of **Optimistic Locking (Optimistic Concurrency Control / Compare-and-Swap)** using **Python**, **FastAPI**, **SQLAlchemy 2**, and **PostgreSQL 18**.

> Looking for the companion repository? See [pessimistic-locking-demo](https://github.com/Minhhai3105/pessimistic-locking-demo) for `SELECT ... FOR UPDATE`, `NOWAIT`, `SKIP LOCKED`, and deadlock-free lock ordering.

---

## 1. What Is Optimistic Locking?

**Optimistic Locking** assumes that write conflicts are **rare**, so transactions **do not hold database locks while reading or waiting for user input**. Instead, every record carries a monotonically increasing `version` number (or ETag / timestamp):

1. **Read** the row together with its current `version` (e.g. `version = 1`).
2. **Modify** the data in memory or in the user's browser — **no DB lock is held**.
3. **Commit** with an atomic conditional `UPDATE` that verifies the version has not changed:

```sql
UPDATE documents
SET title      = :title,
    content    = :content,
    edit_count = edit_count + 1,
    version    = version + 1
WHERE id = :doc_id
  AND version = :expected_version;
```

4. **Check `rowcount`:**
   - `rowcount == 1` → Update succeeded; the row is now at `version + 1`.
   - `rowcount == 0` → Another transaction modified the row first → **Conflict detected (`HTTP 409 Conflict`)**; the client reloads the latest version to merge or retry.

---

## 2. Visual Illustrations

### A. The Problem: Lost Update (No Locking)

When two users edit the same record concurrently without a version check, the second write silently overwrites the first write.

```mermaid
sequenceDiagram
    autonumber
    actor Alice
    actor Bob
    participant API as FastAPI
    participant DB as PostgreSQL

    Alice->>API: GET /documents/1
    API->>DB: SELECT * FROM documents WHERE id=1
    DB-->>Alice: version=1, content="Initial draft"

    Bob->>API: GET /documents/1
    API->>DB: SELECT * FROM documents WHERE id=1
    DB-->>Bob: version=1, content="Initial draft"

    Alice->>API: PUT /documents/1/unsafe ("Alice's section")
    API->>DB: UPDATE documents SET content="Alice's section" WHERE id=1
    DB-->>Alice: 200 OK (edit_count=1)

    Bob->>API: PUT /documents/1/unsafe ("Bob's section")
    API->>DB: UPDATE documents SET content="Bob's section" WHERE id=1
    DB-->>Bob: 200 OK (edit_count=1)

    Note over DB: LOST UPDATE! Alice's edit is permanently overwritten.
```

### B. The Solution: Version-Based Optimistic Locking (`409 Conflict`)

Both clients send the `expected_version` they originally read. PostgreSQL executes the conditional `UPDATE` atomically, so **at most one writer can win `version = 1 → 2`**.

```mermaid
sequenceDiagram
    autonumber
    actor Alice
    actor Bob
    participant API as FastAPI
    participant DB as PostgreSQL

    Alice->>API: GET /documents/1
    DB-->>Alice: version=1

    Bob->>API: GET /documents/1
    DB-->>Bob: version=1

    Alice->>API: PUT /documents/1/optimistic (expected_version=1)
    API->>DB: UPDATE documents SET version=2 WHERE id=1 AND version=1
    DB-->>API: rowcount = 1
    API-->>Alice: 200 OK (version=2)

    Bob->>API: PUT /documents/1/optimistic (expected_version=1)
    API->>DB: UPDATE documents SET version=2 WHERE id=1 AND version=1
    DB-->>API: rowcount = 0 (stale version!)
    API-->>Bob: 409 Conflict (returns latest version=2)

    Note over Bob,DB: Bob reloads version=2, merges changes, and resubmits with expected_version=2.
```

### C. Automatic Compare-and-Swap Retry Loop

For mergeable or idempotent operations (such as counters, tags, or inventory adjustments), the backend can automatically retry on conflict until `rowcount == 1`:

```mermaid
flowchart TD
    Start(["Start Request"]) --> Read["1. Read latest row & expected_version"]
    Read --> Compute["2. Compute new state in memory"]
    Compute --> CAS["3. Atomic UPDATE ... WHERE id=:id AND version=:expected_version"]
    CAS --> Check{"rowcount == 1?"}
    Check -- "Yes" --> Commit["COMMIT -> 200 OK"]
    Check -- "No (Conflict)" --> Budget{"Retries remaining?"}
    Budget -- "Yes" --> Rollback["ROLLBACK & refresh"] --> Read
    Budget -- "No" --> Fail["Return 409 MAX_RETRIES_EXCEEDED"]
```

---

## 3. Core Implementation (`app/main.py`)

```python
stmt = (
    update(Document)
    .where(Document.id == doc_id, Document.version == body.expected_version)
    .values(
        title=body.title,
        content=body.content,
        edit_count=Document.edit_count + 1,
        version=Document.version + 1,
        updated_at=utc_now(),
    )
)
result = db.execute(stmt)
if result.rowcount == 0:
    db.rollback()
    raise HTTPException(status_code=409, detail={"error": "OPTIMISTIC_LOCK_CONFLICT"})
db.commit()
```

Why is this safe under PostgreSQL `READ COMMITTED`?
When two concurrent transactions run `UPDATE ... WHERE id = 1 AND version = 1` at the exact same millisecond, PostgreSQL acquires an internal row-level lock during the `UPDATE`. Transaction 1 commits `version = 2`; Transaction 2 re-evaluates the `WHERE version = 1` predicate against the newly committed tuple, sees `2 != 1`, and yields `rowcount = 0`.

---

## 4. Optimistic vs. Pessimistic Locking

| Dimension | Optimistic Locking (this repo) | Pessimistic Locking ([companion repo](https://github.com/Minhhai3105/pessimistic-locking-demo)) |
| --- | --- | --- |
| Core mechanism | `version` column + conditional `UPDATE ... WHERE version = :v` | `SELECT ... FOR UPDATE` (`NOWAIT` / `SKIP LOCKED`) |
| Lock duration | No lock held across user think-time or read phase | Row lock held from `SELECT FOR UPDATE` until `COMMIT`/`ROLLBACK` |
| Conflict handling | Detects conflict at write time (`409 Conflict` / retry) | Prevents conflict up front by blocking peers |
| Deadlock risk | Very low (single-statement conditional write) | Possible when locking multiple rows out of order |
| Best suited for | Read-heavy workloads, web forms, collaborative editors, low contention | Financial ledgers, flash-sale stock deduction, job queues, high contention |
| Weakness | Retry storms under heavy write contention on a single hot row | Reduced concurrency / lock-wait timeouts if transactions stay open too long |

---

## 5. Project Structure & API Endpoints

```text
optimistic-locking-demo/
├── app/
│   ├── db.py                          # SQLAlchemy engine & PostgreSQL session
│   ├── models.py                      # Document table with version column
│   └── main.py                        # FastAPI endpoints (unsafe, optimistic, retry)
├── tests/
│   └── test_optimistic_locking.py     # Real PostgreSQL concurrency test suite
├── demo.py                            # Live 3-scenario concurrency simulation script
├── compose.yaml                       # PostgreSQL 18 + FastAPI Docker Compose stack
├── Dockerfile
└── requirements.txt
```

| Endpoint | Purpose |
| --- | --- |
| `POST /documents` | Create a new document starting at `version = 1` |
| `GET /documents/{id}` | Fetch current document state and `version` |
| `PUT /documents/{id}/unsafe` | Blind overwrite without version checking (reproduces Lost Update) |
| `PUT /documents/{id}/optimistic` | Version-checked update returning `200 OK` or `409 Conflict` |
| `POST /documents/{id}/increment-with-retry` | Compare-and-Swap retry loop for concurrent counter increments |

Interactive Swagger UI is available at `http://127.0.0.1:8031/docs` when running via Docker Compose.

---

## 6. Quick Start

### 1. Start PostgreSQL 18 + FastAPI

```sh
docker compose up -d --build --wait
```

### 2. Run the Automated Concurrency Test Suite

```sh
docker compose exec api python -m unittest discover -s tests -v
```

### 3. Run the Live 3-Scenario Concurrency Demo

```sh
docker compose exec -e API_BASE_URL=http://127.0.0.1:8000 api python demo.py
```

### 4. Stop and Clean Up

```sh
docker compose down -v
```

---

## 7. Verified Sample Output

Running `unittest` against PostgreSQL 18:

```text
test_concurrent_increments_with_retry_lose_zero_updates ... ok
test_concurrent_optimistic_updates_only_one_winner ... ok
test_stale_version_is_rejected_with_409_conflict ... ok
----------------------------------------------------------------------
Ran 3 tests in 0.117s

OK
```

Running `demo.py`:

```text
========================================================================
SCENARIO 1: Unsafe Update (No Locking) -> Lost Update Bug
========================================================================
Created document #4: version=1, edit_count=0
  [Bob  ] READ  version=1, content='Initial draft'
  [Alice] READ  version=1, content='Initial draft'
  [Alice] WRITE HTTP 200 -> content="Alice's section", edit_count=1
  [Bob  ] WRITE HTTP 200 -> content="Bob's section", edit_count=1
--> RESULT: Final content is "Bob's section" (edit_count=1). Alice's update was SILENTLY OVERWRITTEN (Lost Update)!

========================================================================
SCENARIO 2: Optimistic Locking (Version Check) -> 409 Conflict
========================================================================
Created document #5: version=1
  [Bob  ] READ  version=1
  [Alice] READ  version=1
  [Alice] WRITE HTTP 200 OK       -> version=2, content="Alice's approved draft"
  [Bob  ] WRITE HTTP 409 CONFLICT -> OPTIMISTIC_LOCK_CONFLICT: Stale version 1. Document was already updated to version 2.
--> RESULT: Final version=2, content="Alice's approved draft". No silent overwrite — Bob is prompted to reload version 2 and merge.

========================================================================
SCENARIO 3: 10 Concurrent Workers with Optimistic Retry -> 0 Lost Increments
========================================================================
  [Worker 01] HTTP 200 OK -> attempts=4 (retries=3), committed version=11
  [Worker 02] HTTP 200 OK -> attempts=4 (retries=3), committed version=10
  [Worker 03] HTTP 200 OK -> attempts=2 (retries=1), committed version=8
  ...
  [Worker 10] HTTP 200 OK -> attempts=1 (retries=0), committed version=2
--> RESULT: Expected edit_count=10, Actual edit_count=10, Final version=11, Total conflict retries=10.
```
