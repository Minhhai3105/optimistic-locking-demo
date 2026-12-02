from contextlib import asynccontextmanager
import time

from fastapi import Depends, FastAPI, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import update
from sqlalchemy.orm import Session

from app.db import Base, engine, get_db
from app.models import Document, utc_now


@asynccontextmanager
async def lifespan(_: FastAPI):
    Base.metadata.create_all(bind=engine)
    yield


app = FastAPI(
    title="Optimistic Locking Demo API",
    description="Demonstrates Lost Update vs. Version-Based Optimistic Locking (Compare-and-Swap) in PostgreSQL.",
    version="1.0.0",
    lifespan=lifespan,
)


class CreateDocumentRequest(BaseModel):
    title: str = Field(..., min_length=1, max_length=200)
    content: str = ""


class UnsafeUpdateRequest(BaseModel):
    title: str = Field(..., min_length=1, max_length=200)
    content: str
    delay_ms: int = Field(0, ge=0, le=3000)


class OptimisticUpdateRequest(BaseModel):
    title: str = Field(..., min_length=1, max_length=200)
    content: str
    expected_version: int = Field(..., ge=1)
    delay_ms: int = Field(0, ge=0, le=3000)


class IncrementRetryRequest(BaseModel):
    delta: int = Field(1, ge=1, le=100)
    max_retries: int = Field(20, ge=1, le=100)


def _serialize(doc: Document) -> dict:
    return {
        "id": doc.id,
        "title": doc.title,
        "content": doc.content,
        "edit_count": doc.edit_count,
        "version": doc.version,
        "updated_at": doc.updated_at.isoformat(),
    }


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/documents", status_code=status.HTTP_201_CREATED)
def create_document(body: CreateDocumentRequest, db: Session = Depends(get_db)) -> dict:
    doc = Document(title=body.title, content=body.content, edit_count=0, version=1)
    db.add(doc)
    db.commit()
    db.refresh(doc)
    return _serialize(doc)


@app.get("/documents/{doc_id}")
def get_document(doc_id: int, db: Session = Depends(get_db)) -> dict:
    doc = db.get(Document, doc_id)
    if doc is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Document not found")
    return _serialize(doc)


@app.put("/documents/{doc_id}/unsafe")
def update_document_unsafe(
    doc_id: int,
    body: UnsafeUpdateRequest,
    db: Session = Depends(get_db),
) -> dict:
    """Naive read-modify-write without version checks — vulnerable to Lost Updates."""
    doc = db.get(Document, doc_id)
    if doc is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Document not found")

    # Simulate user think-time or processing work between read and write.
    if body.delay_ms > 0:
        time.sleep(body.delay_ms / 1000.0)

    # Blind overwrite: ignores whether another transaction changed this row in the meantime.
    doc.title = body.title
    doc.content = body.content
    doc.edit_count = doc.edit_count + 1
    doc.version = doc.version + 1
    doc.updated_at = utc_now()
    db.commit()
    db.refresh(doc)
    return _serialize(doc)


@app.put("/documents/{doc_id}/optimistic")
def update_document_optimistic(
    doc_id: int,
    body: OptimisticUpdateRequest,
    db: Session = Depends(get_db),
) -> dict:
    """
    Optimistic Locking (Compare-and-Swap):
    Executes an atomic conditional UPDATE matching both id AND expected_version.
    If 0 rows are updated, another client modified the document first -> 409 Conflict.
    """
    existing = db.get(Document, doc_id)
    if existing is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Document not found")

    if body.delay_ms > 0:
        time.sleep(body.delay_ms / 1000.0)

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
        db.expire_all()
        latest = db.get(Document, doc_id)
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "error": "OPTIMISTIC_LOCK_CONFLICT",
                "message": (
                    f"Stale version {body.expected_version}. "
                    f"Document was already updated to version {latest.version if latest else 'unknown'}."
                ),
                "expected_version": body.expected_version,
                "current_document": _serialize(latest) if latest else None,
            },
        )

    db.commit()
    db.expire_all()
    updated = db.get(Document, doc_id)
    assert updated is not None
    return _serialize(updated)


@app.post("/documents/{doc_id}/increment-with-retry")
def increment_with_optimistic_retry(
    doc_id: int,
    body: IncrementRetryRequest,
    db: Session = Depends(get_db),
) -> dict:
    """
    Optimistic Locking + Automatic Retry Loop:
    Reads current state, computes next value, attempts atomic version-checked UPDATE.
    On conflict (rowcount == 0), refreshes and retries until it wins or exhausts max_retries.
    """
    attempts = 0
    for attempts in range(1, body.max_retries + 1):
        db.expire_all()
        doc = db.get(Document, doc_id)
        if doc is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Document not found")

        expected_version = doc.version
        new_count = doc.edit_count + body.delta

        stmt = (
            update(Document)
            .where(Document.id == doc_id, Document.version == expected_version)
            .values(
                edit_count=new_count,
                version=expected_version + 1,
                updated_at=utc_now(),
            )
        )
        result = db.execute(stmt)
        if result.rowcount == 1:
            db.commit()
            db.expire_all()
            updated = db.get(Document, doc_id)
            assert updated is not None
            return {
                "document": _serialize(updated),
                "attempts": attempts,
                "retries": attempts - 1,
            }
        db.rollback()

    raise HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail={
            "error": "MAX_RETRIES_EXCEEDED",
            "message": f"Could not commit after {body.max_retries} optimistic attempts.",
        },
    )
