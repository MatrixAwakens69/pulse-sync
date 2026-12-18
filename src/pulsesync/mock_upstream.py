"""Offline paginated REST upstream used by the local Compose stack."""

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import PlainTextResponse

app = FastAPI(title="PulseSync Mock Upstream", docs_url=None, redoc_url=None)
_RECORDS = (
    {
        "event_id": "fixture-event-001",
        "event_type": "contact.created",
        "entity_type": "contact",
        "entity_id": "contact-001",
        "updated_at": "2026-01-01T10:00:00Z",
        "data": {"id": "contact-001", "name": "Avery Stone", "email": "avery@example.test"},
    },
    {
        "event_id": "fixture-event-002",
        "event_type": "contact.updated",
        "entity_type": "contact",
        "entity_id": "contact-001",
        "updated_at": "2026-01-02T10:00:00Z",
        "data": {"id": "contact-001", "name": "Avery Stone", "email": "avery.stone@example.test"},
    },
    {
        "event_id": "fixture-event-003",
        "event_type": "contact.created",
        "entity_type": "contact",
        "entity_id": "contact-002",
        "updated_at": "2026-01-03T10:00:00Z",
        "data": {"id": "contact-002", "name": "Morgan Lee", "email": "morgan@example.test"},
    },
    {
        "event_id": "fixture-event-004",
        "event_type": "ticket.created",
        "entity_type": "ticket",
        "entity_id": "ticket-101",
        "updated_at": "2026-01-04T10:00:00Z",
        "data": {"id": "ticket-101", "subject": "Unable to sign in", "status": "open"},
    },
    {
        "event_id": "fixture-event-005",
        "event_type": "ticket.updated",
        "entity_type": "ticket",
        "entity_id": "ticket-101",
        "updated_at": "2026-01-05T10:00:00Z",
        "data": {"id": "ticket-101", "subject": "Unable to sign in", "status": "resolved"},
    },
)


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/records")
async def records(
    limit: int = Query(default=2, ge=1, le=100),
    cursor: str | None = None,
    simulate: str | None = None,
) -> dict[str, object]:
    if simulate == "429":
        raise HTTPException(
            status_code=429, detail="fixture rate limited", headers={"Retry-After": "2"}
        )
    if simulate == "503":
        raise HTTPException(status_code=503, detail="fixture upstream unavailable")
    try:
        start = int(cursor) if cursor is not None else 0
    except ValueError as error:
        raise HTTPException(status_code=400, detail="invalid cursor") from error
    if start < 0 or start > len(_RECORDS):
        raise HTTPException(status_code=400, detail="cursor outside fixture range")
    end = min(start + limit, len(_RECORDS))
    return {
        "items": list(_RECORDS[start:end]),
        "next_cursor": str(end) if end < len(_RECORDS) else None,
        "resume_cursor": str(start),
    }


@app.get("/malformed", response_class=PlainTextResponse)
async def malformed() -> str:
    return "this is not JSON"
