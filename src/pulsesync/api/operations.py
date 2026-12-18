import hmac
import json
import re
from typing import Any, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from pydantic import BaseModel, Field

from ..connectors.base import ConnectorError
from ..connectors.rest import RestConnector, connector_config_from_mapping
from ..persistence.repositories import (
    ConnectorRepository,
    JobRepository,
    SyncAlreadyRunning,
    SyncRunRepository,
)
from ..resilience.circuit_breaker import CircuitOpenError
from ..workers.sync import SyncRunner

router = APIRouter(prefix="/operations", tags=["operations"])
_CONNECTOR_KEY = re.compile(r"^[a-z][a-z0-9_-]{0,62}$")


class ConnectorInput(BaseModel):
    connector_key: str = Field(pattern=r"^[a-z][a-z0-9_-]{0,62}$")
    kind: Literal["REST_POLL", "EVENT_STREAM"]
    config: dict[str, Any]
    enabled: bool = True


async def require_operations_token(
    request: Request,
    x_operations_token: str | None = Header(default=None),
) -> None:
    expected = request.app.state.settings.operations_token
    if not expected:
        raise HTTPException(status_code=503, detail="operations API is not configured")
    if x_operations_token is None or not hmac.compare_digest(
        x_operations_token.encode("utf-8"), expected.encode("utf-8")
    ):
        raise HTTPException(status_code=401, detail="invalid operations token")


def _mapping(value: Any) -> dict[str, Any]:
    decoded = json.loads(value) if isinstance(value, str) else value
    return decoded if isinstance(decoded, dict) else {}


def _redact(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: "[REDACTED]"
            if any(
                word in key.lower()
                for word in (
                    "secret",
                    "token",
                    "password",
                    "api_key",
                    "apikey",
                    "credential",
                    "authorization",
                )
            )
            else _redact(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_redact(item) for item in value]
    return value


def _connector_dict(row: Any) -> dict[str, Any]:
    return {
        "connector_key": row["connector_key"],
        "kind": row["kind"],
        "enabled": row["enabled"],
        "config": _redact(_mapping(row["config"])),
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


@router.get("/connectors", dependencies=[Depends(require_operations_token)])
async def list_connectors(request: Request) -> dict[str, Any]:
    rows = await ConnectorRepository(request.app.state.db).list()
    return {"items": [_connector_dict(row) for row in rows]}


@router.post("/connectors", status_code=201, dependencies=[Depends(require_operations_token)])
async def upsert_connector(body: ConnectorInput, request: Request) -> dict[str, Any]:
    if not _CONNECTOR_KEY.fullmatch(body.connector_key):
        raise HTTPException(status_code=422, detail="invalid connector key")
    repository = ConnectorRepository(request.app.state.db)
    await repository.upsert(body.connector_key, body.kind, body.config, body.enabled)
    row = await repository.get(body.connector_key)
    if row is None:
        raise RuntimeError("connector disappeared after it was saved")
    return _connector_dict(row)


@router.get(
    "/connectors/{connector_key}",
    dependencies=[Depends(require_operations_token)],
)
async def connector_status(connector_key: str, request: Request) -> dict[str, Any]:
    row = await ConnectorRepository(request.app.state.db).get(connector_key)
    if row is None:
        raise HTTPException(status_code=404, detail="connector not found")
    async with request.app.state.db.acquire() as connection:
        health = await connection.fetchrow(
            """SELECT breaker_state, consecutive_failures, opened_until, last_success_at,
                last_failure_at, last_failure_code, probe_until
            FROM connector_health WHERE connector_key = $1""",
            connector_key,
        )
        cursors = await connection.fetch(
            """SELECT scope, cursor, version, updated_at FROM sync_cursors
            WHERE connector_key = $1 ORDER BY scope""",
            connector_key,
        )
    return {
        "connector": _connector_dict(row),
        "health": dict(health) if health else None,
        "cursors": [
            {
                "scope": item["scope"],
                "cursor": _mapping_cursor(item["cursor"]),
                "version": item["version"],
                "updated_at": item["updated_at"],
            }
            for item in cursors
        ],
    }


def _mapping_cursor(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


@router.post(
    "/connectors/{connector_key}/sync",
    dependencies=[Depends(require_operations_token)],
)
async def trigger_sync(
    connector_key: str,
    request: Request,
    scope: str = Query(default="default", min_length=1, max_length=256),
) -> dict[str, Any]:
    repository = ConnectorRepository(request.app.state.db)
    row = await repository.get(connector_key)
    if row is None:
        raise HTTPException(status_code=404, detail="connector not found")
    if not row["enabled"]:
        raise HTTPException(status_code=409, detail="connector is disabled")
    if row["kind"] != "REST_POLL":
        raise HTTPException(status_code=422, detail="only REST_POLL connectors can be triggered")

    try:
        config = connector_config_from_mapping(connector_key, _mapping(row["config"]))
        connector = RestConnector(config)
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error

    settings = request.app.state.settings
    try:
        result = await SyncRunner(
            request.app.state.db,
            max_attempts=settings.max_attempts,
            lease_seconds=settings.sync_lease_seconds,
            redis=request.app.state.redis,
        ).run(connector, scope)
    except SyncAlreadyRunning as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except (ConnectorError, CircuitOpenError, ValueError) as error:
        code = getattr(error, "failure_code", "SYNC_FAILED")
        raise HTTPException(
            status_code=502, detail={"code": code, "message": str(error)}
        ) from error
    finally:
        await connector.close()
    return {
        "run_id": result.run_id,
        "connector_key": result.connector_key,
        "scope": result.scope,
        "pages_processed": result.pages_processed,
        "jobs_enqueued": result.jobs_enqueued,
        "cursor": result.cursor,
    }


@router.get("/sync-runs", dependencies=[Depends(require_operations_token)])
async def list_sync_runs(
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
) -> dict[str, Any]:
    rows = await SyncRunRepository(request.app.state.db).list(limit, offset)
    return {"items": [dict(row) for row in rows], "limit": limit, "offset": offset}


@router.get("/sync-runs/{run_id}", dependencies=[Depends(require_operations_token)])
async def get_sync_run(run_id: str, request: Request) -> dict[str, Any]:
    try:
        row = await SyncRunRepository(request.app.state.db).get(run_id)
    except ValueError as error:
        raise HTTPException(status_code=400, detail="invalid sync run ID") from error
    if row is None:
        raise HTTPException(status_code=404, detail="sync run not found")
    return dict(row)


@router.get("/dlq", dependencies=[Depends(require_operations_token)])
async def list_dead_letters(
    request: Request,
    status: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
) -> dict[str, Any]:
    try:
        rows = await JobRepository(request.app.state.db).list_dead_letters(
            status=status, limit=limit, offset=offset
        )
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    return {"items": [dict(row) for row in rows], "limit": limit, "offset": offset}


@router.post(
    "/dlq/{dlq_id}/replay",
    status_code=202,
    dependencies=[Depends(require_operations_token)],
)
async def replay_dead_letter(dlq_id: str, request: Request) -> dict[str, Any]:
    try:
        job = await JobRepository(request.app.state.db).request_replay(
            dlq_id, request.app.state.settings.max_attempts
        )
    except KeyError as error:
        raise HTTPException(status_code=404, detail="DLQ item not found") from error
    except ValueError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    return {"accepted": True, "job_id": job.id, "status": job.status}
