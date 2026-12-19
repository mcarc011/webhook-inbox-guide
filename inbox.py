"""Synthetic webhook inbox demo. No external calls, credentials, or personal data."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Annotated, Any, Literal

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel


class ConflictingDelivery(ValueError):
    """A previously accepted event id has a different normalized payload."""


class Receipt(BaseModel):
    delivery_id: str
    accepted: Literal[True] = True
    duplicate: bool


class Inbox:
    def __init__(self, path: str | Path):
        self.path = str(path)
        with closing(self.connect()) as con:
            con.executescript("""
                CREATE TABLE IF NOT EXISTS inbox (
                    source TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    digest TEXT NOT NULL,
                    body TEXT NOT NULL,
                    PRIMARY KEY (source, event_id)
                );
                CREATE TABLE IF NOT EXISTS work (
                    source TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    state TEXT NOT NULL CHECK (state IN ('pending', 'done')),
                    PRIMARY KEY (source, event_id),
                    FOREIGN KEY (source, event_id) REFERENCES inbox(source, event_id)
                );
            """)

    def connect(self) -> sqlite3.Connection:
        # isolation_level=None leaves BEGIN/COMMIT entirely explicit here.
        con = sqlite3.connect(self.path, timeout=2.0, isolation_level=None)
        con.execute("PRAGMA foreign_keys = ON")
        return con

    def accept(self, source: str, event_id: str, payload: dict[str, Any]) -> bool:
        """Persist one inbox row and one work row; return True only for a new event."""
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
        digest = hashlib.sha256(body.encode("utf-8")).hexdigest()
        with closing(self.connect()) as con:
            try:
                # Acquire the write transaction before reading to serialize this decision.
                con.execute("BEGIN IMMEDIATE")
                row = con.execute(
                    "SELECT digest FROM inbox WHERE source = ? AND event_id = ?",
                    (source, event_id),
                ).fetchone()
                if row:
                    if row[0] != digest:
                        raise ConflictingDelivery("event id reused with a different payload")
                    con.commit()
                    return False
                con.execute(
                    "INSERT INTO inbox(source, event_id, digest, body) VALUES (?, ?, ?, ?)",
                    (source, event_id, digest, body),
                )
                con.execute(
                    "INSERT INTO work(source, event_id, state) VALUES (?, ?, 'pending')",
                    (source, event_id),
                )
                con.commit()
                return True
            except BaseException:
                con.rollback()
                raise


def create_app(path: str | Path) -> FastAPI:
    store = Inbox(path)
    app = FastAPI(title="Webhook Inbox Demo", version="0.1.0")

    @app.post(
        "/webhooks/demo",
        status_code=202,
        response_model=Receipt,
        responses={
            409: {"description": "Delivery id was reused with a different normalized payload"},
            503: {"description": "Database is temporarily busy; retry the same delivery id"},
        },
    )
    def receive(
        payload: dict[str, Any],
        delivery_id: Annotated[str, Header(alias="X-Delivery-ID", min_length=1, max_length=128)],
    ):
        # Real deployments must authenticate the source before accepting any payload.
        try:
            created = store.accept("demo", delivery_id, payload)
        except ConflictingDelivery as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=422, detail="payload cannot be normalized") from exc
        except sqlite3.OperationalError as exc:
            # Retry only transient lock contention, not arbitrary SQL/storage faults.
            code = getattr(exc, "sqlite_errorcode", None)
            primary_code = code & 0xFF if isinstance(code, int) else None
            if primary_code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                return JSONResponse(
                    status_code=503,
                    headers={"Retry-After": "1"},
                    content={"detail": "inbox busy; retry with the same delivery id"},
                )
            raise
        return {"delivery_id": delivery_id, "accepted": True, "duplicate": not created}

    return app


app = create_app(os.environ.get("WEBHOOK_DEMO_DB", "webhook-demo.sqlite3"))
