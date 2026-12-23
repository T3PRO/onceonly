"""PostgreSQL: a store for the middleware, and `once` for work in the same database."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import psycopg

from .core import Answer, Busy, Claim, Different, Finished, Started

Conn = psycopg.Connection[Any]
SCHEMA = """
CREATE TABLE IF NOT EXISTS onceonly (
    key text PRIMARY KEY,
    fingerprint text NOT NULL,
    token text NOT NULL,
    leased_until timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    answer text
);
CREATE INDEX IF NOT EXISTS onceonly_expires ON onceonly (expires_at);
"""

# One statement decides who starts. A row can be taken when it is too old, or when the first
# request lost its lease before it could answer.
_CLAIM = """
INSERT INTO onceonly AS o (key, fingerprint, token, leased_until, expires_at)
VALUES (%(key)s, %(fingerprint)s, %(token)s, clock_timestamp() + make_interval(secs => %(lease)s),
        clock_timestamp() + make_interval(secs => greatest(%(keep)s, %(lease)s)))
ON CONFLICT (key) DO UPDATE
SET fingerprint = excluded.fingerprint, token = excluded.token, answer = NULL,
    leased_until = excluded.leased_until, expires_at = excluded.expires_at
WHERE o.expires_at <= clock_timestamp()
   OR (o.answer IS NULL AND o.leased_until <= clock_timestamp()
       AND o.fingerprint = excluded.fingerprint)
RETURNING token
"""


class PostgresStore:
    """`connect` gives a connection for one operation, for example `pool.connection`."""

    def __init__(self, connect: Callable[[], AbstractContextManager[Conn]]) -> None:
        self._connect = connect

    def create_table(self) -> None:
        with self._connect() as conn:
            conn.execute(SCHEMA)

    def claim(self, key: str, fingerprint: str, lease: float, keep: float) -> Claim:
        token = uuid4().hex
        values = {
            "key": key,
            "fingerprint": fingerprint,
            "token": token,
            "lease": lease,
            "keep": keep,
        }
        while True:
            with self._connect() as conn:
                if conn.execute(_CLAIM, values).fetchone():
                    return Started(token)
                row = conn.execute(
                    "SELECT fingerprint, answer,"
                    " extract(epoch FROM leased_until - clock_timestamp())::float8"
                    " FROM onceonly WHERE key = %s",
                    (key,),
                ).fetchone()
            if row is None:
                continue  # Released between the two statements: try again.
            if row[0] != fingerprint:
                return Different()
            if row[1] is not None:
                return Finished(Answer.load(row[1]))
            return Busy(max(0.0, row[2]))

    def complete(self, key: str, token: str, answer: Answer, keep: float) -> bool:
        with self._connect() as conn:
            changed = conn.execute(
                "UPDATE onceonly SET answer = %s,"
                " expires_at = clock_timestamp() + make_interval(secs => %s)"
                " WHERE key = %s AND token = %s AND answer IS NULL",
                (answer.dump(), keep, key, token),
            )
            return changed.rowcount == 1

    def release(self, key: str, token: str) -> None:
        with self._connect() as conn:
            conn.execute(
                "DELETE FROM onceonly WHERE key = %s AND token = %s AND answer IS NULL",
                (key, token),
            )

    def delete_expired(self) -> int:
        with self._connect() as conn:
            done = conn.execute("DELETE FROM onceonly WHERE expires_at <= clock_timestamp()")
            return done.rowcount


class DifferentRequest(ValueError):
    """The key was used before with other input."""


@dataclass
class Slot:
    """`done` is true when an earlier transaction already did the work. `result` is its result."""

    done: bool = False
    result: Any = None


@contextmanager
def once(conn: Conn, key: str, payload: Any, *, keep_days: float = 30) -> Iterator[Slot]:
    """Do work in this database exactly once, also when the process dies in the middle.

        with once(conn, f"charge:{key}", payload) as slot:
            if not slot.done:
                conn.execute("INSERT INTO charge ...")
                slot.result = {"id": 7}
        return slot.result

    The key and the work are in one transaction, so both exist or neither does. A second caller
    waits at the INSERT until the first one ends. Use the default isolation level.
    """
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()
    with conn.transaction():
        values = {
            "key": key,
            "fingerprint": digest,
            "token": "transaction",
            "lease": 0,
            "keep": keep_days * 86400,
        }
        if conn.execute(_CLAIM, values).fetchone():
            slot = Slot()
            yield slot
            conn.execute(
                "UPDATE onceonly SET answer = %s WHERE key = %s", (json.dumps(slot.result), key)
            )
            return
        row = conn.execute(
            "SELECT fingerprint, answer FROM onceonly WHERE key = %s", (key,)
        ).fetchone()
        if row is None or row[0] != digest:
            raise DifferentRequest(f"key {key!r} was used with other input")
        yield Slot(done=True, result=json.loads(row[1]))
