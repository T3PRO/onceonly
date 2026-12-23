"""The protocol, without a web framework and without a database.

claim      Started: do the work. Finished: here is the old answer. Busy: somebody is doing it.
           Different: this key was used for another request.
complete   Keep the answer. False means that the lease was lost, and nothing was written.
release    The work failed cleanly, so the next try may start at once.
"""

from __future__ import annotations

import base64
import hashlib
import json
import threading
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Protocol
from uuid import uuid4

HEADER = "idempotency-key"
REPLAYED = "idempotent-replayed"
# These belong to one connection or one moment, so they are not repeated.
NOT_KEPT = {"set-cookie", "date", "server", "content-length", "transfer-encoding", "connection"}


@dataclass(frozen=True)
class Answer:
    status: int
    headers: tuple[tuple[str, str], ...]
    body: bytes
    too_large: bool = False

    def dump(self) -> str:
        body = base64.b64encode(self.body).decode()
        return json.dumps([self.status, self.headers, body, self.too_large])

    @classmethod
    def load(cls, text: str) -> Answer:
        status, headers, body, too_large = json.loads(text)
        kept = tuple((name, value) for name, value in headers)
        return cls(status, kept, base64.b64decode(body), too_large)


@dataclass(frozen=True)
class Started:
    token: str


@dataclass(frozen=True)
class Finished:
    answer: Answer


@dataclass(frozen=True)
class Busy:
    retry_after: float


@dataclass(frozen=True)
class Different:
    pass


Claim = Started | Finished | Busy | Different


class Store(Protocol):
    def claim(self, key: str, fingerprint: str, lease: float, keep: float) -> Claim: ...

    def complete(self, key: str, token: str, answer: Answer, keep: float) -> bool: ...

    def release(self, key: str, token: str) -> None: ...


@dataclass
class _Entry:
    fingerprint: str
    token: str
    leased_until: float
    expires: float
    answer: Answer | None = None


class MemoryStore:
    """For tests and for a server with one process."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._entries: dict[str, _Entry] = {}
        self._lock = threading.Lock()

    def claim(self, key: str, fingerprint: str, lease: float, keep: float) -> Claim:
        now = self._clock()
        with self._lock:
            self._entries = {k: e for k, e in self._entries.items() if e.expires > now}
            entry = self._entries.get(key)
            if entry:
                if entry.fingerprint != fingerprint:
                    return Different()
                if entry.answer:
                    return Finished(entry.answer)
                if entry.leased_until > now:
                    return Busy(entry.leased_until - now)
            token = uuid4().hex
            until = now + lease
            self._entries[key] = _Entry(fingerprint, token, until, max(now + keep, until))
            return Started(token)

    def complete(self, key: str, token: str, answer: Answer, keep: float) -> bool:
        with self._lock:
            entry = self._entries.get(key)
            if entry is None or entry.token != token or entry.answer:
                return False
            entry.answer = answer
            entry.expires = self._clock() + keep
            return True

    def release(self, key: str, token: str) -> None:
        with self._lock:
            entry = self._entries.get(key)
            if entry and entry.token == token and entry.answer is None:
                del self._entries[key]


@dataclass(frozen=True)
class Rules:
    """How a middleware treats requests."""

    methods: frozenset[str] = frozenset({"POST", "PATCH"})
    # Paths for which a request without a key is refused.
    required: tuple[str, ...] = ()
    # Longer than your slowest request: when it ends, a retry may start the work again.
    lease_seconds: float = 60
    keep_seconds: float = 24 * 3600
    max_body: int = 1024 * 1024
    # Server errors are not kept, so that a retry can succeed.
    keeps: Callable[[int], bool] = field(default=lambda status: status < 500)

    def is_required(self, path: str) -> bool:
        return any(path == p or path.startswith(p.rstrip("/") + "/") for p in self.required)


def storage_key(user: str, method: str, path: str, key: str) -> str:
    """One user can never get the answer of another one, even with the same key."""
    return hashlib.sha256(json.dumps([user, method, path, key]).encode()).hexdigest()


def fingerprint(query: str, content_type: str, body: bytes) -> str:
    head = json.dumps([query, content_type]).encode()
    return hashlib.sha256(head + b"\0" + body).hexdigest()


def is_valid_key(key: str) -> bool:
    return 8 <= len(key) <= 255 and key.isascii() and key.isprintable()


def kept_headers(headers: Iterable[tuple[str, str]]) -> tuple[tuple[str, str], ...]:
    return tuple((name, value) for name, value in headers if name.lower() not in NOT_KEPT)


PROBLEMS = {
    "missing": (400, "This request needs an Idempotency-Key header."),
    "invalid": (400, "The Idempotency-Key must have 8 to 255 printable ASCII characters."),
    "busy": (409, "The first request with this key is still running. Try again soon."),
    "different": (422, "This Idempotency-Key was already used for a different request."),
    "gone": (409, "The request was done before, but its answer was too large to keep."),
    "body": (413, "The request body is too large for an idempotent request."),
}


def problem(name: str, retry_after: float | None = None) -> Answer:
    status, detail = PROBLEMS[name]
    headers = [("content-type", "application/problem+json")]
    if retry_after is not None:
        # The lease is the longest wait. Most requests end much earlier.
        headers.append(("retry-after", str(max(1, min(5, round(retry_after))))))
    return Answer(status, tuple(headers), json.dumps({"status": status, "detail": detail}).encode())


def answer_for(claim: Finished | Busy | Different) -> Answer:
    if isinstance(claim, Different):
        return problem("different")
    if isinstance(claim, Busy):
        return problem("busy", claim.retry_after)
    if claim.answer.too_large:
        return problem("gone")
    old = claim.answer
    return Answer(old.status, (*old.headers, (REPLAYED, "true")), old.body)
