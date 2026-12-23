"""Middleware for FastAPI, Starlette and every other ASGI application."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, MutableMapping
from typing import Any

from .core import (
    HEADER,
    Answer,
    Rules,
    Started,
    Store,
    answer_for,
    fingerprint,
    is_valid_key,
    kept_headers,
    problem,
    storage_key,
)

Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]
App = Callable[[Scope, Receive, Send], Awaitable[None]]
log = logging.getLogger("onceonly")


def _header(scope: Scope, name: str) -> str | None:
    found = [value for key, value in scope["headers"] if key.lower() == name.encode()]
    return found[0].decode("latin-1") if found else None


def by_authorization(scope: Scope) -> str:
    return _header(scope, "authorization") or ""


class _TooLarge(Exception):
    pass


class IdempotencyMiddleware:
    """`user` tells who sends the request. The default uses the Authorization header."""

    def __init__(
        self,
        app: App,
        store: Store,
        rules: Rules | None = None,
        user: Callable[[Scope], str] = by_authorization,
    ) -> None:
        self.app = app
        self.store = store
        self.rules = rules or Rules()
        self.user = user

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["method"] not in self.rules.methods:
            return await self.app(scope, receive, send)
        key = _header(scope, HEADER)
        if key is None:
            if self.rules.is_required(scope["path"]):
                return await _send(problem("missing"), send)
            return await self.app(scope, receive, send)
        if not is_valid_key(key):
            return await _send(problem("invalid"), send)
        try:
            body = await self._read(receive)
        except _TooLarge:
            return await _send(problem("body"), send)
        if body is None:
            return None  # The client left before it had sent everything.

        rules = self.rules
        stored = storage_key(self.user(scope), scope["method"], scope["path"], key)
        query = scope.get("query_string", b"").decode("latin-1")
        print_ = fingerprint(query, _header(scope, "content-type") or "", body)
        claim = await asyncio.to_thread(
            self.store.claim, stored, print_, rules.lease_seconds, rules.keep_seconds
        )
        if not isinstance(claim, Started):
            return await _send(answer_for(claim), send)

        try:
            answer = await self._run(scope, receive, body)
        except Exception:
            # The application failed and said so. After a cancellation nobody knows what was
            # done, so then the lease stays and has to run out.
            await asyncio.to_thread(self.store.release, stored, claim.token)
            raise
        if rules.keeps(answer.status):
            large = len(answer.body) > rules.max_body
            kept = Answer(answer.status, kept_headers(answer.headers), answer.body)
            if large:
                kept = Answer(answer.status, (), b"", too_large=True)
            # Save first, send second: an answer that a client has seen can always be repeated.
            if not await asyncio.to_thread(
                self.store.complete, stored, claim.token, kept, rules.keep_seconds
            ):
                log.error("%s took longer than its lease: raise lease_seconds", scope["path"])
        else:
            await asyncio.to_thread(self.store.release, stored, claim.token)
        await _send(answer, send)

    async def _read(self, receive: Receive) -> bytes | None:
        body = bytearray()
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return None
            body += message.get("body", b"")
            if len(body) > self.rules.max_body:
                raise _TooLarge
            if not message.get("more_body"):
                return bytes(body)

    async def _run(self, scope: Scope, receive: Receive, body: bytes) -> Answer:
        given = False

        async def give() -> Message:
            nonlocal given
            if given:
                return await receive()
            given = True
            return {"type": "http.request", "body": body, "more_body": False}

        status, headers, parts = 0, [], bytearray()

        async def collect(message: Message) -> None:
            nonlocal status, headers
            if message["type"] == "http.response.start":
                status, headers = message["status"], list(message.get("headers", ()))
            elif message["type"] == "http.response.body":
                parts.extend(message.get("body", b""))

        await self.app(scope, give, collect)
        if not status:
            raise RuntimeError("the application sent no response")
        text = tuple((k.decode("latin-1"), v.decode("latin-1")) for k, v in headers)
        return Answer(status, text, bytes(parts))


async def _send(answer: Answer, send: Send) -> None:
    headers = [(k.encode("latin-1"), v.encode("latin-1")) for k, v in answer.headers]
    if not any(name.lower() == b"content-length" for name, _ in headers):
        headers.append((b"content-length", str(len(answer.body)).encode()))
    await send({"type": "http.response.start", "status": answer.status, "headers": headers})
    await send({"type": "http.response.body", "body": answer.body})
