import asyncio
import json
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from onceonly import MemoryStore, Rules
from onceonly.asgi import IdempotencyMiddleware

KEY = {"Idempotency-Key": "order-0001"}


class Shop:
    def __init__(self, **rules: Any) -> None:
        self.calls: list[str] = []
        self.fail: list[Any] = []
        self.delay = 0.0
        self.now = 0.0
        self.store = MemoryStore(lambda: self.now)
        api = FastAPI()

        @api.api_route("/pay", methods=["GET", "POST", "PATCH"])
        async def pay(request: Request) -> Response:
            self.calls.append((await request.body()).decode())
            await asyncio.sleep(self.delay)
            if self.fail:
                problem = self.fail.pop(0)
                if isinstance(problem, int):
                    return Response(status_code=problem)
                raise problem
            headers = {"X-Order": "7", "Set-Cookie": "session=secret"}
            return JSONResponse({"charge": len(self.calls)}, 201, headers)

        @api.post("/big")
        async def big() -> Response:
            self.calls.append("big")
            return Response(b"x" * 5000)

        self.app = IdempotencyMiddleware(api, self.store, Rules(**rules))

    async def send(
        self, path: str = "/pay", method: str = "POST", headers: Any = KEY, **more: Any
    ) -> httpx.Response:
        transport = httpx.ASGITransport(self.app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            return await client.request(method, path, headers=headers, **more)


async def test_a_retry_gets_the_same_answer() -> None:
    shop = Shop()
    first, second = await shop.send(json={"a": 1}), await shop.send(json={"a": 1})
    assert shop.calls == ['{"a":1}']
    assert (second.status_code, second.content) == (first.status_code, first.content)
    assert (second.headers["x-order"], second.headers["idempotent-replayed"]) == ("7", "true")
    assert "idempotent-replayed" not in first.headers
    assert "set-cookie" in first.headers
    assert "set-cookie" not in second.headers


async def test_what_makes_a_request_different() -> None:
    shop = Shop()
    await shop.send(json={"a": 1})
    assert (await shop.send(json={"a": 2})).status_code == 422
    assert (await shop.send(json={"a": 1}, params={"q": "1"})).status_code == 422
    assert len(shop.calls) == 1
    # Another method, path, user or key is simply another request.
    await shop.send(json={"a": 1}, method="PATCH")
    await shop.send(json={"a": 1}, headers={**KEY, "Authorization": "Bearer bob"})
    await shop.send(json={"a": 1}, headers={"Idempotency-Key": "order-0002"})
    assert len(shop.calls) == 4


async def test_parallel_retries_run_once() -> None:
    shop = Shop()
    shop.delay = 0.05
    codes = [r.status_code for r in await asyncio.gather(*(shop.send() for _ in range(30)))]
    assert len(shop.calls) == 1
    assert sorted(set(codes)) == [201, 409]
    assert (await shop.send()).status_code == 201
    busy = asyncio.create_task(shop.send(headers={"Idempotency-Key": "order-0003"}))
    await asyncio.sleep(0.02)
    second = await shop.send(headers={"Idempotency-Key": "order-0003"})
    assert (second.status_code, second.headers["retry-after"]) == (409, "5")
    await busy


@pytest.mark.parametrize("problem", [500, 503, RuntimeError("x")])
async def test_server_errors_can_be_retried(problem: Any) -> None:
    shop = Shop()
    shop.fail = [problem]
    assert (await shop.send()).status_code >= 500
    assert (await shop.send()).status_code == 201
    assert len(shop.calls) == 2


async def test_client_errors_are_kept() -> None:
    shop = Shop()
    shop.fail = [402]
    assert [(await shop.send()).status_code for _ in range(2)] == [402, 402]
    assert len(shop.calls) == 1


async def test_a_cancelled_request_keeps_its_lease() -> None:
    shop = Shop(lease_seconds=60)
    shop.delay = 10
    task = asyncio.create_task(shop.send())
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    shop.delay = 0
    assert (await shop.send()).status_code == 409
    shop.now = 61
    assert (await shop.send()).status_code == 201


async def test_keys() -> None:
    shop = Shop(required=("/pay",))
    assert (await shop.send(headers={})).status_code == 400
    for key in ("short", "x" * 256, "tab\tinside"):
        assert (await shop.send(headers={"Idempotency-Key": key})).status_code == 400
    assert shop.calls == []
    assert (await shop.send("/big", headers={})).status_code == 200
    assert (await shop.send(method="GET", headers={})).status_code == 201
    await shop.send(method="GET")
    await shop.send(method="GET")
    assert len(shop.calls) == 4


async def test_sizes() -> None:
    shop = Shop(max_body=1000)
    assert (await shop.send(content=b"x" * 1001)).status_code == 413
    first, second = await shop.send("/big"), await shop.send("/big")
    assert (first.status_code, len(first.content)) == (200, 5000)
    assert second.status_code == 409
    assert "too large to keep" in second.json()["detail"]
    assert shop.calls == ["big"]


async def test_answer_is_saved_before_the_client_sees_it() -> None:
    shop = Shop()

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def broken(_: Any) -> None:
        raise OSError("the client is gone")

    headers = [(b"idempotency-key", b"order-0001")]
    scope = {
        "type": "http", "method": "POST", "path": "/pay", "raw_path": b"/pay", "headers": headers,
        "query_string": b"", "scheme": "http", "server": ("test", 80), "http_version": "1.1",
        "client": ("test", 1), "root_path": "", "asgi": {"version": "3.0"},
    }  # fmt: skip
    with pytest.raises(OSError, match="gone"):
        await shop.app(scope, receive, broken)
    retry = await shop.send()
    assert (retry.status_code, json.loads(retry.content)) == (201, {"charge": 1})
    assert len(shop.calls) == 1


async def test_client_leaves_before_the_body_is_complete() -> None:
    shop = Shop()
    messages = [
        {"type": "http.request", "body": b"half", "more_body": True},
        {"type": "http.disconnect"},
    ]

    async def receive() -> dict[str, Any]:
        return messages.pop(0)

    async def send(_: Any) -> None:
        raise AssertionError("nobody listens")

    headers = [(b"idempotency-key", b"order-0001")]
    scope = {"type": "http", "method": "POST", "path": "/pay", "headers": headers}
    await shop.app(scope, receive, send)
    assert shop.calls == []


async def test_websockets_pass() -> None:
    seen = []

    async def app(scope: Any, receive: Any, send: Any) -> None:
        seen.append(scope["type"])

    await IdempotencyMiddleware(app, MemoryStore())({"type": "websocket"}, None, None)  # type: ignore[arg-type]
    assert seen == ["websocket"]
