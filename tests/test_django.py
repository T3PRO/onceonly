from types import SimpleNamespace
from typing import Any

import django
import pytest
from django.conf import settings

from onceonly import MemoryStore, Rules

store = MemoryStore()
settings.configure(
    ALLOWED_HOSTS=["*"],
    ROOT_URLCONF=__name__,
    SECRET_KEY="test",
    DEFAULT_CHARSET="utf-8",
    ONCEONLY_STORE=f"{__name__}.store",
    ONCEONLY_RULES=Rules(required=("/must",), max_body=1000),
    MIDDLEWARE=[f"{__name__}.sign_in", "onceonly.django.IdempotencyMiddleware"],
)
django.setup()

from django.http import HttpResponse, StreamingHttpResponse  # noqa: E402
from django.test import Client  # noqa: E402
from django.urls import path  # noqa: E402

calls: list[str] = []


def sign_in(get_response: Any) -> Any:
    def middleware(request: Any) -> Any:
        name = request.headers.get("x-user")
        request.user = SimpleNamespace(pk=name, is_authenticated=name is not None)
        return get_response(request)

    return middleware


def view(request: Any, kind: str = "") -> Any:
    calls.append(request.body.decode())
    if kind == "crash" and len(calls) == 1:
        raise RuntimeError("x")
    if kind == "error" and len(calls) == 1:
        return HttpResponse(status=503)
    if kind == "stream":
        return StreamingHttpResponse([b"a", b"b"])
    return HttpResponse(f"charge {len(calls)}", status=201, headers={"X-Order": "7"})


urlpatterns = [path("must", view), path("<str:kind>", view)]


@pytest.fixture(autouse=True)
def clean() -> None:
    calls.clear()
    store._entries.clear()


def post(
    where: str = "/pay", key: str | None = "order-0001", body: str = "{}", **headers: str
) -> Any:
    client = Client(raise_request_exception=False)
    if key is not None:
        headers["idempotency-key"] = key
    return client.post(where, body, content_type="application/json", headers=headers)


def test_a_retry_gets_the_same_answer() -> None:
    first, second = post(), post()
    assert (first.status_code, first.content) == (second.status_code, second.content)
    assert (second["x-order"], second["idempotent-replayed"]) == ("7", "true")
    assert second["content-type"] == first["content-type"]
    assert len(calls) == 1


def test_other_requests() -> None:
    post()
    assert post(body='{"a": 1}').status_code == 422
    assert post(**{"x-user": "ada"}).content == b"charge 2"
    assert post(**{"x-user": "bob"}).content == b"charge 3"
    assert post(**{"x-user": "ada"}).content == b"charge 2"


@pytest.mark.parametrize("kind", ["/crash", "/error"])
def test_server_errors_can_be_retried(kind: str) -> None:
    assert [post(kind).status_code // 100 for _ in range(3)] == [5, 2, 2]
    assert len(calls) == 2


def test_rules() -> None:
    assert post("/must", key=None).status_code == 400
    assert post(key="short").status_code == 400
    assert post(body="x" * 1001).status_code == 413
    assert calls == []
    assert post(key=None).status_code == post(key=None).status_code == 201
    assert len(calls) == 2
    assert Client().get("/pay", headers={"idempotency-key": "order-0001"}).status_code == 201


def test_a_stream_runs_once_but_cannot_be_repeated() -> None:
    assert b"".join(post("/stream").streaming_content) == b"ab"
    assert post("/stream").status_code == 409
    assert len(calls) == 1
