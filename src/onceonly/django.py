"""Middleware for Django.

ONCEONLY_STORE = "shop.idempotency.store"     # the import path of a Store
ONCEONLY_RULES = Rules(required=("/payments",))
MIDDLEWARE = [..., "onceonly.django.IdempotencyMiddleware"]    # after authentication
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from django.conf import settings
from django.core.exceptions import RequestDataTooBig
from django.http import HttpRequest, HttpResponse
from django.http.response import HttpResponseBase
from django.utils.module_loading import import_string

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

log = logging.getLogger("onceonly")


def _user(request: HttpRequest) -> str:
    user = getattr(request, "user", None)
    if user is not None and user.is_authenticated:
        return f"user:{user.pk}"
    return f"header:{request.headers.get('authorization', '')}"


def _response(answer: Answer) -> HttpResponse:
    response = HttpResponse(answer.body, status=answer.status)
    del response["content-type"]
    for name, value in answer.headers:
        response[name] = value
    return response


class IdempotencyMiddleware:
    def __init__(self, get_response: Callable[[HttpRequest], HttpResponseBase]) -> None:
        self.get_response = get_response
        self.store: Store = import_string(settings.ONCEONLY_STORE)
        self.rules: Rules = getattr(settings, "ONCEONLY_RULES", Rules())

    def __call__(self, request: HttpRequest) -> HttpResponseBase:
        rules = self.rules
        if request.method not in rules.methods:
            return self.get_response(request)
        key = request.headers.get(HEADER)
        if key is None:
            if rules.is_required(request.path):
                return _response(problem("missing"))
            return self.get_response(request)
        if not is_valid_key(key):
            return _response(problem("invalid"))
        try:
            body = request.body
        except RequestDataTooBig:
            return _response(problem("body"))
        if len(body) > rules.max_body:
            return _response(problem("body"))

        stored = storage_key(_user(request), str(request.method), request.path, key)
        query = request.META.get("QUERY_STRING", "")
        print_ = fingerprint(query, request.headers.get("content-type", ""), body)
        claim = self.store.claim(stored, print_, rules.lease_seconds, rules.keep_seconds)
        if not isinstance(claim, Started):
            return _response(answer_for(claim))

        try:
            response = self.get_response(request)
        except Exception:
            self.store.release(stored, claim.token)
            raise
        if not rules.keeps(response.status_code):
            self.store.release(stored, claim.token)
            return response
        content: Any = getattr(response, "content", None)
        if content is None or len(content) > rules.max_body:
            answer = Answer(response.status_code, (), b"", too_large=True)
        else:
            headers = kept_headers(response.items())
            answer = Answer(response.status_code, headers, bytes(content))
        if not self.store.complete(stored, claim.token, answer, rules.keep_seconds):
            log.error("%s took longer than its lease: raise lease_seconds", request.path)
        return response
