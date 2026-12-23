"""Redis: faster than a database, but an entry can be lost when Redis fails over."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from uuid import uuid4

from .core import Answer, Busy, Claim, Different, Finished, Started

if TYPE_CHECKING:
    import redis

# A script runs alone in Redis, so nothing can happen between the check and the change.
_CLAIM = """
local found = redis.call('HMGET', KEYS[1], 'fingerprint', 'answer', 'leased_until')
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
if found[1] then
    if found[1] ~= ARGV[1] then return {'different'} end
    if found[2] then return {'finished', found[2]} end
    if tonumber(found[3]) > now then return {'busy', tostring(tonumber(found[3]) - now)} end
end
local lease, keep = tonumber(ARGV[3]), tonumber(ARGV[4])
redis.call('HSET', KEYS[1], 'fingerprint', ARGV[1], 'token', ARGV[2],
    'leased_until', string.format('%.0f', now + lease))
redis.call('PEXPIRE', KEYS[1], math.max(lease, keep))
return {'started'}
"""
_COMPLETE = """
local found = redis.call('HMGET', KEYS[1], 'token', 'answer')
if found[1] ~= ARGV[1] or found[2] then return 0 end
redis.call('HSET', KEYS[1], 'answer', ARGV[2])
redis.call('PEXPIRE', KEYS[1], ARGV[3])
return 1
"""
_RELEASE = """
local found = redis.call('HMGET', KEYS[1], 'token', 'answer')
if found[1] == ARGV[1] and not found[2] then redis.call('DEL', KEYS[1]) end
"""


class RedisStore:
    def __init__(self, client: redis.Redis, prefix: str = "onceonly:") -> None:
        self._prefix = prefix
        self._claim: Any = client.register_script(_CLAIM)
        self._complete: Any = client.register_script(_COMPLETE)
        self._release: Any = client.register_script(_RELEASE)

    def claim(self, key: str, fingerprint: str, lease: float, keep: float) -> Claim:
        token = uuid4().hex
        arguments = [fingerprint, token, int(lease * 1000), int(keep * 1000)]
        found = [
            part.decode() if isinstance(part, bytes) else part
            for part in self._claim(keys=[self._prefix + key], args=arguments)
        ]
        match found[0]:
            case "started":
                return Started(token)
            case "finished":
                return Finished(Answer.load(found[1]))
            case "busy":
                return Busy(float(found[1]) / 1000)
        return Different()

    def complete(self, key: str, token: str, answer: Answer, keep: float) -> bool:
        arguments = [token, answer.dump(), int(keep * 1000)]
        return bool(self._complete(keys=[self._prefix + key], args=arguments))

    def release(self, key: str, token: str) -> None:
        self._release(keys=[self._prefix + key], args=[token])
