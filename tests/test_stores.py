import os
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterator
from typing import Any
from uuid import uuid4

import psycopg
import pytest

from onceonly import Answer, Busy, Different, Finished, MemoryStore, Started, Store
from onceonly.postgres import DifferentRequest, PostgresStore, once
from onceonly.redis import RedisStore

PG = os.environ.get("ONCEONLY_DSN", "")
REDIS = os.environ.get("ONCEONLY_REDIS", "")
OK = Answer(201, (("content-type", "text/plain"),), b"\x00caf\xc3\xa9")


def connect() -> Any:
    return psycopg.connect(PG)


def make(kind: str) -> Store:
    if kind == "memory":
        return MemoryStore()
    if kind == "postgres":
        if not PG:
            pytest.skip("set ONCEONLY_DSN")
        store = PostgresStore(connect)
        store.create_table()
        return store
    if not REDIS:
        pytest.skip("set ONCEONLY_REDIS")
    import redis

    return RedisStore(redis.Redis.from_url(REDIS))


@pytest.fixture(params=["memory", "postgres", "redis"])
def store(request: pytest.FixtureRequest) -> Store:
    return make(request.param)


@pytest.fixture
def key() -> str:
    return uuid4().hex


def test_the_whole_life_of_a_key(store: Store, key: str) -> None:
    first = store.claim(key, "a", 30, 60)
    assert isinstance(first, Started)
    busy = store.claim(key, "a", 30, 60)
    assert isinstance(busy, Busy)
    assert 25 < busy.retry_after <= 30
    assert store.claim(key, "b", 30, 60) == Different()
    assert store.complete(key, first.token, OK, 60)
    assert store.claim(key, "a", 30, 60) == Finished(OK)
    assert store.claim(key, "b", 30, 60) == Different()
    assert not store.complete(key, first.token, Answer(500, (), b""), 60)
    store.release(key, first.token)
    assert store.claim(key, "a", 30, 60) == Finished(OK)


def test_release_lets_the_next_try_start(store: Store, key: str) -> None:
    first = store.claim(key, "a", 30, 60)
    assert isinstance(first, Started)
    store.release(key, "somebody else")
    assert isinstance(store.claim(key, "a", 30, 60), Busy)
    store.release(key, first.token)
    assert isinstance(store.claim(key, "b", 30, 60), Started)


def test_a_slow_worker_cannot_overwrite_its_successor(store: Store, key: str) -> None:
    slow = store.claim(key, "a", 0.05, 60)
    time.sleep(0.08)
    assert store.claim(key, "b", 30, 60) == Different()
    successor = store.claim(key, "a", 30, 60)
    assert isinstance(slow, Started)
    assert isinstance(successor, Started)
    assert not store.complete(key, slow.token, Answer(200, (), b"old"), 60)
    store.release(key, slow.token)
    assert store.complete(key, successor.token, OK, 60)
    assert store.claim(key, "a", 30, 60) == Finished(OK)


def test_answers_expire(store: Store, key: str) -> None:
    first = store.claim(key, "a", 0.02, 0.02)
    assert isinstance(first, Started)
    store.complete(key, first.token, OK, 0.05)
    time.sleep(0.08)
    assert isinstance(store.claim(key, "b", 30, 60), Started)


def together(count: int, work: Callable[[], Any]) -> list[Any]:
    barrier = threading.Barrier(count)
    results: list[Any] = []

    def run() -> None:
        barrier.wait()
        results.append(work())

    threads = [threading.Thread(target=run) for _ in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return results


def test_only_one_of_many_starts(store: Store) -> None:
    for _ in range(10):
        key = uuid4().hex
        claims = together(20, lambda key=key: store.claim(key, "a", 30, 60))
        assert Counter(type(claim) for claim in claims) == {Started: 1, Busy: 19}


def test_only_one_takes_over_a_dead_lease(store: Store) -> None:
    for _ in range(5):
        key = uuid4().hex
        store.claim(key, "a", 0.01, 60)
        time.sleep(0.03)
        claims = together(20, lambda key=key: store.claim(key, "a", 30, 60))
        assert Counter(type(claim) for claim in claims) == {Started: 1, Busy: 19}


@pytest.fixture
def charges() -> Iterator[Callable[[], int]]:
    if not PG:
        pytest.skip("set ONCEONLY_DSN")
    make("postgres")
    table = f"charge_{uuid4().hex[:8]}"
    with connect() as conn:
        conn.execute(f"CREATE TABLE {table} (amount int)")

    def count() -> int:
        with connect() as conn:
            return int(conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0])

    count.table = table  # type: ignore[attr-defined]
    yield count
    with connect() as conn:
        conn.execute(f"DROP TABLE {table}")


def charge(table: str, key: str, amount: int = 5, kill: bool = False) -> tuple[bool, Any]:
    with connect() as conn, once(conn, key, {"amount": amount}) as slot:
        if not slot.done:
            conn.execute(f"INSERT INTO {table} VALUES (%s)", (amount,))
            if kill:
                with connect() as other:
                    other.execute("SELECT pg_terminate_backend(%s)", (conn.info.backend_pid,))
                conn.execute("SELECT 1")
            slot.result = {"charged": amount}
        return slot.done, slot.result


def test_once_with_many_callers(charges: Any, key: str) -> None:
    results = together(15, lambda: charge(charges.table, key))
    assert charges() == 1
    assert Counter(done for done, _ in results) == {False: 1, True: 14}
    assert all(result == {"charged": 5} for _, result in results)
    with pytest.raises(DifferentRequest):
        charge(charges.table, key, amount=6)


def test_once_survives_a_lost_connection(charges: Any, key: str) -> None:
    for _ in range(3):
        with pytest.raises(psycopg.OperationalError):
            charge(charges.table, key, kill=True)
        assert charges() == 0
    assert charge(charges.table, key) == (False, {"charged": 5})
    assert charge(charges.table, key) == (True, {"charged": 5})
    assert charges() == 1


def test_delete_expired(key: str) -> None:
    store = make("postgres")
    assert isinstance(store, PostgresStore)
    first = store.claim(key, "a", 0, 0)
    assert isinstance(first, Started)
    assert store.delete_expired() >= 1
    assert not store.complete(key, first.token, OK, 60)
