# onceonly

Idempotency keys for FastAPI and Django. When a client sends the same request again, the work is not
done again: it gets the first answer.

Why this matters: a payment works, but the answer is lost on the way back. The client cannot tell
this from a failure, so it retries. `examples/lost_answers.py` does this with 500 orders and loses
20% of the answers:

```
without onceonly  500 orders, 639 charges, 139 paid too often
with onceonly     500 orders, 500 charges, 0 paid too often
```

## Use it

The client makes one key for each operation and sends it with every retry:

```
POST /payments
Idempotency-Key: 6f1c0d5e-order-1042
```

FastAPI, Starlette or any ASGI application:

```python
from psycopg_pool import ConnectionPool
from onceonly import Rules
from onceonly.asgi import IdempotencyMiddleware
from onceonly.postgres import PostgresStore

store = PostgresStore(ConnectionPool(DSN, open=True).connection)
store.create_table()
app.add_middleware(IdempotencyMiddleware, store=store, rules=Rules(required=("/payments",)))
```

Django:

```python
ONCEONLY_STORE = "shop.idempotency.store"
MIDDLEWARE = [..., "onceonly.django.IdempotencyMiddleware"]  # after authentication
```

There are three stores: PostgreSQL, Redis, and memory for tests.

## What the client gets

| Situation | Answer |
|---|---|
| First request | The normal answer |
| Same request again | The saved answer, with `Idempotent-Replayed: true` |
| The first one is still running | 409 with `Retry-After` |
| Same key, other content | 422 |
| Key required but missing | 400 |
| The first one failed with a 5xx error | The work runs again |

## Exactly once, really?

A middleware cannot promise it, and it is important to know why. If the server dies after the
payment and before the answer is saved, nobody knows what happened. The key then stays locked until
its lease ends (60 seconds), and a later retry runs the work again.

If the work is in the same PostgreSQL database, there is a real solution. `once` puts the key and
the work into one transaction, so both exist or neither does:

```python
from onceonly.postgres import once

with once(conn, f"charge:{key}", payload) as slot:
    if not slot.done:
        conn.execute("INSERT INTO charge ...")
        slot.result = {"id": 7}
return slot.result
```

A test cuts the database connection between the insert and the commit, three times in a row. After
that there is no charge, and the next try makes exactly one.

If the work is a call to another system, give your key to that system too.

## Details that matter

- **Only one starts.** PostgreSQL decides with one `INSERT ... ON CONFLICT`, Redis with one Lua
  script. The tests start 20 threads at once, also at the moment when a lease has just ended.
- **A slow worker cannot win late.** Each start gets a token. If the lease ended and somebody else
  took over, the old token can no longer save an answer.
- **Save first, send second.** An answer that a client has seen can always be repeated.
- **Users are separate.** The key is stored as a hash together with the user, method and path. Nobody
  gets the answer of somebody else by guessing a key.
- **`Set-Cookie` is not saved**, so a session never ends up in the table.

## Limits

- Set `lease_seconds` higher than your slowest request. If a request takes longer, it is logged as
  an error, and a retry in the meantime could run twice.
- Without an Authorization header, all anonymous clients count as one user. The key must then be
  hard to guess, for example a UUID.
- Answers over 1 MB are delivered but not saved. A retry then gets a 409 with an explanation.
- Redis can lose the last writes during a failover. For money, use PostgreSQL.

## Development

```bash
docker run --rm -d -p 55432:5432 -e POSTGRES_PASSWORD=dev postgres:17-alpine
docker run --rm -d -p 56379:6379 redis:7-alpine
export ONCEONLY_DSN=postgresql://postgres:dev@localhost:55432/postgres
export ONCEONLY_REDIS=redis://localhost:56379/0
uv run pytest
```

40 tests, 97% line coverage, `mypy --strict`. The same tests run against all three stores.
MIT license.
