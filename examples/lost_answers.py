"""What happens to 500 orders when 20% of the answers get lost on the way back?

    uv run python examples/lost_answers.py

The payment works, but the client never hears it, so it tries again. No database is needed.
"""

from __future__ import annotations

import asyncio
import random
from uuid import uuid4

import httpx
from fastapi import FastAPI

from onceonly import MemoryStore
from onceonly.asgi import App, IdempotencyMiddleware

ORDERS = 500
LOST = 0.2


async def shop(with_keys: bool) -> tuple[int, int]:
    api = FastAPI()
    charged: list[int] = []

    @api.post("/pay/{order}")
    async def pay(order: int) -> dict[str, int]:
        charged.append(order)
        return {"order": order}

    app: App = IdempotencyMiddleware(api, MemoryStore()) if with_keys else api
    network = random.Random(7)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://shop"
    ) as client:
        for order in range(ORDERS):
            # The key belongs to the order, not to the attempt: every retry uses the same one.
            headers = {"Idempotency-Key": uuid4().hex}
            while True:
                await client.post(f"/pay/{order}", headers=headers)
                if network.random() >= LOST:
                    break
    return len(charged), len(charged) - len(set(charged))


async def main() -> None:
    for name, with_keys in (("without onceonly", False), ("with onceonly", True)):
        charges, extra = await shop(with_keys)
        print(f"{name:17} {ORDERS} orders, {charges} charges, {extra} paid too often")


if __name__ == "__main__":
    asyncio.run(main())
