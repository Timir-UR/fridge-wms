import asyncio
import os
from uuid import uuid4

import asyncpg
from dotenv import load_dotenv

from products import add_product
from transfers import start_transfer, complete_transfer
from router import ShardRouter


async def main():
    load_dotenv()
    db_settings = {
        "host": os.environ["DB_HOST"],
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
        "database": os.environ["DB_NAME"],
        "min_size": 1,
        "max_size": 5,
    }

    async with asyncpg.create_pool(
            **db_settings,
            port=int(os.environ["FRIDGE_DB_PORT"]),
    ) as fridge_pool:
        async with asyncpg.create_pool(
                **db_settings,
                port=int(os.environ["FREEZER_DB_PORT"]),
        ) as freezer_pool:
            pools = {
                0: fridge_pool,
                1: freezer_pool,
            }
            router = ShardRouter(pools)
            name = f"Тест восстановления {uuid4()}"
            product_id = await add_product(router, 0, name, 2)
            transfer_a = await start_transfer(router, 0, 1, product_id, 2)
            async with freezer_pool.acquire() as conn:
                freezer_product_id = await conn.fetchval(
                    """
                    INSERT INTO products (name, quantity, source_transfer_id)
                    VALUES ($1, $2, $3) RETURNING id
                    """,
                    name, 2, transfer_a,
                )

            async with fridge_pool.acquire() as conn:
                status = await conn.fetchval(
                    "SELECT status FROM transfers WHERE transfer_id = $1",
                    transfer_a,
                )

            assert status == "pending", f"Ожидали pending, получили {status!r}"

            transfer_b = await start_transfer(router, 1, 0, freezer_product_id, 2)

            async with fridge_pool.acquire() as conn:
                status = await conn.fetchval(
                    "SELECT status FROM transfers WHERE transfer_id = $1",
                    transfer_a,
                )
            assert status == "completed", f"Ожидали completed, получили {status!r}"

            await complete_transfer(router, 1, transfer_b)
            await complete_transfer(router, 0, transfer_a)

            async with fridge_pool.acquire() as conn:
                rows = await conn.fetch(
                    "SELECT quantity FROM products WHERE name = $1", name
                )
            assert [row["quantity"] for row in rows] == [2]

            async with freezer_pool.acquire() as conn:
                count = await conn.fetchval(
                    "SELECT COUNT(*) FROM products WHERE name = $1", name
                )
            assert count == 0, "Старая доставка снова добавила товар в морозильник"

            print("Проверка восстановления прошла")

if __name__ == "__main__":
    asyncio.run(main())