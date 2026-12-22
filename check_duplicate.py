import asyncio
import os
from uuid import uuid4

import asyncpg
from dotenv import load_dotenv

from products import consume_product_once, add_product
from router import ShardRouter


async def main():
    load_dotenv()

    async with asyncpg.create_pool(
        host=os.environ["DB_HOST"],
        port=int(os.environ["FRIDGE_DB_PORT"]),
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        database=os.environ["DB_NAME"],
        min_size=2,
        max_size=2,
    ) as pool:
        router = ShardRouter({0: pool})
        name = f"Тест повторного списания {uuid4()}"
        product_id = await add_product(router, 0, name, 5)
        request_key = f"test:{uuid4()}"

        results = await asyncio.gather(
            consume_product_once(router, 0, product_id, 1, request_key),
            consume_product_once(router, 0, product_id, 1, request_key),
        )

        async with pool.acquire() as conn:
            remaining = await conn.fetchval(
                "SELECT quantity FROM products WHERE id = $1",
                product_id,
            )

        print("Результаты:", results)
        print("Остаток:", remaining)

        assert sorted(results) == [(4, False, name), (4, True, None)]
        assert remaining == 4
        print("Проверка пройдена")


if __name__ == "__main__":
    asyncio.run(main())
