import asyncio
from uuid import uuid4

import pytest

from products import add_product, consume_product_once
from transfers import complete_transfer, start_transfer


@pytest.mark.asyncio
async def test_duplicate_consumption(test_router):
    router = test_router
    pool = router.get_pool(0)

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


@pytest.mark.asyncio
async def test_transfer_recovery(test_router):
    router = test_router
    fridge_pool = router.get_pool(0)
    freezer_pool = router.get_pool(1)
    name = f"Тест восстановления {uuid4()}"
    product_id = await add_product(router, 0, name, 2)
    transfer_a = await start_transfer(router, 0, 1, product_id, 2)

    # Имитируем сбой после доставки товара, до обновления статуса в источнике.
    freezer_product_id = await freezer_pool.fetchval(
        """
        INSERT INTO products (name, quantity, source_transfer_id)
        VALUES ($1, $2, $3) RETURNING id
        """,
        name, 2, transfer_a,
    )
    status_sql = "SELECT status FROM transfers WHERE transfer_id = $1"
    assert await fridge_pool.fetchval(status_sql, transfer_a) == "pending"

    # Обратный перенос должен сначала завершить предыдущий.
    transfer_b = await start_transfer(router, 1, 0, freezer_product_id, 2)
    assert await fridge_pool.fetchval(status_sql, transfer_a) == "completed"

    await complete_transfer(router, 1, transfer_b)
    assert await freezer_pool.fetchval(status_sql, transfer_b) == "completed"

    # Повтор старой доставки после возврата не должен создать товар заново.
    await complete_transfer(router, 0, transfer_a)
    stock_sql = "SELECT quantity FROM products WHERE name = $1"
    rows = await fridge_pool.fetch(stock_sql, name)
    assert [row["quantity"] for row in rows] == [2]
    assert await freezer_pool.fetch(stock_sql, name) == []
