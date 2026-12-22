from transfers import finish_previous_transfer
from events import build_consumed_event, save_outbox_event

async def add_product(router, storage_id, name, quantity, expires_at=None):
    sql = """
          INSERT INTO products (name, quantity, expires_at)
          VALUES ($1, $2, $3) RETURNING id \
          """
    pool = router.get_pool(storage_id)
    async with pool.acquire() as conn:
        return await conn.fetchval(sql, name, quantity, expires_at)

async def get_products(router, storage_id):
    sql = """
          SELECT id, name, quantity, expires_at
          FROM products
          ORDER BY id
          """
    pool = router.get_pool(storage_id)
    async with pool.acquire() as conn:
        return await conn.fetch(sql)

async def consume_product(router, storage_id, product_id, quantity):
    sql = """
          UPDATE products
          SET quantity = quantity - $1
          WHERE id = $2 AND quantity >= $1
          RETURNING quantity, name
          """
    if quantity <= 0:
        raise ValueError("Количество для списания должно быть больше нуля")

    await finish_previous_transfer(router, storage_id, product_id)

    pool = router.get_pool(storage_id)
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(sql, quantity, product_id)
            if row is None:
                return None

            remaining = row["quantity"]
            event = build_consumed_event(
                storage_id,
                product_id,
                quantity,
                remaining=remaining,
                product_name=row["name"],
            )
            await save_outbox_event(conn, event)

            if remaining == 0:
                await conn.execute(
                    "DELETE FROM products WHERE id = $1 AND quantity = 0",
                    product_id,
                )

            return remaining

async def find_products_by_name(router, storage_id, name):
    sql = """
          SELECT id, name, quantity, expires_at
          FROM products
          WHERE lower(name) = lower($1)
            AND quantity > 0
          ORDER BY expires_at NULLS LAST, id
          """
    pool = router.get_pool(storage_id)
    async with pool.acquire() as conn:
        return await conn.fetch(sql, name)

async def consume_product_once(
    router, storage_id, product_id, quantity, request_key
):
    if quantity <= 0:
        raise ValueError("Количество должно быть больше нуля")

    await finish_previous_transfer(router, storage_id, product_id)


    pool = router.get_pool(storage_id)

    async with pool.acquire() as conn:
        async with conn.transaction():
            created = await conn.fetchval(
                """
                INSERT INTO consume_requests
                    (request_key, product_id, quantity, remaining)
                VALUES ($1, $2, $3, 0)
                ON CONFLICT (request_key) DO NOTHING
                RETURNING request_key
                """,
                request_key, product_id, quantity,
            )

            if created is None:
                remaining = await conn.fetchval(
                    """
                    SELECT remaining
                    FROM consume_requests
                    WHERE request_key = $1
                    """,
                    request_key,
                )
                return remaining, True, None

            row = await conn.fetchrow(
                """
                UPDATE products
                SET quantity = quantity - $1
                WHERE id = $2 AND quantity >= $1
                RETURNING quantity, name
                """,
                quantity, product_id,
            )

            if row is None:
                raise ValueError("Недостаточно остатка или продукт уже удалён")

            remaining = row["quantity"]

            event = build_consumed_event(
                storage_id,
                product_id,
                quantity,
                remaining=remaining,
                product_name=row["name"],
            )
            await save_outbox_event(conn, event)

            await conn.execute(
                """
                UPDATE consume_requests
                SET remaining = $1
                WHERE request_key = $2
                """,
                remaining, request_key,
            )
            if remaining == 0:
                await conn.execute(
                    "DELETE FROM products WHERE id = $1 AND quantity = 0",
                    product_id,
                )
            return remaining, False, row["name"]

async def get_expiring_products(router, storage_id):
    sql = """
          SELECT id, name, quantity, expires_at
          FROM products
          WHERE quantity > 0
          AND expires_at BETWEEN CURRENT_DATE AND CURRENT_DATE + 3
          ORDER BY expires_at, id
          """
    pool = router.get_pool(storage_id)
    async with pool.acquire() as conn:
        return await conn.fetch(sql)