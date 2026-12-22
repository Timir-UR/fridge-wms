from uuid import uuid4


async def finish_previous_transfer(router, storage_id, product_id):
    pool = router.get_pool(storage_id)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT source_transfer_id FROM products WHERE id = $1",
            product_id,
        )

    if row is not None and row["source_transfer_id"] is not None:
        await complete_transfer(router, 1 - storage_id, row["source_transfer_id"])


async def start_transfer(
    router, source_storage_id, target_storage_id, product_id, quantity,*, transfer_id=None
):
    if source_storage_id not in (0, 1):
        raise ValueError("Неизвестное исходное хранилище")

    if target_storage_id not in (0, 1):
        raise ValueError("Неизвестное целевое хранилище")

    if source_storage_id == target_storage_id:
        raise ValueError("Хранилища должны отличаться")

    if quantity <= 0:
        raise ValueError("Количество должно быть больше нуля")

    if transfer_id is None:
        transfer_id = uuid4()

    pool = router.get_pool(source_storage_id)

    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT source_transfer_id FROM products WHERE id = $1",
            product_id,
        )

    if row is None:
        raise ValueError("Продукт не найден")

    previous_transfer_id = row["source_transfer_id"]
    if previous_transfer_id is not None:
        await complete_transfer(
            router, target_storage_id, previous_transfer_id
        )
    async with pool.acquire() as conn:
        async with conn.transaction():
            result = await conn.fetchrow(
                """
                UPDATE products
                SET quantity = quantity - $1
                WHERE id = $2 AND quantity >= $1
                RETURNING name, expires_at
                """,
                quantity, product_id,
            )

            if result is None:
                raise ValueError(
                    "Продукт не найден или недостаточно остатка"
                )

            await conn.execute(
                """
                INSERT INTO transfers (
                    transfer_id, product_id, target_storage_id,
                    name, quantity, expires_at
                )
                VALUES ($1, $2, $3, $4, $5, $6)
                """,
                transfer_id,
                product_id,
                target_storage_id,
                result["name"],
                quantity,
                result["expires_at"],
            )
            await conn.execute(
                """
                DELETE
                FROM products
                WHERE id = $1
                AND quantity = 0
                """,
                product_id,
            )

    return transfer_id

async def complete_transfer(router, source_storage_id, transfer_id):
    pool = router.get_pool(source_storage_id)
    async with pool.acquire() as conn:
        async with conn.transaction():
            transfer = await conn.fetchrow(
                """
                SELECT transfer_id, target_storage_id, name,
                quantity, expires_at, status
                FROM transfers
                WHERE transfer_id = $1
                FOR UPDATE
                """,
                transfer_id
            )
            if transfer is None:
                raise ValueError("Перемещение не найдено")
            if transfer["status"] == "completed":
                return
            target_pool = router.get_pool(transfer["target_storage_id"])

            async with target_pool.acquire() as target_conn:
                await target_conn.execute(
                    """
                    INSERT INTO products (name, quantity, expires_at, source_transfer_id)
                    VALUES ($1, $2, $3, $4) ON CONFLICT (source_transfer_id) DO NOTHING
                    """,
                    transfer["name"],
                    transfer["quantity"],
                    transfer["expires_at"],
                    transfer["transfer_id"],
                )
            await conn.execute(
                """
                UPDATE transfers
                SET status = 'completed'
                WHERE transfer_id = $1
                """,
                transfer_id,
            )
