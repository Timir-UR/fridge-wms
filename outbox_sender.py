import aio_pika
import asyncio
import os

import asyncpg
from dotenv import load_dotenv
from contextlib import AsyncExitStack

async def send_next_event(pool, exchange):
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                """
                SELECT event_id, payload
                FROM outbox_events
                WHERE sent_at IS NULL
                ORDER BY created_at, event_id
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """
            )

            if row is None:
                return False

            await exchange.publish(
                aio_pika.Message(
                    body=row["payload"].encode("utf-8"),
                    content_type="application/json",
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key="",
                # Если сообщение не попадёт ни в одну очередь, RabbitMQ вернёт его.
                # on_return_raises=True вызовет ошибку, и sent_at останется пустым.
                mandatory=True,
                timeout=5,
            )

            await conn.execute(
                "UPDATE outbox_events SET sent_at = now() WHERE event_id = $1",
                row["event_id"],
            )
            return True
async def main():
    load_dotenv()

    db_settings = {
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
        "database": os.environ["DB_NAME"],
        "min_size": 1,
        "max_size": 2,
    }
    default_host = os.getenv("DB_HOST")

    connection = await aio_pika.connect(
        host=os.environ["RABBITMQ_HOST"],
        port=int(os.environ["RABBITMQ_PORT"]),
        login=os.environ["RABBITMQ_USER"],
        password=os.environ["RABBITMQ_PASSWORD"],
    )

    async with connection:
        channel = await connection.channel(
            publisher_confirms=True,
            on_return_raises=True,
        )

        exchange = await channel.declare_exchange(
            "fridgewms.consumed",
            aio_pika.ExchangeType.FANOUT,
            durable=True,
        )
        mongo_queue = await channel.declare_queue("fridgewms.events", durable=True)
        clickhouse_queue = await channel.declare_queue(
            "fridgewms.clickhouse", durable=True
        )
        await mongo_queue.bind(exchange)
        await clickhouse_queue.bind(exchange)

        # async with connection управляет соединением с RabbitMQ.
        # Стек держит оба пула PostgreSQL открытыми между обходами и закрывает их
        # при выходе. Отдельный async with для пула внутри for закрыл бы его сразу.
        async with AsyncExitStack() as stack:
            pools = {}

            for host_key, port_key in (
                ("FRIDGE_DB_HOST", "FRIDGE_DB_PORT"),
                ("FREEZER_DB_HOST", "FREEZER_DB_PORT"),
            ):
                pool = await stack.enter_async_context(
                    asyncpg.create_pool(
                        **db_settings,
                        host=os.getenv(host_key, default_host),
                        port=int(os.environ[port_key]),
                    )
                )
                pools[port_key] = pool

            while True:
                for port_key, pool in pools.items():
                    sent = 0

                    while await send_next_event(pool, exchange):
                        sent += 1

                    if sent:
                        print(f"{port_key}: отправлено событий — {sent}")

                await asyncio.sleep(2)

if __name__ == "__main__":
    asyncio.run(main())