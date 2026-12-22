from datetime import datetime
from uuid import UUID
import asyncio
import os
import clickhouse_connect
import json
import aio_pika

async def save_clickhouse_event(client, event):
    row = (
        UUID(event["event_id"]),
        event["product_name"],
        datetime.fromisoformat(event["occurred_at"]),
        event["quantity"],
    )

    await client.insert(
        "default.consumption_events",
        [row],
        column_names=["event_id", "product_name", "occurred_at", "quantity"],
    )

async def main():
    client = await clickhouse_connect.get_async_client(
        host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.environ["CLICKHOUSE_USER"],
        password=os.environ["CLICKHOUSE_PASSWORD"],
    )

    async with client:
        connection = await aio_pika.connect(
            host=os.environ["RABBITMQ_HOST"],
            port=int(os.environ["RABBITMQ_PORT"]),
            login=os.environ["RABBITMQ_USER"],
            password=os.environ["RABBITMQ_PASSWORD"],
        )

        async with connection:
            channel = await connection.channel()
            queue = await channel.declare_queue(
                "fridgewms.clickhouse", durable=True
            )

            async with queue.iterator() as messages:
                async for message in messages:
                    event = json.loads(message.body.decode("utf-8"))
                    await save_clickhouse_event(client, event)
                    await message.ack()
                    print("Сохранили в ClickHouse:", event["event_id"])

if __name__ == "__main__":
    asyncio.run(main())