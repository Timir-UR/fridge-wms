import asyncio
import os
from dotenv import load_dotenv

import aio_pika


async def main():
    load_dotenv()
    connection = await aio_pika.connect(
        host=os.environ["RABBITMQ_HOST"],
        port=int(os.environ["RABBITMQ_PORT"]),
        login=os.environ["RABBITMQ_USER"],
        password=os.environ["RABBITMQ_PASSWORD"],
    )
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue("fridgewms.test")

        await channel.default_exchange.publish(
            aio_pika.Message(body=b"hello"),
            routing_key=queue.name,
        )

        print("Сообщение отправлено")


if __name__ == "__main__":
    asyncio.run(main())
