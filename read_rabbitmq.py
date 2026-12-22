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
        message = await queue.get(fail=False)

        if message is None:
            print("Очередь пуста")
            return

        print("Получили:", message.body.decode("utf-8"))
        await message.ack()

if __name__ == "__main__":
    asyncio.run(main())
