import asyncio
from dotenv import load_dotenv
import json
import aio_pika
from datetime import datetime
import os

from pymongo import AsyncMongoClient

async def save_consumption(collection, event):
    event["occurred_at"] = datetime.fromisoformat(event["occurred_at"])

    await collection.update_one(
        {"_id": event["event_id"]},
        {"$setOnInsert": event},
        upsert=True,
    )

async def main():
    load_dotenv()
    connection = await aio_pika.connect(
        host=os.getenv("RABBITMQ_HOST", "127.0.0.1"),
        port=int(os.getenv("RABBITMQ_PORT", "5673")),
        login=os.environ["RABBITMQ_USER"],
        password=os.environ["RABBITMQ_PASSWORD"],
    )
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue("fridgewms.events", durable=True)

        mongo = AsyncMongoClient(
            os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017"),
            serverSelectionTimeoutMS=5000,
        )
        try:
            history = mongo["fridge_wms"]["consumption_history"]
            print("Жду события списания...")

            async with queue.iterator() as messages:
                async for message in messages:
                    event = json.loads(message.body.decode("utf-8"))
                    await save_consumption(history, event)
                    print("Сохранили событие:", event["event_id"])
                    await message.ack()
        finally:
            await mongo.close()

if __name__ == "__main__":
    asyncio.run(main())
