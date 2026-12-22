import asyncio

from pymongo import AsyncMongoClient


async def main():
    client = AsyncMongoClient(
        "mongodb://127.0.0.1:27017",
        serverSelectionTimeoutMS=5000,
    )
    try:
        result = await client.admin.command("ping")
        print(result)
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())