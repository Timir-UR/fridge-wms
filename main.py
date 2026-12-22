import asyncio
import os
from dotenv import load_dotenv
import asyncpg
from router import ShardRouter
from products import add_product, get_products

async def main():
    load_dotenv()
    settings = {
        "host": os.environ["DB_HOST"],
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
        "database": os.environ["DB_NAME"],
        "min_size": 1,
        "max_size": 5,
    }
    async with asyncpg.create_pool(**settings, port=int(os.environ["FRIDGE_DB_PORT"])) as fridge_pool:
        async with asyncpg.create_pool(**settings, port=int(os.environ["FREEZER_DB_PORT"])) as freezer_pool:
            pools = {
                0: fridge_pool,
                1: freezer_pool,
            }
            router = ShardRouter(pools)
