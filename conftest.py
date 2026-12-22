import os
from uuid import uuid4
from contextlib import asynccontextmanager
import asyncpg
import pytest_asyncio
from dotenv import load_dotenv

from router import ShardRouter

@asynccontextmanager
async def create_test_database(port, prefix):
    db_name = f"{prefix}_test_{uuid4().hex}"

    db_settings = {
        "host": os.environ["DB_HOST"],
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
        "port": port,
    }

    admin_conn = await asyncpg.connect(
        **db_settings,
        database="postgres",
    )
    try:
        await admin_conn.execute(
            f'CREATE DATABASE "{db_name}"'
        )

        try:
            conn = await asyncpg.connect(
                **db_settings,
                database=db_name,
            )
            try:
                await conn.execute("""
                                   CREATE TABLE products
                                   (
                                       id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                                       name               TEXT    NOT NULL,
                                       quantity           INTEGER NOT NULL CHECK (quantity >= 0),
                                       expires_at         DATE,
                                       source_transfer_id UUID UNIQUE
                                   );

                                   CREATE TABLE consume_requests
                                   (
                                       request_key TEXT PRIMARY KEY,
                                       product_id  BIGINT  NOT NULL,
                                       quantity    INTEGER NOT NULL CHECK (quantity > 0),
                                       remaining   INTEGER NOT NULL CHECK (remaining >= 0)
                                   );

                                   CREATE TABLE transfers
                                   (
                                       transfer_id       UUID PRIMARY KEY,
                                       product_id        BIGINT  NOT NULL,
                                       target_storage_id INTEGER NOT NULL
                                           CHECK (target_storage_id IN (0, 1)),
                                       name              TEXT    NOT NULL,
                                       quantity          INTEGER NOT NULL CHECK (quantity > 0),
                                       expires_at        DATE,
                                       status            TEXT    NOT NULL DEFAULT 'pending'
                                           CHECK (status IN ('pending', 'completed'))
                                   );

                                   CREATE TABLE outbox_events
                                   (
                                       event_id   UUID PRIMARY KEY,
                                       payload    JSONB       NOT NULL,
                                       created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                                       sent_at    TIMESTAMPTZ
                                   );
                                   """)
            finally:
                await conn.close()
            yield db_name
        finally:
            await admin_conn.execute(
                f'DROP DATABASE "{db_name}"'
            )
    finally:
        await admin_conn.close()

@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def test_database():
    load_dotenv()

    async with create_test_database(
        int(os.environ["FRIDGE_DB_PORT"]), "fridge"
    ) as fridge_db:

        async with create_test_database(
            int(os.environ["FREEZER_DB_PORT"]), "freezer"
        ) as freezer_db:

            yield fridge_db, freezer_db


@pytest_asyncio.fixture(loop_scope="function")
async def test_router(test_database):
    fridge_db, freezer_db = test_database
    db_settings = {
        "host": os.environ["DB_HOST"],
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
        "min_size": 2,
        "max_size": 2,
    }

    async with asyncpg.create_pool(
        **db_settings,
        port=int(os.environ["FRIDGE_DB_PORT"]),
        database=fridge_db,
    ) as fridge_pool:
        async with asyncpg.create_pool(
            **db_settings,
            port=int(os.environ["FREEZER_DB_PORT"]),
            database=freezer_db,
        ) as freezer_pool:
            router = ShardRouter({0: fridge_pool, 1: freezer_pool})
            yield router

            for pool in (fridge_pool, freezer_pool):
                await pool.execute("""
                    TRUNCATE products, consume_requests, transfers, outbox_events
                    RESTART IDENTITY
                """)
