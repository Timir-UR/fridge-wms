import asyncio
import os
import aio_pika
from aiogram import Bot, Dispatcher
from aiogram.filters import CommandStart, Command
from products import get_products, add_product, find_products_by_name, consume_product, get_expiring_products
from aiogram.types import Message
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from dotenv import load_dotenv
import asyncpg
from router import ShardRouter
from parsers import parse_add_args, parse_product_args
from aiogram.filters import CommandObject
from aiogram import F
from aiogram.types import CallbackQuery
from products import consume_product_once
from transfers import start_transfer, complete_transfer, finish_previous_transfer
from uuid import NAMESPACE_URL, uuid5
from events import publish_consumed
from datetime import datetime, timezone
import clickhouse_connect
from pymongo import AsyncMongoClient

load_dotenv()
dp = Dispatcher()


@dp.message(CommandStart())
async def start_handler(message: Message):
    await message.answer("Привет! Я помогу вести учёт продуктов.")


@dp.message(Command("stats"))
async def stats_handler(message: Message, consumption_history):
    now = datetime.now(timezone.utc)
    start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)

    if start.month == 12:
        end = start.replace(year=start.year + 1, month=1)
    else:
        end = start.replace(month=start.month + 1)

    pipeline = [
        {
            "$match": {
                "event_type": "product.consumed",
                "occurred_at": {"$gte": start, "$lt": end},
            }
        },
        {"$group": {"_id": "$product_name", "total": {"$sum": "$quantity"}}},
        {"$sort": {"total": -1, "_id": 1}},
    ]

    cursor = await consumption_history.aggregate(pipeline)
    lines = [f"{row['_id']} — списано {row['total']} шт." async for row in cursor]
    if not lines:
        await message.answer("За этот месяц списаний пока нет.")
        return

    await message.answer(f"Списания за {start:%m.%Y} (UTC)\n" + "\n".join(lines))


@dp.message(Command("stats_daily"))
async def stats_daily_handler(message: Message):
    query = """
        SELECT toDate(event_time, 'UTC') AS day, sum(event_quantity) AS total
        FROM (
            SELECT
                event_id,
                any(occurred_at) AS event_time,
                any(quantity) AS event_quantity
            FROM default.consumption_events
            GROUP BY event_id
        )
        GROUP BY day
        ORDER BY day
    """

    client = await clickhouse_connect.get_async_client(
        host="127.0.0.1",
        port=8123,
        username=os.environ["CLICKHOUSE_USER"],
        password=os.environ["CLICKHOUSE_PASSWORD"],
    )

    async with client:
        result = await client.query(query)

    if not result.result_rows:
        await message.answer("Списаний пока нет.")
        return

    lines = [
        f"{day:%d.%m.%Y} — списано {total} шт."
        for day, total in result.result_rows
    ]
    await message.answer("Списания по дням (UTC)\n" + "\n".join(lines))

@dp.message(Command("products"))
async def products_handler(
    message: Message,
    command: CommandObject,
    shard_router: ShardRouter,
):
    storage = command.args.strip() if command.args else "0"
    storage_id = int(storage)

    if storage not in ["0", "1"]:
        await message.answer("Используй /products 0 или /products 1")
        return
    products = await get_products(shard_router, storage_id)

    if not products and storage == "0":
        await message.answer("Холодильник пуст")
        return
    elif not products and storage == "1":
        await message.answer("Морозильник пуст")
        return
    lines = []
    for product in products:
        expires = product["expires_at"] or "не указан"
        lines.append(
            f"ID {product['id']}: {product['name']} — {product['quantity']}"
            f" · срок: {expires}"
        )

    text = "\n".join(lines)
    await message.answer(text)

@dp.message(Command("expiring"))
async def expiring_handler(
    message: Message,
    command: CommandObject,
    shard_router: ShardRouter,
):
    storage = command.args.strip() if command.args else "0"

    if storage not in ["0", "1"]:
        await message.answer("Используй /expiring 0 или /expiring 1")
        return

    storage_id = int(storage)

    products = await get_expiring_products(shard_router, storage_id)

    if not products and storage == "0":
        await message.answer("В ближайшие три дня ничего не истекает")
        return
    elif not products and storage == "1":
        await message.answer("В ближайшие три дня ничего не истекает")
        return
    lines = []
    for product in products:
        expires = product["expires_at"] or "не указан"
        lines.append(
            f"ID {product['id']}: {product['name']} — {product['quantity']}"
            f" · срок: {expires}"
        )

    text = "\n".join(lines)
    await message.answer(text)

@dp.message(Command("add"))
async def add_handler(message: Message, command: CommandObject, shard_router: ShardRouter):
    try:
        storage_id, name, quantity, expires_at = parse_add_args(command.args)
    except ValueError as error:
        await message.answer(str(error))
        return

    product_id = await add_product(
        shard_router, int(storage_id), name, quantity, expires_at=expires_at
    )

    await message.answer(
        f"Добавлено: {name} — {quantity}\nID: {product_id}"
    )
@dp.message(Command("consume"))
async def consume_handler(
    message: Message,
    command: CommandObject,
    shard_router: ShardRouter,
):
    try:
        storage_id, name, quantity = parse_product_args(command.args)
    except ValueError as error:
        await message.answer(str(error))
        return

    products = await find_products_by_name(shard_router, storage_id, name)

    if not products:
        await message.answer("Продукт с таким названием и положительным остатком не найден")
        return

    if len(products) > 1:
        buttons = []

        for product in products:
            expires = product["expires_at"] or "не указан"
            buttons.append([
                InlineKeyboardButton(
                    text=(
                        f"{product['name']} · осталось {product['quantity']} "
                        f"· срок: {expires} · №{product['id']}"
                    ),
                    callback_data=(
                        f"consume:{storage_id}:{product['id']}:{quantity}"
                    ),
                )
            ])

        keyboard = InlineKeyboardMarkup(inline_keyboard=buttons)

        await message.answer(
            f"Из какой записи списать {quantity}?",
            reply_markup=keyboard,
        )
        return

    product = products[0]
    remaining = await consume_product(
        shard_router, storage_id, product["id"], quantity
    )

    if remaining is None:
        await message.answer("Недостаточно остатка или продукт уже удалён")
        return

    await message.answer(
        f"Списано: {product['name']} — {quantity}\nОсталось: {remaining}"
    )

@dp.message(Command("move"))
async def move_handler(
    message: Message,
    command: CommandObject,
    shard_router: ShardRouter,
):
    try:
        source_storage_id, name, quantity = parse_product_args(command.args)
    except ValueError as error:
        await message.answer(str(error))
        return

    products = await find_products_by_name(shard_router, source_storage_id, name)

    if not products:
        await message.answer("Продукт с таким названием и положительным остатком не найден")
        return

    if len(products) > 1:
        buttons = []

        for product in products:
            expires = product["expires_at"] or "не указан"
            buttons.append([
                InlineKeyboardButton(
                    text=(
                        f"{product['name']} · осталось {product['quantity']} "
                        f"· срок: {expires} · №{product['id']}"
                    ),
                    callback_data=(
                        f"move:{source_storage_id}:{product['id']}:{quantity}"
                    ),
                )
            ])

        keyboard = InlineKeyboardMarkup(inline_keyboard=buttons)

        await message.answer(
            f"Из какой записи перенести {quantity}?",
            reply_markup=keyboard,
        )
        return

    target_storage_id = 1 - source_storage_id
    product = products[0]

    transfer_id = await start_transfer(
        shard_router,
        source_storage_id,
        target_storage_id,
        product["id"],
        quantity,
    )
    await complete_transfer(shard_router, source_storage_id, transfer_id)

    await message.answer(f"Перемещено: {product['name']} — {quantity}")

@dp.callback_query(F.data.startswith("consume:"))
async def consume_callback(
    callback: CallbackQuery,
    shard_router: ShardRouter,
):

    action, storage, product, amount = callback.data.split(":")
    storage_id = int(storage)
    product_id = int(product)
    quantity = int(amount)


    await callback.answer()

    request_key = (
        f"consume:{callback.message.chat.id}:"
        f"{callback.message.message_id}"
    )

    try:
        remaining, already_processed, product_name = await consume_product_once(
            shard_router,
            storage_id,
            product_id,
            quantity,
            request_key,
        )
    except ValueError as error:
        await callback.message.answer(str(error))
        return

    if already_processed:
        if callback.message.reply_markup is not None:
            await callback.message.edit_reply_markup(reply_markup=None)

        await callback.message.answer(
            "Это списание уже выполнено. Повторно ничего не списано."
        )
        return

    await callback.message.edit_text(
        f"Списано: {quantity}\n"
        f"Осталось в выбранной записи: {remaining}",
        reply_markup=None,
    )

@dp.callback_query(F.data.startswith("move:"))
async def move_callback(
    callback: CallbackQuery,
    shard_router: ShardRouter,
):
    _, storage, product, amount = callback.data.split(":")
    source_storage_id = int(storage)
    message = callback.message

    transfer_id = uuid5(
        NAMESPACE_URL,
        f"fridgewms:move:{message.chat.id}:{message.message_id}",
    )

    await callback.answer()

    try:
        await start_transfer(
            shard_router,
            source_storage_id,
            1 - source_storage_id,
            int(product),
            int(amount),
            transfer_id=transfer_id,
        )
    except (ValueError, asyncpg.UniqueViolationError) as error:
        pool = shard_router.get_pool(source_storage_id)
        async with pool.acquire() as conn:
            existing_id = await conn.fetchval(
                "SELECT transfer_id FROM transfers WHERE transfer_id = $1",
                transfer_id,
            )

        if existing_id is None:
            if isinstance(error, ValueError):
                await message.answer(str(error))
                return
            raise

    await complete_transfer(shard_router, source_storage_id, transfer_id)
    await message.edit_text(
        "Перемещение завершено.",
        reply_markup=None,
    )

async def main():
    token = os.getenv("BOT_TOKEN")
    if not token:
        raise ValueError("В .env не задан BOT_TOKEN")

    bot = Bot(token=token)
    db_settings = {
        "host": os.environ["DB_HOST"],
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
        "database": os.environ["DB_NAME"],
        "min_size": 1,
        "max_size": 5,
    }
    async with asyncpg.create_pool(
            **db_settings,
            port=int(os.environ["FRIDGE_DB_PORT"]),
    ) as fridge_pool:
        async with asyncpg.create_pool(
                **db_settings,
                port=int(os.environ["FREEZER_DB_PORT"]),
        ) as freezer_pool:
            pools = {
                0: fridge_pool,
                1: freezer_pool,
            }
            router = ShardRouter(pools)
            connection = await aio_pika.connect(
                host=os.environ["RABBITMQ_HOST"],
                port=int(os.environ["RABBITMQ_PORT"]),
                login=os.environ["RABBITMQ_USER"],
                password=os.environ["RABBITMQ_PASSWORD"],
            )

            async with connection:
                rabbit_channel = await connection.channel()
                mongo = AsyncMongoClient(
                    "mongodb://127.0.0.1:27017",
                    serverSelectionTimeoutMS=5000,
                )
                history = mongo["fridge_wms"]["consumption_history"]
                try:
                    await dp.start_polling(
                  bot,
                        shard_router=router,
                        rabbit_channel=rabbit_channel,
                        consumption_history=history,
                )
                finally:
                    await mongo.close()


if __name__ == "__main__":
    asyncio.run(main())