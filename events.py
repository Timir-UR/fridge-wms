import json
import aio_pika
from uuid import uuid4
from datetime import datetime, timezone
from uuid import UUID, uuid4

def build_consumed_event(
    storage_id, product_id, quantity, *, remaining, product_name
):
    event = {
        "event_id": str(uuid4()),
        "event_type": "product.consumed",
        "storage_id": storage_id,
        "product_id": product_id,
        "product_name": product_name,
        "quantity": quantity,
        "quantity_before": remaining + quantity,
        "remaining": remaining,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
    }

    return event

async def publish_consumed(
    channel, storage_id, product_id, quantity, *, remaining, product_name
):
    event = build_consumed_event(
        storage_id, product_id, quantity, remaining=remaining, product_name=product_name
    )

    body = json.dumps(event).encode("utf-8")

    queue = await channel.declare_queue("fridgewms.events", durable=True)

    await channel.default_exchange.publish(
        aio_pika.Message(body=body,content_type="application/json"),
        routing_key=queue.name,
    )

async def save_outbox_event(conn, event):
    await conn.execute(
        """
        INSERT INTO outbox_events (event_id, payload)
        VALUES ($1, $2)
        """,
        UUID(event["event_id"]),
        json.dumps(event),
    )