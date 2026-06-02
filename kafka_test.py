"""
HIGH PERFORMANCE EVENT-DRIVEN ORDER -> DELIVERY FLOW
FastAPI + Kafka + Async Architecture

FLOW:

1. Order Service
    -> creates order
    -> publishes order.created

2. Inventory Service
    -> consumes order.created
    -> reserves stock
    -> publishes inventory.reserved

3. Payment Service
    -> consumes inventory.reserved
    -> processes payment
    -> publishes payment.completed

4. Delivery Service
    -> consumes payment.completed
    -> assigns rider
    -> publishes delivery.assigned

5. Notification Service
    -> consumes delivery.assigned
    -> sends notification

IMPORTANT:
This is simplified learning architecture.
"""

import asyncio
import json
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI
from pydantic import BaseModel

from aiokafka import (
    AIOKafkaProducer,
    AIOKafkaConsumer
)

# =========================================================
# CONFIG
# =========================================================

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

TOPIC_ORDER_CREATED = "order.created"
TOPIC_INVENTORY_RESERVED = "inventory.reserved"
TOPIC_PAYMENT_COMPLETED = "payment.completed"
TOPIC_DELIVERY_ASSIGNED = "delivery.assigned"

# =========================================================
# FASTAPI APP
# =========================================================

app = FastAPI()

producer: AIOKafkaProducer = None

# =========================================================
# PRODUCER SETUP
# =========================================================


async def get_kafka_producer():
    global producer

    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,

        # durability
        acks="all",

        # avoid duplicates
        enable_idempotence=True,

        # compression
        compression_type="snappy",

        # batching
        linger_ms=5,
        batch_size=32768,

        # retries
        retries=5
    )

    await producer.start()


# =========================================================
# EVENT HELPER
# =========================================================

async def publish_event(
    topic: str,
    key: str,
    payload: dict
):
    await producer.send_and_wait(
        topic=topic,

        # IMPORTANT:
        # same key => same partition
        key=key.encode(),

        value=json.dumps(payload).encode()
    )

    print(f"\nEVENT PUBLISHED -> {topic}")
    print(payload)


# =========================================================
# REQUEST SCHEMA
# =========================================================

class CreateOrderSchema(BaseModel):
    user_id: int
    items: list
    total_amount: float


# =========================================================
# DUMMY DATABASE FUNCTIONS
# =========================================================

async def create_order_db(payload: CreateOrderSchema):
    """
    Simulate DB insert
    """

    await asyncio.sleep(0.2)

    order = {
        "order_id": str(uuid.uuid4()),
        "user_id": payload.user_id,
        "items": payload.items,
        "total_amount": payload.total_amount,
        "status": "CREATED"
    }

    print("\nORDER CREATED IN DB")
    print(order)

    return order


async def reserve_inventory(order_data: dict):
    await asyncio.sleep(1)

    print("\nINVENTORY RESERVED")
    print({
        "order_id": order_data["order_id"]
    })


async def process_payment(order_data: dict):
    await asyncio.sleep(2)

    print("\nPAYMENT SUCCESS")
    print({
        "order_id": order_data["order_id"]
    })


async def assign_delivery_partner(order_data: dict):
    await asyncio.sleep(1)

    rider = {
        "rider_id": "RIDER_101",
        "name": "Alex"
    }

    print("\nDELIVERY PARTNER ASSIGNED")
    print(rider)

    return rider


async def send_notification(order_data: dict):
    await asyncio.sleep(0.5)

    print("\nNOTIFICATION SENT")
    print({
        "order_id": order_data["order_id"]
    })


# =========================================================
# ORDER API
# =========================================================

@app.post("/orders")
async def create_order(payload: CreateOrderSchema):

    # STEP 1
    # save order

    order = await create_order_db(payload)

    # STEP 2
    # publish kafka event

    await publish_event(
        topic=TOPIC_ORDER_CREATED,

        # IMPORTANT:
        # same order_id => same partition
        key=order["order_id"],

        payload=order
    )

    return {
        "message": "Order created",
        "order_id": order["order_id"]
    }


# =========================================================
# INVENTORY CONSUMER
# =========================================================

async def inventory_consumer():

    consumer = AIOKafkaConsumer(
        TOPIC_ORDER_CREATED,

        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,

        # IMPORTANT:
        # consumer group
        group_id="inventory-group",

        # manual commit
        enable_auto_commit=False,

        auto_offset_reset="earliest",

        # batch poll
        max_poll_records=100
    )

    await consumer.start()

    print("\nINVENTORY CONSUMER STARTED")

    try:

        async for msg in consumer:

            order_data = json.loads(msg.value)

            print("\nINVENTORY RECEIVED EVENT")
            print(order_data)

            # business logic
            await reserve_inventory(order_data)

            # publish next event
            await publish_event(
                topic=TOPIC_INVENTORY_RESERVED,
                key=order_data["order_id"],
                payload=order_data
            )

            # commit offset only after success
            await consumer.commit()

    finally:
        await consumer.stop()


# =========================================================
# PAYMENT CONSUMER
# =========================================================

async def payment_consumer():

    consumer = AIOKafkaConsumer(
        TOPIC_INVENTORY_RESERVED,

        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,

        group_id="payment-group",

        enable_auto_commit=False,

        auto_offset_reset="earliest"
    )

    await consumer.start()

    print("\nPAYMENT CONSUMER STARTED")

    try:

        async for msg in consumer:

            order_data = json.loads(msg.value)

            print("\nPAYMENT RECEIVED EVENT")
            print(order_data)

            # business logic
            await process_payment(order_data)

            # publish next event
            await publish_event(
                topic=TOPIC_PAYMENT_COMPLETED,
                key=order_data["order_id"],
                payload=order_data
            )

            await consumer.commit()

    finally:
        await consumer.stop()


# =========================================================
# DELIVERY CONSUMER
# =========================================================

async def delivery_consumer():

    consumer = AIOKafkaConsumer(
        TOPIC_PAYMENT_COMPLETED,

        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,

        group_id="delivery-group",

        enable_auto_commit=False,

        auto_offset_reset="earliest"
    )

    await consumer.start()

    print("\nDELIVERY CONSUMER STARTED")

    try:

        async for msg in consumer:

            order_data = json.loads(msg.value)

            print("\nDELIVERY RECEIVED EVENT")
            print(order_data)

            rider = await assign_delivery_partner(order_data)

            order_data["rider"] = rider

            await publish_event(
                topic=TOPIC_DELIVERY_ASSIGNED,
                key=order_data["order_id"],
                payload=order_data
            )

            await consumer.commit()

    finally:
        await consumer.stop()


# =========================================================
# NOTIFICATION CONSUMER
# =========================================================

async def notification_consumer():

    consumer = AIOKafkaConsumer(
        TOPIC_DELIVERY_ASSIGNED,

        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,

        group_id="notification-group",

        enable_auto_commit=False,

        auto_offset_reset="earliest"
    )

    await consumer.start()

    print("\nNOTIFICATION CONSUMER STARTED")

    try:

        async for msg in consumer:

            order_data = json.loads(msg.value)

            print("\nNOTIFICATION RECEIVED EVENT")
            print(order_data)

            await send_notification(order_data)

            await consumer.commit()

    finally:
        await consumer.stop()


# =========================================================
# STARTUP
# =========================================================

@asynccontextmanager
async def lifespan(app: FastAPI):

    # producer
    await get_kafka_producer()

    # background consumers
    inventory_task = asyncio.create_task(
        inventory_consumer()
    )

    payment_task = asyncio.create_task(
        payment_consumer()
    )

    delivery_task = asyncio.create_task(
        delivery_consumer()
    )

    notification_task = asyncio.create_task(
        notification_consumer()
    )

    yield

    # shutdown
    inventory_task.cancel()
    payment_task.cancel()
    delivery_task.cancel()
    notification_task.cancel()

    await producer.stop()


app.router.lifespan_context = lifespan


# =========================================================
# HOW TO RUN
# =========================================================

"""
1. Start Kafka

docker compose up

2. Create Topics

kafka-topics.sh --create \
--topic order.created \
--partitions 12 \
--replication-factor 1 \
--bootstrap-server localhost:9092

Repeat for all topics.

3. Run App

uvicorn main:app --reload

4. Test API

POST /orders

{
  "user_id": 1,
  "items": [
    {
      "product_id": 10,
      "qty": 2
    }
  ],
  "total_amount": 999
}

5. Observe flow

ORDER CREATED
↓
INVENTORY RESERVED
↓
PAYMENT SUCCESS
↓
DELIVERY ASSIGNED
↓
NOTIFICATION SENT
"""

# =========================================================
# IMPORTANT KAFKA CONCEPTS USED
# =========================================================

"""
1. TOPICS
- order.created
- inventory.reserved
- payment.completed
- delivery.assigned

2. PARTITION KEY
key=order_id

This guarantees:
same order -> same partition

3. CONSUMER GROUPS
- inventory-group
- payment-group
- delivery-group

4. MANUAL OFFSET COMMIT
commit only after success

5. IDEMPOTENT PRODUCER
enable_idempotence=True

6. COMPRESSION
snappy

7. BATCHING
linger_ms
batch_size

8. RETRIES
retries=5
"""