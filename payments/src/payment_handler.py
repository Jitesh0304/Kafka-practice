import asyncio
import json
from src.database.sql_queries import insert_data

from src.kafka_client import producer, consumer, create_topic


def payment_report(err, msg):
    if err:
        print("Payment failed:", err)
    else:
        print(
            f"Payment to {msg.topic()}"
        )
    

def publish_payment_event(topic: str, data: dict, key: str):
    try:

        producer.produce(
            topic=topic,
            key=key,
            value=json.dumps(data).encode("utf-8"),
            callback=payment_report
        )

        producer.poll(0)

    except Exception as e:
        print("Kafka Error:", e)



async def consume_orders():

    while True:

        msg = await asyncio.to_thread(
            consumer.poll,
            1.0
        )

        if msg is None:
            continue

        if msg.error():
            print("Consumer error:", msg.error())
            continue

        try:

            data = json.loads(
                msg.value().decode("utf-8")
            )

            print("Order received:", data)

            payment_response = {
                "orderid": data["orderid"],
                "payment_status": "SUCCESS",
                "amount": 500
            }

            publish_payment_event(
                "payment.complete",
                payment_response,
                str(data["orderid"])
            )

            resp = await insert_data(
                """
                INSERT INTO payments (order_id, user_id, payment_method) 
                VALUES (:or_id, :user_id, :py_mth)
                RETURNING *
                """,
                {
                    "or_id": data['orderid'],
                    "user_id": data['user_id'],
                    "py_mth": "UPI"
                }
            )
            # consumer.commit(msg)      # slow
            consumer.commit(asynchronous=True)

        except Exception as e:

            print("Payment processing failed:", e)



message_queue = asyncio.Queue(maxsize=10000)

async def kafka_poller():

    while True:

        msg = await asyncio.to_thread(
            consumer.poll,
            0.1
        )

        if msg is None:
            continue

        if msg.error():
            print(msg.error())
            continue

        await message_queue.put(msg)


async def payment_worker(worker_id: int):

    while True:

        msg = await message_queue.get()

        try:

            data = json.loads(
                msg.value().decode("utf-8")
            )

            print(f"Worker {worker_id}: {data}")

            payment_response = {
                "orderid": data["orderid"],
                "payment_status": "SUCCESS",
                "amount": 500
            }

            # DATABASE INSERT
            await insert_data(
                """
                INSERT INTO payments (
                    order_id,
                    user_id,
                    payment_method
                )
                VALUES (
                    :or_id,
                    :user_id,
                    :py_mth
                )
                RETURNING *
                """,
                {
                    "or_id": data['orderid'],
                    "user_id": data['user_id'],
                    "py_mth": "UPI"
                }
            )

            # PRODUCE EVENT
            publish_payment_event(
                "payment.complete",
                payment_response,
                str(data["orderid"])
            )

            # MANUAL OFFSET COMMIT
            consumer.commit(msg)

        except Exception as e:

            print(f"Worker {worker_id} failed:", e)

        finally:

            message_queue.task_done()

