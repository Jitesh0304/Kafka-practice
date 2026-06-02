import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(os.path.join(Path(__file__).parent, 'credentials', '.env'))

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
from src.payment_handler import consume_orders, producer, create_topic, consumer, \
                                payment_worker, kafka_poller, message_queue
import asyncio

CONSUMER_RUNNING = True

# @asynccontextmanager
# async def lifespan(app: FastAPI):

#     global CONSUMER_RUNNING
    
#     create_topic()
    
#     app.state.producer = producer

#     task = asyncio.create_task(
#         consume_orders()
#     )

#     yield

#     # task.cancel()
#     # producer.flush()

#     try:
#         # Give the consumer task up to 3 seconds to finish processing outstanding messages
#         await asyncio.wait_for(task, timeout=3.0)
#     except asyncio.TimeoutError:
#         print("Consumer did not exit cleanly in time, forcing cancellation.")
#         task.cancel()
    
#     # Safely close the consumer connection to commit the final offsets
#     try:
#         consumer.close()
#         print("Consumer closed safely.")
#     except Exception as e:
#         print("Error closing consumer:", e)

#     # Push out any lingering outbound messages from the producer
#     producer.flush(timeout=2.0)




@asynccontextmanager
async def lifespan(app: FastAPI):

    WORKER_COUNT = 4

    create_topic()

    app.state.producer = producer

    print("Starting Kafka poller...")

    poller_task = asyncio.create_task(
        kafka_poller()
    )

    print(f"Starting {WORKER_COUNT} workers...")

    worker_tasks = [
        asyncio.create_task(payment_worker(i))
        for i in range(WORKER_COUNT)
    ]

    # APP STARTS HERE
    yield

    print("Shutting down payment service...")

    # STOP POLLER
    poller_task.cancel()

    try:
        await poller_task
    except asyncio.CancelledError:
        print("Poller stopped.")

    # WAIT UNTIL QUEUE IS EMPTY
    print("Waiting for queue to drain...")
    await message_queue.join()

    # STOP WORKERS
    for task in worker_tasks:
        task.cancel()

    await asyncio.gather(
        *worker_tasks,  
        return_exceptions=True
    )

    print("Workers stopped.")

    # CLOSE CONSUMER
    try:
        consumer.close()
        print("Consumer closed safely.")
    except Exception as e:
        print("Error closing consumer:", e)

    # FLUSH PRODUCER
    producer.flush(timeout=5.0)

    print("Producer flushed.")





app = FastAPI(
    title= "Kafka Order API",
    summary= "Kafka series",
    version= "0.0.1",
    lifespan= lifespan
)

allow_origins = ["*"]

app.add_middleware(
    CORSMiddleware,
    allow_origins = allow_origins,
    allow_methods = ["*"],
    allow_headers = ["*"],
    # allow_credentials = True      # if allow_origins is for only specific endpoints
)


from src.paymentEndpoints import router

app.include_router(router)



