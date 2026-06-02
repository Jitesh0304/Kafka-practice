from confluent_kafka import Producer, KafkaException, Consumer
from confluent_kafka.admin import (
    AdminClient,
    NewTopic
)

admin = AdminClient({
    "bootstrap.servers": "localhost:9092"
})

def create_topic():

    topic = NewTopic(
        "payment.complete",
        num_partitions=3,
        replication_factor=1
    )

    futures = admin.create_topics([topic])

    for topic_name, future in futures.items():

        try:
            future.result()

            print(f"Created topic: {topic_name}")

        except KafkaException as e:

            if "TOPIC_ALREADY_EXISTS" in str(e):
                print(f"Topic already exists: {topic_name}")

            else:
                raise e


producer = Producer({
    "bootstrap.servers": "localhost:9092",

    # --- Throughput / batching ---
    "linger.ms": 5,                 # wait a bit to batch messages (try 5–20ms)
    "batch.num.messages": 10000,    # max messages per batch
    "batch.size": 65536,            # 64KB batches (tune up if messages are large)

    # --- Compression (big win for throughput) ---
    "compression.type": "lz4",      # fastest common choice (lz4 > snappy > gzip)

    # --- Memory buffering ---
    "queue.buffering.max.messages": 100000,
    "queue.buffering.max.kbytes": 104857,  # 1GB buffer (adjust to RAM)

    # --- Reliability vs speed tradeoff ---
    "acks": "all",                      # 0 = fastest (unsafe), 1 = good balance, all = slower but safest
    "retries": 3,
    "retry.backoff.ms": 100,

    "queue.buffering.max.ms": 5,
    "statistics.interval.ms": 10000,

    # --- Request tuning ---
    "request.timeout.ms": 30000,
    "delivery.timeout.ms": 120000,

    # --- I/O optimization ---
    "socket.send.buffer.bytes": 131072,
    "socket.receive.buffer.bytes": 131072,

    # --- Optional concurrency improvement ---
    "enable.idempotence": True,    # set True if you need exactly-once (slightly slower)
})



consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "payment-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,

    # HIGH THROUGHPUT SETTINGS
    "fetch.min.bytes": 1024,
    "fetch.wait.max.ms": 50,

    "max.poll.interval.ms": 300000,
    "session.timeout.ms": 10000,

    "queued.max.messages.kbytes": 65536,

    # Consume larger batches
    "max.partition.fetch.bytes": 1048576
})

consumer.subscribe(["order.created"])


