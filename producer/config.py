import os
from dotenv import load_dotenv

load_dotenv()

class Config:
    BOOTSTRAP_SERVERS = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "kafka1:29092,kafka2:29093,kafka3:29094"
    ).split(",")

    TOPIC_EVENTS = os.getenv("KAFKA_TOPIC_EVENTS", "user-events")
    TOPIC_ORDERS = os.getenv("KAFKA_TOPIC_ORDERS", "order-events")
    TOPIC_DLQ    = os.getenv("KAFKA_TOPIC_DLQ", "dead-letter")

    INTERVAL_MS  = int(os.getenv("PRODUCER_INTERVAL_MS", 500))
    BATCH_SIZE   = int(os.getenv("PRODUCER_BATCH_SIZE", 10))

    PRODUCER_CONFIG = {
        "bootstrap_servers": BOOTSTRAP_SERVERS,
        "value_serializer": None,
        "acks": "all",
        "retries": 5,
        "retry_backoff_ms": 300,
        "linger_ms": 10,
        "compression_type": "gzip",
        "max_block_ms": 10000,
    }