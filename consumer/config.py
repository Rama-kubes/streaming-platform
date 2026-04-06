import os
from dotenv import load_dotenv

load_dotenv()

class Config:
    # Kafka
    BOOTSTRAP_SERVERS = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "kafka1:29092,kafka2:29093,kafka3:29094"
    ).split(",")

    TOPICS          = ["user-events", "order-events"]
    CONSUMER_GROUP  = os.getenv("KAFKA_CONSUMER_GROUP", "aggregator-group")
    AUTO_OFFSET     = "earliest"
    MAX_POLL_RECORDS = int(os.getenv("MAX_POLL_RECORDS", 100))
    SESSION_TIMEOUT  = 30000
    HEARTBEAT        = 10000

    CONSUMER_CONFIG = {
        "bootstrap_servers":  BOOTSTRAP_SERVERS,
        "group_id":           CONSUMER_GROUP,
        "auto_offset_reset":  AUTO_OFFSET,
        "enable_auto_commit": False,
        "max_poll_records":   MAX_POLL_RECORDS,
        "session_timeout_ms": SESSION_TIMEOUT,
        "heartbeat_interval_ms": HEARTBEAT,
        "value_deserializer": None,
    }

    # PostgreSQL
    DB_HOST     = os.getenv("POSTGRES_HOST", "postgres")
    DB_PORT     = int(os.getenv("POSTGRES_PORT", 5432))
    DB_NAME     = os.getenv("POSTGRES_DB", "streaming_db")
    DB_USER     = os.getenv("POSTGRES_USER", "admin")
    DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", "admin123")

    DB_DSN = (
        f"host={DB_HOST} port={DB_PORT} "
        f"dbname={DB_NAME} user={DB_USER} "
        f"password={DB_PASSWORD}"
    )

    # Connection pool
    DB_MIN_CONN = int(os.getenv("DB_MIN_CONN", 2))
    DB_MAX_CONN = int(os.getenv("DB_MAX_CONN", 10))

    # Batch settings
    BATCH_SIZE        = int(os.getenv("CONSUMER_BATCH_SIZE", 50))
    BATCH_TIMEOUT_SEC = int(os.getenv("CONSUMER_BATCH_TIMEOUT", 5))