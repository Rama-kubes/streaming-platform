"""
Database layer — schema creation, connection pooling, batch inserts.
"""

import json
import logging
from datetime import datetime
from psycopg2 import pool, extras, OperationalError

log = logging.getLogger("db")


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS user_events (
    id            BIGSERIAL PRIMARY KEY,
    event_id      UUID        NOT NULL UNIQUE,
    user_id       VARCHAR(20) NOT NULL,
    action        VARCHAR(50) NOT NULL,
    region        VARCHAR(20),
    session_id    VARCHAR(20),
    browser       VARCHAR(20),
    device        VARCHAR(20),
    duration_ms   INTEGER,
    kafka_topic   VARCHAR(100),
    kafka_partition INTEGER,
    kafka_offset  BIGINT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS order_events (
    id            BIGSERIAL PRIMARY KEY,
    event_id      UUID        NOT NULL UNIQUE,
    order_id      VARCHAR(30) NOT NULL,
    user_id       VARCHAR(20) NOT NULL,
    product       VARCHAR(50),
    quantity      INTEGER,
    price         NUMERIC(10,2),
    total         NUMERIC(10,2),
    status        VARCHAR(20),
    region        VARCHAR(20),
    kafka_topic   VARCHAR(100),
    kafka_partition INTEGER,
    kafka_offset  BIGINT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dead_letter (
    id            BIGSERIAL PRIMARY KEY,
    raw_message   TEXT,
    error_message TEXT,
    kafka_topic   VARCHAR(100),
    kafka_partition INTEGER,
    kafka_offset  BIGINT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS consumer_metrics (
    id              BIGSERIAL PRIMARY KEY,
    batch_size      INTEGER,
    processing_ms   INTEGER,
    user_events     INTEGER,
    order_events    INTEGER,
    errors          INTEGER,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_user_events_user_id    ON user_events(user_id);
CREATE INDEX IF NOT EXISTS idx_user_events_action     ON user_events(action);
CREATE INDEX IF NOT EXISTS idx_user_events_created_at ON user_events(created_at);
CREATE INDEX IF NOT EXISTS idx_order_events_user_id   ON order_events(user_id);
CREATE INDEX IF NOT EXISTS idx_order_events_status    ON order_events(status);
CREATE INDEX IF NOT EXISTS idx_order_events_created_at ON order_events(created_at);
"""


class Database:
    def __init__(self, dsn: str, min_conn: int = 2, max_conn: int = 10):
        self.dsn      = dsn
        self.min_conn = min_conn
        self.max_conn = max_conn
        self._pool    = None

    def connect(self, retries: int = 10, delay: int = 5):
        import time
        for attempt in range(1, retries + 1):
            try:
                log.info(f"Connecting to PostgreSQL (attempt {attempt}/{retries})...")
                self._pool = pool.ThreadedConnectionPool(
                    self.min_conn,
                    self.max_conn,
                    self.dsn
                )
                self._create_schema()
                log.info("PostgreSQL connected and schema ready")
                return
            except OperationalError as e:
                log.warning(f"DB not ready: {e}. Retrying in {delay}s...")
                time.sleep(delay)
        raise RuntimeError("Could not connect to PostgreSQL after retries")

    def _create_schema(self):
        conn = self._pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(SCHEMA_SQL)
            conn.commit()
            log.info("Schema created/verified")
        finally:
            self._pool.putconn(conn)

    def insert_batch(self, user_rows: list, order_rows: list, dlq_rows: list) -> dict:
        conn = self._pool.getconn()
        counts = {"user": 0, "order": 0, "dlq": 0}
        try:
            with conn.cursor() as cur:

                # User events
                if user_rows:
                    extras.execute_values(cur, """
                        INSERT INTO user_events
                            (event_id, user_id, action, region, session_id,
                             browser, device, duration_ms,
                             kafka_topic, kafka_partition, kafka_offset)
                        VALUES %s
                        ON CONFLICT (event_id) DO NOTHING
                    """, user_rows)
                    counts["user"] = len(user_rows)

                # Order events
                if order_rows:
                    extras.execute_values(cur, """
                        INSERT INTO order_events
                            (event_id, order_id, user_id, product, quantity,
                             price, total, status, region,
                             kafka_topic, kafka_partition, kafka_offset)
                        VALUES %s
                        ON CONFLICT (event_id) DO NOTHING
                    """, order_rows)
                    counts["order"] = len(order_rows)

                # Dead letter
                if dlq_rows:
                    extras.execute_values(cur, """
                        INSERT INTO dead_letter
                            (raw_message, error_message,
                             kafka_topic, kafka_partition, kafka_offset)
                        VALUES %s
                    """, dlq_rows)
                    counts["dlq"] = len(dlq_rows)

            conn.commit()
        except Exception as e:
            conn.rollback()
            log.error(f"Batch insert failed: {e}")
            raise
        finally:
            self._pool.putconn(conn)
        return counts

    def record_metrics(self, batch_size, processing_ms, user, order, errors):
        conn = self._pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO consumer_metrics
                        (batch_size, processing_ms, user_events, order_events, errors)
                    VALUES (%s, %s, %s, %s, %s)
                """, (batch_size, processing_ms, user, order, errors))
            conn.commit()
        finally:
            self._pool.putconn(conn)

    def close(self):
        if self._pool:
            self._pool.closeall()
            log.info("DB connection pool closed")