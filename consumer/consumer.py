"""
Kafka Consumer + Aggregator
Reads user-events and order-events, batches them, writes to PostgreSQL.
Failed messages go to the dead letter table.
"""

import json
import time
import signal
import logging
import threading
from http.server import HTTPServer, BaseHTTPRequestHandler
from datetime import datetime

from kafka import KafkaConsumer
from kafka.errors import KafkaError

from config import Config
from db import Database
# ── Metrics HTTP server (scraped by Prometheus) ───────────────
_metrics = {
    "batches_total":     0,
    "messages_total":    0,
    "user_events_total": 0,
    "order_events_total":0,
    "errors_total":      0,
    "last_batch_ms":     0,
}

class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/metrics":
            lines = []
            for key, val in _metrics.items():
                lines.append(f"consumer_{key} {val}")
            body = "\n".join(lines).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, *args):
        pass  # suppress access logs

def start_metrics_server(port=8000):
    server = HTTPServer(("0.0.0.0", port), MetricsHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logging.getLogger("consumer").info(f"Metrics server running on :{port}/metrics")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("consumer")


class Aggregator:
    def __init__(self):
        self.db       = Database(Config.DB_DSN, Config.DB_MIN_CONN, Config.DB_MAX_CONN)
        self.consumer = None
        self.running  = True

        self.total_user   = 0
        self.total_order  = 0
        self.total_errors = 0
        self.total_batches = 0

        signal.signal(signal.SIGTERM, self._shutdown)
        signal.signal(signal.SIGINT,  self._shutdown)

    def _shutdown(self, *_):
        log.info("Shutdown signal received...")
        self.running = False

    def _connect_consumer(self, retries=10, delay=5):
        cfg = Config.CONSUMER_CONFIG.copy()
        cfg["value_deserializer"] = lambda v: json.loads(v.decode("utf-8"))

        for attempt in range(1, retries + 1):
            try:
                log.info(f"Connecting to Kafka (attempt {attempt}/{retries})...")
                self.consumer = KafkaConsumer(**cfg)
                self.consumer.subscribe(Config.TOPICS)
                log.info(f"Subscribed to topics: {Config.TOPICS}")
                return
            except Exception as e:
                log.warning(f"Kafka not ready: {e}. Retrying in {delay}s...")
                time.sleep(delay)
        raise RuntimeError("Could not connect to Kafka")

    def _parse_user_event(self, msg) -> tuple:
        data = msg.value
        meta = data.get("metadata", {})
        return (
            data.get("event_id"),
            data.get("user_id"),
            data.get("action"),
            data.get("region"),
            data.get("session_id"),
            meta.get("browser"),
            meta.get("device"),
            meta.get("duration_ms"),
            msg.topic,
            msg.partition,
            msg.offset,
        )

    def _parse_order_event(self, msg) -> tuple:
        data = msg.value
        return (
            data.get("event_id"),
            data.get("order_id"),
            data.get("user_id"),
            data.get("product"),
            data.get("quantity"),
            data.get("price"),
            data.get("total"),
            data.get("status"),
            data.get("region"),
            msg.topic,
            msg.partition,
            msg.offset,
        )

    def _process_batch(self, messages: list):
        user_rows  = []
        order_rows = []
        dlq_rows   = []
        errors     = 0

        for msg in messages:
            try:
                event_type = msg.value.get("event_type", "")

                if event_type == "user_action":
                    user_rows.append(self._parse_user_event(msg))

                elif event_type == "order":
                    order_rows.append(self._parse_order_event(msg))

                else:
                    dlq_rows.append((
                        json.dumps(msg.value),
                        f"Unknown event_type: {event_type}",
                        msg.topic,
                        msg.partition,
                        msg.offset,
                    ))
                    errors += 1

            except Exception as e:
                errors += 1
                log.error(f"Parse error on offset {msg.offset}: {e}")
                try:
                    raw = json.dumps(msg.value) if msg.value else str(msg.value)
                except Exception:
                    raw = "unserializable"
                dlq_rows.append((
                    raw,
                    str(e),
                    msg.topic,
                    msg.partition,
                    msg.offset,
                ))

        return user_rows, order_rows, dlq_rows, errors

    def run(self):
        start_metrics_server()
        # Connect to DB first
        self.db.connect()

        # Connect to Kafka
        self._connect_consumer()

        log.info("Aggregator running. Waiting for messages...")

        batch        = []
        last_flush   = time.time()

        while self.running:
            try:
                records = self.consumer.poll(timeout_ms=1000)

                for tp, messages in records.items():
                    for msg in messages:
                        batch.append(msg)

                should_flush = (
                    len(batch) >= Config.BATCH_SIZE or
                    (batch and time.time() - last_flush >= Config.BATCH_TIMEOUT_SEC)
                )

                if should_flush:
                    start = time.time()
                    user_rows, order_rows, dlq_rows, errors = self._process_batch(batch)

                    counts = self.db.insert_batch(user_rows, order_rows, dlq_rows)
                    processing_ms = int((time.time() - start) * 1000)

                    self.db.record_metrics(
                        len(batch), processing_ms,
                        counts["user"], counts["order"], errors
                    )

                    # Commit offsets only after successful DB write
                    self.consumer.commit()

                    self.total_user   += counts["user"]
                    self.total_order  += counts["order"]
                    self.total_errors += errors
                    self.total_batches += 1
                    _metrics["batches_total"]      = self.total_batches
                    _metrics["messages_total"]     += len(batch)
                    _metrics["user_events_total"]  = self.total_user
                    _metrics["order_events_total"] = self.total_order
                    _metrics["errors_total"]       = self.total_errors
                    _metrics["last_batch_ms"]      = processing_ms

                    log.info(
                        f"Batch {self.total_batches} | "
                        f"size={len(batch)} | "
                        f"user={counts['user']} order={counts['order']} "
                        f"dlq={counts['dlq']} errors={errors} | "
                        f"{processing_ms}ms"
                    )

                    batch      = []
                    last_flush = time.time()

            except KafkaError as e:
                log.error(f"Kafka error: {e}")
                time.sleep(2)

            except Exception as e:
                log.error(f"Unexpected error: {e}")
                time.sleep(2)

        # Flush remaining batch on shutdown
        if batch:
            user_rows, order_rows, dlq_rows, errors = self._process_batch(batch)
            self.db.insert_batch(user_rows, order_rows, dlq_rows)
            self.consumer.commit()

        self.consumer.close()
        self.db.close()
        log.info(
            f"Aggregator stopped. "
            f"Total: user={self.total_user} "
            f"order={self.total_order} "
            f"errors={self.total_errors}"
        )


if __name__ == "__main__":
    Aggregator().run()