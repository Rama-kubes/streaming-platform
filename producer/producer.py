import json
import time
import uuid
import random
import logging
import signal
import sys
from datetime import datetime, timezone
from typing import Optional

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable, KafkaError
from config import Config

# ── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("producer")

# ── Constants ─────────────────────────────────────────────────────────────────
USER_IDS   = [f"user_{i:04d}" for i in range(1, 201)]
PRODUCTS   = ["laptop", "phone", "tablet", "headphones", "keyboard", "monitor", "mouse"]
ACTIONS    = ["page_view", "add_to_cart", "checkout", "search", "click", "scroll"]
REGIONS    = ["us-east", "us-west", "eu-west", "ap-south"]

# ── Helpers ───────────────────────────────────────────────────────────────────
def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

def make_user_event() -> dict:
    return {
        "event_id":   str(uuid.uuid4()),
        "event_type": "user_action",
        "timestamp":  now_iso(),
        "user_id":    random.choice(USER_IDS),
        "action":     random.choice(ACTIONS),
        "region":     random.choice(REGIONS),
        "session_id": str(uuid.uuid4())[:8],
        "metadata": {
            "browser":   random.choice(["chrome", "firefox", "safari"]),
            "device":    random.choice(["desktop", "mobile", "tablet"]),
            "duration_ms": random.randint(100, 5000),
        },
    }

def make_order_event() -> dict:
    quantity = random.randint(1, 5)
    price    = round(random.uniform(9.99, 999.99), 2)
    return {
        "event_id":   str(uuid.uuid4()),
        "event_type": "order",
        "timestamp":  now_iso(),
        "order_id":   f"ORD-{uuid.uuid4().hex[:8].upper()}",
        "user_id":    random.choice(USER_IDS),
        "product":    random.choice(PRODUCTS),
        "quantity":   quantity,
        "price":      price,
        "total":      round(price * quantity, 2),
        "status":     random.choice(["pending", "confirmed", "shipped"]),
        "region":     random.choice(REGIONS),
    }

# ── Producer ──────────────────────────────────────────────────────────────────
class EventProducer:
    def __init__(self):
        self.producer: Optional[KafkaProducer] = None
        self.running   = True
        self.sent      = 0
        self.errors    = 0

        signal.signal(signal.SIGTERM, self._shutdown)
        signal.signal(signal.SIGINT,  self._shutdown)

    def _shutdown(self, *_):
        log.info("Shutdown signal received. Flushing and exiting…")
        self.running = False

    def connect(self, retries: int = 10, delay: int = 5) -> bool:
        cfg = Config.PRODUCER_CONFIG.copy()
        cfg["value_serializer"] = lambda v: json.dumps(v).encode("utf-8")

        for attempt in range(1, retries + 1):
            try:
                log.info(f"Connecting to Kafka (attempt {attempt}/{retries})…")
                self.producer = KafkaProducer(**cfg)
                log.info("✓ Connected to Kafka")
                return True
            except NoBrokersAvailable:
                log.warning(f"No brokers available. Retrying in {delay}s…")
                time.sleep(delay)
            except Exception as exc:
                log.error(f"Connection error: {exc}")
                time.sleep(delay)

        log.warning("Could not connect to Kafka. Running in LOCAL MODE (events printed only).")
        return False

    def _on_send_success(self, metadata):
        self.sent += 1
        if self.sent % 100 == 0:
            log.info(f"✓ {self.sent} messages sent | topic={metadata.topic} partition={metadata.partition} offset={metadata.offset}")

    def _on_send_error(self, exc):
        self.errors += 1
        log.error(f"✗ Send error: {exc}")

    def publish(self, topic: str, event: dict):
        if self.producer:
            (self.producer
                .send(topic, value=event, key=event["user_id"].encode())
                .add_callback(self._on_send_success)
                .add_errback(self._on_send_error))
        else:
            # Local mode: just print
            log.info(f"[LOCAL] {topic} → {json.dumps(event, indent=2)}")

    def run(self):
        kafka_available = self.connect()
        log.info("Producer started. Ctrl+C to stop.")

        batch = 0
        while self.running:
            batch += 1

            # Send a mix: 70% user events, 30% orders
            for _ in range(Config.BATCH_SIZE):
                if random.random() < 0.7:
                    self.publish(Config.TOPIC_EVENTS, make_user_event())
                else:
                    self.publish(Config.TOPIC_ORDERS, make_order_event())

            if kafka_available and self.producer:
                self.producer.flush()

            log.info(f"Batch {batch} complete | sent={self.sent} errors={self.errors}")
            time.sleep(Config.INTERVAL_MS / 1000)

        if self.producer:
            self.producer.flush()
            self.producer.close()
        log.info(f"Producer stopped. Total sent={self.sent} errors={self.errors}")


if __name__ == "__main__":
    EventProducer().run()
