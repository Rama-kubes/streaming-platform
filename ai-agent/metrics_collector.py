"""
Collects metrics from Prometheus, Docker logs, and PostgreSQL.
Packages everything into a snapshot for the AI agent.
"""

import subprocess
import logging
import requests
import psycopg2
from datetime import datetime, timezone
from config import Config

log = logging.getLogger("collector")


class MetricsCollector:

    # ── Prometheus ────────────────────────────────────────────
    def query_prometheus(self, query: str):
        try:
            resp = requests.get(
                f"{Config.PROMETHEUS_URL}/api/v1/query",
                params={"query": query},
                timeout=5,
            )
            data = resp.json()
            results = data.get("data", {}).get("result", [])
            if results:
                return float(results[0]["value"][1])
            return None
        except Exception as e:
            log.warning(f"Prometheus query failed [{query}]: {e}")
            return None

    def query_prometheus_all(self, query: str) -> list:
        try:
            resp = requests.get(
                f"{Config.PROMETHEUS_URL}/api/v1/query",
                params={"query": query},
                timeout=5,
            )
            data = resp.json()
            return data.get("data", {}).get("result", [])
        except Exception as e:
            log.warning(f"Prometheus query failed [{query}]: {e}")
            return []

    def collect_kafka_metrics(self) -> dict:
        brokers             = self.query_prometheus("kafka_brokers")
        under_replicated    = self.query_prometheus(
            "sum(kafka_topic_partition_under_replicated_partition)"
        )
        offline_partitions  = self.query_prometheus(
            "sum(kafka_controller_kafkacontroller_offlinepartitionscount_value)"
        )
        consumer_lag        = self.query_prometheus(
            "sum(kafka_consumergroup_lag)"
        )
        lag_by_topic        = self.query_prometheus_all(
            "sum(kafka_consumergroup_lag) by (topic)"
        )
        messages_per_min    = self.query_prometheus(
            "rate(consumer_messages_total[1m]) * 60"
        )

        lag_details = {}
        for item in lag_by_topic:
            topic = item["metric"].get("topic", "unknown")
            lag_details[topic] = float(item["value"][1])

        return {
            "brokers_online":       brokers,
            "under_replicated":     under_replicated,
            "offline_partitions":   offline_partitions,
            "total_consumer_lag":   consumer_lag,
            "lag_by_topic":         lag_details,
            "messages_per_minute":  messages_per_min,
        }

    def collect_consumer_metrics(self) -> dict:
        return {
            "batches_total":      self.query_prometheus("consumer_batches_total"),
            "messages_total":     self.query_prometheus("consumer_messages_total"),
            "user_events_total":  self.query_prometheus("consumer_user_events_total"),
            "order_events_total": self.query_prometheus("consumer_order_events_total"),
            "errors_total":       self.query_prometheus("consumer_errors_total"),
            "last_batch_ms":      self.query_prometheus("consumer_last_batch_ms"),
        }

    def collect_postgres_metrics(self) -> dict:
        return {
            "pg_up":         self.query_prometheus("pg_up"),
            "active_conns":  self.query_prometheus("pg_stat_activity_count"),
            "db_size_mb":    self.query_prometheus(
                'pg_database_size_bytes{datname="streaming_db"}'
            ),
        }

    # ── Docker logs ───────────────────────────────────────────
    def collect_logs(self, container: str, lines: int = 50) -> str:
        try:
            result = subprocess.run(
                f"docker logs --tail={lines} {container} 2>&1",
                shell=True, capture_output=True, text=True, timeout=10
            )
            return result.stdout + result.stderr
        except Exception as e:
            return f"Could not collect logs: {e}"

    def collect_container_status(self) -> dict:
        containers = [
            "zookeeper", "kafka1", "kafka2", "kafka3",
            "producer", "consumer", "postgres",
            "prometheus", "grafana"
        ]
        statuses = {}
        for c in containers:
            try:
                result = subprocess.run(
                    f"docker inspect -f '{{{{.State.Status}}}}' {c} 2>/dev/null",
                    shell=True, capture_output=True, text=True, timeout=5
                )
                statuses[c] = result.stdout.strip() or "not found"
            except Exception:
                statuses[c] = "unknown"
        return statuses

    # ── PostgreSQL stats ──────────────────────────────────────
    def collect_db_stats(self) -> dict:
        try:
            conn = psycopg2.connect(Config.DB_DSN)
            cur  = conn.cursor()

            cur.execute("SELECT COUNT(*) FROM user_events")
            user_count = cur.fetchone()[0]

            cur.execute("SELECT COUNT(*) FROM order_events")
            order_count = cur.fetchone()[0]

            cur.execute("SELECT COUNT(*) FROM dead_letter")
            dlq_count = cur.fetchone()[0]

            cur.execute("""
                SELECT batch_size, processing_ms, errors
                FROM consumer_metrics
                ORDER BY recorded_at DESC
                LIMIT 5
            """)
            recent_batches = cur.fetchall()

            cur.close()
            conn.close()

            return {
                "user_events_count":  user_count,
                "order_events_count": order_count,
                "dead_letter_count":  dlq_count,
                "recent_batches":     recent_batches,
            }
        except Exception as e:
            return {"error": str(e)}

    # ── Anomaly detection ─────────────────────────────────────
    def detect_anomalies(self, kafka: dict, consumer: dict, postgres: dict) -> list:
        anomalies = []

        brokers = kafka.get("brokers_online")
        if brokers is not None and brokers < Config.MIN_BROKERS:
            anomalies.append({
                "severity": "CRITICAL",
                "component": "Kafka",
                "issue": f"Only {brokers} brokers online (expected {Config.MIN_BROKERS})",
                "metric": "kafka_brokers",
                "value": brokers,
            })

        under_rep = kafka.get("under_replicated")
        if under_rep is not None and under_rep > Config.MAX_UNDER_REPLICATED:
            anomalies.append({
                "severity": "WARNING",
                "component": "Kafka",
                "issue": f"{under_rep} under-replicated partitions detected",
                "metric": "under_replicated_partitions",
                "value": under_rep,
            })

        offline = kafka.get("offline_partitions")
        if offline is not None and offline > Config.MAX_OFFLINE_PARTITIONS:
            anomalies.append({
                "severity": "CRITICAL",
                "component": "Kafka",
                "issue": f"{offline} offline partitions — data unavailable",
                "metric": "offline_partitions",
                "value": offline,
            })

        lag = kafka.get("total_consumer_lag")
        if lag is not None and lag > Config.MAX_CONSUMER_LAG:
            anomalies.append({
                "severity": "WARNING",
                "component": "Consumer",
                "issue": f"Consumer lag is {lag} (threshold: {Config.MAX_CONSUMER_LAG})",
                "metric": "consumer_lag",
                "value": lag,
            })

        batch_ms = consumer.get("last_batch_ms")
        if batch_ms is not None and batch_ms > Config.MAX_BATCH_MS:
            anomalies.append({
                "severity": "WARNING",
                "component": "Consumer",
                "issue": f"Batch processing slow: {batch_ms}ms (threshold: {Config.MAX_BATCH_MS}ms)",
                "metric": "last_batch_ms",
                "value": batch_ms,
            })

        pg_up = postgres.get("pg_up")
        if pg_up is not None and pg_up < 1:
            anomalies.append({
                "severity": "CRITICAL",
                "component": "PostgreSQL",
                "issue": "PostgreSQL is DOWN",
                "metric": "pg_up",
                "value": pg_up,
            })

        errors = consumer.get("errors_total")
        if errors is not None and errors > 0:
            anomalies.append({
                "severity": "WARNING",
                "component": "Consumer",
                "issue": f"Consumer has {errors} total errors",
                "metric": "consumer_errors_total",
                "value": errors,
            })

        return anomalies

    # ── Full snapshot ─────────────────────────────────────────
    def collect_snapshot(self) -> dict:
        log.info("Collecting metrics snapshot...")

        kafka    = self.collect_kafka_metrics()
        consumer = self.collect_consumer_metrics()
        postgres = self.collect_postgres_metrics()
        statuses = self.collect_container_status()
        db_stats = self.collect_db_stats()
        anomalies = self.detect_anomalies(kafka, consumer, postgres)

        # Collect logs only for containers that look unhealthy
        logs = {}
        unhealthy = [c for c, s in statuses.items() if s != "running"]
        priority  = ["consumer", "producer"] + unhealthy
        for container in priority[:3]:
            logs[container] = self.collect_logs(container, Config.LOG_LINES)

        return {
            "timestamp":         datetime.now(timezone.utc).isoformat(),
            "kafka_metrics":     kafka,
            "consumer_metrics":  consumer,
            "postgres_metrics":  postgres,
            "container_statuses": statuses,
            "db_stats":          db_stats,
            "anomalies":         anomalies,
            "logs":              logs,
        }