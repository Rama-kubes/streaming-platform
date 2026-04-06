# Startup and Shutdown Reference

Quick command reference for running the streaming platform.

---

## First Time Setup

```bash
git clone https://github.com/YOUR_USERNAME/streaming-platform.git
cd streaming-platform
cp .env.example .env
# Edit .env and add your ANTHROPIC_API_KEY
```

---

## Start the Platform

Run these in order from inside the `streaming-platform/` directory.

```bash
# Step 1 — Zookeeper
docker compose up -d zookeeper
sleep 25

# Step 2 — Kafka brokers
docker compose up -d kafka1 kafka2 kafka3
sleep 40

# Step 3 — Check brokers are ready
docker compose logs kafka1 --tail=5
# Look for: [KafkaServer id=1] started

# Step 4 — Create topics (first time or after volume wipe)
docker compose up kafka-init

# Step 5 — PostgreSQL
docker compose up -d postgres
sleep 15

# Step 6 — Everything else
docker compose up -d consumer producer prometheus grafana postgres-exporter kafka-exporter
```

---

## Verify Everything is Running

```bash
# All containers
docker compose ps

# Data flowing through consumer
docker compose logs consumer --tail=10

# Kafka has all 3 brokers
curl -s http://localhost:9308/metrics | grep kafka_brokers

# PostgreSQL is up
curl -s http://localhost:9187/metrics | grep pg_up
```

---

## Key URLs

| URL | Credentials |
|---|---|
| http://localhost:3000 | admin / admin123 |
| http://localhost:9090/targets | no login |
| http://localhost:8000/metrics | no login |

---

## Stop the Platform

```bash
# Stop everything — data is preserved
docker compose down

# Stop everything AND wipe all data
docker compose down --volumes
```

---

## Restart After Stopping

```bash
docker compose up -d zookeeper && \
sleep 25 && \
docker compose up -d kafka1 kafka2 kafka3 && \
sleep 40 && \
docker compose up -d postgres && \
sleep 15 && \
docker compose up -d consumer producer prometheus grafana postgres-exporter kafka-exporter
```

---

## Run the AI Agent

```bash
cd ai-agent
pip install -r requirements.txt

# Recommended — monitors and calls Claude only on anomalies
python3 agent.py --mode anomaly

# Single diagnosis right now
python3 agent.py --mode once

# Morning standup report
python3 agent.py --mode health
```

---

## Run Chaos Scenarios

Make sure all services are running first, then:

```bash
cd chaos
python3 chaos.py
```

Watch Grafana at http://localhost:3000 during chaos.

---

## Useful Debug Commands

```bash
# Check container health
docker inspect kafka1 --format "{{.State.Health.Status}}"

# List Kafka topics
docker exec kafka1 kafka-topics --list --bootstrap-server kafka1:29092

# Describe topic replication
docker exec kafka1 kafka-topics --describe --bootstrap-server kafka1:29092 --topic user-events

# Check consumer group lag
docker exec kafka1 kafka-consumer-groups --bootstrap-server kafka1:29092 --describe --group aggregator-group

# Connect to PostgreSQL
docker exec -it postgres psql -U admin -d streaming_db

# Reload Prometheus config
curl -X POST http://localhost:9090/-/reload

# Reload Grafana dashboards
curl -X POST http://admin:admin123@localhost:3000/api/admin/provisioning/dashboards/reload

# Force remove conflicting containers
docker rm -f zookeeper kafka1 kafka2 kafka3 kafka-init producer consumer postgres 2>/dev/null
```

---

## Check Data in PostgreSQL

```bash
docker exec -it postgres psql -U admin -d streaming_db
```

```sql
SELECT COUNT(*) FROM user_events;
SELECT COUNT(*) FROM order_events;
SELECT COUNT(*) FROM dead_letter;
SELECT * FROM consumer_metrics ORDER BY recorded_at DESC LIMIT 5;
\q
```
