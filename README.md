# Enterprise Streaming Platform

A production-grade event streaming platform built with Apache Kafka, Python, PostgreSQL, Prometheus, Grafana, and an AI-powered troubleshooting agent using the Claude API.

> Built entirely on Docker for local development — no cloud account required to get started.

---

## Table of Contents

- [Architecture](#architecture)
- [Features](#features)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Project Structure](#project-structure)
- [Phase by Phase Guide](#phase-by-phase-guide)
- [Services and Ports](#services-and-ports)
- [Monitoring](#monitoring)
- [Chaos Engineering](#chaos-engineering)
- [AI Troubleshooting Agent](#ai-troubleshooting-agent)
- [Key Design Decisions](#key-design-decisions)
- [Troubleshooting](#troubleshooting)
- [What is Next](#what-is-next)

---

## Architecture

```
Python Producer
      │
      │  publishes user-events + order-events
      ▼
┌─────────────────────────────────────────┐
│         Kafka Cluster (3 brokers)       │
│                                         │
│  kafka1:29092  kafka2:29093  kafka3:29094│
│  replication-factor=3                   │
│  min.insync.replicas=2                  │
└─────────────────────────────────────────┘
      │
      │  batch consume, manual offset commit
      ▼
Consumer / Aggregator
      │
      │  batch insert via execute_values
      ▼
┌─────────────────────────────────────────┐
│             PostgreSQL                  │
│  user_events  order_events              │
│  dead_letter  consumer_metrics          │
└─────────────────────────────────────────┘
      │
      ▼
Prometheus ──► Grafana Dashboard
      │
      ▼
AI Troubleshooting Agent (Claude API)
```

---

## Features

- **3-broker Kafka cluster** with Zookeeper, topic replication, and partition leadership
- **Python producer** generating synthetic user actions and order events at configurable rates
- **Batch consumer** with manual offset commits — no data loss on crash
- **PostgreSQL integration** with connection pooling, batch inserts, and dead letter queue
- **Prometheus + Grafana** monitoring with 11 live dashboard panels
- **Chaos engineering** — 4 failure scenarios with automated recovery
- **AI agent** using Claude API for automated diagnosis — cost-aware with daily call limits
- **Docker Compose** — entire platform starts with a single command

---

## Prerequisites

| Tool | Version | Install |
|---|---|---|
| Docker Desktop | 20+ | https://docker.com |
| Python | 3.9+ | https://python.org |
| Git | any | https://git-scm.com |

That is all. No cloud account, no Kafka installation, no manual setup.

---

## Quick Start

### 1. Clone the repository

```bash
git clone https://github.com/YOUR_USERNAME/streaming-platform.git
cd streaming-platform
```

### 2. Configure environment

```bash
cp .env.example .env
```

Open `.env` and set your Anthropic API key if you want to use the AI agent:

```
ANTHROPIC_API_KEY=your-key-here
```

Get a key at https://console.anthropic.com

### 3. Start the platform

```bash
# Start Zookeeper
docker compose up -d zookeeper
sleep 25

# Start Kafka brokers
docker compose up -d kafka1 kafka2 kafka3
sleep 40

# Create topics
docker compose up kafka-init

# Start everything else
docker compose up -d postgres
sleep 15
docker compose up -d consumer producer prometheus grafana postgres-exporter kafka-exporter
```

### 4. Verify everything is running

```bash
docker compose ps
```

All services should show `running`.

### 5. Open the dashboard

Go to http://localhost:3000 in your browser.
Login: `admin` / `admin123`

Navigate to Dashboards → Streaming → Streaming Platform.

### 6. Stop everything

```bash
docker compose down
```

Your data is preserved in Docker volumes. Use `docker compose down --volumes` to wipe everything.

---

## Project Structure

```
streaming-platform/
├── .env.example                  # environment variable template
├── docker-compose.yml            # all services
├── kafka-init.sh                 # topic creation script
│
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── config.py                 # configuration loader
│   └── producer.py               # event generator
│
├── consumer/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── config.py
│   ├── consumer.py               # Kafka consumer + metrics HTTP server
│   └── db.py                     # PostgreSQL schema, pool, batch inserts
│
├── monitoring/
│   ├── prometheus/
│   │   └── prometheus.yml        # scrape config
│   └── grafana/
│       ├── provisioning/
│       │   ├── datasources/
│       │   │   └── datasource.yml
│       │   └── dashboards/
│       │       └── dashboard.yml
│       └── dashboards/
│           └── streaming.json    # 11-panel dashboard definition
│
├── chaos/
│   ├── chaos.py                  # interactive chaos runner
│   └── scenarios.py              # 4 failure scenarios
│
└── ai-agent/
    ├── config.py                 # thresholds + Claude cost controls
    ├── agent.py                  # Claude API integration
    ├── metrics_collector.py      # Prometheus + Docker + PostgreSQL collector
    ├── prompts.py                # prompt templates
    └── requirements.txt
```

---

## Phase by Phase Guide

The platform was built in 6 phases. Each phase is self-contained and builds on the previous.

### Phase 1 — Python Producer

Builds a Python event producer that generates synthetic user actions and order events. Runs in LOCAL MODE (prints to console) when Kafka is not available, making it easy to test independently.

**What it generates:**

- `user_action` events — page views, add to cart, checkout, search
- `order` events — product, quantity, price, status

**Key features:**
- Graceful Kafka retry with configurable attempts and delay
- Signal handling for clean Docker shutdown
- Non-root Docker user for security
- Structured JSON logging

### Phase 2 — Kafka Cluster

Deploys a 3-broker Kafka cluster with production-grade settings.

**Kafka configuration highlights:**

| Setting | Value | Why |
|---|---|---|
| replication-factor | 3 | Every message on all 3 brokers |
| min.insync.replicas | 2 | Write requires 2 of 3 brokers |
| auto.create.topics | false | No accidental topic creation |
| log.retention.hours | 24 | Messages kept for 24 hours |

**Topics created:**

| Topic | Partitions | Purpose |
|---|---|---|
| user-events | 3 | User action events |
| order-events | 3 | Order transaction events |
| dead-letter | 3 | Failed/unparseable messages |

**Listener configuration:**

Kafka uses two listener types to handle both internal container traffic and external Mac access:

```
INTERNAL://kafka1:29092  ← container to container
EXTERNAL://localhost:9092 ← your Mac to Kafka
```

### Phase 3 — Consumer + PostgreSQL

A batch consumer that reads from both topics and writes to PostgreSQL with no data loss.

**Database schema:**

```sql
user_events      -- user action events with metadata
order_events     -- order transactions with financials
dead_letter      -- failed messages with error details
consumer_metrics -- batch processing performance history
```

**Offset commit strategy:**

```
Poll messages
    ↓
Parse into typed rows
    ↓
Write batch to PostgreSQL
    ↓
Only if DB write succeeds → commit Kafka offsets
    ↓
If DB write fails → offsets NOT committed → messages re-consumed on restart
```

This guarantees no data loss even if the consumer crashes mid-batch.

### Phase 4 — Prometheus + Grafana

Full observability stack with automatic dashboard provisioning.

**Metrics collected:**

| Source | Exporter | Key metrics |
|---|---|---|
| Kafka | kafka-exporter:9308 | brokers, lag, partitions |
| PostgreSQL | postgres-exporter:9187 | connections, db size, up/down |
| Consumer | consumer:8000 | batches, messages, errors, batch_ms |

**Dashboard panels:**

1. Kafka brokers online
2. Consumer messages processed
3. Consumer errors
4. Last batch processing time
5. PostgreSQL up/down
6. Consumer lag by topic
7. Messages processed per minute
8. Kafka topic partitions
9. PostgreSQL active connections
10. Consumer batches total
11. User vs order events split

### Phase 5 — Chaos Engineering

Four failure scenarios that test platform resilience.

**Scenario 1 — Broker Failure**

Kills kafka2 and verifies Kafka automatically re-elects partition leaders to the surviving brokers. Confirms the platform continues processing with 2 of 3 brokers.

```bash
python3 chaos/chaos.py --scenario 1
```

**Scenario 2 — Consumer Lag Storm**

Pauses the consumer for 30 seconds, letting messages pile up in Kafka. Resumes and watches the backlog drain. Confirms no messages are lost during consumer downtime.

```bash
python3 chaos/chaos.py --scenario 2
```

**Scenario 3 — PostgreSQL Failure**

Stops PostgreSQL and watches the consumer retry its database connection safely. Restarts PostgreSQL and confirms the consumer reconnects and continues without data loss.

```bash
python3 chaos/chaos.py --scenario 3
```

**Scenario 4 — Single Broker Mode**

Kills kafka2 and kafka3, leaving only kafka1. Because `min.insync.replicas=2`, the producer cannot write with only 1 broker — this is intentional data protection behavior.

```bash
python3 chaos/chaos.py --scenario 4
```

**Run all scenarios:**

```bash
python3 chaos/chaos.py
```

### Phase 6 — AI Troubleshooting Agent

An autonomous agent that monitors the platform and uses the Claude API to diagnose issues.

**How it works:**

```
Every 5 minutes:
    Collect metrics from Prometheus
    Collect logs from Docker
    Collect stats from PostgreSQL
    Run anomaly detection
        ↓
    If anomalies found AND cooldown passed AND daily limit not hit:
        Send snapshot to Claude API
        Print diagnosis + recommended fix commands
    Else:
        Log "healthy" — no API call made
```

**Cost controls:**

| Setting | Default | Purpose |
|---|---|---|
| CHECK_INTERVAL_SEC | 300 | How often to check metrics |
| CLAUDE_COOLDOWN_SEC | 600 | Min time between API calls |
| MAX_CLAUDE_CALLS_DAY | 10 | Hard daily limit |

**Agent modes:**

```bash
# Recommended — only calls Claude when anomalies detected
python3 ai-agent/agent.py --mode anomaly

# Single snapshot and diagnosis right now
python3 ai-agent/agent.py --mode once

# 3-sentence standup health report
python3 ai-agent/agent.py --mode health

# Always calls Claude every cycle (demo/learning only)
python3 ai-agent/agent.py --mode continuous
```

---

## Services and Ports

| Service | Port | URL |
|---|---|---|
| Grafana | 3000 | http://localhost:3000 |
| Prometheus | 9090 | http://localhost:9090 |
| Kafka broker 1 | 9092 | localhost:9092 |
| Kafka broker 2 | 9093 | localhost:9093 |
| Kafka broker 3 | 9094 | localhost:9094 |
| PostgreSQL | 5432 | localhost:5432 |
| Consumer metrics | 8000 | http://localhost:8000/metrics |
| Kafka exporter | 9308 | http://localhost:9308/metrics |
| Postgres exporter | 9187 | http://localhost:9187/metrics |
| Zookeeper | 2181 | localhost:2181 |

---

## Monitoring

### Grafana Dashboard

Open http://localhost:3000 and login with `admin` / `admin123`.

The Streaming Platform dashboard auto-provisions on startup. No manual import needed.

### Prometheus Queries

Open http://localhost:9090/graph and try these:

```
# Number of Kafka brokers
kafka_brokers

# Consumer lag across all topics
sum(kafka_consumergroup_lag) by (topic)

# Messages processed per minute
rate(consumer_messages_total[1m]) * 60

# Is PostgreSQL up
pg_up

# Consumer batch processing time
consumer_last_batch_ms
```

### Checking data in PostgreSQL

```bash
docker exec -it postgres psql -U admin -d streaming_db
```

```sql
-- Event counts
SELECT COUNT(*) FROM user_events;
SELECT COUNT(*) FROM order_events;

-- Recent orders
SELECT order_id, product, total, status
FROM order_events
ORDER BY created_at DESC
LIMIT 10;

-- Revenue by region
SELECT region, SUM(total) as revenue, COUNT(*) as orders
FROM order_events
GROUP BY region
ORDER BY revenue DESC;

-- Consumer performance
SELECT batch_size, processing_ms, errors
FROM consumer_metrics
ORDER BY recorded_at DESC
LIMIT 10;

-- Dead letter queue
SELECT COUNT(*) FROM dead_letter;
```

---

## Chaos Engineering

Run the interactive chaos menu:

```bash
cd chaos
python3 chaos.py
```

Always watch Grafana at http://localhost:3000 while running chaos scenarios — you will see metrics change in real time.

After all scenarios, verify full recovery:

```bash
# All containers running
docker compose ps

# Data still flowing
docker compose logs consumer --tail=10

# No data loss
docker exec postgres psql -U admin -d streaming_db \
  -c "SELECT COUNT(*) FROM user_events;"

# Dead letter queue should be empty
docker exec postgres psql -U admin -d streaming_db \
  -c "SELECT COUNT(*) FROM dead_letter;"
```

---

## AI Troubleshooting Agent

### Setup

Install dependencies:

```bash
cd ai-agent
pip install -r requirements.txt
```

Add your API key to `.env`:

```
ANTHROPIC_API_KEY=your-key-here
```

Get a key at https://console.anthropic.com

### Run during a chaos scenario

Terminal 1 — start chaos:
```bash
cd chaos
python3 chaos.py --scenario 1
```

Terminal 2 — run agent:
```bash
cd ai-agent
python3 agent.py --mode anomaly
```

When the broker goes down the agent detects the anomaly and calls Claude to diagnose it automatically.

### Example Claude output

```
1. SYSTEM HEALTH SUMMARY
   Status: DEGRADED
   kafka2 is offline. Partition leadership has moved to brokers 1 and 3.
   Consumer lag has spiked to 1500 messages on user-events.

2. ROOT CAUSE ANALYSIS
   Broker 2 failure caused partition re-election. The consumer is
   catching up on backlog from the 30-second outage window.

3. IMMEDIATE ACTIONS
   docker start kafka2
   docker exec kafka1 kafka-topics --describe --bootstrap-server kafka1:29092

4. PREVENTIVE RECOMMENDATIONS
   - Set up alerting for under-replicated partitions > 0
   - Configure automatic broker restart policies
   - Add broker health checks to your CI/CD pipeline
   - Consider increasing replication factor to 5 for critical topics

5. METRICS TO WATCH
   - kafka_brokers (should return to 3)
   - kafka_consumergroup_lag (should drain to 0)
   - under_replicated_partitions (should return to 0)
```

---

## Key Design Decisions

**Why manual offset commits?**
Kafka offsets are only committed after a successful PostgreSQL write. If the consumer crashes mid-batch, the messages are re-consumed on restart. This gives at-least-once delivery with no silent data loss.

**Why batch inserts?**
Writing 50 messages in one `execute_values` call is dramatically faster than 50 individual inserts. At 500ms producer interval and 10 messages per batch, this keeps PostgreSQL write latency under 15ms.

**Why two Kafka listener types?**
Containers talk to each other using internal Docker hostnames (`kafka1:29092`). Your Mac connects using `localhost:9092`. Using two listeners avoids routing conflicts between these two network contexts.

**Why anomaly-only Claude calls?**
Calling the Claude API on every health check would cost $5-15/day with no extra benefit when the system is healthy. The anomaly-only mode with a cooldown keeps costs under $0.30/day while still getting AI diagnosis when something actually breaks.

**Why `ON CONFLICT DO NOTHING` on inserts?**
If the consumer re-processes messages after a crash, duplicate event_ids are silently skipped rather than causing insert errors. This makes the consumer idempotent.

---

## Troubleshooting

**Container name conflict on startup:**
```bash
docker compose down --volumes --remove-orphans
docker rm -f zookeeper kafka1 kafka2 kafka3 kafka-init producer consumer postgres 2>/dev/null
```

**Zookeeper unhealthy:**

The healthcheck uses `srvr` which must be in the enabled four letter commands list. Verify:
```bash
docker compose logs zookeeper | grep "four letter"
```

**Producer in LOCAL MODE:**

This means Kafka is not reachable. Check brokers are healthy:
```bash
docker inspect kafka1 --format "{{.State.Health.Status}}"
```

**Grafana shows No data:**

Verify Prometheus has the metric:
```bash
curl -s "http://localhost:9090/api/v1/query?query=kafka_brokers"
```

Then reload the Grafana provisioning:
```bash
curl -X POST http://admin:admin123@localhost:3000/api/admin/provisioning/dashboards/reload
```

**Python 3.9 type hint error:**

The `float | None` syntax requires Python 3.10+. Replace with plain `def` signature:
```python
def query_prometheus(self, query: str):   # no return type annotation
```

**Topics not created after restart:**

If you used `docker compose down` without `--volumes`, topics are preserved. Verify:
```bash
docker exec kafka1 kafka-topics --list --bootstrap-server kafka1:29092
```

If empty, run `docker compose up kafka-init` to recreate them.

---

## What is Next

### Phase 7 — Terraform AWS Deployment

Deploy the entire platform to AWS:

- **Amazon MSK** — managed Kafka cluster
- **Amazon RDS** — managed PostgreSQL
- **ECS Fargate** — containerized producer and consumer
- **VPC + Security Groups** — network isolation
- **IAM Roles** — least-privilege access
- **CloudWatch** — log aggregation

Everything you built locally, running in production on AWS.

---

## License

MIT License — see LICENSE file for details.

---

## Author

Built as a hands-on DevOps learning project covering:
Docker, Apache Kafka, Python, PostgreSQL, Prometheus, Grafana, Chaos Engineering, and AI-powered observability.
