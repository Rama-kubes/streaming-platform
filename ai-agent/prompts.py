"""
Prompt templates for the AI troubleshooting agent.
"""


def build_diagnosis_prompt(snapshot: dict) -> str:
    anomalies    = snapshot.get("anomalies", [])
    kafka        = snapshot.get("kafka_metrics", {})
    consumer     = snapshot.get("consumer_metrics", {})
    postgres     = snapshot.get("postgres_metrics", {})
    statuses     = snapshot.get("container_statuses", {})
    db_stats     = snapshot.get("db_stats", {})
    logs         = snapshot.get("logs", {})

    anomaly_text = ""
    if anomalies:
        anomaly_text = "\n".join([
            f"- [{a['severity']}] {a['component']}: {a['issue']}"
            for a in anomalies
        ])
    else:
        anomaly_text = "None detected"

    log_text = ""
    for container, log_content in logs.items():
        last_lines = "\n".join(log_content.splitlines()[-20:])
        log_text += f"\n--- {container} logs (last 20 lines) ---\n{last_lines}\n"

    recent_batches = db_stats.get("recent_batches", [])
    batch_text = ""
    if recent_batches:
        batch_text = "\n".join([
            f"  batch_size={b[0]} processing_ms={b[1]} errors={b[2]}"
            for b in recent_batches
        ])

    prompt = f"""
You are an expert Site Reliability Engineer (SRE) specializing in
Apache Kafka, PostgreSQL, and Python streaming systems.

Analyze the following system snapshot from a streaming platform
and provide a clear diagnosis and actionable remediation steps.

=== SYSTEM SNAPSHOT ({snapshot.get('timestamp')}) ===

CONTAINER STATUSES:
{chr(10).join([f"  {k}: {v}" for k, v in statuses.items()])}

KAFKA METRICS:
  brokers_online:       {kafka.get('brokers_online')}
  under_replicated:     {kafka.get('under_replicated')}
  offline_partitions:   {kafka.get('offline_partitions')}
  total_consumer_lag:   {kafka.get('total_consumer_lag')}
  lag_by_topic:         {kafka.get('lag_by_topic')}
  messages_per_minute:  {kafka.get('messages_per_minute')}

CONSUMER METRICS:
  batches_total:        {consumer.get('batches_total')}
  messages_total:       {consumer.get('messages_total')}
  user_events_total:    {consumer.get('user_events_total')}
  order_events_total:   {consumer.get('order_events_total')}
  errors_total:         {consumer.get('errors_total')}
  last_batch_ms:        {consumer.get('last_batch_ms')}

POSTGRESQL METRICS:
  pg_up:                {postgres.get('pg_up')}
  active_connections:   {postgres.get('active_conns')}
  db_size_mb:           {postgres.get('db_size_mb')}

DATABASE STATS:
  user_events_count:    {db_stats.get('user_events_count')}
  order_events_count:   {db_stats.get('order_events_count')}
  dead_letter_count:    {db_stats.get('dead_letter_count')}

RECENT BATCH METRICS:
{batch_text or '  No data'}

DETECTED ANOMALIES:
{anomaly_text}

CONTAINER LOGS:
{log_text or '  No logs collected'}

=== END SNAPSHOT ===

Please provide:

1. SYSTEM HEALTH SUMMARY
   Overall health status (Healthy / Degraded / Critical)
   and a one paragraph summary of current state.

2. ROOT CAUSE ANALYSIS
   For each anomaly detected, explain the likely root cause.
   If no anomalies, confirm what is working well.

3. IMMEDIATE ACTIONS
   Specific commands to run right now to fix any issues.
   Use exact Docker commands where applicable.

4. PREVENTIVE RECOMMENDATIONS
   3 to 5 recommendations to prevent these issues in production.

5. METRICS TO WATCH
   Which specific metrics to monitor in the next 10 minutes
   to confirm the system has recovered.

Be specific, concise, and actionable.
Format each section clearly with the section header.
"""
    return prompt.strip()


def build_health_report_prompt(snapshot: dict) -> str:
    kafka    = snapshot.get("kafka_metrics", {})
    consumer = snapshot.get("consumer_metrics", {})
    db_stats = snapshot.get("db_stats", {})

    prompt = f"""
You are an SRE reviewing a streaming platform health report.

Current metrics:
- Kafka brokers online: {kafka.get('brokers_online')}
- Consumer lag: {kafka.get('total_consumer_lag')}
- Messages processed: {consumer.get('messages_total')}
- Errors: {consumer.get('errors_total')}
- Dead letter queue: {db_stats.get('dead_letter_count')}
- PostgreSQL up: {snapshot.get('postgres_metrics', {}).get('pg_up')}

Write a brief 3-sentence health report suitable for a
morning standup. Be direct and factual.
"""
    return prompt.strip()