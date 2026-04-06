import os
from dotenv import load_dotenv

load_dotenv()

class Config:
    # Claude API
    ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY", "")
    CLAUDE_MODEL      = "claude-opus-4-5"
    MAX_TOKENS        = 1024

    # Prometheus
    PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")

    # PostgreSQL
    DB_HOST     = os.getenv("POSTGRES_HOST", "postgres")
    DB_PORT     = int(os.getenv("POSTGRES_PORT", 5432))
    DB_NAME     = os.getenv("POSTGRES_DB", "streaming_db")
    DB_USER     = os.getenv("POSTGRES_USER", "admin")
    DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", "admin123")
    DB_DSN      = (
        f"host={DB_HOST} port={DB_PORT} "
        f"dbname={DB_NAME} user={DB_USER} "
        f"password={DB_PASSWORD}"
    )

    # Agent behavior
    CHECK_INTERVAL_SEC = int(os.getenv("AGENT_CHECK_INTERVAL", 300))
    LOG_LINES          = int(os.getenv("AGENT_LOG_LINES", 50))
    # Claude call controls
    CLAUDE_COOLDOWN_SEC    = int(os.getenv("CLAUDE_COOLDOWN_SEC", 600))   # max 1 call per 10 min
    MAX_CLAUDE_CALLS_DAY   = int(os.getenv("MAX_CLAUDE_CALLS_DAY", 10))   # hard cap per day
    ANOMALY_ONLY           = os.getenv("ANOMALY_ONLY", "true").lower() == "true"
    # Thresholds for anomaly detection
    MAX_CONSUMER_LAG        = int(os.getenv("MAX_CONSUMER_LAG", 1000))
    MAX_UNDER_REPLICATED    = int(os.getenv("MAX_UNDER_REPLICATED", 0))
    MAX_OFFLINE_PARTITIONS  = int(os.getenv("MAX_OFFLINE_PARTITIONS", 0))
    MAX_BATCH_MS            = int(os.getenv("MAX_BATCH_MS", 500))
    MIN_BROKERS             = int(os.getenv("MIN_BROKERS", 3))