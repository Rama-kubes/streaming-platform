"""
Individual failure scenarios.
Each scenario has a run() method and a recover() method.
"""

import time
import logging
import subprocess

log = logging.getLogger("chaos")


def run_command(cmd: str) -> tuple:
    result = subprocess.run(
        cmd, shell=True,
        capture_output=True, text=True
    )
    return result.returncode, result.stdout.strip(), result.stderr.strip()


# ── Scenario 1: Kill a Kafka broker ──────────────────────────
class BrokerFailure:
    name = "Broker Failure"
    description = "Kills kafka2, watches partition re-election, restarts it"

    def run(self):
        log.info("=" * 60)
        log.info("SCENARIO 1: Killing kafka2...")
        log.info("=" * 60)

        # Show partition leaders before
        log.info("Partition leaders BEFORE kill:")
        code, out, _ = run_command(
            "docker exec kafka1 kafka-topics "
            "--describe --bootstrap-server kafka1:29092 "
            "--topic user-events 2>/dev/null | grep Leader"
        )
        for line in out.splitlines():
            log.info(f"  {line}")

        # Kill broker 2
        code, out, err = run_command("docker stop kafka2")
        if code == 0:
            log.info("kafka2 stopped successfully")
        else:
            log.error(f"Failed to stop kafka2: {err}")
            return False

        log.info("Waiting 15s for leader re-election...")
        time.sleep(15)

        # Show partition leaders after
        log.info("Partition leaders AFTER kill (should have moved away from broker 2):")
        code, out, _ = run_command(
            "docker exec kafka1 kafka-topics "
            "--describe --bootstrap-server kafka1:29092 "
            "--topic user-events 2>/dev/null | grep Leader"
        )
        for line in out.splitlines():
            log.info(f"  {line}")

        # Check under-replicated partitions
        log.info("Checking under-replicated partitions (should be > 0):")
        code, out, _ = run_command(
            "docker exec kafka1 kafka-topics "
            "--describe --bootstrap-server kafka1:29092 "
            "--under-replicated-partitions 2>/dev/null"
        )
        if out:
            for line in out.splitlines():
                log.warning(f"  UNDER-REPLICATED: {line}")
        else:
            log.info("  None found yet — check Grafana")

        return True

    def recover(self):
        log.info("RECOVERY: Restarting kafka2...")
        code, out, err = run_command("docker start kafka2")
        if code == 0:
            log.info("kafka2 restarted. Waiting 20s for sync...")
            time.sleep(20)

            log.info("ISR status after recovery:")
            code, out, _ = run_command(
                "docker exec kafka1 kafka-topics "
                "--describe --bootstrap-server kafka1:29092 "
                "--topic user-events 2>/dev/null | grep -E 'Leader|Isr'"
            )
            for line in out.splitlines():
                log.info(f"  {line}")
        else:
            log.error(f"Failed to restart kafka2: {err}")


# ── Scenario 2: Consumer lag storm ───────────────────────────
class ConsumerLag:
    name = "Consumer Lag Storm"
    description = "Pauses consumer, lets messages pile up, restarts and watches catch-up"

    def run(self):
        log.info("=" * 60)
        log.info("SCENARIO 2: Pausing consumer to build lag...")
        log.info("=" * 60)

        # Check current lag
        log.info("Consumer lag BEFORE pause:")
        code, out, _ = run_command(
            "docker exec kafka1 kafka-consumer-groups "
            "--bootstrap-server kafka1:29092 "
            "--describe --group aggregator-group 2>/dev/null"
        )
        for line in out.splitlines():
            log.info(f"  {line}")

        # Pause consumer
        code, out, err = run_command("docker pause consumer")
        if code == 0:
            log.info("Consumer paused. Letting messages accumulate for 30s...")
            log.info("Watch Grafana: Consumer Lag by Topic should be rising...")
        else:
            log.error(f"Failed to pause consumer: {err}")
            return False

        # Wait and show lag building
        for i in range(3):
            time.sleep(10)
            code, out, _ = run_command(
                "docker exec kafka1 kafka-consumer-groups "
                "--bootstrap-server kafka1:29092 "
                "--describe --group aggregator-group 2>/dev/null "
                "| awk 'NR>1 {sum+=$5} END {print \"Total lag:\", sum}'"
            )
            log.info(f"  Lag after {(i+1)*10}s: {out}")

        return True

    def recover(self):
        log.info("RECOVERY: Resuming consumer...")
        code, out, err = run_command("docker unpause consumer")
        if code == 0:
            log.info("Consumer resumed. Watching lag drain...")
            for i in range(4):
                time.sleep(10)
                code, out, _ = run_command(
                    "docker exec kafka1 kafka-consumer-groups "
                    "--bootstrap-server kafka1:29092 "
                    "--describe --group aggregator-group 2>/dev/null "
                    "| awk 'NR>1 {sum+=$5} END {print \"Total lag:\", sum}'"
                )
                log.info(f"  Lag after {(i+1)*10}s of recovery: {out}")
        else:
            log.error(f"Failed to unpause consumer: {err}")


# ── Scenario 3: PostgreSQL failure ───────────────────────────
class PostgresFailure:
    name = "PostgreSQL Failure"
    description = "Stops PostgreSQL, watches consumer retry, restarts and confirms recovery"

    def run(self):
        log.info("=" * 60)
        log.info("SCENARIO 3: Stopping PostgreSQL...")
        log.info("=" * 60)

        # Check row counts before
        log.info("Row counts BEFORE failure:")
        code, out, _ = run_command(
            "docker exec postgres psql -U admin -d streaming_db "
            "-c 'SELECT COUNT(*) FROM user_events;' 2>/dev/null | grep -E '[0-9]+'"
        )
        log.info(f"  user_events rows: {out.strip()}")

        code, out, _ = run_command(
            "docker exec postgres psql -U admin -d streaming_db "
            "-c 'SELECT COUNT(*) FROM order_events;' 2>/dev/null | grep -E '[0-9]+'"
        )
        log.info(f"  order_events rows: {out.strip()}")

        # Stop postgres
        code, out, err = run_command("docker stop postgres")
        if code == 0:
            log.info("PostgreSQL stopped.")
            log.info("Consumer will retry DB connection — check consumer logs:")
            log.info("  docker compose logs -f consumer")
        else:
            log.error(f"Failed to stop postgres: {err}")
            return False

        log.info("Waiting 20s — messages will back up in Kafka (not lost)...")
        time.sleep(20)

        return True

    def recover(self):
        log.info("RECOVERY: Restarting PostgreSQL...")
        code, out, err = run_command("docker start postgres")
        if code == 0:
            log.info("PostgreSQL restarted. Waiting 15s for consumer to reconnect...")
            time.sleep(15)

            log.info("Row counts AFTER recovery (should be higher as backlog drains):")
            code, out, _ = run_command(
                "docker exec postgres psql -U admin -d streaming_db "
                "-c 'SELECT COUNT(*) FROM user_events;' 2>/dev/null | grep -E '[0-9]+'"
            )
            log.info(f"  user_events rows: {out.strip()}")

            code, out, _ = run_command(
                "docker exec postgres psql -U admin -d streaming_db "
                "-c 'SELECT COUNT(*) FROM order_events;' 2>/dev/null | grep -E '[0-9]+'"
            )
            log.info(f"  order_events rows: {out.strip()}")
        else:
            log.error(f"Failed to restart postgres: {err}")


# ── Scenario 4: Kill all brokers except one ──────────────────
class SingleBrokerMode:
    name = "Single Broker Mode"
    description = "Kills kafka2 and kafka3, forces single broker operation"

    def run(self):
        log.info("=" * 60)
        log.info("SCENARIO 4: Killing kafka2 and kafka3...")
        log.info("=" * 60)

        for broker in ["kafka2", "kafka3"]:
            code, out, err = run_command(f"docker stop {broker}")
            if code == 0:
                log.info(f"  {broker} stopped")
            else:
                log.error(f"  Failed to stop {broker}: {err}")

        log.info("Waiting 20s for kafka1 to handle all partitions...")
        time.sleep(20)

        log.info("Partition status with only kafka1 running:")
        code, out, _ = run_command(
            "docker exec kafka1 kafka-topics "
            "--describe --bootstrap-server kafka1:29092 2>/dev/null"
        )
        for line in out.splitlines():
            if "Leader" in line:
                log.info(f"  {line}")

        log.info("NOTE: Producer may see errors since min.insync.replicas=2")
        log.info("      This is expected — check producer logs")
        return True

    def recover(self):
        log.info("RECOVERY: Restarting kafka2 and kafka3...")
        for broker in ["kafka2", "kafka3"]:
            code, _, _ = run_command(f"docker start {broker}")
            log.info(f"  {broker} restarted")

        log.info("Waiting 30s for brokers to rejoin and sync...")
        time.sleep(30)

        log.info("Cluster status after full recovery:")
        code, out, _ = run_command(
            "docker exec kafka1 kafka-topics "
            "--describe --bootstrap-server kafka1:29092 "
            "--topic user-events 2>/dev/null"
        )
        for line in out.splitlines():
            log.info(f"  {line}")