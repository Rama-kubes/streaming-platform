"""
AI Troubleshooting Agent — Cost Aware Version
Claude is only called when anomalies are detected AND
a cooldown period has passed AND the daily call limit
has not been reached.
"""

import time
import logging
import argparse
from datetime import datetime, timezone
import anthropic
import warnings
warnings.filterwarnings("ignore", category=UserWarning, module="anthropic")


from config import Config
from metrics_collector import MetricsCollector
from prompts import build_diagnosis_prompt, build_health_report_prompt


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("agent")


class TroubleshootingAgent:
    def __init__(self):
        if not Config.ANTHROPIC_API_KEY:
            raise ValueError(
                "ANTHROPIC_API_KEY is not set. "
                "Add it to your .env file."
            )
        self.client    = anthropic.Anthropic(api_key=Config.ANTHROPIC_API_KEY)
        self.collector = MetricsCollector()

        # Cost controls
        self.last_claude_call  = 0
        self.claude_calls_today = 0
        self.today             = datetime.now().date()
        self.total_claude_calls = 0
        self.total_checks       = 0

    def _reset_daily_counter(self):
        today = datetime.now().date()
        if today != self.today:
            log.info(f"New day — resetting daily Claude call counter (was {self.claude_calls_today})")
            self.claude_calls_today = 0
            self.today = today

    def _can_call_claude(self):
        self._reset_daily_counter()

        now = time.time()
        time_since_last = now - self.last_claude_call
        cooldown = Config.CLAUDE_COOLDOWN_SEC

        if self.claude_calls_today >= Config.MAX_CLAUDE_CALLS_DAY:
            return False, (
                f"Daily limit reached "
                f"({self.claude_calls_today}/{Config.MAX_CLAUDE_CALLS_DAY} calls today)"
            )

        if time_since_last < cooldown:
            remaining = int(cooldown - time_since_last)
            return False, f"Cooldown active — {remaining}s remaining"

        return True, "ok"

    def ask_claude(self, prompt: str) -> str:
        can_call, reason = self._can_call_claude()
        if not can_call:
            log.warning(f"Claude call skipped: {reason}")
            return f"[Claude call skipped: {reason}]"

        try:
            log.info("Calling Claude API...")
            message = self.client.messages.create(
                model=Config.CLAUDE_MODEL,
                max_tokens=Config.MAX_TOKENS,
                messages=[{"role": "user", "content": prompt}]
            )

            self.last_claude_call   = time.time()
            self.claude_calls_today += 1
            self.total_claude_calls += 1

            log.info(
                f"Claude call successful | "
                f"today={self.claude_calls_today}/{Config.MAX_CLAUDE_CALLS_DAY} | "
                f"total={self.total_claude_calls}"
            )
            return message.content[0].text

        except anthropic.AuthenticationError:
            return "ERROR: Invalid API key. Check ANTHROPIC_API_KEY in .env"
        except anthropic.RateLimitError:
            return "ERROR: Rate limit hit. Will retry next cycle."
        except Exception as e:
            return f"ERROR: Claude API call failed: {e}"

    def print_separator(self, title: str = ""):
        print("\n" + "=" * 70)
        if title:
            print(f"  {title}")
            print("=" * 70)

    def print_cost_summary(self):
        self._reset_daily_counter()
        log.info(
            f"Cost summary | "
            f"claude_calls_today={self.claude_calls_today}/"
            f"{Config.MAX_CLAUDE_CALLS_DAY} | "
            f"total_checks={self.total_checks} | "
            f"total_claude_calls={self.total_claude_calls}"
        )

    def run_once(self, mode: str = "diagnose"):
        self.total_checks += 1
        self.print_separator(f"AI Agent — {mode.upper()}")

        snapshot  = self.collector.collect_snapshot()
        anomalies = snapshot.get("anomalies", [])

        if anomalies:
            log.warning(f"{len(anomalies)} anomaly(s) detected:")
            for a in anomalies:
                log.warning(f"  [{a['severity']}] {a['component']}: {a['issue']}")
        else:
            log.info("No anomalies detected — system healthy")

        if mode == "health":
            prompt = build_health_report_prompt(snapshot)
        else:
            prompt = build_diagnosis_prompt(snapshot)

        response = self.ask_claude(prompt)

        self.print_separator("CLAUDE ANALYSIS")
        print(response)
        self.print_separator()
        self.print_cost_summary()

        return snapshot, response

    def run_anomaly_only(self):
        """
        Most cost-efficient mode.
        Polls metrics every CHECK_INTERVAL_SEC.
        Only calls Claude when anomalies exist AND cooldown has passed.
        """
        log.info("Starting anomaly-only monitoring")
        log.info(f"Check interval:    {Config.CHECK_INTERVAL_SEC}s")
        log.info(f"Claude cooldown:   {Config.CLAUDE_COOLDOWN_SEC}s")
        log.info(f"Max calls/day:     {Config.MAX_CLAUDE_CALLS_DAY}")
        log.info("Press Ctrl+C to stop")

        while True:
            try:
                self.total_checks += 1
                snapshot  = self.collector.collect_snapshot()
                anomalies = snapshot.get("anomalies", [])
                ts        = snapshot["timestamp"][:19]

                if not anomalies:
                    log.info(
                        f"[{ts}] Healthy | "
                        f"checks={self.total_checks} | "
                        f"claude_calls_today={self.claude_calls_today}"
                    )
                else:
                    log.warning(f"[{ts}] {len(anomalies)} anomaly(s) detected:")
                    for a in anomalies:
                        log.warning(f"  [{a['severity']}] {a['component']}: {a['issue']}")

                    can_call, reason = self._can_call_claude()
                    if can_call:
                        prompt   = build_diagnosis_prompt(snapshot)
                        response = self.ask_claude(prompt)
                        self.print_separator("CLAUDE DIAGNOSIS")
                        print(response)
                        self.print_separator()
                    else:
                        log.warning(f"Anomaly found but Claude skipped: {reason}")
                        log.warning("Fix the issue using known runbooks or wait for cooldown")

                self.print_cost_summary()
                time.sleep(Config.CHECK_INTERVAL_SEC)

            except KeyboardInterrupt:
                log.info("Agent stopped")
                self.print_cost_summary()
                break
            except Exception as e:
                log.error(f"Agent error: {e}")
                time.sleep(10)

    def run_continuous(self):
        """
        Calls Claude every cycle regardless of health.
        Use only for learning/demo purposes — expensive in production.
        """
        log.warning("Running in continuous mode — Claude called every cycle")
        log.warning(f"Max {Config.MAX_CLAUDE_CALLS_DAY} calls/day limit still applies")
        log.info("Press Ctrl+C to stop")

        while True:
            try:
                self.run_once(mode="diagnose")
                log.info(f"Sleeping {Config.CHECK_INTERVAL_SEC}s...")
                time.sleep(Config.CHECK_INTERVAL_SEC)
            except KeyboardInterrupt:
                log.info("Agent stopped")
                self.print_cost_summary()
                break
            except Exception as e:
                log.error(f"Agent error: {e}")
                time.sleep(10)


def main():
    parser = argparse.ArgumentParser(description="AI Troubleshooting Agent")
    parser.add_argument(
        "--mode", "-m",
        choices=["once", "continuous", "anomaly", "health"],
        default="anomaly",
        help=(
            "once       — single analysis right now\n"
            "health     — standup-style health report\n"
            "anomaly    — monitor and only call Claude on issues (recommended)\n"
            "continuous — call Claude every cycle (expensive, demo only)"
        )
    )
    args = parser.parse_args()

    agent = TroubleshootingAgent()

    if args.mode == "once":
        agent.run_once(mode="diagnose")

    elif args.mode == "health":
        agent.run_once(mode="health")

    elif args.mode == "anomaly":
        agent.run_anomaly_only()

    elif args.mode == "continuous":
        agent.run_continuous()


if __name__ == "__main__":
    main()