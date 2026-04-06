"""
Chaos Engineering Runner
Runs failure scenarios one by one with clear before/after output.
Watch Grafana at http://localhost:3000 while this runs.
"""

import time
import logging
import argparse
import subprocess
import sys

from scenarios import (
    BrokerFailure,
    ConsumerLag,
    PostgresFailure,
    SingleBrokerMode,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("chaos")

ALL_SCENARIOS = {
    "1": BrokerFailure(),
    "2": ConsumerLag(),
    "3": PostgresFailure(),
    "4": SingleBrokerMode(),
}


def print_menu():
    print("\n" + "=" * 60)
    print("  CHAOS ENGINEERING — Streaming Platform")
    print("=" * 60)
    print("  Watch Grafana: http://localhost:3000")
    print("=" * 60)
    for key, scenario in ALL_SCENARIOS.items():
        print(f"  {key}. {scenario.name}")
        print(f"     {scenario.description}")
    print("  a. Run ALL scenarios sequentially")
    print("  q. Quit")
    print("=" * 60)


def check_services_healthy():
    log.info("Checking all services are running before chaos...")
    services = ["zookeeper", "kafka1", "kafka2", "kafka3", "producer", "consumer", "postgres"]
    all_ok = True
    for svc in services:
        result = subprocess.run(
            f"docker inspect -f '{{{{.State.Status}}}}' {svc} 2>/dev/null",
            shell=True, capture_output=True, text=True
        )
        status = result.stdout.strip()
        if status == "running":
            log.info(f"  {svc}: running")
        else:
            log.warning(f"  {svc}: {status or 'not found'}")
            all_ok = False
    return all_ok


def run_scenario(scenario):
    log.info(f"\nStarting scenario: {scenario.name}")
    log.info(f"Description: {scenario.description}")
    log.info("Open Grafana now: http://localhost:3000")
    log.info("Press Enter to begin...")
    input()

    success = scenario.run()

    if success:
        log.info(f"\nScenario running. Observe Grafana for 30 seconds...")
        log.info("Press Enter when ready to recover...")
        input()
        scenario.recover()
        log.info(f"Recovery complete for: {scenario.name}")
    else:
        log.error(f"Scenario failed to start: {scenario.name}")
        log.info("Attempting recovery anyway...")
        scenario.recover()

    log.info("Waiting 15s before next scenario...")
    time.sleep(15)


def run_all():
    log.info("Running ALL scenarios sequentially...")
    log.info("Keep Grafana open: http://localhost:3000")

    for key in sorted(ALL_SCENARIOS.keys()):
        scenario = ALL_SCENARIOS[key]
        log.info(f"\n{'='*60}")
        log.info(f"Next: {scenario.name}")
        log.info(f"{'='*60}")
        run_scenario(scenario)

    log.info("\nAll chaos scenarios complete!")
    log.info("Check Grafana — all metrics should be back to normal")


def main():
    parser = argparse.ArgumentParser(description="Chaos Engineering Runner")
    parser.add_argument(
        "--scenario", "-s",
        choices=["1", "2", "3", "4", "a"],
        help="Run a specific scenario directly"
    )
    parser.add_argument(
        "--auto", action="store_true",
        help="Run without waiting for Enter (automated mode)"
    )
    args = parser.parse_args()

    log.info("Chaos Engineering Runner starting...")

    if not check_services_healthy():
        log.warning("Some services are not running. Proceed with caution.")

    if args.scenario:
        if args.scenario == "a":
            run_all()
        else:
            run_scenario(ALL_SCENARIOS[args.scenario])
        return

    # Interactive menu
    while True:
        print_menu()
        choice = input("Enter choice: ").strip().lower()

        if choice == "q":
            log.info("Exiting chaos runner")
            break
        elif choice == "a":
            run_all()
        elif choice in ALL_SCENARIOS:
            run_scenario(ALL_SCENARIOS[choice])
        else:
            print("Invalid choice. Try again.")


if __name__ == "__main__":
    main()