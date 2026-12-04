"""Opt-in recovery drill for the local single-broker Compose environment.

This restarts selected containers but never deletes volumes or data. It is
intentionally not a cluster failover or production chaos-testing tool.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

ALLOWED_SERVICES = {"kafka", "postgres", "event-consumer", "approval-consumer"}


def validate_services(services: list[str]) -> list[str]:
    if not services:
        raise ValueError("Select at least one service")
    invalid = sorted(set(services) - ALLOWED_SERVICES)
    if invalid:
        raise ValueError(f"Unsupported service(s): {', '.join(invalid)}")
    # Preserve caller order while removing duplicates.
    return list(dict.fromkeys(services))


def compose_command(compose_file: Path, env_file: Path, *args: str) -> list[str]:
    return [
        "docker", "compose", "--env-file", str(env_file),
        "-f", str(compose_file), *args,
    ]


def run_command(command: list[str], timeout: int = 120) -> str:
    result = subprocess.run(command, check=True, capture_output=True, text=True, timeout=timeout)
    return result.stdout.strip()


def wait_for_dependencies(service: str, timeout_seconds: int,
                          dsn: str | None, brokers: str | None,
                          compose_file: Path, env_file: Path) -> float:
    started = time.monotonic()
    deadline = started + timeout_seconds
    last_error = "not yet checked"
    while time.monotonic() < deadline:
        try:
            if service == "postgres":
                import psycopg
                if not dsn:
                    raise RuntimeError("TEST_POSTGRES_DSN is required to verify PostgreSQL")
                with psycopg.connect(dsn, connect_timeout=3) as conn:
                    conn.execute("SELECT 1").fetchone()
            elif service == "kafka":
                from confluent_kafka.admin import AdminClient
                if not brokers:
                    raise RuntimeError("KAFKA_BOOTSTRAP_SERVERS is required to verify Kafka")
                AdminClient({"bootstrap.servers": brokers}).list_topics(timeout=3)
            else:
                # For application containers, Compose health is not defined.
                # A running state is only a process/container check, not readiness.
                state = run_command(compose_command(
                    compose_file, env_file, "ps", "--status", "running", "--services"
                ), timeout=15).splitlines()
                if service in state:
                    return time.monotonic() - started
                raise RuntimeError(f"{service} is not reported as running")
            return time.monotonic() - started
        except Exception as exc:  # transient restart errors are expected
            last_error = str(exc)
            time.sleep(2)
    raise TimeoutError(f"{service} did not recover within {timeout_seconds}s: {last_error}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compose-file", type=Path,
                        default=Path("docker/enterprise-platform/compose.yaml"))
    parser.add_argument("--env-file", type=Path,
                        default=Path("docker/enterprise-platform/.env.example"))
    parser.add_argument("--services", nargs="+", default=["kafka", "postgres"],
                        help="Services to restart: kafka postgres event-consumer approval-consumer")
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--execute", action="store_true",
                        help="Required to perform real container restarts")
    args = parser.parse_args()

    try:
        services = validate_services(args.services)
    except ValueError as exc:
        parser.error(str(exc))
    if args.timeout < 10 or args.timeout > 900:
        parser.error("--timeout must be between 10 and 900 seconds")
    if not args.compose_file.is_file() or not args.env_file.is_file():
        parser.error("Compose file or env file not found")

    plan = {
        "mode": "EXECUTE" if args.execute else "DRY_RUN",
        "services": services,
        "compose_file": str(args.compose_file),
        "timeout_seconds": args.timeout,
        "data_volumes_deleted": False,
        "warning": "Local single-node restart drill only; not HA/failover evidence.",
    }
    print(json.dumps({"plan": plan}, indent=2))
    if not args.execute:
        print("Dry run only. Add --execute to restart the listed containers.")
        return 0

    dsn = os.getenv("TEST_POSTGRES_DSN")
    brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    results = []
    for service in services:
        before = time.monotonic()
        command = compose_command(
            args.compose_file, args.env_file, "restart", "--timeout", "10", service
        )
        run_command(command, timeout=args.timeout + 30)
        recovery_seconds = wait_for_dependencies(service, args.timeout, dsn, brokers, args.compose_file, args.env_file)
        results.append({
            "service": service,
            "restart_command_seconds": round(time.monotonic() - before, 3),
            "ready_probe_seconds": round(recovery_seconds, 3),
            "status": "RECOVERED",
        })
    print(json.dumps({"results": results}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
