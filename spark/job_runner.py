"""
BankFlow Internal Job Runner Service
------------------------------------
A lightweight, allowlisted HTTP execution gateway running inside the Spark
execution container (`spark-runner`).

Why this exists:
  - Apache Airflow strictly orchestrates the pipeline and never executes heavy
    Python ingestion or PySpark workloads inside the Airflow Scheduler/Webserver.
  - Spark driver & workers share the exact same Docker image, eliminating
    Python/Java/JAR version mismatch errors.
  - Only predefined, allowlisted BankFlow jobs can be invoked (no arbitrary shell).
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from config.settings import get_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("bankflow.job_runner")

ALLOWED_FLAGS = {
    "--mode",
    "--batch-id",
    "--seed",
    "--transactions",
    "--dirty-rate",
    "--run-id",
    "--dag-id",
    "--started-at",
}


def _spark_submit_cmd(script_path: str) -> list[str]:
    cfg = get_settings()
    return [
        "/opt/spark/bin/spark-submit",
        "--master",
        cfg.spark.master_url,
        "--deploy-mode",
        "client",
        "--driver-memory",
        cfg.spark.driver_memory,
        "--executor-memory",
        cfg.spark.executor_memory,
        "--conf",
        "spark.driver.host=spark-runner",
        "--conf",
        "spark.driver.bindAddress=0.0.0.0",
        script_path,
    ]


def build_command(job_name: str, extra_args: dict[str, Any] | None = None) -> list[str]:
    """Resolve an allowlisted job name into a safe subprocess command list."""
    registry: dict[str, list[str]] = {
        "generate_data": ["python3", "-m", "ingestion.generate_data"],
        "extract_branches": ["python3", "-m", "ingestion.extract_branches"],
        "extract_customers": ["python3", "-m", "ingestion.extract_customers"],
        "extract_accounts": ["python3", "-m", "ingestion.extract_accounts"],
        "extract_exchange_rates": ["python3", "-m", "ingestion.extract_exchange_rates"],
        "extract_transactions": ["python3", "-m", "ingestion.extract_transactions"],
        "bronze_to_silver": _spark_submit_cmd("/opt/bankflow/spark/bronze_to_silver.py"),
        "silver_to_gold": _spark_submit_cmd("/opt/bankflow/spark/silver_to_gold.py"),
        "gold_to_warehouse": _spark_submit_cmd("/opt/bankflow/spark/gold_to_warehouse.py"),
        "reconcile_and_audit": ["python3", "-m", "spark.reconcile_and_audit"],
    }

    if job_name not in registry:
        raise ValueError(f"Unknown or disallowed job: '{job_name}'")

    cmd = list(registry[job_name])
    for flag, val in (extra_args or {}).items():
        if val is None or val == "":
            continue
        if flag not in ALLOWED_FLAGS:
            raise ValueError(f"Disallowed CLI flag: '{flag}'")
        cmd.extend([flag, str(val)])
    return cmd


class JobRunnerHandler(BaseHTTPRequestHandler):
    def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        logger.info("%s - %s", self.address_string(), format % args)

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/health":
            self._send_json(200, {"status": "ok", "service": "bankflow-spark-runner"})
            return
        self._send_json(404, {"error": "Not found"})

    def do_POST(self) -> None:  # noqa: N802
        if self.path != "/run":
            self._send_json(404, {"error": "Not found"})
            return

        content_len = int(self.headers.get("Content-Length", "0"))
        try:
            body = json.loads(self.rfile.read(content_len).decode("utf-8") or "{}")
            job_name = body.get("job", "")
            extra_args = body.get("args", {})
            cmd = build_command(job_name, extra_args)
        except Exception as exc:
            self._send_json(400, {"error": str(exc)})
            return

        logger.info("Starting job '%s': %s", job_name, " ".join(cmd))
        t0 = time.monotonic()
        try:
            proc = subprocess.run(
                cmd,
                cwd="/opt/bankflow",
                capture_output=True,
                text=True,
                timeout=900,
                check=False,
            )
            duration = round(time.monotonic() - t0, 2)
            payload = {
                "job": job_name,
                "returncode": proc.returncode,
                "duration_seconds": duration,
                "stdout": proc.stdout[-30000:],
                "stderr": proc.stderr[-30000:],
            }
            if proc.returncode == 0:
                logger.info("Job '%s' succeeded in %.2fs.", job_name, duration)
                self._send_json(200, payload)
            else:
                logger.error("Job '%s' failed (rc=%d) in %.2fs.", job_name, proc.returncode, duration)
                self._send_json(500, payload)
        except subprocess.TimeoutExpired as exc:
            duration = round(time.monotonic() - t0, 2)
            logger.error("Job '%s' timed out after %.2fs.", job_name, duration)
            self._send_json(
                504,
                {
                    "job": job_name,
                    "returncode": -1,
                    "duration_seconds": duration,
                    "error": f"Job timed out: {exc}",
                },
            )


def main() -> None:
    port = int(os.getenv("SPARK_RUNNER_PORT", "8888"))
    server = ThreadingHTTPServer(("0.0.0.0", port), JobRunnerHandler)
    logger.info("BankFlow Spark Job Runner listening on 0.0.0.0:%d", port)
    server.serve_forever()


if __name__ == "__main__":
    main()
