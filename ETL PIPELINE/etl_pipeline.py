"""Scheduled CSV ETL pipeline with SQLite output and optional email alerts."""

from __future__ import annotations

import argparse
import csv
import logging
import os
import re
import smtplib
import sqlite3
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from email.message import EmailMessage
from pathlib import Path
from typing import Any

try:
    import schedule
except ImportError:  # --once can still run without the scheduling dependency.
    schedule = None


ROOT = Path(__file__).resolve().parent
INPUT_FILE = Path(os.getenv("ETL_INPUT_FILE", ROOT / "data" / "input.csv"))
OUTPUT_DIR = Path(os.getenv("ETL_OUTPUT_DIR", ROOT / "output"))
LOG_DIR = Path(os.getenv("ETL_LOG_DIR", ROOT / "logs"))
SQLITE_FILE = Path(os.getenv("ETL_SQLITE_FILE", OUTPUT_DIR / "etl_results.db"))
OUTPUT_CSV = Path(os.getenv("ETL_OUTPUT_CSV", OUTPUT_DIR / "transformed.csv"))
TABLE_NAME = os.getenv("ETL_TABLE_NAME", "records")


@dataclass
class RunSummary:
    status: str
    started_at: datetime
    finished_at: datetime
    extracted: int = 0
    loaded: int = 0
    skipped: int = 0
    error: str = ""

    @property
    def duration_seconds(self) -> float:
        return (self.finished_at - self.started_at).total_seconds()

    def as_text(self) -> str:
        return (
            f"Status: {self.status}\n"
            f"Started: {self.started_at:%Y-%m-%d %H:%M:%S}\n"
            f"Finished: {self.finished_at:%Y-%m-%d %H:%M:%S}\n"
            f"Duration: {self.duration_seconds:.2f} seconds\n"
            f"Rows extracted: {self.extracted}\n"
            f"Rows loaded: {self.loaded}\n"
            f"Rows skipped (blank/duplicate): {self.skipped}\n"
            f"Input: {INPUT_FILE}\n"
            f"CSV output: {OUTPUT_CSV}\n"
            f"SQLite output: {SQLITE_FILE}\n"
            f"Error: {self.error or 'None'}\n"
        )


def configure_logging() -> logging.Logger:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("etl_pipeline")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    file_handler = logging.FileHandler(LOG_DIR / "etl_pipeline.log", encoding="utf-8")
    file_handler.setFormatter(formatter)
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    logger.addHandler(file_handler)
    logger.addHandler(console_handler)
    return logger


def normalize_header(value: str) -> str:
    value = value.strip().lower()
    value = re.sub(r"[^a-z0-9]+", "_", value).strip("_")
    return value or "column"


def extract() -> tuple[list[str], list[dict[str, str]]]:
    if not INPUT_FILE.is_file():
        raise FileNotFoundError(f"Input CSV was not found: {INPUT_FILE}")
    with INPUT_FILE.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise ValueError("Input CSV must include a header row.")
        headers = [normalize_header(name or "") for name in reader.fieldnames]
        if len(set(headers)) != len(headers):
            raise ValueError("Input CSV has duplicate column names after normalization.")
        rows = [
            {headers[index]: (value or "").strip() for index, value in enumerate(row.values())}
            for row in reader
        ]
    return headers, rows


def transform(headers: list[str], rows: list[dict[str, str]]) -> tuple[list[dict[str, str]], int]:
    cleaned: list[dict[str, str]] = []
    seen: set[tuple[str, ...]] = set()
    skipped = 0
    for row in rows:
        # Standardize whitespace and turn whitespace-only cells into empty values.
        normalized = {header: re.sub(r"\s+", " ", row.get(header, "")).strip() for header in headers}
        if not any(normalized.values()):
            skipped += 1
            continue
        key = tuple(normalized[column] for column in headers)
        if key in seen:
            skipped += 1
            continue
        seen.add(key)
        cleaned.append(normalized)
    return cleaned, skipped


def load(headers: list[str], rows: list[dict[str, str]]) -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    # Write CSV to a temporary file and replace it only after a complete write.
    temporary_csv = OUTPUT_CSV.with_suffix(OUTPUT_CSV.suffix + ".tmp")
    with temporary_csv.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=headers)
        writer.writeheader()
        writer.writerows(rows)
    temporary_csv.replace(OUTPUT_CSV)

    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", TABLE_NAME):
        raise ValueError("ETL_TABLE_NAME must contain only letters, digits, and underscores, and cannot start with a digit.")
    quoted_table = '"' + TABLE_NAME + '"'
    quoted_columns = ", ".join('"' + name.replace('"', '""') + '" TEXT' for name in headers)
    placeholders = ", ".join("?" for _ in headers)
    columns = ", ".join('"' + name.replace('"', '""') + '"' for name in headers)
    with sqlite3.connect(SQLITE_FILE) as connection:
        connection.execute(f"CREATE TABLE IF NOT EXISTS {quoted_table} ({quoted_columns})")
        connection.execute(f"DELETE FROM {quoted_table}")
        if rows:
            connection.executemany(
                f"INSERT INTO {quoted_table} ({columns}) VALUES ({placeholders})",
                [tuple(row[column] for column in headers) for row in rows],
            )


def send_email(summary: RunSummary, logger: logging.Logger) -> None:
    """Send an email when SMTP settings and recipients are configured."""
    host = os.getenv("SMTP_HOST", "").strip()
    sender = os.getenv("EMAIL_FROM", "").strip()
    recipients = [item.strip() for item in os.getenv("EMAIL_TO", "").split(",") if item.strip()]
    if not (host and sender and recipients):
        logger.info("Email alert skipped: set SMTP_HOST, EMAIL_FROM, and EMAIL_TO to enable it.")
        return

    message = EmailMessage()
    message["Subject"] = f"ETL pipeline {summary.status.lower()} - {summary.finished_at:%Y-%m-%d %H:%M}"
    message["From"] = sender
    message["To"] = ", ".join(recipients)
    message.set_content(summary.as_text())
    port = int(os.getenv("SMTP_PORT", "587"))
    username = os.getenv("SMTP_USERNAME", "")
    password = os.getenv("SMTP_PASSWORD", "")
    use_ssl = os.getenv("SMTP_USE_SSL", "false").lower() in {"1", "true", "yes"}
    try:
        smtp_class: Any = smtplib.SMTP_SSL if use_ssl else smtplib.SMTP
        with smtp_class(host, port, timeout=30) as server:
            if not use_ssl:
                server.starttls()
            if username:
                server.login(username, password)
            server.send_message(message)
        logger.info("Email summary sent to %s", ", ".join(recipients))
    except Exception:
        logger.exception("Could not send email summary")


def run_pipeline(logger: logging.Logger) -> RunSummary:
    started = datetime.now()
    summary = RunSummary("FAILED", started, started)
    try:
        logger.info("ETL run started; input=%s", INPUT_FILE)
        headers, extracted_rows = extract()
        summary.extracted = len(extracted_rows)
        transformed_rows, summary.skipped = transform(headers, extracted_rows)
        load(headers, transformed_rows)
        summary.loaded = len(transformed_rows)
        summary.status = "SUCCESS"
        logger.info("ETL run succeeded: extracted=%d loaded=%d skipped=%d", summary.extracted, summary.loaded, summary.skipped)
    except Exception as exc:
        summary.error = f"{type(exc).__name__}: {exc}"
        logger.exception("ETL run failed")
    finally:
        summary.finished_at = datetime.now()
        logger.info("Run summary: %s", summary.as_text().replace("\n", " | "))
        send_email(summary, logger)
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Run or schedule the CSV ETL pipeline.")
    parser.add_argument("--once", action="store_true", help="Run the ETL once and exit.")
    parser.add_argument("--interval-minutes", type=int, default=int(os.getenv("ETL_INTERVAL_MINUTES", "60")),
                        help="Minutes between scheduled runs (default: ETL_INTERVAL_MINUTES or 60).")
    args = parser.parse_args()
    logger = configure_logging()

    if args.once:
        return 0 if run_pipeline(logger).status == "SUCCESS" else 1
    if schedule is None:
        logger.error("Scheduling requires the 'schedule' package. Install dependencies with: python -m pip install -r requirements.txt")
        return 2
    if args.interval_minutes < 1:
        parser.error("--interval-minutes must be at least 1")

    logger.info("Scheduler started; running every %d minute(s). Press Ctrl+C to stop.", args.interval_minutes)
    schedule.every(args.interval_minutes).minutes.do(run_pipeline, logger=logger)
    # Run at startup so the first report does not wait for a full interval.
    run_pipeline(logger)
    try:
        while True:
            schedule.run_pending()
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Scheduler stopped by user.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
