#!/usr/bin/env python3
"""
Kafka consumer for the "tweets" topic.

The consumer continuously reads JSON messages from Kafka, extracts author_id,
created_at, and text, and writes the results to local CSV files. A new file is
created for every minute according to the message created_at timestamp:

tweets_dd_mm_yyyy_hh_mm.csv
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable


CSV_FIELDS = ["author_id", "created_at", "text"]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Consume tweet-like Kafka messages and write them to minute CSV files.")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "tweets"))
    parser.add_argument("--group-id", default=os.getenv("KAFKA_GROUP_ID", "tweet-file-writer"))
    parser.add_argument("--output-dir", default=os.getenv("OUTPUT_DIR", "/app/output"))
    parser.add_argument(
        "--auto-offset-reset",
        default=os.getenv("AUTO_OFFSET_RESET", "earliest"),
        choices=["earliest", "latest"],
    )
    return parser.parse_args()


def parse_created_at(value: str) -> datetime:
    """Parse ISO timestamp and return timezone-aware UTC datetime."""
    if not value:
        return datetime.now(timezone.utc)

    normalized = value.strip().replace("Z", "+00:00")

    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return datetime.now(timezone.utc)

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)

    return parsed.astimezone(timezone.utc)


def file_name_for_timestamp(created_at: str) -> str:
    dt = parse_created_at(created_at)
    return f"tweets_{dt.strftime('%d_%m_%Y_%H_%M')}.csv"


def extract_tweet_fields(message: Dict[str, Any]) -> Optional[Dict[str, str]]:
    """Extract required fields from one Kafka message.

    The previous homework producer may use either author_id or user_id. This
    consumer prefers author_id but supports user_id for backward compatibility.
    """
    author_id = message.get("author_id") or message.get("user_id")
    created_at = message.get("created_at")
    text = message.get("text")

    if author_id in (None, "") or created_at in (None, "") or text is None:
        return None

    return {
        "author_id": str(author_id),
        "created_at": str(created_at),
        "text": str(text).replace("\r", " ").replace("\n", " "),
    }


class MinuteCsvWriter:
    def __init__(self, output_dir: str) -> None:
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)

    def append(self, row: Dict[str, str]) -> Path:
        file_path = self.output_dir / file_name_for_timestamp(row["created_at"])
        write_header = not file_path.exists() or file_path.stat().st_size == 0

        with file_path.open(mode="a", encoding="utf-8", newline="") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=CSV_FIELDS)
            if write_header:
                writer.writeheader()
            writer.writerow(row)

        return file_path


def wait_for_kafka(args: argparse.Namespace, retries: int = 30, delay: int = 2) -> KafkaConsumer:
    last_error: Exception | None = None

    for attempt in range(1, retries + 1):
        try:
            consumer = KafkaConsumer(
                args.topic,
                bootstrap_servers=args.bootstrap_servers,
                group_id=args.group_id,
                auto_offset_reset=args.auto_offset_reset,
                enable_auto_commit=True,
                value_deserializer=lambda value: json.loads(value.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
            print(f"Connected to Kafka at {args.bootstrap_servers}; topic={args.topic}", flush=True)
            return consumer
        except NoBrokersAvailable as exc:
            last_error = exc
            print(f"Kafka is not available yet ({attempt}/{retries}). Retrying in {delay}s...", flush=True)
            time.sleep(delay)

    raise RuntimeError(f"Could not connect to Kafka at {args.bootstrap_servers}") from last_error


def main() -> int:
    args = parse_args()
    writer = MinuteCsvWriter(args.output_dir)
    consumer = wait_for_kafka(args)

    running = True

    def stop_handler(signum: int, frame: object) -> None:
        nonlocal running
        print(f"Received signal {signum}. Stopping consumer...", flush=True)
        running = False

    signal.signal(signal.SIGTERM, stop_handler)
    signal.signal(signal.SIGINT, stop_handler)

    processed = 0
    skipped = 0
    print(f"Starting consumer. Output directory: {args.output_dir}", flush=True)

    try:
        while running:
            for kafka_message in consumer:
                event = kafka_message.value
                row = extract_tweet_fields(event)

                if row is None:
                    skipped += 1
                    print(f"Skipped malformed message. skipped={skipped}", flush=True)
                    continue

                file_path = writer.append(row)
                processed += 1

                if processed % 50 == 0:
                    print(f"Processed {processed} messages. Latest file: {file_path.name}", flush=True)

                if not running:
                    break

            time.sleep(0.2)
    finally:
        consumer.close()

    print(f"Consumer stopped. processed={processed}, skipped={skipped}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
