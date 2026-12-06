"""Replay held-back PaySim rows into Azure Event Hubs as JSON events.

Signs in with your Azure identity (az login) through DefaultAzureCredential, so no keys are needed.
Use --day to send one simulated day at a time (30 or 31) to demonstrate incremental streaming.
"""
import argparse
import csv
import json
import time
from pathlib import Path

from azure.eventhub import EventData, EventHubProducerClient
from azure.identity import DefaultAzureCredential

HOURS_PER_DAY = 24


def day_of(step: int) -> int:
    return (step - 1) // HOURS_PER_DAY + 1


def read_rows(path: Path, day: int | None):
    with path.open(newline="") as f:
        for row in csv.DictReader(f):
            if day is None or day_of(int(row["step"])) == day:
                yield row


def send_rows(namespace: str, hub: str, rows, pause: float) -> int:
    producer = EventHubProducerClient(
        fully_qualified_namespace=f"{namespace}.servicebus.windows.net",
        eventhub_name=hub,
        credential=DefaultAzureCredential(),
    )
    sent = 0
    with producer:
        batch = producer.create_batch()
        for row in rows:
            event = EventData(json.dumps(row))
            try:
                batch.add(event)
            except ValueError:  # batch is full: send it and start a new one
                producer.send_batch(batch)
                sent += len(batch)
                print(f"sent {sent:,} events")
                time.sleep(pause)
                batch = producer.create_batch()
                batch.add(event)
        if len(batch) > 0:
            producer.send_batch(batch)
            sent += len(batch)
    return sent


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Replay PaySim rows into Event Hubs.")
    parser.add_argument("--namespace", required=True, help="Event Hubs namespace name")
    parser.add_argument("--hub", default="evh-transactions")
    parser.add_argument("--file", type=Path, default=Path("data/stream/paysim_stream.csv"))
    parser.add_argument("--day", type=int, help="Send only this simulated day (e.g. 30 or 31)")
    parser.add_argument("--pause", type=float, default=1.0, help="Seconds to wait between batches")
    args = parser.parse_args()

    total = send_rows(args.namespace, args.hub, read_rows(args.file, args.day), args.pause)
    print(f"Done: {total:,} events sent to {args.hub}")
