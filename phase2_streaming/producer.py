"""Send simulated shopping events to Azure Event Hubs."""

import argparse
import asyncio
import csv
import json
import logging
import os
import random
import signal
import uuid
from datetime import UTC, datetime

from azure.eventhub import EventData
from azure.eventhub.aio import EventHubProducerClient
from azure.eventhub.exceptions import EventHubError
from dotenv import load_dotenv

SOURCE_CSV = "data/raw/consumer_electronics_sales_data.csv"
SEED = 123
EVENT_ORIGIN = "simulated"  # Explicitly label as synthetic
SCHEMA_VERSION = 1  # Lecture 8 suggests versions

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")
logging.getLogger("azure").setLevel(logging.WARNING)


def load_csv(path):
    """Load the original Kaggle CSV and order by ProductID for reproducible results."""
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    return sorted(rows, key=lambda r: int(r["ProductID"]))


def session_event_types(record):
    """PurchaseIntent=1 adds 'cart' and 'purchase' while
    PurchaseIntent=0 with satisfaction >= 3 simulates an abandoned cart.
    Every record starts as a view"""
    types = ["view"]
    if record["PurchaseIntent"] == "1":
        types += ["cart", "purchase"]
    elif int(record["CustomerSatisfaction"]) >= 3:
        types.append("cart")
    return types


def build_events(record, rng, replay_start):
    """One row gets 1-3 events depending on PurchaseIntent and CustomerSatisfaction."""
    metric_value = (int(record["CustomerSatisfaction"]) - 3) / 2
    events = []
    for event_type in session_event_types(record):
        events.append(
            {
                "event_id": str(uuid.uuid4()),
                "product_id": record["ProductID"],
                "category": record["ProductCategory"],
                "event_type": event_type,
                "metric_value": metric_value,
                "latency_ms": int(
                    min(3000, max(50, rng.gauss(500, 250)))
                ),  # simulated page latency
                "event_timestamp": datetime.now(UTC).isoformat(),
                "event_origin": EVENT_ORIGIN,
                "replay_start_utc": replay_start,
                "source_record_id": f"r-{record['ProductID']}",
                "schema_version": SCHEMA_VERSION,
            }
        )
    return events


async def send_with_retry(producer, batch, attempts=3):
    """Handling failed sends"""
    for attempt in range(1, attempts + 1):
        try:
            await producer.send_batch(batch)
            return True
        except EventHubError as msg:
            log.warning("Send failed (attempt %d/%d): %s", attempt, attempts, msg)
            await asyncio.sleep(2**attempt)  # Microsoft recommended type of pattern
    return False


async def main(rate, duration):
    load_dotenv()
    records = load_csv(SOURCE_CSV)
    rng = random.Random(SEED)
    replay_start = datetime.now(UTC).isoformat()
    log.info(
        "Replay start: %s | origin=%s | target ~%d events/s for %d s",
        replay_start,
        EVENT_ORIGIN,
        rate,
        duration,
    )

    #  Graceful shutdown requirement
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    sent = failed = record_index = 0
    producer = EventHubProducerClient.from_connection_string(
        os.environ["EVENTHUB_CONNECTION_STR"], eventhub_name=os.environ["EVENTHUB_NAME"]
    )

    async with producer:  # close the connection properly
        end_time = loop.time() + duration
        while not stop.is_set() and loop.time() < end_time:
            tick = loop.time()

            events = []
            while len(events) < rate:
                events.extend(
                    build_events(
                        records[record_index % len(records)], rng, replay_start
                    )
                )
                record_index += 1

            batch = await producer.create_batch()
            for event in events:
                batch.add(EventData(json.dumps(event)))

            if await send_with_retry(producer, batch):
                sent += len(events)
                log.info("Sent %d events (total sent=%d)", len(events), sent)
            else:
                failed += len(events)
                log.error(
                    "Didn't send %d events (total failed=%d)", len(events), failed
                )

            # Wait out for the rest of the second unless Ctrl+C pressed
            try:
                await asyncio.wait_for(
                    stop.wait(), timeout=max(0, 1 - (loop.time() - tick))
                )
            except TimeoutError:
                pass

    log.info(
        "Shutdown complete: sent=%d failed=%d records_used=%d",
        sent,
        failed,
        record_index,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Send simulated shopping events to Event Hubs."
    )
    parser.add_argument(
        "--rate", type=int, default=10, help="aimed for events per second"
    )
    parser.add_argument(
        "--duration", type=int, default=120, help="how many seconds to run"
    )
    args = parser.parse_args()
    # Since record can add up to 2 extra events, a max of 18 keeps every second within the specs 5-20
    if not 5 <= args.rate <= 18:
        parser.error("--rate must be between 5 and 18")
    asyncio.run(main(args.rate, args.duration))
