"""
Send patient-visit events into Kafka, one event at a time.

Each row of Synthea's encounters.csv (one visit) becomes one
"visit_completed" event in the Kafka topic "patient-visits".

Real event streams are messy, so this producer makes the stream messy
on purpose, in two ways:

  1. Duplicates: some events are sent twice, like a client that retries
     after a timeout. Both copies have the same event_id.
  2. Late events: some events arrive hours after the visit ended, like a
     clinic system that was offline and caught up later.

Kafka timestamp vs. event_time
  - event_time (inside the message)  = when the visit really ended.
  - Kafka message timestamp          = when the event "arrived" in the stream.
  For a normal event the two are almost the same. For a late event,
  the arrival is hours after event_time. We set the Kafka timestamp
  ourselves, so we can replay a whole year of visits in a few seconds and
  still keep realistic arrival times.

Every problem we add is written to data/injected_issues.csv, and the
totals go to data/producer_summary.json. Later, dbt must find the same
numbers. That is how we prove the pipeline works.

Usage (from the repo root):
  python producer/producer.py                 # send to Kafka on localhost:9092
  python producer/producer.py --dry-run       # build the events, send nothing
"""

import argparse
import csv
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

# A fixed namespace, so the same visit always gets the same event_id.
EVENT_NAMESPACE = uuid.UUID("6f1c2b1e-8a4f-4f8e-9a51-2a6c3e0b7d11")


def parse_ts(text):
    """Synthea writes times like 2026-03-04T10:15:00Z."""
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_ms(dt):
    return int(dt.timestamp() * 1000)


def money(text):
    return round(float(text), 2) if text else None


def load_visits(csv_path, days):
    """Read encounters.csv and keep the visits that ended in the last `days` days.

    The window ends at the latest visit end time in the file, not at today,
    so the same data always gives the same events.
    """
    with open(csv_path, newline="") as f:
        rows = list(csv.DictReader(f))
    end = max(parse_ts(r["STOP"]) for r in rows)
    start = end - timedelta(days=days)
    visits = [r for r in rows if start < parse_ts(r["STOP"]) <= end]
    # Sort by visit id, so random choices below don't depend on file row order.
    visits.sort(key=lambda r: r["Id"])
    return visits, start, end


def to_event(row):
    """Turn one encounters.csv row into one JSON event.

    Only IDs are in the event, no names or addresses. Patient details
    live in a separate table, where we can mask them.
    """
    visit_end = parse_ts(row["STOP"])
    return {
        "event_id": str(uuid.uuid5(EVENT_NAMESPACE, row["Id"] + ":visit_completed")),
        "event_type": "visit_completed",
        "event_time": iso(visit_end),
        "encounter_id": row["Id"],
        "patient_id": row["PATIENT"],
        "provider_id": row["PROVIDER"],
        "organization_id": row["ORGANIZATION"],
        "payer_id": row["PAYER"],
        "visit_start": iso(parse_ts(row["START"])),
        "visit_end": iso(visit_end),
        "encounter_class": row["ENCOUNTERCLASS"],
        "code": row["CODE"],
        "description": row["DESCRIPTION"],
        "reason_code": row["REASONCODE"] or None,
        "reason_description": row["REASONDESCRIPTION"] or None,
        "base_cost": money(row["BASE_ENCOUNTER_COST"]),
        "total_claim_cost": money(row["TOTAL_CLAIM_COST"]),
        "payer_coverage": money(row["PAYER_COVERAGE"]),
    }


def build_messages(visits, dup_rate, late_rate, max_late_hours, seed):
    """Decide what to send and when it 'arrives'.

    Returns (messages sorted by arrival time, list of injected issues).
    """
    rng = random.Random(seed)
    messages = []   # (arrival_time, event)
    issues = []     # rows for injected_issues.csv

    for row in visits:
        event = to_event(row)
        happened = parse_ts(event["event_time"])

        if rng.random() < late_rate:
            # Late: arrives between 1 hour and max_late_hours after the visit ended.
            delay_hours = rng.uniform(1, max_late_hours)
            arrival = happened + timedelta(hours=delay_hours)
            issues.append({"event_id": event["event_id"], "issue": "late",
                           "delay_hours": round(delay_hours, 2)})
        else:
            # Normal: arrives within one minute.
            arrival = happened + timedelta(seconds=rng.uniform(0, 60))
        messages.append((arrival, event))

        if rng.random() < dup_rate:
            # Duplicate: the same event again, 1 second to 10 minutes later.
            retry_arrival = arrival + timedelta(seconds=rng.uniform(1, 600))
            messages.append((retry_arrival, event))
            issues.append({"event_id": event["event_id"], "issue": "duplicate",
                           "delay_hours": None})

    # A stream delivers in arrival order. This is what puts late events
    # behind newer events in the topic.
    messages.sort(key=lambda m: m[0])
    return messages, issues


def write_outputs(out_dir, issues, summary):
    out_dir.mkdir(parents=True, exist_ok=True)
    with open(out_dir / "injected_issues.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["event_id", "issue", "delay_hours"])
        writer.writeheader()
        writer.writerows(issues)
    with open(out_dir / "producer_summary.json", "w") as f:
        json.dump(summary, f, indent=2)


def make_producer(bootstrap):
    from confluent_kafka import Producer  # imported here so --dry-run works without Kafka
    return Producer({
        "bootstrap.servers": bootstrap,
        "client.id": "visit-producer",
        "acks": "all",                 # wait until Kafka has safely stored the message
        "enable.idempotence": True,    # Kafka won't store a copy if *its own* retry repeats a send
        "linger.ms": 5,
    })


def send(producer, topic, messages, delay_seconds):
    """Send messages one by one. Returns (delivered, failed)."""
    counts = {"delivered": 0, "failed": 0}

    def on_delivery(err, msg):
        counts["failed" if err else "delivered"] += 1
        if err:
            print(f"Delivery failed: {err}")

    for i, (arrival, event) in enumerate(messages, start=1):
        producer.produce(
            topic,
            key=event["patient_id"],            # same patient -> same partition -> kept in order
            value=json.dumps(event),
            timestamp=to_ms(arrival),           # the simulated arrival time
            on_delivery=on_delivery,
        )
        producer.poll(0)                        # handle delivery reports as we go
        if delay_seconds:
            time.sleep(delay_seconds)
        if i % 1000 == 0:
            print(f"  sent {i:,} / {len(messages):,}")

    producer.flush(30)
    return counts["delivered"], counts["failed"]


def main():
    root = Path(__file__).resolve().parents[1]
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--csv", default=root / "data/synthea/csv/encounters.csv", type=Path)
    p.add_argument("--out-dir", default=root / "data", type=Path)
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="patient-visits")
    p.add_argument("--days", type=int, default=365, help="replay visits from the last N days")
    p.add_argument("--dup-rate", type=float, default=0.03, help="share of events sent twice")
    p.add_argument("--late-rate", type=float, default=0.02, help="share of events that arrive late")
    p.add_argument("--max-late-hours", type=float, default=48)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--delay", type=float, default=0.0, help="seconds to wait between sends")
    p.add_argument("--dry-run", action="store_true", help="build events but don't send them")
    args = p.parse_args()

    visits, window_start, window_end = load_visits(args.csv, args.days)
    messages, issues = build_messages(visits, args.dup_rate, args.late_rate,
                                      args.max_late_hours, args.seed)

    late = [i for i in issues if i["issue"] == "late"]
    summary = {
        "window_start": iso(window_start),
        "window_end": iso(window_end),
        "unique_events": len(visits),
        "messages_to_send": len(messages),
        "duplicates_injected": sum(1 for i in issues if i["issue"] == "duplicate"),
        "late_injected": len(late),
        "late_up_to_24h": sum(1 for i in late if i["delay_hours"] <= 24),
        "late_over_24h": sum(1 for i in late if i["delay_hours"] > 24),
        "settings": {"dup_rate": args.dup_rate, "late_rate": args.late_rate,
                     "max_late_hours": args.max_late_hours, "seed": args.seed},
    }

    if args.dry_run:
        summary["mode"] = "dry-run (nothing sent)"
    else:
        print(f"Sending {len(messages):,} messages to topic '{args.topic}'...")
        started = time.time()
        delivered, failed = send(make_producer(args.bootstrap), args.topic, messages, args.delay)
        summary.update({"mode": "sent", "delivered": delivered, "failed": failed,
                        "send_seconds": round(time.time() - started, 1)})

    write_outputs(args.out_dir, issues, summary)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
