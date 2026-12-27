"""Publish service events to Kafka (topic bank.service.events).

* Every event is checked against contracts/service_event.schema.json first;
  an invalid event is refused before it reaches Kafka (unless a test
  deliberately sends it with validate=False to exercise the rejected path).
* Key = "team_id:service_id", so all events of one service land in the same
  partition and keep their order.
* Idempotent producer (acks=all, enable.idempotence) - a retry inside the
  client never writes the same record twice. A *resend* by the application is
  a new record with the same event_id; deduplicating it is Flink's job.

Usage:
  uv run python -m league.producer contracts/examples/service_event.json
  uv run python -m league.producer events.jsonl
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

from confluent_kafka import Producer
from jsonschema import Draft202012Validator

from league import config
from league.config import load_settings

SCHEMA = json.loads((config.ROOT / "contracts" / "service_event.schema.json").read_text(encoding="utf-8"))
VALIDATOR = Draft202012Validator(SCHEMA)


class InvalidEvent(ValueError):
    pass


def event_key(event: dict) -> str:
    return f"{event['team_id']}:{event['service_id']}"


def validate(event: dict) -> None:
    errors = sorted(VALIDATOR.iter_errors(event), key=lambda e: list(e.path))
    if errors:
        details = "; ".join(f"{'/'.join(map(str, e.path)) or '<root>'}: {e.message}" for e in errors)
        raise InvalidEvent(f"{event.get('event_id', '<no event_id>')}: {details}")


def make_producer(bootstrap: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 30000,
        "request.timeout.ms": 10000,
    })


def publish(events: list[dict], *, topic: str = config.TOPIC_EVENTS, validate_events: bool = True,
            producer: Producer | None = None) -> list[dict]:
    """Send events in order; return one delivery report per event (partition, offset)."""
    if validate_events:
        for event in events:
            validate(event)
    producer = producer or make_producer(load_settings().kafka_bootstrap)
    reports: list[dict | None] = [None] * len(events)

    def on_delivery(index, err, msg):
        # Reports from different partitions may arrive out of order: store by index.
        reports[index] = {"event_id": events[index].get("event_id"), "error": str(err) if err else None,
                          "topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(),
                          "key": msg.key().decode() if msg.key() else None}

    for index, event in enumerate(events):
        key = event_key(event) if "team_id" in event and "service_id" in event else None
        producer.produce(topic, key=key, value=json.dumps(event, ensure_ascii=False, separators=(",", ":")),
                         on_delivery=lambda err, msg, i=index: on_delivery(i, err, msg))
        producer.poll(0)
    remaining = producer.flush(30)
    if remaining:
        raise RuntimeError(f"{remaining} message(s) not confirmed by Kafka within 30s - delivery uncertain, do not resend blindly")
    failed = [r for r in reports if r is None or r["error"]]
    if failed:
        raise RuntimeError(f"Kafka did not confirm {len(failed)} message(s): {failed}")
    return reports


def load_events(path: Path) -> list[dict]:
    text = path.read_text(encoding="utf-8")
    if path.suffix == ".jsonl":
        return [json.loads(line) for line in text.splitlines() if line.strip()]
    data = json.loads(text)
    return data if isinstance(data, list) else [data]


def main(argv: list[str]) -> int:
    if len(argv) != 1:
        print(__doc__)
        return 2
    try:
        reports = publish(load_events(Path(argv[0])))
    except InvalidEvent as exc:
        print(f"REFUSED (contract): {exc}", file=sys.stderr)
        return 1
    print(json.dumps(reports, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
