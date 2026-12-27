"""Producer behaviour without Kafka (fake client)."""
from __future__ import annotations

import json

import pytest

from league.config import ROOT
from league.pipeline import sql_statements
from league.producer import InvalidEvent, event_key, publish

ROOT_EVENT = json.loads((ROOT / "contracts" / "examples" / "service_event.json").read_text(encoding="utf-8"))


class FakeMessage:
    def __init__(self, topic, key, partition, offset):
        self._t, self._k, self._p, self._o = topic, key, partition, offset

    def topic(self): return self._t
    def key(self): return self._k.encode() if self._k else None
    def partition(self): return self._p
    def offset(self): return self._o


class FakeProducer:
    """Delivers in reverse order, like reports from different partitions can."""
    def __init__(self):
        self.sent, self._pending = [], []

    def produce(self, topic, key, value, on_delivery):
        self.sent.append((topic, key, json.loads(value)))
        self._pending.append((on_delivery, FakeMessage(topic, key, len(self.sent) % 3, len(self.sent) - 1)))

    def poll(self, _timeout):
        return 0

    def flush(self, _timeout):
        for callback, msg in reversed(self._pending):
            callback(None, msg)
        self._pending.clear()
        return 0


def event(n: int) -> dict:
    return dict(ROOT_EVENT, event_id=f"T01-E{n:04d}", service_id=f"T01-S{n:04d}")


def test_key_is_team_and_service():
    assert event_key(ROOT_EVENT) == "T01:T01-S0001"


def test_reports_match_events_even_out_of_order():
    fake = FakeProducer()
    reports = publish([event(1), event(2), event(3)], producer=fake)
    assert [r["event_id"] for r in reports] == ["T01-E0001", "T01-E0002", "T01-E0003"]
    assert [r["key"] for r in reports] == ["T01:T01-S0001", "T01:T01-S0002", "T01:T01-S0003"]
    assert [r["offset"] for r in reports] == [0, 1, 2]


def test_invalid_event_never_reaches_kafka():
    fake = FakeProducer()
    bad = dict(ROOT_EVENT)
    del bad["service_id"]
    with pytest.raises(InvalidEvent):
        publish([event(1), bad], producer=fake)
    assert fake.sent == []  # validation happens before the first send


def test_invalid_event_can_be_sent_deliberately_for_rejection_tests():
    fake = FakeProducer()
    bad = dict(ROOT_EVENT, status="done")
    publish([bad], producer=fake, validate_events=False)
    assert fake.sent[0][2]["status"] == "done"


def test_flink_sql_file_has_source_sink_and_insert():
    statements = sql_statements()
    assert len(statements) == 3
    assert statements[0].startswith("CREATE TEMPORARY TABLE kafka_service_events")
    assert statements[1].startswith("CREATE TABLE IF NOT EXISTS lake.bank_service.service_events_raw")
    assert statements[2].startswith("INSERT INTO lake.bank_service.service_events_raw")
    assert all("--" not in s for s in statements)
