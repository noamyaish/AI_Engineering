"""Part C1 — result consumer: Kafka -> SQLite, for the agents.

* Reads the four Flink result families (metrics_1m, metrics_5m, top2_1m, alerts_1m)
  and the source topic (needed as raw evidence, e.g. the LATE records).
* Logical result key: (run_id, result_type, window_start, window_end, product_id).
  - an identical repeat (at-least-once sink, possibly at a NEW Kafka offset) does
    not add a row and does not change any sum or count; it only increments
    ``delivery_count`` and records the last offset;
  - different values for the same key are a failure: the incoming row is stored in
    ``result_conflicts`` and the stored row is left untouched.
* The row change and ``next_offset`` are written in the SAME SQLite transaction,
  separately per (run_id, topic, partition). A restarted consumer resumes there.

This is a different mechanism from the event de-duplication in Flink SQL:
Flink removes duplicate *source events* (s002); this consumer removes duplicate
*result deliveries* of the sink.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

from shopil_flink import RESULT_TYPES, normalize_row

SCHEMA = """
PRAGMA journal_mode = WAL;

CREATE TABLE IF NOT EXISTS stream_results (
    run_id                 TEXT    NOT NULL,
    result_type            TEXT    NOT NULL,
    window_start           TEXT    NOT NULL,   -- ISO-8601 UTC, inclusive
    window_end             TEXT    NOT NULL,   -- ISO-8601 UTC, exclusive
    product_id             INTEGER NOT NULL,
    window_size_seconds    INTEGER NOT NULL,
    order_count            INTEGER,
    order_amount_cents     INTEGER,            -- agorot, stream order events, no paid status
    review_count           INTEGER,
    negative_review_count  INTEGER,
    avg_rating             REAL,               -- NULL when review_count = 0
    negative_review_pct    REAL,               -- 0-100, NULL when review_count = 0
    rank                   INTEGER,            -- top2_1m only
    alert_type             TEXT,               -- alerts_1m only
    negative_review_threshold INTEGER,         -- alerts_1m only
    row_json               TEXT    NOT NULL,   -- normalized row as received
    row_sha256             TEXT    NOT NULL,
    first_topic            TEXT    NOT NULL,
    first_partition        INTEGER NOT NULL,
    first_offset           INTEGER NOT NULL,
    last_offset            INTEGER NOT NULL,
    delivery_count         INTEGER NOT NULL,   -- >1 means at-least-once repeats were collapsed
    first_consumed_at_utc  TEXT    NOT NULL,
    PRIMARY KEY (run_id, result_type, window_start, window_end, product_id)
);

CREATE TABLE IF NOT EXISTS result_conflicts (
    conflict_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id          TEXT NOT NULL,
    result_type     TEXT NOT NULL,
    window_start    TEXT NOT NULL,
    window_end      TEXT NOT NULL,
    product_id      INTEGER NOT NULL,
    stored_json     TEXT NOT NULL,
    incoming_json   TEXT NOT NULL,
    topic           TEXT NOT NULL,
    partition       INTEGER NOT NULL,
    kafka_offset    INTEGER NOT NULL,
    detected_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS source_events (
    run_id        TEXT    NOT NULL,
    topic         TEXT    NOT NULL,
    partition     INTEGER NOT NULL,
    kafka_offset  INTEGER NOT NULL,
    event_id      TEXT,
    kind          TEXT,
    event_time    TEXT,
    product_id    INTEGER,
    amount_cents  INTEGER,
    rating        INTEGER,
    text          TEXT,
    value_json    TEXT    NOT NULL,
    consumed_at_utc TEXT  NOT NULL,
    PRIMARY KEY (run_id, topic, partition, kafka_offset)
);

CREATE TABLE IF NOT EXISTS consumer_offsets (
    run_id         TEXT    NOT NULL,
    topic          TEXT    NOT NULL,
    partition      INTEGER NOT NULL,
    next_offset    INTEGER NOT NULL,
    updated_at_utc TEXT    NOT NULL,
    PRIMARY KEY (run_id, topic, partition)
);

CREATE TABLE IF NOT EXISTS run_log (
    run_id      TEXT NOT NULL,
    at_utc      TEXT NOT NULL,
    event       TEXT NOT NULL,
    detail_json TEXT
);
"""

RESULT_COLUMNS = ["window_size_seconds", "order_count", "order_amount_cents", "review_count",
                  "negative_review_count", "avg_rating", "negative_review_pct", "rank", "alert_type",
                  "negative_review_threshold"]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _canonical(row: dict[str, Any]) -> str:
    return json.dumps(row, ensure_ascii=False, sort_keys=True)


class ResultStore:
    """SQLite store shared by the consumer, the snapshot builder and the Gradio view."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # isolation_level=None -> we control BEGIN/COMMIT explicitly.
        self.con = sqlite3.connect(self.path, isolation_level=None, timeout=30)
        self.con.row_factory = sqlite3.Row
        self.con.executescript(SCHEMA)

    def close(self) -> None:
        self.con.close()

    # ----------------------------------------------------------------- offsets
    def next_offset(self, run_id: str, topic: str, partition: int) -> int:
        row = self.con.execute(
            "SELECT next_offset FROM consumer_offsets WHERE run_id=? AND topic=? AND partition=?",
            (run_id, topic, partition)).fetchone()
        return int(row["next_offset"]) if row else 0

    def _set_offset(self, run_id: str, topic: str, partition: int, next_offset: int) -> None:
        self.con.execute(
            """INSERT INTO consumer_offsets(run_id, topic, partition, next_offset, updated_at_utc)
               VALUES (?,?,?,?,?)
               ON CONFLICT(run_id, topic, partition)
               DO UPDATE SET next_offset=excluded.next_offset, updated_at_utc=excluded.updated_at_utc""",
            (run_id, topic, partition, next_offset, _now()))

    # ----------------------------------------------------------------- apply one message
    def apply_result(self, run_id: str, result_type: str, value: dict[str, Any],
                     topic: str, partition: int, offset: int) -> str:
        """Store one result delivery + next_offset atomically. Returns inserted|duplicate|conflict|skipped."""
        self.con.execute("BEGIN IMMEDIATE")
        try:
            if offset < self.next_offset(run_id, topic, partition):
                self.con.execute("ROLLBACK")
                return "skipped"  # already applied before a restart
            row = normalize_row(value)
            if row.get("result_type") not in (None, result_type):
                raise ValueError(f"result_type {row.get('result_type')} בתוך topic של {result_type}")
            row["result_type"] = result_type
            key = (run_id, result_type, row["window_start"], row["window_end"], int(row["product_id"]))
            canonical = _canonical(row)
            digest = hashlib.sha256(canonical.encode()).hexdigest()
            stored = self.con.execute(
                """SELECT row_json, row_sha256 FROM stream_results
                   WHERE run_id=? AND result_type=? AND window_start=? AND window_end=? AND product_id=?""",
                key).fetchone()
            if stored is None:
                self.con.execute(
                    f"""INSERT INTO stream_results(run_id, result_type, window_start, window_end, product_id,
                          {', '.join(RESULT_COLUMNS)}, row_json, row_sha256, first_topic, first_partition,
                          first_offset, last_offset, delivery_count, first_consumed_at_utc)
                        VALUES ({', '.join('?' * (5 + len(RESULT_COLUMNS) + 8))})""",
                    (*key, *[row.get(c) for c in RESULT_COLUMNS], canonical, digest, topic, partition,
                     offset, offset, 1, _now()))
                outcome = "inserted"
            elif stored["row_sha256"] == digest:
                self.con.execute(
                    """UPDATE stream_results SET delivery_count = delivery_count + 1, last_offset = ?
                       WHERE run_id=? AND result_type=? AND window_start=? AND window_end=? AND product_id=?""",
                    (offset, *key))
                outcome = "duplicate"
            else:
                self.con.execute(
                    """INSERT INTO result_conflicts(run_id, result_type, window_start, window_end, product_id,
                          stored_json, incoming_json, topic, partition, kafka_offset, detected_at_utc)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                    (*key, stored["row_json"], canonical, topic, partition, offset, _now()))
                outcome = "conflict"
            self._set_offset(run_id, topic, partition, offset + 1)
            self.con.execute("COMMIT")
            return outcome
        except Exception:
            self.con.execute("ROLLBACK")
            raise

    def apply_source(self, run_id: str, value: dict[str, Any], topic: str, partition: int, offset: int) -> str:
        """Raw source record (evidence only; Flink - not Python - computes the metrics)."""
        self.con.execute("BEGIN IMMEDIATE")
        try:
            if offset < self.next_offset(run_id, topic, partition):
                self.con.execute("ROLLBACK")
                return "skipped"
            self.con.execute(
                """INSERT OR IGNORE INTO source_events(run_id, topic, partition, kafka_offset, event_id, kind,
                      event_time, product_id, amount_cents, rating, text, value_json, consumed_at_utc)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (run_id, topic, partition, offset, value.get("event_id"), value.get("kind"),
                 value.get("event_time"), value.get("product_id"), value.get("amount_cents"),
                 value.get("rating"), value.get("text"), _canonical(value), _now()))
            self._set_offset(run_id, topic, partition, offset + 1)
            self.con.execute("COMMIT")
            return "inserted"
        except Exception:
            self.con.execute("ROLLBACK")
            raise

    def log(self, run_id: str, event: str, detail: dict[str, Any] | None = None) -> None:
        self.con.execute("INSERT INTO run_log(run_id, at_utc, event, detail_json) VALUES (?,?,?,?)",
                         (run_id, _now(), event, json.dumps(detail or {}, ensure_ascii=False, default=str)))

    # ----------------------------------------------------------------- reads
    def summary(self, run_id: str) -> dict[str, Any]:
        counts = {rt: 0 for rt in RESULT_TYPES}
        for r in self.con.execute(
                "SELECT result_type, COUNT(*) n, SUM(delivery_count) d FROM stream_results WHERE run_id=? GROUP BY 1",
                (run_id,)):
            counts[r["result_type"]] = r["n"]
        deliveries = self.con.execute("SELECT COALESCE(SUM(delivery_count),0) FROM stream_results WHERE run_id=?",
                                      (run_id,)).fetchone()[0]
        conflicts = self.con.execute("SELECT COUNT(*) FROM result_conflicts WHERE run_id=?", (run_id,)).fetchone()[0]
        sources = self.con.execute("SELECT COUNT(*) FROM source_events WHERE run_id=?", (run_id,)).fetchone()[0]
        offsets = [dict(r) for r in self.con.execute(
            "SELECT topic, partition, next_offset, updated_at_utc FROM consumer_offsets WHERE run_id=? ORDER BY topic",
            (run_id,))]
        return {"run_id": run_id, "logical_rows": counts, "result_deliveries": deliveries,
                "conflicts": conflicts, "source_records": sources, "offsets": offsets}

    def conflicts(self, run_id: str) -> list[dict[str, Any]]:
        return [dict(r) for r in self.con.execute("SELECT * FROM result_conflicts WHERE run_id=?", (run_id,))]


# --------------------------------------------------------------------------- Kafka consumer
class ResultConsumer:
    """Reads one run's topics from the offsets stored in SQLite, up to the current end."""

    def __init__(self, store: ResultStore, run_id: str, bootstrap: str,
                 result_topics: dict[str, str], source_topic: str | None = None):
        self.store = store
        self.run_id = run_id
        self.bootstrap = bootstrap
        self.result_topics = result_topics
        self.source_topic = source_topic

    def _read(self, topic: str, start: int, timeout: float = 15) -> Iterable[tuple[int, int, dict]]:
        from confluent_kafka import Consumer, KafkaError, TopicPartition

        consumer = Consumer({"bootstrap.servers": self.bootstrap,
                             "group.id": "shopil_results_" + uuid.uuid4().hex,  # offsets live in SQLite
                             "enable.auto.commit": False, "auto.offset.reset": "earliest",
                             "isolation.level": "read_committed"})
        try:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=timeout)
            start = max(start, low)
            if start >= high:
                return
            consumer.assign([TopicPartition(topic, 0, start)])
            deadline = time.monotonic() + timeout
            nxt = start
            while nxt < high and time.monotonic() < deadline:
                msg = consumer.poll(0.5)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        break
                    raise RuntimeError(str(msg.error()))
                nxt = msg.offset() + 1
                if msg.value() is not None:
                    yield msg.partition(), msg.offset(), json.loads(msg.value())
            if nxt < high:
                raise TimeoutError(f"קריאת {topic} לא הושלמה בזמן")
        finally:
            consumer.close()

    def poll_once(self) -> dict[str, Any]:
        """One catch-up pass over every topic. Safe to call repeatedly (resumes from SQLite)."""
        stats: dict[str, dict[str, int]] = {}
        for rt, topic in self.result_topics.items():
            s = stats.setdefault(rt, {"inserted": 0, "duplicate": 0, "conflict": 0, "skipped": 0})
            for partition, offset, value in self._read(topic, self.store.next_offset(self.run_id, topic, 0)):
                s[self.store.apply_result(self.run_id, rt, value, topic, partition, offset)] += 1
        if self.source_topic:
            s = stats.setdefault("source", {"inserted": 0, "skipped": 0})
            for partition, offset, value in self._read(self.source_topic,
                                                       self.store.next_offset(self.run_id, self.source_topic, 0)):
                s[self.store.apply_source(self.run_id, value, self.source_topic, partition, offset)] += 1
        self.store.log(self.run_id, "poll", stats)
        return stats

    def poll_until(self, condition: Callable[[dict[str, Any]], bool], timeout: float = 60) -> dict[str, Any]:
        """Keep consuming until ``condition(summary)`` holds - a timeout, not a fixed sleep."""
        deadline = time.monotonic() + timeout
        while True:
            self.poll_once()
            summary = self.store.summary(self.run_id)
            if condition(summary):
                return summary
            if time.monotonic() >= deadline:
                raise TimeoutError(f"הצרכן לא הגיע למצב המבוקש בזמן: {summary['logical_rows']}")
            time.sleep(1)


def consumer_for(lab, store: ResultStore) -> ResultConsumer:
    """Build a consumer for a ShopILLab run (shopil_flink.ShopILLab)."""
    return ResultConsumer(store, lab.run_id, lab.bootstrap, lab.state["result_topics"], lab.state["source_topic"])


def inject_replay(lab, result_type: str = "metrics_1m") -> dict[str, Any]:
    """TEST INJECTION: re-publish an already delivered result row, byte-identical, at a NEW offset.

    This reproduces what an at-least-once sink may do after a retry. The consumer must
    collapse it by logical key (no new row, no change to any sum or count).
    """
    from confluent_kafka import Consumer, Producer, TopicPartition

    topic = lab.state["result_topics"][result_type]
    reader = Consumer({"bootstrap.servers": lab.bootstrap, "group.id": "shopil_replay_" + uuid.uuid4().hex,
                       "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    try:
        reader.assign([TopicPartition(topic, 0, 0)])
        msg = None
        deadline = time.monotonic() + 15
        while msg is None and time.monotonic() < deadline:
            candidate = reader.poll(0.5)
            if candidate is not None and not candidate.error():
                msg = candidate
        if msg is None:
            raise RuntimeError(f"אין שורה ב-{topic} לשליחה חוזרת")
    finally:
        reader.close()
    delivered: list[int] = []
    producer = Producer({"bootstrap.servers": lab.bootstrap, "acks": "all"})
    producer.produce(topic, partition=0, key=msg.key(), value=msg.value(),
                     on_delivery=lambda err, m: delivered.append(m.offset()) if not err else None)
    producer.flush(15)
    if not delivered:
        raise RuntimeError("השליחה החוזרת לא אושרה")
    return {"topic": topic, "original_offset": msg.offset(), "replay_offset": delivered[0],
            "value": json.loads(msg.value()), "label": "TEST INJECTION (at-least-once replay)"}
