import argparse
import json
import logging
import os
import signal
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import pyarrow.dataset as parquet
from confluent_kafka import Consumer, KafkaException, Producer
from psycopg import sql
from psycopg.types.json import Jsonb
from prometheus_client import Counter, Histogram, start_http_server

from review import critique, decide, publication_mix, repository_mix

LOG = logging.getLogger("devsignal.agents")
ARCHIVE = Path("/data/lake/cleaned")
HANDLERS = Counter("devsignal_agent_messages", "Messages handled by this worker", ["outcome"])
LATENCY = Histogram("devsignal_agent_duration_seconds", "Wall time per attempted handler",
                    buckets=(.01, .05, .1, .5, 1, 2, 5, 10, 30, 60))
TOOLS = Counter("devsignal_tool_calls", "Tools invoked, including retries", ["tool"])


def call_tool(function, *args):
    TOOLS.labels(function.__name__).inc()
    return function(*args)


def initialize(db):
    with db.transaction():
        # The workers can start against the same database at the same time.
        db.execute("SELECT pg_advisory_xact_lock(hashtext('devsignal.investigations'))")
        db.execute("""
            CREATE TABLE IF NOT EXISTS investigations (
                event_id text PRIMARY KEY,
                request jsonb NOT NULL,
                requested_at timestamptz NOT NULL DEFAULT now(),
                request_published_at timestamptz,
                result jsonb,
                completed_at timestamptz,
                result_published_at timestamptz
            )
        """)
        db.execute("""
            ALTER TABLE investigations
                ADD COLUMN IF NOT EXISTS analysis jsonb,
                ADD COLUMN IF NOT EXISTS analyzed_at timestamptz,
                ADD COLUMN IF NOT EXISTS analysis_published_at timestamptz,
                ADD COLUMN IF NOT EXISTS critique jsonb,
                ADD COLUMN IF NOT EXISTS critique_published_at timestamptz,
                ADD COLUMN IF NOT EXISTS decision jsonb,
                ADD COLUMN IF NOT EXISTS decision_published_at timestamptz
        """)


def required_text(body, field):
    value = body.get(field)
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise ValueError(f"invalid {field}")
    return value


def decode(message, role):
    body = json.loads(message.value() or b"")
    if not isinstance(body, dict):
        raise ValueError("expected a JSON object")
    upstream = {"analytics": "investigator", "critic": "analytics", "decision": "critic"}
    if role in upstream and body.get("agent") != upstream[role]:
        return None
    event_id = required_text(body, "event_id")
    if role != "observer":
        if message.key() != event_id.encode("utf-8"):
            raise ValueError("Kafka key does not match event_id")
        return body

    required_text(body, "topic")
    start = datetime.fromisoformat(required_text(body, "window_start"))
    end = datetime.fromisoformat(required_text(body, "window_end"))
    if start.tzinfo is None or end.tzinfo is None or end <= start:
        raise ValueError("invalid event window")
    evidence = body.get("evidence", [])
    if not isinstance(evidence, list):
        raise ValueError("expected a list of evidence references")
    for reference in evidence:
        if not isinstance(reference, dict):
            raise ValueError("expected an evidence reference object")
        required_text(reference, "event_id")
        required_text(reference, "source")
    return body


def publish_pending(db, producer, event_id, field, topic):
    payload_column = sql.Identifier(field)
    published_column = sql.Identifier(f"{field}_published_at")
    with db.transaction():
        payload, published_at = db.execute(
            sql.SQL("SELECT {}, {} FROM investigations WHERE event_id = %s FOR UPDATE")
            .format(payload_column, published_column), (event_id,)
        ).fetchone()
        if published_at is not None:
            return

        delivery = []
        producer.produce(
            topic, key=event_id.encode("utf-8"), value=json.dumps(payload).encode("utf-8"),
            on_delivery=lambda error, _: delivery.append(error),
        )
        if producer.flush(20):
            raise TimeoutError(f"Kafka did not acknowledge {topic}")
        if delivery[0] is not None:
            raise KafkaException(delivery[0])

        db.execute(
            sql.SQL("UPDATE investigations SET {} = now() WHERE event_id = %s")
            .format(published_column), (event_id,)
        )
    LOG.info("Published %s for %s", topic, event_id)


def observe(db, producer, alert):
    event_id = alert["event_id"]
    request = {
        "event_id": event_id,
        "topic": alert["topic"],
        "agent": "observer",
        "detected_event": alert,
    }
    # Commit the request before publishing it so the Investigator can read it on arrival.
    db.execute("""
        INSERT INTO investigations (event_id, request) VALUES (%s, %s)
        ON CONFLICT (event_id) DO NOTHING
    """, (event_id, Jsonb(request)))
    publish_pending(db, producer, event_id, "request", "agents.requests")


def recent_activity(db, alert):
    # A release match spans the hour after publication. Only use prior, finalized
    # three-minute activity as context, even if replaying the match later.
    followup = alert.get("event_type") == "release_followup"
    minutes = 3 if followup else alert.get("window_minutes", 5)
    until = alert["window_start"] if followup else alert["window_end"]
    rows = db.execute("""
        SELECT feature FROM activity
        WHERE topic = %s
          AND window_minutes = %s
          AND window_start >= %s::timestamptz - INTERVAL '1 hour'
          AND window_start + window_minutes * interval '1 minute' <= %s::timestamptz
        ORDER BY window_start
    """, (alert["topic"], minutes, alert["window_start"], until))
    return [feature for (feature,) in rows]


def supporting_records(alert, references):
    if not references:
        return {}
    # Spark writes _SUCCESS only once the batch's Parquet files are committed.
    files = sorted(str(file) for marker in ARCHIVE.glob("batch_id=*/_SUCCESS")
                   for file in marker.parent.glob("*.parquet"))
    if not files:
        return {}

    archive = parquet.dataset(files, format="parquet")
    columns = ["event_id", "source", "topic", "event_time", "title", "url", "tags",
               "raw_partition", "raw_offset"]
    if "payload_json" in archive.schema.names:
        columns.append("payload_json")
    records = archive.to_table(
        columns=columns,
        filter=parquet.field("event_id").isin(list(references)),
    )
    found = {}
    for record in records.to_pylist():
        event_id = record["event_id"]
        ref = references[event_id]
        if record["source"] == ref["source"] and record["topic"] == ref.get("topic", alert["topic"]):
            record["event_time"] = record["event_time"].replace(tzinfo=timezone.utc).isoformat()
            record["payload"] = json.loads(record.pop("payload_json", None) or "{}")
            found.setdefault(event_id, record)
    return found


def investigate(db, producer, message):
    event_id = message["event_id"]
    with db.transaction():
        row = db.execute("""
            SELECT request, result FROM investigations WHERE event_id = %s FOR UPDATE
        """, (event_id,)).fetchone()
        if row is None:
            LOG.warning("Skipping request with no stored investigation for %s", event_id)
            return
        request, result = row
        if result is None:
            alert = request["detected_event"]
            activity = call_tool(recent_activity, db, alert)
            references = {ref["event_id"]: ref for ref in alert.get("evidence", [])}
            records = call_tool(supporting_records, alert, references)
            result = {
                "event_id": event_id,
                "topic": alert["topic"],
                "agent": "investigator",
                "detected_event": alert,
                "recent_activity": activity,
                "tools": ["recent_activity", "supporting_records"],
                "supporting_records": [records[key] for key in references if key in records],
                "missing_evidence_ids": [key for key in references if key not in records],
            }
            db.execute("""
                UPDATE investigations SET result = %s, completed_at = now() WHERE event_id = %s
            """, (Jsonb(result), event_id))
    publish_pending(db, producer, event_id, "result", "agents.results")


def analyze(db, producer, message):
    from forecast import forecast_activity

    event_id = message["event_id"]
    with db.transaction():
        row = db.execute("""
            SELECT result, analysis FROM investigations WHERE event_id = %s FOR UPDATE
        """, (event_id,)).fetchone()
        if row is None or row[0] is None:
            LOG.warning("Skipping analytics input with no stored evidence for %s", event_id)
            return
        evidence, analysis = row
        if analysis is None:
            issued_at = datetime.now(timezone.utc)
            alert = evidence["detected_event"]
            kinds = alert.get("by_kind", {})
            tools = {"forecast": call_tool(forecast_activity, db, evidence["topic"], issued_at)}
            if "detection" in alert:
                tools["activity_baseline"] = alert["detection"]
            if any(kinds.get(kind) for kind in ("release", "model", "dataset")):
                tools["publication_mix"] = call_tool(publication_mix, alert)
            if kinds.get("pull_request") or kinds.get("issue"):
                tools["repository_mix"] = call_tool(repository_mix, alert)
            analysis = {
                "event_id": event_id,
                "topic": evidence["topic"],
                "agent": "analytics",
                **tools,
            }
            db.execute("""
                UPDATE investigations SET analysis = %s, analyzed_at = %s WHERE event_id = %s
            """, (Jsonb(analysis), issued_at, event_id))
    publish_pending(db, producer, event_id, "analysis", "agents.results")


def review(db, producer, message):
    # Each stage consumes only its predecessor's results and reuses its own committed output.
    is_critic = message["agent"] == "analytics"
    field = "critique" if is_critic else "decision"
    event_id = message["event_id"]
    with db.transaction():
        row = db.execute("""
            SELECT result, analysis, critique, decision FROM investigations WHERE event_id = %s FOR UPDATE
        """, (event_id,)).fetchone()
        if not row or not row[0] or not row[1] or (not is_critic and not row[2]):
            LOG.warning("Missing upstream results for %s", event_id)
            return
        evidence, analysis, checks, decision = row
        if is_critic and checks is None:
            db.execute("UPDATE investigations SET critique = %s WHERE event_id = %s",
                       (Jsonb(critique(evidence, analysis)), event_id))
        if not is_critic and decision is None:
            db.execute("UPDATE investigations SET decision = %s WHERE event_id = %s",
                       (Jsonb(decide(evidence, analysis, checks)), event_id))
    publish_pending(db, producer, event_id, field, "agents.results" if is_critic else "decisions")


def run(role):
    for status in ("handled", "invalid", "failed"):
        HANDLERS.labels(status)
    if os.getenv("METRICS_PORT"):
        start_http_server(int(os.environ["METRICS_PORT"]))
    broker = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    consumer = Consumer({
        "bootstrap.servers": broker,
        "group.id": f"devsignal-{role}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({
        "bootstrap.servers": broker,
        "enable.idempotence": True,
        "message.timeout.ms": 15000,
    })
    topic, handle = {
        "observer": ("events.detected", observe),
        "investigator": ("agents.requests", investigate),
        "analytics": ("agents.results", analyze),
        "critic": ("agents.results", review),
        "decision": ("agents.results", review),
    }[role]
    try:
        with psycopg.connect(os.environ["POSTGRES_DSN"], autocommit=True) as db:
            initialize(db)
            consumer.subscribe([topic])
            LOG.info("%s listening on %s", role, topic)
            while True:
                message = consumer.poll(1.0)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                try:
                    body = decode(message, role)
                except ValueError as error:
                    HANDLERS.labels("invalid").inc()
                    LOG.warning("Skipping invalid %s record at %s:%s: %s",
                                topic, message.partition(), message.offset(), error)
                else:
                    if body is not None:
                        with LATENCY.time(), HANDLERS.labels("failed").count_exceptions():
                            handle(db, producer, body)
                        HANDLERS.labels("handled").inc()
                consumer.commit(message=message, asynchronous=False)
    except KeyboardInterrupt:
        LOG.info("Stopping %s", role)
    finally:
        consumer.close()


def stop(_signal, _frame):
    raise KeyboardInterrupt


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=("observer", "investigator", "analytics", "critic", "decision"))
    signal.signal(signal.SIGTERM, stop)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(parser.parse_args().role)
