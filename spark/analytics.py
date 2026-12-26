import json
import os
from math import isfinite

import psycopg
from psycopg.types.json import Jsonb
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.streaming import StreamingQueryListener

from detection import detect
from projects import describe_match, project_matches, release_followup, timestamp

BROKER = "kafka:19092"
DSN = "postgresql://devsignal:devsignal-local@postgres:5432/devsignal"
MIN_EVENTS = int(os.getenv("ALERT_MIN_EVENTS", "8"))
SCORE_THRESHOLD = float(os.getenv("ANOMALY_THRESHOLD", "3"))
if MIN_EVENTS < 2 or not isfinite(SCORE_THRESHOLD) or SCORE_THRESHOLD <= 0:
    raise ValueError("ALERT_MIN_EVENTS must be at least 2 and ANOMALY_THRESHOLD must be positive")
WINDOW_MINUTES = 3
KINDS = {
    "github": ("issue", "pull_request"),
    "hacker_news": ("story",),
    "stackoverflow": ("question",),
    "pypi": ("release",),
    "devto": ("article",),
    "huggingface": ("model", "dataset"),
}
SCHEMA = """event_id string, source string, topic string, event_time string,
            ingested_at string, url string, payload_json string, tags array<string>"""


def send(spark, items, where):
    if not items:
        return
    records = [(item["topic"], json.dumps(item, ensure_ascii=False)) for item in items]
    (
        spark.createDataFrame(records, "key string, value string")
        .write.format("kafka").option("kafka.bootstrap.servers", BROKER)
        .option("kafka.enable.idempotence", "true").option("topic", where).save()
    )


def summarize(row):
    by_kind = {kind: row[kind] for kinds in KINDS.values() for kind in kinds}
    by_source = {source: sum(by_kind[kind] for kind in kinds) for source, kinds in KINDS.items()}
    start = timestamp(row.window.start)
    return {
        "feature_id": f"activity:{row.topic}:{start}:{WINDOW_MINUTES}m", "schema_version": 3,
        "feature_type": "activity",
        "topic": row.topic, "window_start": start, "window_end": timestamp(row.window.end),
        "window_minutes": WINDOW_MINUTES, "events": sum(by_source.values()),
        "sources": sum(count > 0 for count in by_source.values()),
        "by_source": by_source, "by_kind": by_kind,
        "max_ingestion_delay_seconds": row.max_delay,
        "evidence": [row[f"{kind}_ref"].asDict() for kind, count in by_kind.items() if count],
    }


def publish(batch, batch_id):
    features, alerts = [], []
    with psycopg.connect(DSN) as db:
        # A single catch-up batch can finalize several hours. Score oldest first,
        # so later windows can see the earlier observations committed in this transaction.
        # A range sort samples the stateful plan twice and inflates drop metrics.
        # Order only the compact finalized summaries already needed by this sink.
        for row in sorted(batch.toLocalIterator(), key=lambda r: (r.window.start, r.topic)):
            feature = summarize(row)
            if row.topic == "general":
                features.append(feature)
                continue

            key = (row.topic, feature["window_start"], WINDOW_MINUTES)
            history = db.execute("""
                SELECT events, feature->'by_source' FROM activity
                WHERE topic = %s AND window_minutes = %s AND window_start < %s
                  AND window_start >= %s::timestamptz - INTERVAL '1 hour'
                ORDER BY window_start
            """, (row.topic, WINDOW_MINUTES, key[1], key[1]))
            observations = [{"events": n, "by_source": counts or {}} for n, counts in history]
            feature["detection"] = detect(feature, observations, MIN_EVENTS, SCORE_THRESHOLD)
            inserted = db.execute("""
                INSERT INTO activity (topic, window_start, events, sources, feature, window_minutes)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (topic, window_start, window_minutes) DO NOTHING
            """, (row.topic, feature["window_start"], feature["events"], feature["sources"],
                  Jsonb(feature), WINDOW_MINUTES))
            if not inserted.rowcount:
                # A new checkpoint may replay legacy windows. Keep the original finalized facts.
                feature = db.execute("""
                    SELECT feature FROM activity WHERE topic = %s AND window_start = %s AND window_minutes = %s
                """, key).fetchone()[0]
                if feature.get("schema_version") != 3:
                    continue
            features.append(feature)
            if feature["detection"]["alert"]:
                alerts.append({**feature, "event_id": "activity_burst:" + feature["feature_id"],
                               "event_type": "activity_burst"})
    send(batch.sparkSession, features, "data.features")
    send(batch.sparkSession, alerts, "events.detected")
    if features:
        print(f"pyspark batch {batch_id}: {len(features)} windows and {len(alerts)} alerts", flush=True)


def aggregate(events):
    # Older cleaned records did not carry a kind for single-kind providers.
    kind = F.get_json_object("payload_json", "$.kind")
    buckets = []
    for source, kinds in KINDS.items():
        for name in kinds:
            belongs = F.col("source") == source
            if len(kinds) > 1:
                belongs = belongs & (kind == name)
            evidence = F.struct("event_id", "source", "url", F.lit(name).alias("kind"))
            buckets.extend([
                F.size(F.collect_set(F.when(belongs, F.col("event_id")))).alias(name),
                F.min(F.when(belongs, evidence)).alias(f"{name}_ref"),
            ])
    delay = F.try_to_timestamp("ingested_at").cast("long") - F.col("event_time").cast("long")
    return events.groupBy("topic", F.window("event_time", f"{WINDOW_MINUTES} minutes")).agg(
        F.max(delay).alias("max_delay"), *buckets,
    )


def rolling(events):
    """Use a separate state store for each event-time range, with one output query."""
    result = None
    for width, slide in ((5, 1), (15, 5), (60, 15)):
        window = F.window("event_time", f"{width} minutes", f"{slide} minutes")
        frame = (events.where("topic <> 'general'").groupBy("topic", window)
                 .agg(F.size(F.collect_set("event_id")).alias("events"),
                      F.size(F.collect_set("source")).alias("sources"))
                 .withColumn("minutes", F.lit(width)))
        result = frame if result is None else result.unionByName(frame)
    return result


def publish_rolling(batch, batch_id):
    rows = [(row.topic, timestamp(row.window.start), row.minutes, row.events, row.sources)
            for row in batch.toLocalIterator()]
    if not rows:
        return
    with psycopg.connect(DSN) as db:
        with db.cursor() as cursor:
            cursor.executemany("""
                INSERT INTO rolling_activity (topic, window_start, window_minutes, events, sources)
                VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING
            """, rows)
    print(f"rolling batch {batch_id}: {len(rows)} windows", flush=True)


def publish_matches(batch, batch_id):
    matches = {}
    for row in batch.toLocalIterator():
        match = describe_match(row)
        matches[match["feature_id"]] = match
    if not matches:
        return
    with psycopg.connect(DSN) as db:
        with db.cursor() as cursor:
            cursor.executemany("""
                INSERT INTO project_matches (match_id, project, anchor_time, signal_time, feature)
                VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING
            """, [(key, m["project"], m["anchor_time"], m["signal_time"], Jsonb(m))
                  for key, m in matches.items()])
    alerts = [alert for match in matches.values() if (alert := release_followup(match))]
    send(batch.sparkSession, matches.values(), "data.features")
    send(batch.sparkSession, alerts, "events.detected")
    print(f"project batch {batch_id}: {len(matches)} matches and {len(alerts)} follow-ups", flush=True)


class Progress(StreamingQueryListener):
    """Keep state-store drops distinct from delayed arrivals on the raw topic."""

    def onQueryStarted(self, event):
        pass

    def onQueryTerminated(self, event):
        pass

    def onQueryProgress(self, event):
        p = event.progress
        dropped = sum(operator.numRowsDroppedByWatermark for operator in p.stateOperators)
        if not p.numInputRows and not dropped:
            return
        try:
            with psycopg.connect(DSN, connect_timeout=3) as db:
                db.execute("""
                    INSERT INTO stream_batches
                        (query_id, batch_id, stream, started_at, watermark, input_rows, dropped_rows, duration_ms)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING
                """, (str(p.id), p.batchId, p.name, p.timestamp, p.eventTime.get("watermark"),
                      p.numInputRows, dropped, p.durationMs.get("triggerExecution")))
        except psycopg.Error as error:
            print(f"Could not record progress for {p.name}/{p.batchId}: {error}", flush=True)


def initialize():
    with psycopg.connect(DSN) as db:
        db.execute("SELECT pg_advisory_xact_lock(hashtext('devsignal.activity'))")
        db.execute("""
            CREATE TABLE IF NOT EXISTS activity (
                topic text NOT NULL, window_start timestamptz NOT NULL,
                events bigint NOT NULL, sources integer NOT NULL, feature jsonb NOT NULL,
                window_minutes integer NOT NULL,
                PRIMARY KEY (topic, window_start, window_minutes)
            )
        """)
        if not db.execute("""
            SELECT 1 FROM pg_attribute WHERE attrelid = 'activity'::regclass
                AND attname = 'window_minutes' AND NOT attisdropped
        """).fetchone():
            db.execute("""
                ALTER TABLE activity ADD COLUMN window_minutes integer NOT NULL DEFAULT 5,
                DROP CONSTRAINT activity_pkey, ADD PRIMARY KEY (topic, window_start, window_minutes)
            """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS stream_batches (
                query_id uuid NOT NULL, batch_id bigint NOT NULL, stream text NOT NULL,
                started_at timestamptz NOT NULL, watermark timestamptz, input_rows bigint NOT NULL,
                dropped_rows bigint NOT NULL, duration_ms bigint, PRIMARY KEY (query_id, batch_id)
            );
            CREATE TABLE IF NOT EXISTS project_matches (
                match_id text PRIMARY KEY, project text NOT NULL, anchor_time timestamptz NOT NULL,
                signal_time timestamptz NOT NULL, feature jsonb NOT NULL
            );
            CREATE INDEX IF NOT EXISTS project_time ON project_matches(project, signal_time);
            CREATE TABLE IF NOT EXISTS rolling_activity (
                topic text NOT NULL, window_start timestamptz NOT NULL, window_minutes integer NOT NULL,
                events bigint NOT NULL, sources integer NOT NULL,
                PRIMARY KEY (topic, window_minutes, window_start)
            );
            CREATE OR REPLACE VIEW activity_growth AS
                SELECT a.*, b.events AS previous_events,
                       round(100.0 * (a.events - b.events) / nullif(b.events, 0), 2) AS growth_pct
                FROM rolling_activity a LEFT JOIN rolling_activity b
                  ON a.topic = b.topic AND a.window_minutes = b.window_minutes
                 AND b.window_start = a.window_start - a.window_minutes * interval '1 minute'
        """)


def main():
    initialize()
    spark = (SparkSession.builder.appName("DevSignal PySpark analytics")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "true")
             .config("spark.ui.prometheus.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(Progress())
    events = (
        spark.readStream.format("kafka").option("kafka.bootstrap.servers", BROKER)
        .option("subscribe", "data.cleaned").option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 3000).load()
        .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("item"))
        .select("item.*")
        .withColumn("event_time", F.try_to_timestamp("event_time"))
        .filter(F.col("source").isin(*KINDS) & F.col("event_id").isNotNull() & F.col("event_time").isNotNull())
        .withWatermark("event_time", "30 minutes")
    )
    try:
        for name, frame, handler in (
            (f"features-{WINDOW_MINUTES}min-v2", aggregate(events), publish),
            ("rolling-v1", rolling(events), publish_rolling),
            ("project-matches-v1", project_matches(events), publish_matches),
        ):
            (frame.writeStream.queryName(name).outputMode("append")
             .option("checkpointLocation", f"/data/checkpoints/{name}")
             .trigger(processingTime="10 seconds").foreachBatch(handler).start())
        spark.streams.awaitAnyTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
