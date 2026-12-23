import json
import os
from datetime import timezone

import psycopg
from psycopg.types.json import Jsonb
from pyspark.sql import SparkSession, functions as F

BROKER = "kafka:19092"
DSN = "postgresql://devsignal:devsignal-local@postgres:5432/devsignal"
MIN_EVENTS = int(os.getenv("ALERT_MIN_EVENTS", "8"))
SCHEMA = "event_id string, source string, topic string, event_time string, url string"


def timestamp(value):
    return value.replace(tzinfo=timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def send(spark, items, where):
    if not items:
        return
    records = [(item["topic"], json.dumps(item, ensure_ascii=False)) for item in items]
    (
        spark.createDataFrame(records, "key string, value string")
        .write.format("kafka").option("kafka.bootstrap.servers", BROKER)
        .option("kafka.enable.idempotence", "true").option("topic", where).save()
    )


def publish(batch, batch_id):
    features, alerts = [], []
    with psycopg.connect(DSN) as db:
        for row in batch.toLocalIterator():
            by_source = {name: row[name] for name in ("pypi", "hacker_news", "stackoverflow")}
            sources = sum(count > 0 for count in by_source.values())
            start = timestamp(row.window.start)
            identity = f"activity:{row.topic}:{start}"
            feature = {
                "feature_id": identity, "topic": row.topic, "window_start": start,
                "window_end": timestamp(row.window.end), "events": row.events,
                "sources": sources, "by_source": by_source,
                "evidence": [
                    row[name].asDict() for name in ("pypi_ref", "hn_ref", "stackoverflow_ref")
                    if row[name] is not None
                ],
            }
            db.execute("""
                INSERT INTO activity VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (topic, window_start) DO NOTHING
            """, (row.topic, start, row.events, sources, Jsonb(feature)))
            features.append(feature)
            if row.topic != "general" and row.events >= MIN_EVENTS and sources >= 2:
                alerts.append({**feature, "event_id": f"activity_burst:{identity}", "event_type": "activity_burst"})
    send(batch.sparkSession, features, "data.features")
    send(batch.sparkSession, alerts, "events.detected")
    if features:
        print(f"pyspark batch {batch_id}: {len(features)} windows and {len(alerts)} alerts", flush=True)


def main():
    with psycopg.connect(DSN) as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS activity (
                topic text NOT NULL, window_start timestamptz NOT NULL,
                events bigint NOT NULL, sources integer NOT NULL, feature jsonb NOT NULL,
                PRIMARY KEY (topic, window_start)
            )
        """)
    spark = (SparkSession.builder.appName("DevSignal PySpark analytics")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    events = (
        spark.readStream.format("kafka").option("kafka.bootstrap.servers", BROKER)
        .option("subscribe", "data.cleaned").option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 3000).load()
        .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("item"))
        .select("item.*")
        .withColumn("event_time", F.try_to_timestamp("event_time"))
        .filter(F.col("event_id").isNotNull() & F.col("event_time").isNotNull())
        .withWatermark("event_time", "15 minutes")
    )
    evidence = F.struct("event_id", "source", "url")
    pypi = F.col("source") == "pypi"
    hn = F.col("source") == "hacker_news"
    stack = F.col("source") == "stackoverflow"
    group = events.groupBy("topic", F.window("event_time", "5 minutes")).agg(
        F.size(F.collect_set("event_id")).alias("events"),
        F.size(F.collect_set(F.when(pypi, F.col("event_id")))).alias("pypi"),
        F.size(F.collect_set(F.when(hn, F.col("event_id")))).alias("hacker_news"),
        F.size(F.collect_set(F.when(stack, F.col("event_id")))).alias("stackoverflow"),
        F.min(F.when(pypi, evidence)).alias("pypi_ref"),
        F.min(F.when(hn, evidence)).alias("hn_ref"),
        F.min(F.when(stack, evidence)).alias("stackoverflow_ref"),
    )
    query = (group.writeStream.outputMode("append")
             .option("checkpointLocation", "/data/checkpoints/features")
             .trigger(processingTime="10 seconds").foreachBatch(publish).start())
    try:
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
