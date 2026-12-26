"""Exercise the actual Spark aggregation with duplicates and a UTC window boundary."""
import json
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F

from analytics import SCHEMA, aggregate, rolling, summarize
from detection import detect
from projects import describe_match, project_matches, release_followup


def event(source, kind, identifier, second):
    return (f"{source}:{identifier}", source, "machine-learning", f"2026-12-22T12:{second}Z",
            "2026-12-22T12:04:00Z", "https://example.org", json.dumps({"kind": kind}), [])


def check_detection():
    history = [{"events": 5, "by_source": {"devto": i % 3, "github": 5 - i % 3}} for i in range(20)]
    feature = {"events": 15, "by_source": {"devto": 7, "github": 8}, "sources": 2}
    result = detect(feature, history, 8, 3)
    assert result["alert"] and result["mad"] == 0 and result["score"] > 3
    assert result["source_correlations"][0]["pearson_r"] == -1
    assert not detect({**feature, "events": 8}, history, 8, 3)["alert"]
    assert not detect({**feature, "sources": 1}, history, 8, 3)["alert"]
    assert detect(feature, history[:4], 8, 3)["score"] is None
    assert not detect(feature, [{"events": 2, "by_source": {}}] * 10, 8, 3)["source_correlations"]


def check_projects(spark):
    def row(source, kind, identifier, time, tags=None, **payload):
        return (f"{source}:{identifier}", source, "python", f"2026-12-22T{time}Z",
                "2026-12-22T13:04:00Z", "https://example.org", json.dumps({"kind": kind, **payload}), tags or [])

    rows = [
        row("pypi", "release", "r", "12:00:00", package="transformers"),
        row("github", "issue", "before", "11:59:59", repository="huggingface/transformers"),
        row("github", "issue", "now", "12:00:00", repository="HuggingFace/Transformers"),
        row("github", "issue", "end", "13:00:00", repository="huggingface/transformers"),
        row("github", "issue", "wrong", "12:20:00", repository="python/cpython"),
        row("stackoverflow", "question", "tagged", "12:59:59", ["Transformers", "transformers"]),
        row("devto", "article", "broad", "12:10:00", ["python", "ai"]),
    ]
    events = spark.createDataFrame(rows, SCHEMA).withColumn("event_time", F.to_timestamp("event_time"))
    matches = [describe_match(row) for row in project_matches(events).collect()]
    followups = [m for m in matches if release_followup(m)]
    assert sorted(m["delay_seconds"] for m in followups) == [0, 3599]
    assert len({m["feature_id"] for m in matches}) == len(matches)
    assert all(m["project"] == "transformers" for m in matches)
    assert all(m["evidence"][1]["event_id"] != "devto:broad" for m in matches)

    # A signal can arrive before its release. Use two real microbatches so a
    # stateless join inside foreachBatch cannot accidentally pass this check.
    with TemporaryDirectory() as root:
        source = Path(root) / "source"
        source.mkdir()
        schema = events.schema.fieldNames()
        stream = (spark.readStream.schema(SCHEMA).json(str(source))
                  .withColumn("event_time", F.to_timestamp("event_time"))
                  .withWatermark("event_time", "30 minutes"))
        query = (project_matches(stream).writeStream.format("memory").queryName("matches_test")
                 .option("checkpointLocation", str(Path(root) / "checkpoint")).start())
        try:
            issue = row("github", "issue", "reordered", "12:04:00", repository="huggingface/transformers")
            for i, item in enumerate([issue, rows[0]]):
                (source / f"{i}.json").write_text(json.dumps(dict(zip(schema, item))), encoding="utf-8")
                query.processAllAvailable()
            match, = spark.table("matches_test").collect()
            assert describe_match(match)["delay_seconds"] == 240
        finally:
            query.stop()
            spark.catalog.dropTempView("matches_test")


if __name__ == "__main__":
    check_detection()
    spark = (SparkSession.builder.appName("DevSignal aggregation tests")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        model = event("huggingface", "model", "model:m", "00:00")
        events = spark.createDataFrame([
            model, model, event("huggingface", "dataset", "dataset:d", "02:59"),
            event("devto", "article", "42", "03:00"),
            event("hacker_news", None, "43", "04:00"),
            event("github", "pull_request", "44", "04:00"),
        ], SCHEMA).withColumn("event_time", F.to_timestamp("event_time"))
        first, second = [summarize(row) for row in aggregate(events).orderBy("window").collect()]
        assert first["events"] == 2 and first["sources"] == 1
        assert first["by_kind"]["dataset"] == first["by_kind"]["model"] == 1
        assert first["max_ingestion_delay_seconds"] == 240
        assert first["window_end"] == second["window_start"] == "2026-12-22T12:03:00Z"
        assert second["events"] == second["sources"] == 3
        assert {ref["kind"] for ref in second["evidence"]} == {"story", "article", "pull_request"}
        ends = {row.minutes: row for row in rolling(events).collect()
                if row.window.start == datetime(2026, 12, 22, 12)}
        assert sorted(ends) == [5, 15, 60]
        assert all(row.events == 5 and row.sources == 4 for row in ends.values())
        check_projects(spark)
        print("Spark window, join and detection checks passed")
    finally:
        spark.stop()
