"""Read-only aggregate metrics. Scrapes never contain event IDs, titles or URLs."""
import json
import logging
import os
from datetime import datetime
from pathlib import Path
from threading import Event

import psycopg
from prometheus_client import CollectorRegistry, start_http_server
from prometheus_client.core import GaugeMetricFamily


def database_metrics(db):
    # The application can initialize its tables after monitoring starts.
    streams, investigations = db.execute(
        "SELECT to_regclass('stream_batches'), to_regclass('investigations')"
    ).fetchone()
    if streams:
        series = [
            GaugeMetricFamily("devsignal_stream_" + name, description, labels=["stream"])
            for name, description in (
                ("last_batch_timestamp_seconds", "Last nonempty batch start"),
                ("last_batch_duration_seconds", "Execution time of last active batch"),
                ("watermark_timestamp_seconds", "Last event-time watermark"),
                ("input_rows_1h", "Rows read per query in the last hour"),
                ("dropped_rows_1h", "State operator drops in the last hour"),
            )
        ]
        rows = db.execute("""
            WITH latest AS (
                SELECT DISTINCT ON (stream) stream, started_at, duration_ms, watermark
                FROM stream_batches ORDER BY stream, started_at DESC
            ), recent AS (
                SELECT stream, sum(input_rows) AS inputs, sum(dropped_rows) AS drops
                FROM stream_batches WHERE started_at >= now() - interval '1 hour' GROUP BY stream
            )
            SELECT stream, extract(epoch FROM started_at), duration_ms / 1000.0,
                   extract(epoch FROM watermark), coalesce(inputs,0), coalesce(drops,0)
            FROM latest LEFT JOIN recent USING (stream)
        """)
        for stream, *values in rows:
            for metric, value in zip(series, values):
                if value is not None:
                    metric.add_metric([stream], float(value))
        yield from series
    if investigations and db.execute("""
        SELECT 1 FROM pg_attribute
        WHERE attrelid='investigations'::regclass AND attname='decision_published_at' AND NOT attisdropped
    """).fetchone():
        pending, completed, seconds, supported, available = db.execute("""
            SELECT count(*) FILTER (WHERE decision_published_at IS NULL),
                   count(decision_published_at),
                   percentile_cont(0.95) WITHIN GROUP (
                       ORDER BY extract(epoch FROM decision_published_at-requested_at)),
                   count(*) FILTER (WHERE decision_published_at IS NOT NULL
                       AND jsonb_array_length(result->'missing_evidence_ids')=0
                       AND (critique->>'verified_evidence')::int > 0
                       AND NOT (critique->'flags' ? 'incomplete_cross_source_evidence')),
                   count(*) FILTER (WHERE analysis->'forecast'->>'status'='ready')
            FROM investigations
            WHERE requested_at >= now()-interval '24 hours' OR decision_published_at IS NULL
        """).fetchone()
        for name, help_text, value in (
            ("investigations_pending", "All requests without a published decision", pending),
            ("decisions_24h", "Published decisions for requests started in the last day", completed),
            ("decisions_supported_24h", "Published with verified references and source coverage", supported),
            ("investigation_p95_seconds_24h", "Request to decision publication, 95th percentile", seconds),
            ("forecasts_ready_24h", "Numeric forecasts on recent or still pending requests", available),
        ):
            if value is not None:
                yield GaugeMetricFamily("devsignal_" + name, help_text, value=value)
        outcomes = GaugeMetricFamily("devsignal_outcomes_24h", "Decisions grouped by policy outcome",
                                     labels=["action", "confidence"])
        for action, confidence, count in db.execute("""
            SELECT decision->>'recommended_action', decision->>'confidence', count(*)
            FROM investigations WHERE requested_at >= now()-interval '24 hours'
            AND decision_published_at IS NOT NULL GROUP BY 1,2
        """):
            outcomes.add_metric([action, confidence], count)
        yield outcomes


def evaluation_metrics(path):
    """Optional offline repository benchmark. Never mix it with live alerts."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if data["status"] != "ready":
            return
        repository = data["dataset"]["repository"]
        samples = [
            ("events", "Issue and pull request count", data["events"]),
            ("holdout_hours", "Hours in the chronological holdout", data["holdout_hours"]),
            ("holdout_end_seconds", "UTC end of the holdout", datetime.fromisoformat(data["holdout_end"]).timestamp()),
        ]
        errors = []
        for score in ("mae", "rmse"):
            metric = GaugeMetricFamily("devsignal_backtest_" + score, "Offline hourly count error",
                                       labels=["repository", "estimator"])
            for model in ("model", "baseline"):
                metric.add_metric([repository, model], float(data[model + "_" + score]))
            errors.append(metric)
        for key, help_text, value in samples:
            metric = GaugeMetricFamily("devsignal_backtest_" + key, help_text, labels=["repository"])
            metric.add_metric([repository], float(value))
            yield metric
        yield from errors
    except FileNotFoundError:
        return
    except (OSError, KeyError, TypeError, ValueError):
        logging.warning("Could not read the optional repository evaluation", exc_info=True)


class PipelineCollector:
    def collect(self):
        try:
            with psycopg.connect(os.environ["POSTGRES_DSN"], connect_timeout=2,
                                 options="-c statement_timeout=2500 -c default_transaction_read_only=on") as db:
                samples = list(database_metrics(db))
        except psycopg.Error:
            logging.exception("Pipeline metrics query failed")
            samples = None
        yield GaugeMetricFamily("devsignal_metrics_db_up", "Successful aggregate query", value=int(samples is not None))
        yield from samples or []
        yield from evaluation_metrics(Path("/evaluation/github.json"))


if __name__ == "__main__":
    registry = CollectorRegistry()
    registry.register(PipelineCollector())
    start_http_server(int(os.environ["METRICS_PORT"]), registry=registry)
    Event().wait()
