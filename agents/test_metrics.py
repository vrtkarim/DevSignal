import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import psycopg

from metrics import PipelineCollector, database_metrics, evaluation_metrics


class MetricsTests(unittest.TestCase):
    def test_starting_before_table_creation(self):
        db = Mock()
        db.execute.return_value.fetchone.return_value = (None, None)
        self.assertEqual(list(database_metrics(db)), [])

    def test_unavailable_database_is_explicit(self):
        with patch.dict("os.environ", POSTGRES_DSN="test"), \
                patch("metrics.psycopg.connect", side_effect=psycopg.OperationalError("offline")), \
                self.assertLogs(level="ERROR"):
            metrics = list(PipelineCollector().collect())
        self.assertEqual(metrics[0].name, "devsignal_metrics_db_up")
        self.assertEqual(metrics[0].samples[0].value, 0)

    def test_optional_backtest_does_not_emit_false_zeros(self):
        with TemporaryDirectory() as root:
            path = Path(root) / "github.json"
            self.assertEqual(list(evaluation_metrics(path)), [])
            path.write_text('{"status":"insufficient_history"}', encoding="utf8")
            self.assertEqual(list(evaluation_metrics(path)), [])
            path.write_text("not valid JSON", encoding="utf8")
            with self.assertLogs(level="WARNING"):
                self.assertEqual(list(evaluation_metrics(path)), [])
            sample = {"status": "ready", "dataset": {"repository": "test/proj"}, "events": 20,
                      "holdout_hours": 8, "holdout_end": "2026-01-01T00:00:00+00:00",
                      "model_mae": 2.5, "baseline_mae": 3, "model_rmse": 4, "baseline_rmse": 5}
            path.write_text(json.dumps(sample), encoding="utf8")
            mae = next(metric for metric in evaluation_metrics(path) if metric.name == "devsignal_backtest_mae")
            self.assertEqual({s.labels["estimator"]: s.value for s in mae.samples},
                             {"model": 2.5, "baseline": 3})
