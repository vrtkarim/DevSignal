import unittest
from datetime import datetime, timedelta, timezone

from evaluate import evaluate_history
from forecast import EMPTY_WINDOW, HORIZON, MINIMUM_LAG, WINDOW, evaluate


class EvaluationTests(unittest.TestCase):
    start = datetime(2025, 1, 1, tzinfo=timezone.utc)

    def test_training_labels_precede_first_available_input(self):
        rows = [(1, 1, 0, 0, 0, 0, 0)] * 960
        result = evaluate(rows, self.start, MINIMUM_LAG // WINDOW, include_predictions=True)
        self.assertEqual(result["status"], "ready")
        self.assertLessEqual(result["training_end"], result["predictions"][0]["input_end"])
        self.assertEqual(result["model_rmse"], 0)
        self.assertEqual(result["baseline_rmse"], 0)
        self.assertEqual(result["model_mae"], 0)
        self.assertEqual(result["baseline_mae"], 0)
        # Changing only the final target must not change any prediction.
        rows[-1] = (3, 3, 0, 0, 0, 0, 0)
        updated = evaluate(rows, self.start, MINIMUM_LAG // WINDOW, include_predictions=True)
        self.assertGreater(updated["model_rmse"], 0)
        for first, second in zip(result["predictions"], updated["predictions"]):
            self.assertEqual(first["model"], second["model"])
            self.assertEqual(first["baseline"], second["baseline"])
            self.assertEqual(datetime.fromisoformat(first["hour_start"]) -
                             datetime.fromisoformat(first["input_end"]), MINIMUM_LAG)

    def test_sparse_history_is_unscored(self):
        for n in (0, 20, 960):
            outcome = evaluate([EMPTY_WINDOW] * n, self.start, MINIMUM_LAG // WINDOW)
            self.assertEqual(outcome["status"], "insufficient_history")
            self.assertNotIn("model_mae", outcome)

    def test_repository_counts_and_validation(self):
        events = [{"event_id": f"github:{i}", "event_time": (self.start + i * HORIZON).isoformat(),
                   "kind": "issue"} for i in range(48)]
        data = {"repository": "test/example", "source": "github", "start_utc": "2025-01-01",
                "end_utc_exclusive": "2025-01-03", "captured_at": "2025-01-04T00:00:00Z",
                "pages": 1, "schema": 1, "events": events}
        result = evaluate_history(data)
        self.assertEqual(result["events"], 48)
        self.assertEqual(result["three_minute_windows"], 960)
        self.assertEqual(result["predictions"][-1]["actual"], 1)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            evaluate_history({**data, "events": events + [events[0]]})
        with self.assertRaisesRegex(ValueError, "outside"):
            evaluate_history({**data, "start_utc": "2025-01-02"})
        with self.assertRaisesRegex(ValueError, "complete"):
            evaluate_history({**data, "captured_at": "2025-01-02T12:00:00Z"})
