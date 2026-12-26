import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

from forecast import EMPTY_WINDOW, SOURCES, WINDOW, features, forecast_activity
from review import critique, decide, publication_mix, repository_mix


class ReviewTest(unittest.TestCase):
    def setUp(self):
        start = datetime(2026, 12, 22, 12, tzinfo=timezone.utc)
        self.refs = [
            {"event_id": "huggingface:model:m", "source": "huggingface", "kind": "model"},
            {"event_id": "huggingface:dataset:d", "source": "huggingface", "kind": "dataset"},
            {"event_id": "devto:2", "source": "devto", "kind": "article"},
        ]
        self.alert = {
            "event_id": "burst:1", "topic": "machine-learning",
            "window_start": start.isoformat(), "window_end": (start + WINDOW).isoformat(),
            "events": 12, "sources": 2, "by_source": {"huggingface": 9, "devto": 3},
            "by_kind": {"model": 7, "dataset": 2, "article": 3}, "evidence": self.refs,
        }
        self.evidence = {
            "detected_event": self.alert,
            "supporting_records": [
                {**ref, "topic": self.alert["topic"], "event_time": start.isoformat(),
                 "payload": {"kind": ref["kind"]}} for ref in self.refs
            ],
            "recent_activity": [
                {"window_start": (start - i * WINDOW).isoformat(), "events": 4} for i in range(1, 12)
            ] + [self.alert],
        }
        self.analysis = {"forecast": {"status": "ready", "model_mae": 1, "baseline_mae": 2}}

    def decision(self):
        return decide(self.evidence, self.analysis, critique(self.evidence, self.analysis))

    def test_independent_providers_and_publication_share(self):
        outcome = self.decision()
        self.assertEqual(["devto", "huggingface"], outcome["critique"]["verified_sources"])
        self.assertEqual("monitor_next_hour", outcome["recommended_action"])
        self.assertEqual(0.75, publication_mix(self.alert)["share"])
        self.assertEqual(0.25, repository_mix({"by_kind": {"issue": 1, "pull_request": 3}})["issue_share"])

    def test_two_hub_kinds_cannot_replace_missing_article(self):
        self.evidence["supporting_records"].pop()
        self.assertEqual(0.2, self.decision()["confidence"])
        self.assertEqual("human_review", self.decision()["recommended_action"])

    def test_evidence_in_next_window_is_rejected(self):
        self.evidence["supporting_records"][0]["event_time"] = self.alert["window_end"]
        self.assertIn("incomplete_cross_source_evidence", self.decision()["critique"]["flags"])

    def test_cold_start_and_weak_model(self):
        self.analysis["forecast"] = {"status": "insufficient_history"}
        self.assertEqual("human_review", self.decision()["recommended_action"])
        self.analysis["forecast"] = {"status": "ready", "model_mae": 2, "baseline_mae": 1}
        self.assertIn("forecast_does_not_beat_baseline", self.decision()["critique"]["flags"])

    def test_dominant_provider(self):
        self.alert["by_source"] = {"huggingface": 11, "devto": 1}
        self.assertIn("one_source_over_90_percent", self.decision()["critique"]["flags"])

    def test_linked_release_checks_each_original_topic(self):
        refs = [{"event_id": "pypi:r", "source": "pypi", "topic": "python", "kind": "release"},
                {"event_id": "github:i", "source": "github", "topic": "machine-learning", "kind": "issue"}]
        self.alert.update(event_type="release_followup", project="transformers", delay_seconds=0,
                          topic="python", events=2, by_source={"pypi": 1, "github": 1}, evidence=refs)
        self.evidence["supporting_records"] = [
            {**ref, "event_time": self.alert["window_start"], "payload": {"kind": ref["kind"]}}
            for ref in refs
        ]
        decision = self.decision()
        self.assertEqual(["release_impact_unverified"], decision["critique"]["flags"])
        self.assertEqual("human_review", decision["recommended_action"])
        self.evidence["supporting_records"][1]["topic"] = "rust"
        self.assertIn("incomplete_cross_source_evidence", self.decision()["critique"]["flags"])


class ForecastTest(unittest.TestCase):
    def test_windows_include_every_provider(self):
        self.assertEqual(7, len(EMPTY_WINDOW))
        self.assertEqual((0,) * (len(SOURCES) + 1), EMPTY_WINDOW)
        row = (6, 0, 0, 0, 1, 2, 3)
        self.assertEqual([6, 0, 0, 0, 1, 2, 3, 6], features([EMPTY_WINDOW, row]))

    def test_fit_mixed_legacy_and_new_history(self):
        now = datetime(2026, 12, 22, 12, tzinfo=timezone.utc)
        first = now - timedelta(days=2)
        rows = [(first + i * WINDOW, 1, {"github" if i < 400 else "devto": 1}) for i in range(950)]
        db = Mock()
        db.execute.side_effect = [Mock(fetchone=lambda: (first, rows[-1][0])), rows]
        forecast = forecast_activity(db, "python", now)
        self.assertEqual("ready", forecast["status"])
        self.assertEqual(20, forecast["expected_events"])
        self.assertEqual(20, forecast["baseline_expected_events"])


if __name__ == "__main__":
    unittest.main()
