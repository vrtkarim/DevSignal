import unittest
from datetime import date

from history import capture


class HistoryTests(unittest.TestCase):
    start = date(2025, 1, 1)
    end = date(2025, 1, 3)
    older = {"id": 1, "created_at": "2024-12-31T23:59:59Z"}
    first = {"id": 2, "created_at": "2025-01-01T00:00:00Z"}
    last = {"id": 3, "created_at": "2025-01-02T23:59:59Z", "pull_request": {}}
    newer = {"id": 4, "created_at": "2025-01-03T00:00:00Z"}

    def run_capture(self, pages, remaining=10):
        return capture("python/cpython", self.start, self.end, len(pages),
                       lambda _, page: (pages[page-1], True, remaining), lambda _: None)

    def test_overlap_and_boundary(self):
        result = self.run_capture([[self.newer, self.last], [self.last, self.first, self.older]])
        self.assertEqual([e["event_id"] for e in result["events"]], ["github:2", "github:3"])
        self.assertEqual(result["events"][1]["kind"], "pull_request")

    def test_incomplete_history_is_not_saved_as_zeros(self):
        with self.assertRaisesRegex(RuntimeError, "Incomplete"):
            self.run_capture([[self.last]])
        with self.assertRaisesRegex(RuntimeError, "GitHub requests"):
            self.run_capture([[self.last], [self.first]], remaining=2)

    def test_invalid_input(self):
        with self.assertRaises(ValueError):
            self.run_capture([[{"id": 0, "created_at": "2025-01-01T00:00:00Z"}]])
        with self.assertRaises(ValueError):
            capture("owner/../bad", self.start, self.end, 1)


if __name__ == "__main__":
    unittest.main()
