import unittest
from datetime import datetime, timezone

import httpx

from sources import classify, hacker_news, pypi_items, stack_overflow


class SourceTests(unittest.IsolatedAsyncioTestCase):
    def test_topics(self):
        self.assertEqual(classify("PySpark Structured Streaming", []), "spark")
        self.assertEqual(classify("A topic", ["python"]), "python")
        self.assertEqual(classify("Let it go", []), "general")

    def test_release_feed(self):
        feed = """
        <rss><channel><item><title>Example_Package 1.2</title>
        <link>https://pypi.org/project/Example_Package/1.2/</link>
        <pubDate>Tue, 22 Dec 2026 16:00:00 GMT</pubDate>
        <description>Example package</description></item></channel></rss>
        """
        [item] = list(pypi_items(feed))
        self.assertEqual(item[0], "example-package:1.2")
        self.assertEqual(item[4].astimezone(timezone.utc), datetime(2026, 12, 22, 16, tzinfo=timezone.utc))

    async def test_hacker_news_skips_known_items(self):
        def mock(request):
            if request.url.path.endswith("newstories.json"):
                return httpx.Response(200, json=[1, 2])
            self.assertEqual(request.url.path, "/v0/item/2.json")
            return httpx.Response(200, json={
                "id": 2, "title": "Kafka &amp; Spark", "time": 1797955200, "score": 7,
            })

        async with httpx.AsyncClient(transport=httpx.MockTransport(mock)) as client:
            records, _ = await hacker_news(client, lambda event_id: event_id == "hacker_news:1")
        [record] = records
        self.assertEqual(record["title"], "Kafka & Spark")
        self.assertEqual(record["payload"]["score"], 7)

    async def test_stack_overflow_backoff(self):
        response = {"items": [{
            "question_id": 1, "creation_date": 1797955200, "title": "How to build",
            "link": "https://stackoverflow.com/questions/1", "tags": ["docker"], "answer_count": 0,
        }], "backoff": 75}
        async with httpx.AsyncClient(transport=httpx.MockTransport(
            lambda _: httpx.Response(200, json=response),
        )) as client:
            records, backoff = await stack_overflow(client, lambda _: False)
        self.assertEqual(backoff, 75)
        self.assertEqual(records[0]["topic"], "docker")
