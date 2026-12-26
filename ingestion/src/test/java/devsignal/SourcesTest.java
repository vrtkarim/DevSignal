package devsignal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SourcesTest {
    private final ObjectMapper json = new ObjectMapper();
    private HttpServer server;
    private Sources sources;
    private Publications publications;
    private String url;

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.start();
        url = "http://127.0.0.1:" + server.getAddress().getPort();
        sources = new Sources(HttpClient.newHttpClient(), json, Runnable::run, url + "/v0", url + "/questions");
        publications = new Publications(HttpClient.newHttpClient(), json, url, url, url);
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    @Test
    void classifiesByTagsBeforeTitle() {
        assertEquals("spark", Sources.classify("PySpark Structured Streaming", List.of()));
        assertEquals("python", Sources.classify("How to use Docker", List.of("python")));
        assertEquals("general", Sources.classify("Let it go", List.of()));
        assertEquals("machine-learning", Sources.classify("LLMs in practice", List.of()));
        assertEquals("machine-learning", Sources.classify("Serving models", List.of("MachineLearning")));
        assertEquals("go", Sources.classify("Golang tips", List.of()));
    }

    @Test
    void devUsesPublicationTimeAndPreservesMissingMetrics() throws Exception {
        response("/articles/latest", """
                [{"id":41,"title":"Replayed","url":"https://dev.to/x/y","published_at":"2026-12-22T12:00:00Z"},
                 {"id":42,"title":"Bad time","url":"https://dev.to/x/z","published_at":"later"},
                 {"id":43,"title":"New post","url":"https://dev.to/x/p","created_at":"2026-12-20T12:00:00Z",
                  "published_timestamp":"2026-12-22T12:00:00Z","tag_list":["ai",null,"ai","  "],
                  "reading_time_minutes":5,"public_reactions_count":17}]
                """);
        var events = publications.articles("devto:41"::equals).events();
        assertEquals(1, events.size());
        var event = events.get(0);
        assertEquals("devto:43", event.id());
        assertEquals("2026-12-22T12:00:00Z", event.eventTime());
        assertEquals("machine-learning", event.topic());
        assertEquals(List.of("ai"), event.tags());
        assertEquals(17, event.payload().get("public_reactions_count").asInt());
        assertTrue(event.payload().get("comments_count").isNull());
    }

    @Test
    void invalidResponseIsNotTreatedAsAnEmptyFeed() {
        response("/articles/latest", "{\"error\":\"temporarily down\"}");
        response("/rss/updates.xml", "<html>try later</html>");
        assertThrows(IOException.class, () -> publications.articles(id -> false));
        assertThrows(IOException.class, () -> publications.releases(id -> false));
    }

    @Test
    void distinguishesHubKindsButCountsOneProvider() throws Exception {
        response("/models", """
                [{"id":"org/repo","_id":"a","createdAt":"2026-12-22T12:00:00Z","tags":["license:mit"],
                  "pipeline_tag":"text-generation","downloads":102,"likes":4},
                 {"id":"org/secret","_id":"b","private":true,"createdAt":"2026-12-22T12:00:00Z"},
                 {"id":"org/bad","_id":"c","createdAt":"unavailable"}]
                """);
        response("/datasets", """
                [{"id":"org/repo","_id":"a","createdAt":"2026-12-22T12:01:00Z"}]
                """);
        var events = publications.huggingFace(id -> false).events();
        assertEquals(2, events.size());
        assertEquals("huggingface:model:a", events.get(0).id());
        assertEquals("mit", events.get(0).payload().path("license").asText());
        assertEquals(102, events.get(0).payload().path("downloads").asInt());
        assertEquals(events.get(0).source(), events.get(1).source());
        assertEquals("huggingface:dataset:a", events.get(1).id());
        assertEquals("https://huggingface.co/datasets/org/repo", events.get(1).url());
        assertEquals(1, publications.huggingFace("huggingface:model:a"::equals).events().size());
    }

    @Test
    void hubKeepsPartialResultsAndHonorsProviderBackoff() throws Exception {
        response("/models", """
                [{"id":"org/model","_id":"a","createdAt":"2026-12-22T12:00:00Z"}]
                """);
        server.createContext("/datasets", request -> {
            try (request) {
                request.getResponseHeaders().set("Retry-After", "350");
                request.sendResponseHeaders(429, -1);
            }
        });
        var poll = publications.huggingFace(id -> false);
        assertEquals(350, poll.backoff());
        assertEquals("huggingface:model:a", poll.events().get(0).id());
    }

    @Test
    void pypiNormalizesProjectIdentityAndSkipsBadRows() throws Exception {
        response("/rss/updates.xml", """
                <rss><channel>
                <item><link>https://pypi.org/project/Demo.Lib/1.1/</link>
                  <pubDate>Tue, 22 Dec 2026 16:00:00 GMT</pubDate><description>A &amp; B</description></item>
                <item><link>https://pypi.org/project/demo_lib/1.0/</link>
                  <pubDate>Tue, 22 Dec 2026 15:00:00 GMT</pubDate></item>
                <item><link>https://pypi.org/project/demo-lib/1.2/</link><pubDate>bad</pubDate></item>
                <item><link>https://example.com/project/demo/1/</link>
                  <pubDate>Tue, 22 Dec 2026 16:00:00 GMT</pubDate></item>
                </channel></rss>
                """);
        var events = publications.releases("pypi:demo-lib:1.0"::equals).events();
        assertEquals(1, events.size());
        var event = events.get(0);
        assertEquals("pypi:demo-lib:1.1", event.id());
        assertEquals("2026-12-22T16:00:00Z", event.eventTime());
        assertEquals("python", event.topic());
        assertEquals("A & B", event.payload().path("summary").asText());
    }

    @Test
    void collectsGitHubIssuesAndPullRequestsAcrossTopics() throws Exception {
        response("/repos/rust-lang/rust/issues", """
                [{"id":101,"number":11,"title":"Compiler diagnostic","state":"open","comments":2,
                  "created_at":"2026-12-22T16:00:00Z","html_url":"https://github.com/rust-lang/rust/issues/11"}]
                """);
        response("/repos/golang/go/issues", """
                [{"id":202,"number":22,"title":"Improve formatting","created_at":"2026-12-22T16:02:00Z",
                  "html_url":"https://github.com/golang/go/pull/22","pull_request":{}},
                 {"id":203,"number":23,"title":"Already seen","created_at":"2026-12-22T16:01:00Z",
                  "html_url":"https://github.com/golang/go/issues/23"}]
                """);

        var github = new GitHub(HttpClient.newHttpClient(), json, url, "", "rust-lang/rust:rust,golang/go:go");
        var events = github.fetch("github:203"::equals).events();
        assertEquals(2, events.size());
        var issue = events.get(0);
        assertEquals("github:101", issue.id());
        assertEquals("2026-12-22T16:00:00Z", issue.eventTime());
        assertEquals("rust", issue.topic());
        assertEquals("issue", issue.payload().path("kind").asText());
        assertEquals("go", events.get(1).topic());
        assertEquals("pull_request", events.get(1).payload().path("kind").asText());
    }

    @Test
    void respectsGitHubRateLimitAndUsesConfiguredToken() throws Exception {
        server.createContext("/repos/rust-lang/rust/issues", request -> {
            try (request) {
                if ("Bearer test-token".equals(request.getRequestHeaders().getFirst("Authorization"))) {
                    request.getResponseHeaders().set("Retry-After", "90");
                    request.sendResponseHeaders(429, -1);
                } else {
                    request.sendResponseHeaders(401, -1);
                }
            }
        });
        response("/repos/golang/go/issues", """
                [{"id":202,"number":22,"title":"Must wait","created_at":"2026-12-22T16:02:00Z",
                  "html_url":"https://github.com/golang/go/issues/22"}]
                """);
        var github = new GitHub(HttpClient.newHttpClient(), json, url, "test-token", "rust-lang/rust:rust,golang/go:go");
        var poll = github.fetch(id -> false);
        assertEquals(90, poll.backoff());
        assertTrue(poll.events().isEmpty());
    }

    @Test
    void skipsKnownHackerNewsItemsAndDecodesTitle() throws Exception {
        response("/v0/newstories.json", "[1,2]");
        response("/v0/item/1.json", "{\"id\":1,\"title\":\"Already collected\",\"time\":1797955200}");
        response("/v0/item/2.json", """
                {"id":2,"title":"Kafka &amp; Spark","time":1797955200,"score":7}
                """);
        var events = sources.hackerNews("hacker_news:1"::equals).events();
        assertEquals(1, events.size());
        assertEquals("Kafka & Spark", events.get(0).title());
        assertEquals(7, events.get(0).payload().path("score").asInt());
    }

    @Test
    void preservesStackExchangeBackoffAndTags() throws Exception {
        response("/questions", """
                {"items":[{"question_id":1,"creation_date":1797955200,"title":"How to build",
                  "link":"https://stackoverflow.com/questions/1","tags":["docker"],"answer_count":0}],"backoff":75}
                """);
        var poll = sources.stackOverflow(id -> false);
        assertEquals(75, poll.backoff());
        assertEquals("docker", poll.events().get(0).topic());
    }

    @Test
    void metricsKeepBoundedLabelsAndCountFailedRequests() {
        var counters = CollectorMetrics.feed("github");
        long before = counters.httpErrors.sum();
        CollectorMetrics.requestFailed("api.github.com");
        CollectorMetrics.requestFailed("unknown-provider.test");
        String metrics = CollectorMetrics.render(7);
        assertTrue(metrics.contains("devsignal_outbox_pending 7\n"));
        assertTrue(metrics.contains("devsignal_http_errors_total{source=\"github\"} " + (before + 1) + "\n"));
        assertTrue(metrics.contains("devsignal_http_errors_total{source=\"other\"} "));
        assertTrue(!metrics.contains("unknown-provider.test"));
    }

    @Test
    void keepsPendingEventsAndDeduplicatesAcrossRestarts(@TempDir Path directory) throws Exception {
        var path = directory.resolve("observations.sqlite").toString();
        var event = new Event("github:101", "github", "rust", "2026-12-22T16:00:00Z",
                "2026-12-22T16:00:05Z", "Compiler diagnostic", "https://github.com/rust-lang/rust/issues/11",
                List.of("rust"), json.createObjectNode());
        try (var outbox = new Outbox(path, json)) {
            assertEquals(1, outbox.enqueue(List.of(event, event)));
            assertEquals(1, outbox.pendingCount());
        }
        try (var outbox = new Outbox(path, json)) {
            assertTrue(outbox.known(event.id()));
            var pending = outbox.pending().get(0);
            assertEquals(event.id(), json.readTree(pending.body()).get("event_id").asText());
            assertEquals(event.eventTime(), json.readTree(pending.body()).get("event_time").asText());
            outbox.delivered(event.id());
            assertEquals(0, outbox.enqueue(List.of(event)));
            assertTrue(outbox.pending().isEmpty());
            assertEquals(0, outbox.pendingCount());
        }
    }

    private void response(String path, String content) {
        server.createContext(path, request -> {
            byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
            try (request) {
                request.sendResponseHeaders(200, bytes.length);
                request.getResponseBody().write(bytes);
            }
        });
    }
}
