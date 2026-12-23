package devsignal;

import static org.junit.jupiter.api.Assertions.assertEquals;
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

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.start();
        var url = "http://127.0.0.1:" + server.getAddress().getPort();
        sources = new Sources(HttpClient.newHttpClient(), json, Runnable::run, url, url + "/v0", url + "/questions");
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
    }

    @Test
    void preservesPyPiEventIdTimeAndMetadata() throws Exception {
        response("/rss/updates.xml", """
                <rss><channel><item>
                <link>https://pypi.org/project/Example_Package/1.2/</link>
                <pubDate>Tue, 22 Dec 2026 16:00:00 GMT</pubDate>
                <description>example package</description>
                </item></channel></rss>
                """);
        response("/pypi/Example_Package/1.2/json", """
                {"info":{"license_expression":"MIT"},"urls":[{"filename":"example.whl"}]}
                """);

        var event = sources.pypi(id -> false).events().get(0);
        assertEquals("pypi:example-package:1.2", event.id());
        assertEquals("2026-12-22T16:00:00Z", event.eventTime());
        assertEquals("MIT", event.payload().path("license").asText());
        assertEquals("example.whl", event.payload().path("files").get(0).asText());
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
    void keepsPendingEventsAndDeduplicatesAcrossRestarts(@TempDir Path directory) throws Exception {
        var path = directory.resolve("observations.sqlite").toString();
        var event = new Event("pypi:example:1", "pypi", "python", "2026-12-22T16:00:00Z",
                "2026-12-22T16:00:05Z", "example 1", "https://pypi.org/project/example/1/",
                List.of("python"), json.createObjectNode());
        try (var outbox = new Outbox(path, json)) {
            assertEquals(1, outbox.enqueue(List.of(event, event)));
        }
        try (var outbox = new Outbox(path, json)) {
            assertTrue(outbox.known(event.id()));
            var pending = outbox.pending().get(0);
            assertEquals(event.id(), json.readTree(pending.body()).get("event_id").asText());
            assertEquals(event.eventTime(), json.readTree(pending.body()).get("event_time").asText());
            outbox.delivered(event.id());
            assertEquals(0, outbox.enqueue(List.of(event)));
            assertTrue(outbox.pending().isEmpty());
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
