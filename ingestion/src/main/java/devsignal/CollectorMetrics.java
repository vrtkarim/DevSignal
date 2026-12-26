package devsignal;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/** Expose only aggregate counters and gauges on the internal Compose network. */
final class CollectorMetrics implements AutoCloseable {
    private static final Map<String, Counters> FEEDS = new ConcurrentHashMap<>();
    static final LongAdder delivered = new LongAdder();
    static final LongAdder deliveryErrors = new LongAdder();
    private final HttpServer server;

    static final class Counters {
        final LongAdder polls = new LongAdder();
        final LongAdder failures = new LongAdder();
        final LongAdder queued = new LongAdder();
        final LongAdder httpErrors = new LongAdder();
        volatile long lastPoll;
    }

    static Counters feed(String name) {
        return FEEDS.computeIfAbsent(name, ignored -> new Counters());
    }

    // Some adapters return partial results. Count HTTP failures at request level too.
    static void requestFailed(String host) {
        String source = switch (host) {
            case "api.github.com" -> "github";
            case "hacker-news.firebaseio.com" -> "hacker_news";
            case "api.stackexchange.com" -> "stackoverflow";
            case "huggingface.co" -> "huggingface";
            case "dev.to" -> "devto";
            case "pypi.org" -> "pypi";
            default -> "other";
        };
        feed(source).httpErrors.increment();
    }

    CollectorMetrics(Outbox outbox, List<String> names) throws IOException {
        names.forEach(CollectorMetrics::feed);
        String port = System.getenv("METRICS_PORT");
        if (port == null) {
            server = null;
            return;
        }
        server = HttpServer.create(new InetSocketAddress(Integer.parseInt(port)), 8);
        server.createContext("/metrics", exchange -> {
            try (exchange) {
                byte[] bytes;
                try {
                    bytes = render(outbox.pendingCount()).getBytes(StandardCharsets.UTF_8);
                } catch (SQLException e) {
                    exchange.sendResponseHeaders(503, -1);
                    return;
                }
                exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
    }

    static String render(long pending) {
        var text = new StringBuilder();
        text.append("devsignal_outbox_pending ").append(pending).append('\n');
        text.append("devsignal_delivered_total ").append(delivered.sum()).append('\n');
        text.append("devsignal_delivery_errors_total ").append(deliveryErrors.sum()).append('\n');
        FEEDS.forEach((source, c) -> {
            String label = "{source=\"" + source + "\"} ";
            text.append("devsignal_polls_total").append(label).append(c.polls.sum()).append('\n');
            text.append("devsignal_poll_failures_total").append(label).append(c.failures.sum()).append('\n');
            text.append("devsignal_http_errors_total").append(label).append(c.httpErrors.sum()).append('\n');
            text.append("devsignal_queued_total").append(label).append(c.queued.sum()).append('\n');
            text.append("devsignal_last_poll_timestamp_seconds").append(label).append(c.lastPoll).append('\n');
        });
        return text.toString();
    }

    @Override
    public void close() {
        if (server != null) server.stop(0);
    }
}
