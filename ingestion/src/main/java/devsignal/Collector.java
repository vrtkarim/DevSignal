package devsignal;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.http.HttpClient;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.StringSerializer;

public final class Collector {
    private static final Logger LOG = Logger.getLogger(Collector.class.getName());
    private static final String DATABASE = "/data/observations.sqlite";
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES);

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].equals("--enqueue")) {
            var events = JSON.readValue(System.in, new TypeReference<List<Event>>() {});
            try (var outbox = new Outbox(DATABASE, JSON)) {
                LOG.info("queued " + outbox.enqueue(events) + " new events from snapshot");
            }
            return;
        }
        boolean snapshot = args.length == 1 && args[0].equals("--snapshot");
        if (args.length != 0 && !snapshot) {
            throw new IllegalArgumentException("usage: collector.jar [--snapshot | --enqueue]");
        }
        var details = Executors.newFixedThreadPool(5);
        try {
            var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(8))
                    .followRedirects(HttpClient.Redirect.NORMAL).build();
            var sources = new Sources(http, JSON, details, "https://hacker-news.firebaseio.com/v0",
                    "https://api.stackexchange.com/2.3/questions");
            var publications = new Publications(http, JSON, "https://dev.to/api",
                    "https://huggingface.co/api", "https://pypi.org");
            var githubHttp = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(8))
                    .version(HttpClient.Version.HTTP_1_1).build();
            var github = new GitHub(githubHttp, JSON, "https://api.github.com",
                    System.getenv().getOrDefault("GITHUB_TOKEN", ""),
                    System.getenv().getOrDefault("GITHUB_REPOSITORIES", ""));
            var feeds = List.of(
                    new Feed("github", interval("GITHUB_POLL_SECONDS", 60, github.minimumPollSeconds()),
                            github::fetch),
                    new Feed("hacker_news", interval("HN_POLL_SECONDS", 60, 60), sources::hackerNews),
                    new Feed("stackoverflow", interval("STACKOVERFLOW_POLL_SECONDS", 600, 300),
                            sources::stackOverflow),
                    new Feed("devto", interval("DEVTO_POLL_SECONDS", 120, 60), publications::articles),
                    new Feed("huggingface", interval("HF_POLL_SECONDS", 60, 60), publications::huggingFace),
                    new Feed("pypi", interval("PYPI_POLL_SECONDS", 120, 60), publications::releases));
            if (snapshot) {
                snapshot(feeds);
            } else {
                run(feeds);
            }
        } finally {
            details.shutdownNow();
        }
    }

    private static long interval(String name, long fallback, long minimum) {
        return Math.max(minimum, Long.parseLong(System.getenv().getOrDefault(name, Long.toString(fallback))));
    }

    private static void snapshot(List<Feed> feeds) throws IOException, InterruptedException {
        var events = new ArrayList<Event>();
        for (var feed : feeds) {
            try {
                var result = feed.source().fetch(id -> false);
                LOG.info(feed.name() + " fetched " + result.events().size() + " events");
                events.addAll(result.events());
            } catch (IOException e) {
                LOG.warning(feed.name() + " failed: " + e);
            }
        }
        if (events.isEmpty()) {
            throw new IOException("no public events were fetched");
        }
        events.sort(Comparator.comparing(event -> java.time.Instant.parse(event.eventTime())));
        JSON.writeValue(System.out, events);
    }

    private static void run(List<Feed> feeds) throws Exception {
        var config = new Properties();
        config.put("bootstrap.servers", System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"));
        config.put("client.id", "devsignal-collector");
        config.put("enable.idempotence", "true");
        config.put("acks", "all");
        config.put("request.timeout.ms", "10000");
        config.put("delivery.timeout.ms", "15000");
        config.put("max.block.ms", "15000");
        var scheduler = Executors.newScheduledThreadPool(feeds.size() + 1);
        var stop = new CountDownLatch(1);
        var finished = new CountDownLatch(1);
        var hook = new Thread(() -> {
            stop.countDown();
            try {
                finished.await(8, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "collector-shutdown");
        Runtime.getRuntime().addShutdownHook(hook);
        try (var outbox = new Outbox(DATABASE, JSON);
             var metrics = new CollectorMetrics(outbox, feeds.stream().map(Feed::name).toList());
             var producer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
            try {
                for (var feed : feeds) {
                    schedulePoll(scheduler, outbox, feed, 0);
                }
                scheduler.scheduleWithFixedDelay(() -> deliver(outbox, producer), 0, 3, TimeUnit.SECONDS);
                LOG.info("Java collector started; publishing to data.raw");
                stop.await();
            } finally {
                scheduler.shutdownNow();
                scheduler.awaitTermination(3, TimeUnit.SECONDS);
                producer.close(Duration.ofSeconds(3));
            }
        } finally {
            scheduler.shutdownNow();
            finished.countDown();
        }
    }

    private static void schedulePoll(ScheduledExecutorService scheduler, Outbox outbox, Feed feed, long delay) {
        scheduler.schedule(() -> {
            long next = feed.interval();
            var counters = CollectorMetrics.feed(feed.name());
            counters.polls.increment();
            counters.lastPoll = System.currentTimeMillis() / 1000;
            try {
                var result = feed.source().fetch(outbox::known);
                int queued = outbox.enqueue(result.events());
                counters.queued.add(queued);
                LOG.info(feed.name() + " queued " + queued + " events");
                next = Math.max(next, result.backoff());
            } catch (Sources.HttpError e) {
                counters.failures.increment();
                LOG.warning(feed.name() + " failed: " + e.getMessage());
                next = Math.max(next, e.retryAfter);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (IOException | SQLException | RuntimeException e) {
                counters.failures.increment();
                LOG.log(Level.WARNING, feed.name() + " failed", e);
            }
            if (!scheduler.isShutdown()) {
                schedulePoll(scheduler, outbox, feed, next);
            }
        }, delay, TimeUnit.SECONDS);
    }

    private static void deliver(Outbox outbox, KafkaProducer<String, String> producer) {
        try {
            for (var event : outbox.pending()) {
                producer.send(new ProducerRecord<>("data.raw", event.topic(), event.body())).get();
                outbox.delivered(event.id());
                CollectorMetrics.delivered.increment();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | SQLException | KafkaException e) {
            CollectorMetrics.deliveryErrors.increment();
            LOG.log(Level.WARNING, "Kafka delivery will retry from the outbox", e);
        }
    }

    @FunctionalInterface
    private interface Source {
        Sources.Poll fetch(Predicate<String> known) throws IOException, InterruptedException;
    }

    private record Feed(String name, long interval, Source source) {
    }
}
