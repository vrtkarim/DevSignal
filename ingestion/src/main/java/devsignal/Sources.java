package devsignal;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Predicate;
import java.util.logging.Logger;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;
import org.jsoup.Jsoup;
import org.jsoup.parser.Parser;

final class Sources {
    private static final Logger LOG = Logger.getLogger(Sources.class.getName());
    private static final List<String> TOPICS = List.of("kubernetes", "docker", "pyspark", "spark",
            "postgresql", "javascript", "typescript", "rust", "python", "java", "kafka", "linux", "react", "go");
    private static final List<Pattern> TOPIC_WORDS = TOPICS.stream()
            .map(topic -> Pattern.compile("\\b" + topic + "\\b", Pattern.CASE_INSENSITIVE)).toList();
    private static final Pattern PACKAGE = Pattern.compile("[a-zA-Z0-9_.-]+");
    private final HttpClient http;
    private final ObjectMapper json;
    private final Executor details;
    private final String pypi;
    private final String hn;
    private final String stack;

    Sources(HttpClient http, ObjectMapper json, Executor details, String pypi, String hn, String stack) {
        this.http = http;
        this.json = json;
        this.details = details;
        this.pypi = pypi;
        this.hn = hn;
        this.stack = stack;
    }

    Poll pypi(Predicate<String> known) throws IOException, InterruptedException {
        var feed = Jsoup.parse(new String(get(pypi + "/rss/updates.xml"), StandardCharsets.UTF_8), "", Parser.xmlParser());
        var releases = new ArrayList<Release>();
        for (var item : feed.select("channel > item")) {
            var url = item.selectFirst("link");
            var date = item.selectFirst("pubDate");
            if (url == null || date == null) {
                continue;
            }
            try {
                var path = URI.create(url.text()).getPath().split("/");
                if (path.length != 4 || !"project".equals(path[1]) || !PACKAGE.matcher(path[2]).matches()) {
                    continue;
                }
                var name = path[2];
                var version = path[3];
                var id = name.replaceAll("[-_.]+", "-").toLowerCase(Locale.ROOT) + ":" + version;
                if (!known.test("pypi:" + id)) {
                    var time = ZonedDateTime.parse(date.text(), DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
                    releases.add(new Release(id, name, version, url.text(), time, item.select("description").text()));
                }
            } catch (IllegalArgumentException | DateTimeParseException e) {
                LOG.fine("skipping invalid PyPI release");
            }
            if (releases.size() == 25) {
                break;
            }
        }

        var metadata = fetchDetails(releases.stream().limit(8).map(release ->
                pypi + "/pypi/" + encode(release.name()) + "/" + encode(release.version()) + "/json").toList());
        var events = new ArrayList<Event>();
        for (int i = 0; i < releases.size(); i++) {
            var release = releases.get(i);
            var detail = i < metadata.size() ? metadata.get(i).body() : json.missingNode();
            var info = detail.path("info");
            var summary = info.path("summary").asText("");
            if (summary.isBlank()) {
                summary = release.description();
            }
            var license = info.path("license_expression").asText("");
            if (license.isBlank()) {
                license = info.path("license").asText(null);
            }
            var payload = json.createObjectNode()
                    .put("package", release.name())
                    .put("version", release.version())
                    .put("summary", summary.substring(0, Math.min(summary.length(), 1000)))
                    .put("license", license)
                    .put("requires_python", info.path("requires_python").asText(null));
            var files = payload.putArray("files");
            for (var file : detail.path("urls")) {
                if (file.path("filename").isTextual()) {
                    files.add(file.path("filename").asText());
                }
            }
            events.add(event("pypi", release.id(), release.time(), release.name() + " " + release.version(),
                    release.url(), List.of("python"), payload));
        }
        return new Poll(events, detailBackoff(metadata));
    }

    Poll hackerNews(Predicate<String> known) throws IOException, InterruptedException {
        var ids = getJson(hn + "/newstories.json");
        var urls = new ArrayList<String>();
        for (var id : ids) {
            if (id.isIntegralNumber() && !known.test("hacker_news:" + id.asText())) {
                urls.add(hn + "/item/" + id.asText() + ".json");
            }
            if (urls.size() == 25) {
                break;
            }
        }

        var stories = fetchDetails(urls);
        var events = new ArrayList<Event>();
        for (var story : stories) {
            var item = story.body();
            var title = item.path("title").asText("");
            if (title.isBlank() || item.path("dead").asBoolean() || item.path("deleted").asBoolean()
                    || !item.path("time").isIntegralNumber() || !item.path("id").isIntegralNumber()) {
                continue;
            }
            var id = item.path("id").asText();
            var discussion = "https://news.ycombinator.com/item?id=" + id;
            var payload = json.createObjectNode().put("score", item.path("score").asInt())
                    .put("comments", item.path("descendants").asInt()).put("discussion_url", discussion);
            events.add(event("hacker_news", id, Instant.ofEpochSecond(item.path("time").asLong()),
                    Parser.unescapeEntities(title, false), item.path("url").asText(discussion), List.of(), payload));
        }
        return new Poll(events, detailBackoff(stories));
    }

    Poll stackOverflow(Predicate<String> known) throws IOException, InterruptedException {
        long fromDate = Instant.now().getEpochSecond() / 600 * 600 - 14400;
        var feed = getJson(stack + "?site=stackoverflow&order=desc&sort=creation&pagesize=50&fromdate=" + fromDate);
        var events = new ArrayList<Event>();
        for (var item : feed.path("items")) {
            var id = item.path("question_id");
            var date = item.path("creation_date");
            var title = item.path("title");
            var link = item.path("link");
            if (!id.isIntegralNumber() || !date.isIntegralNumber() || !title.isTextual() || !link.isTextual()
                    || known.test("stackoverflow:" + id.asText())) {
                continue;
            }
            var tags = new ArrayList<String>();
            for (var tag : item.path("tags")) {
                if (tag.isTextual()) {
                    tags.add(tag.asText());
                }
            }
            var payload = json.createObjectNode();
            for (var field : List.of("score", "answer_count", "view_count", "is_answered")) {
                payload.set(field, item.path(field).isMissingNode() ? json.nullNode() : item.path(field));
            }
            events.add(event("stackoverflow", id.asText(), Instant.ofEpochSecond(date.asLong()),
                    Parser.unescapeEntities(title.asText(), false), link.asText(), tags, payload));
        }
        long backoff = feed.path("backoff").asLong();
        if (feed.path("quota_remaining").asInt(-1) == 0) {
            LOG.warning("Stack Exchange quota exhausted; pausing its collector");
            backoff = Math.max(backoff, 3600);
        }
        return new Poll(events, backoff);
    }

    static String classify(String title, List<String> tags) {
        var exactTags = new HashSet<String>();
        tags.forEach(tag -> exactTags.add(tag.toLowerCase(Locale.ROOT)));
        for (var topic : TOPICS) {
            if (exactTags.contains(topic)) {
                return topic.equals("pyspark") ? "spark" : topic;
            }
        }
        for (int i = 0; i < TOPICS.size(); i++) {
            var topic = TOPICS.get(i);
            if (!topic.equals("go") && TOPIC_WORDS.get(i).matcher(title).find()) {
                return topic.equals("pyspark") ? "spark" : topic;
            }
        }
        return "general";
    }

    private static Event event(String source, String id, Instant time, String title, String url,
                               List<String> tags, JsonNode payload) {
        return new Event(source + ":" + id, source, classify(title, tags), time.toString(),
                Instant.now().truncatedTo(ChronoUnit.SECONDS).toString(), title.strip(), url, tags, payload);
    }

    private List<Detail> fetchDetails(List<String> urls) throws InterruptedException {
        var requests = urls.stream()
                .map(url -> CompletableFuture.supplyAsync(() -> fetchDetail(url), details)).toList();
        var results = new ArrayList<Detail>();
        try {
            for (var request : requests) {
                results.add(request.get());
            }
        } catch (java.util.concurrent.ExecutionException e) {
            throw new IllegalStateException("could not collect source details", e.getCause());
        }
        return results;
    }

    private Detail fetchDetail(String url) {
        try {
            return new Detail(getJson(url), 0);
        } catch (IOException e) {
            LOG.warning("could not fetch detail from " + URI.create(url).getHost() + ": " + e);
            long backoff = e instanceof HttpError error ? error.retryAfter : 0;
            return new Detail(json.missingNode(), backoff);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Detail(json.missingNode(), 0);
        }
    }

    private static long detailBackoff(List<Detail> details) {
        return details.stream().mapToLong(Detail::backoff).max().orElse(0);
    }

    private JsonNode getJson(String url) throws IOException, InterruptedException {
        return json.readTree(get(url));
    }

    private byte[] get(String url) throws IOException, InterruptedException {
        var uri = URI.create(url);
        var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(12))
                .header("User-Agent", "DevSignal/1.0").GET().build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofByteArray());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new HttpError("HTTP " + response.statusCode() + " from " + uri.getHost(),
                    retryAfter(response.headers().firstValue("Retry-After").orElse("")));
        }
        if ("gzip".equalsIgnoreCase(response.headers().firstValue("Content-Encoding").orElse(""))) {
            try (var body = new GZIPInputStream(new ByteArrayInputStream(response.body()))) {
                return body.readAllBytes();
            }
        }
        return response.body();
    }

    private static long retryAfter(String value) {
        try {
            return Math.max(0, Long.parseLong(value));
        } catch (NumberFormatException e) {
            try {
                return Math.max(0, Duration.between(Instant.now(),
                        ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant()).toSeconds());
            } catch (DateTimeParseException ignored) {
                return 0;
            }
        }
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    record Poll(List<Event> events, long backoff) {
    }

    private record Release(String id, String name, String version, String url, Instant time, String description) {
    }

    private record Detail(JsonNode body, long backoff) {
    }

    static final class HttpError extends IOException {
        final long retryAfter;

        HttpError(String message, long retryAfter) {
            super(message);
            this.retryAfter = retryAfter;
        }
    }
}
