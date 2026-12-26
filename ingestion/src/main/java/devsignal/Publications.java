package devsignal;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.function.Predicate;
import java.util.logging.Logger;
import java.util.regex.Pattern;
import org.jsoup.Jsoup;
import org.jsoup.parser.Parser;

/** Capture publication time and a stable identity. Engagement is a snapshot, not another event. */
final class Publications {
    private static final Logger LOG = Logger.getLogger(Publications.class.getName());
    private static final Pattern REPOSITORY = Pattern.compile("[\\w.-]+(?:/[\\w.-]+)?");
    private static final Pattern RELEASE = Pattern.compile(
            "https://pypi\\.org/project/([\\w.-]+)/([\\w.!+%-]+)/?");
    private final HttpClient http;
    private final ObjectMapper json;
    private final String dev;
    private final String hub;
    private final String pypi;

    Publications(HttpClient http, ObjectMapper json, String dev, String hub, String pypi) {
        this.http = http;
        this.json = json;
        this.dev = dev;
        this.hub = hub;
        this.pypi = pypi;
    }

    Sources.Poll articles(Predicate<String> known) throws IOException, InterruptedException {
        var items = list(dev + "/articles/latest?per_page=100", "application/vnd.forem.api-v1+json");
        var events = new ArrayList<Event>();
        for (var item : items) {
            var id = item.path("id");
            var title = item.path("title").asText("");
            var url = item.path("url").asText("");
            var time = timestamp(item.path("published_at").asText(item.path("published_timestamp").asText("")));
            if (!id.isIntegralNumber() || id.asLong() <= 0 || title.isBlank() || !url.startsWith("https://dev.to/")
                    || time == null || known.test("devto:" + id.asText())) continue;

            var tags = Sources.tags(item.path("tag_list"));
            var payload = json.createObjectNode().put("kind", "article");
            for (var field : List.of("description", "language", "reading_time_minutes", "comments_count",
                    "public_reactions_count", "positive_reactions_count", "canonical_url")) {
                payload.set(field, item.get(field));
            }
            events.add(Sources.event("devto", id.asText(), Sources.classify(title, tags), time,
                    title, url, tags, payload));
        }
        return new Sources.Poll(events, 0);
    }

    Sources.Poll huggingFace(Predicate<String> known) throws InterruptedException {
        var events = new ArrayList<Event>();
        for (var kind : List.of("model", "dataset")) {
            try {
                events.addAll(repositories(kind, known));
            } catch (Sources.HttpError error) {
                LOG.warning(error.getMessage() + " listing " + kind + "s");
                if (error.retryAfter > 0 || error.status == 429) {
                    return new Sources.Poll(events, Math.max(60, error.retryAfter));
                }
            } catch (IOException error) {
                LOG.warning("Hugging Face " + kind + "s failed: " + error.getMessage());
            }
        }
        return new Sources.Poll(events, 0);
    }

    private List<Event> repositories(String kind, Predicate<String> known) throws IOException, InterruptedException {
        var items = list(hub + "/" + kind + "s?sort=createdAt&direction=-1&limit=100", "application/json");
        var events = new ArrayList<Event>();
        for (var item : items) {
            String repo = item.path("id").asText("");
            String uid = item.path("_id").asText("");
            String id = kind + ":" + uid;
            var time = timestamp(item.path("createdAt").asText(""));
            if (item.path("private").asBoolean() || item.path("disabled").asBoolean()
                    || uid.isBlank() || !REPOSITORY.matcher(repo).matches() || time == null
                    || known.test("huggingface:" + id)) continue;

            var tags = Sources.tags(item.path("tags"));
            var payload = json.createObjectNode().put("kind", kind).put("repository", repo);
            for (var field : List.of("downloads", "likes", "pipeline_tag", "library_name", "gated", "sha")) {
                payload.set(field, item.get(field));
            }
            tags.stream().filter(tag -> tag.startsWith("license:")).findFirst()
                    .ifPresent(tag -> payload.put("license", tag.substring("license:".length())));
            var path = kind.equals("model") ? "" : "datasets/";
            events.add(Sources.event("huggingface", id, "machine-learning", time, "New " + kind + ": " + repo,
                    "https://huggingface.co/" + path + repo, tags, payload));
        }
        return events;
    }

    Sources.Poll releases(Predicate<String> known) throws IOException, InterruptedException {
        var xml = Sources.get(http, pypi + "/rss/updates.xml", "application/rss+xml, application/xml, text/xml");
        var document = Jsoup.parse(new String(xml, StandardCharsets.UTF_8), "", Parser.xmlParser());
        var channel = document.selectFirst("rss > channel");
        if (channel == null) throw new IOException("expected a PyPI RSS channel");
        var events = new ArrayList<Event>();
        for (var item : channel.select("item")) {
            var url = item.select("link").text();
            var match = RELEASE.matcher(url);
            if (!match.matches()) continue;
            var project = match.group(1).toLowerCase(Locale.ROOT).replaceAll("[-_.]+", "-");
            var version = match.group(2);
            var id = project + ":" + version;
            if (known.test("pypi:" + id)) continue;
            try {
                var time = ZonedDateTime.parse(item.select("pubDate").text(),
                        DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
                var payload = json.createObjectNode().put("kind", "release").put("package", project)
                        .put("version", version).put("summary", item.select("description").text());
                events.add(Sources.event("pypi", id, "python", time, project + " " + version, url,
                        List.of("python", project), payload));
            } catch (DateTimeParseException e) {
                LOG.fine("Skipping a release with an invalid publication date");
            }
        }
        return new Sources.Poll(events, 0);
    }

    private JsonNode list(String url, String accept) throws IOException, InterruptedException {
        var items = json.readTree(Sources.get(http, url, accept));
        if (!items.isArray()) throw new IOException("expected an array from " + url);
        return items;
    }

    private static Instant timestamp(String value) {
        try {
            return Instant.parse(value);
        } catch (DateTimeParseException e) {
            LOG.fine("Skipping a publication with an invalid timestamp");
            return null;
        }
    }
}
