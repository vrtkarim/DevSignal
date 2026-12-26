package devsignal;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import java.util.logging.Logger;
import java.util.regex.Pattern;

final class GitHub {
    static final String DEFAULT_REPOSITORIES = "kubernetes/kubernetes:kubernetes,"
            + "microsoft/TypeScript:typescript,rust-lang/rust:rust,golang/go:go,"
            + "python/cpython:python,huggingface/transformers:machine-learning";
    private static final Logger LOG = Logger.getLogger(GitHub.class.getName());
    private static final Pattern REPOSITORY = Pattern.compile("([\\w-]+/[\\w.-]+):([a-z][a-z0-9-]*)");
    private final HttpClient http;
    private final ObjectMapper json;
    private final String api;
    private final String token;
    private final List<Repository> repositories;

    GitHub(HttpClient http, ObjectMapper json, String api, String token, String repositories) {
        this.http = http;
        this.json = json;
        this.api = api;
        this.token = token.strip();
        this.repositories = Pattern.compile(",").splitAsStream(repositories.isBlank() ? DEFAULT_REPOSITORIES : repositories)
                .map(String::strip).map(Repository::parse).distinct().toList();
    }

    long minimumPollSeconds() {
        // Leave headroom for other clients sharing the unauthenticated IP limit.
        return token.isEmpty() ? 75L * repositories.size() : 60;
    }

    Sources.Poll fetch(Predicate<String> known) throws InterruptedException {
        var events = new ArrayList<Event>();
        for (var repository : repositories) {
            try {
                var response = fetchIssues(repository.name());
                int status = response.statusCode();
                if (status != 200) CollectorMetrics.requestFailed("api.github.com");
                long backoff = backoff(response);
                if (status == 200) {
                    var items = json.readTree(Sources.body(response));
                    if (items == null || !items.isArray()) {
                        throw new IOException("expected a GitHub issue list");
                    }
                    for (var item : items) {
                        var id = item.path("id");
                        var number = item.path("number");
                        var title = item.path("title").asText("");
                        var url = item.path("html_url").asText("");
                        if (!id.isIntegralNumber() || !number.isIntegralNumber() || title.isBlank()
                                || url.isBlank() || known.test("github:" + id.asText())) {
                            continue;
                        }
                        try {
                            var time = Instant.parse(item.path("created_at").asText(""));
                            var payload = json.createObjectNode().put("repository", repository.name())
                                    .put("number", number.asInt())
                                    .put("kind", item.hasNonNull("pull_request") ? "pull_request" : "issue")
                                    .put("state", item.path("state").asText())
                                    .put("comments", item.path("comments").asInt());
                            var labels = payload.putArray("labels");
                            for (var label : item.path("labels")) {
                                if (label.path("name").isTextual()) labels.add(label.get("name"));
                            }
                            payload.set("reactions", item.path("reactions").get("total_count"));
                            events.add(Sources.event("github", id.asText(), repository.topic(), time, title, url,
                                    List.of(repository.topic()), payload));
                        } catch (DateTimeParseException e) {
                            LOG.fine("skipping GitHub activity with an invalid creation timestamp");
                        }
                    }
                } else {
                    LOG.warning("GitHub " + repository.name() + " returned HTTP " + status);
                }
                if (backoff > 0) {
                    return new Sources.Poll(events, backoff);
                }
            } catch (IOException e) {
                CollectorMetrics.requestFailed("api.github.com");
                LOG.warning("GitHub " + repository.name() + " failed: " + e.getMessage());
            }
        }
        return new Sources.Poll(events, 0);
    }

    private HttpResponse<byte[]> fetchIssues(String repository) throws IOException, InterruptedException {
        var request = Sources.request(URI.create(api + "/repos/" + repository
                + "/issues?state=all&sort=created&direction=desc&per_page=30"))
                .header("Accept", "application/vnd.github+json")
                .header("Accept-Encoding", "gzip")
                .header("X-GitHub-Api-Version", "2022-11-28");
        if (!token.isEmpty()) {
            request.header("Authorization", "Bearer " + token);
        }
        var pending = http.sendAsync(request.build(), HttpResponse.BodyHandlers.ofByteArray());
        try {
            return pending.get(20, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new HttpTimeoutException("GitHub response download timed out");
        } catch (ExecutionException e) {
            if (e.getCause() instanceof IOException failure) {
                throw failure;
            }
            throw new IOException("GitHub request failed", e.getCause());
        } finally {
            pending.cancel(true);
        }
    }

    private static long backoff(HttpResponse<?> response) {
        var headers = response.headers();
        long retryAfter = Sources.retryAfter(headers.firstValue("Retry-After").orElse(""));
        if (headers.firstValue("X-RateLimit-Remaining").orElse("").equals("0")) {
            long now = Instant.now().getEpochSecond();
            long reset = headers.firstValueAsLong("X-RateLimit-Reset").orElse(now + 60);
            return Math.max(retryAfter, Math.max(1, reset - now + 1));
        }
        return response.statusCode() == 403 || response.statusCode() == 429
                ? Math.max(60, retryAfter) : retryAfter;
    }

    private record Repository(String name, String topic) {
        private static Repository parse(String entry) {
            var match = REPOSITORY.matcher(entry);
            if (!match.matches()) {
                throw new IllegalArgumentException("GitHub repositories must use owner/repo:topic");
            }
            return new Repository(match.group(1).toLowerCase(Locale.ROOT), match.group(2));
        }
    }
}
