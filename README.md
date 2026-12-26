# DevSignal

DevSignal tracks developer activity across six public sources. It connects software releases, model and dataset creation, repository work, technical questions and community posts. A three-minute window with activity from multiple providers can trigger an investigation. Each recommendation links back to the events and the checks behind it.

## Data sources

| Source | Default poll interval | Captured fields |
| --- | --- | --- |
| [GitHub REST API](https://docs.github.com/en/rest/issues/issues#list-repository-issues) | 7 min 30 sec without a token for the default list, 60 sec with one | Issues and pull requests with repository, number, state, labels, reactions and comments |
| [Hacker News API](https://github.com/HackerNews/API) | 60 seconds | New stories, titles, URLs, scores, and comment counts at capture |
| [Stack Exchange API](https://api.stackexchange.com/docs/questions) | 10 minutes | Recent Stack Overflow questions, tags, answers, views, and scores |
| [DEV / Forem API](https://developers.forem.com/api/v1) | 2 minutes | Latest articles with tags, language, summary, reading time, reactions, comments and canonical link |
| [Hugging Face Hub API](https://huggingface.co/docs/hub/en/api) | 60 seconds | New public model and dataset repositories with creation time, tags, downloads, likes, task, library, license and revision when available |
| [PyPI release feed](https://docs.pypi.org/api/feeds/#latest-updates-feed) | 2 minutes | Package releases with normalized project name, version, summary, publication time and project link |

No API keys are required. GitHub defaults to Kubernetes, TypeScript, Rust, Go, CPython and Transformers. Set `GITHUB_REPOSITORIES` in `.env` to a comma-separated list in `owner/repo:topic` format. `GITHUB_TOKEN` accepts an optional personal access token. Without a token, the minimum interval is 75 seconds per configured repository to leave headroom under [GitHub's public rate limit](https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api). See [.env.example](.env.example) for all polling intervals.

The collector records each publication once. Scores, likes and downloads describe the first observation. Missing optional metadata can be null. Latest-page polling is a sample. Fast-moving feeds, caching, long outages and the 100-item limits for DEV and each Hub endpoint can leave gaps. The collector never downloads packages, model files or dataset contents.

## Explore a snapshot without Kafka

With JDK 17+, Maven 3.9+ and Python 3, run these commands from the repository root in Bash or PowerShell 7.4+.

```sh
mvn -f ingestion/pom.xml verify
java -jar ingestion/target/collector.jar --snapshot > ingestion/target/snapshot.json
python tools/report.py ingestion/target/snapshot.json
```

Open `output/devsignal.html` locally. The self-contained report shows coverage, recent activity and searchable metadata. Select a source bar to filter records or expand a title to inspect the payload. Pass several JSON files in capture order to merge snapshots by event ID. The report uses the hour before the last capture. Its counts include recent and unclassified events while the database contains finalized, classified windows.

## Pipeline

```text
GitHub / Hacker News / Stack Overflow / DEV / Hugging Face / PyPI
             |
       Java collector
             |
       Kafka data.raw ---> Parquet raw archive
             |
         Java Spark
       parse, validate, deduplicate ---> data.deadletter / data.late
             |
       Kafka data.cleaned ---> Parquet clean archive
             |
          PySpark
       event-time windows, project joins, anomaly scores
             |
       Kafka data.features / events.detected + PostgreSQL
             |
          Observer
             |
       Kafka agents.requests
             |
       Investigator <--- PostgreSQL activity and Parquet clean archive
             |
       Kafka agents.results + PostgreSQL investigations
             |
       Analytics <--- PostgreSQL activity history
             |
       Kafka agents.results + PostgreSQL forecast
             |
       Critic ---> Kafka agents.results + PostgreSQL evidence checks
             |
       Decision ---> Kafka decisions + PostgreSQL recommendations
```

The Java collector stores events in SQLite before publishing them with the Kafka Java client. It marks each event as delivered after Kafka acknowledges it. Provider-specific IDs survive retries. PyPI uses normalized project and version, and Hub IDs include the repository kind. The collector schedules feeds independently and respects HTTP retry delays. The two Hub requests share a cooldown. The SQLite outbox retains delivered IDs and payloads for replay protection, so plan for disk growth on long runs.

Java Spark validates the envelope, timestamps, source and Kafka key, keeps source offsets and deduplicates on event ID with a two-hour ingestion watermark. PySpark uses three-minute UTC windows and a **30-minute event-time watermark** to accommodate delayed feeds. Newer events advance the watermark. Without fresh input the latest windows stay open. Very late events can remain in Parquet without entering finalized summaries.

### Project matches and anomaly detection

**Project matches.** A stateful Spark join matches a PyPI release or GitHub issue or pull request with another provider's event in the following hour. The start is inclusive and the end is exclusive. [The project mapping](spark/projects.py) connects package names, repositories, exact DEV and Stack Overflow tags, Hub library names and GitHub links on Hacker News. Both sides use watermarks, so a later publication can arrive first. Broad topic labels alone never produce a project match.

Each matched pair goes to `project_matches` and Kafka `data.features`. One event can have multiple matches. A PyPI release followed by a matching GitHub issue or Stack Overflow question triggers a `release_followup` investigation. The original topics can differ. The investigator retrieves both records and the decision requests human review because an affected version has yet to be established. This immediate signal runs separately from volume detection.

**Activity bursts.** Schema v3 retains the three-minute provider and event-type counts, maximum ingestion delay and one reference per kind. Models and datasets share one Hub provider. The initial gate requires at least `ALERT_MIN_EVENTS` (default 8) across two or more providers. For each classified topic, the [detector](spark/detection.py) compares the count with the preceding hour of finalized, nonempty three-minute windows. The current observation is excluded.

- With at least ten prior windows, a candidate must also reach `ANOMALY_THRESHOLD` (default 3). The score is `(events - median) / max(1, sqrt(median), 1.4826 * MAD)`. MAD is the median absolute deviation. The denominator stays positive even when every prior count is identical.
- With fewer than ten observations the count gate still admits candidates, marked `insufficient_history` with a null score. A missing window may be a coverage gap. The detector does not fill those gaps with zeros.
- The feature includes Pearson correlations for provider pairs with at least ten shared observations and variation on both sides. Correlation describes co-movement and cannot establish causality.

**Sliding windows.** Spark computes distinct counts for 5, 15 and 60 minutes, sliding by 1, 5 and 15 minutes respectively. PostgreSQL stores these in `rolling_activity`. The `activity_growth` view compares each count to the immediately preceding **non-overlapping** period of the same length. Missing or zero denominators give null growth. Different feeds have different coverage, so a spike can reflect a backfill.

**Quality and replay.** Invalid records go to `data.deadletter` with a reason, original Kafka partition and offset, and base64 input for bodies up to 32 KiB. The raw Parquet archive retains full records. Valid events with ingestion delay above 30 minutes also produce a `data.late` notice and continue to normalization. A delayed publication may still be accepted during backfill. `stream_batches` records actual PySpark watermark drops per operator group and query batch. One record can affect several sliding windows, so drop counts are not unique event counts.

The original three-minute state checkpoint stays compatible. New queries replay retained records into separate checkpoints. Existing finalized activity rows remain unchanged. Kafka delivery can repeat after a failure. Use `feature_id`, `event_id`, `(event_id, agent)` for agent results, and the raw partition and offset for quality messages to identify repeats.

### Investigation workflow

The Observer stores one request per detected `event_id` in PostgreSQL and publishes it to `agents.requests` using that ID as the Kafka key. The Investigator reads the prior hour of activity for the same technology and window size plus the alert window from PostgreSQL. It resolves the alert's event IDs against committed Parquet batches, records any missing references, and stores and publishes the evidence to `agents.results`. An input replay reuses the persisted request and result. A crash between Kafka acknowledgement and recording publication in PostgreSQL can cause a repeat Kafka message with the same key.

The Analytics agent consumes Investigator results and trains a per-topic Poisson regression on up to 14 days of finalized three-minute counts. It forecasts the next full hour from the next three-minute boundary, using recent counts and the source breakdown. Missing windows within the history represent zero collected events. Training and forecasting use the same observation lag to account for window finalization. The agent compares mean absolute error with a baseline that repeats the last observed hourly count on a chronological holdout, then refits on the available completed examples.

A numeric forecast requires 24 training hours, six holdout hours, and activity in at least five training hours. The agent reports `insufficient_history` when the data is stale or falls short of those thresholds. A forecast includes the model version, horizon, sample sizes, and both errors. The agent stores the result on the investigation and publishes it to `agents.results` with `agent: analytics` and the same `event_id`.

Analytics also selects publication and repository breakdowns when those event kinds are present. The Critic checks evidence identity, topic, time, source coverage, totals, source concentration, recent median activity and holdout performance. The Decision agent sends a recommendation to `decisions`. A score of 0.2 indicates missing evidence or inconsistent counts, 0.5 indicates another failed check and 0.9 indicates that all checks passed. These policy scores have no probability calibration. Only a score of 0.9 recommends monitoring the next hour. Other cases require human review. No external actions are automated.

## Run on WSL

Use Docker with Compose, GNU Make and an Ubuntu WSL terminal.

```sh
make test
make up
make ps
make data
make trends
make matches
make anomalies
make quality
make investigations
make decisions
make health
```

The initial build resolves dependencies. Later runs of `make up` reuse locally built images. Run `make build` after changing application source code. `make logs` follows the applications. `make read TOPIC=events.detected` shows alerts, `make read TOPIC=agents.requests` shows requests, and `make read TOPIC=agents.results` shows evidence and forecasts. `make investigations` summarizes the forecast status and next-hour count for each investigation. Press Ctrl+C to stop following logs or messages. `make archive` lists the Parquet directories. `make down` stops the services and retains their data volumes.

For an offline rebuild on a machine that already has the optional Maven cache image and `output/java-collector-build/compose.cache.yaml`, use `make test COMPOSE="docker compose -f compose.yaml -f output/java-collector-build/compose.cache.yaml"`. New installations need internet access for the first build.

If the collector logs API connection errors, check WSL internet access. For a project checked out on a Windows drive, run `make collect-host` from WSL to fetch one batch with Windows Java 17+, queue it for the collector and write `output/latest.json` and `output/latest.html` using Python 3. Export `GITHUB_REPOSITORIES` or `GITHUB_TOKEN` in WSL to pass those settings to the Windows snapshot. The host fallback runs once. Follow the configured API intervals before repeating it.

Kafka binds to the WSL host on `127.0.0.1:29092`. Compose services use `kafka:19092`. PostgreSQL uses development credentials on the Compose network.

## Historical data and forecast evaluation

To reproduce the repository benchmark with the bundled seven-day sample, run
`make evaluate HISTORY_DIR=examples/cpython-week`. The evaluation needs the agent image
and Docker. It runs without starting Kafka, Spark or PostgreSQL. For a fresh sample, run:

```sh
make history HISTORY_REPO=python/cpython HISTORY_DAYS=7
make evaluate
```

`tools/history.py` paginates the public [GitHub issues API](https://docs.github.com/en/rest/issues/issues#list-repository-issues)
in descending creation order. Each item is a new issue or pull request. The snapshot stores
only numeric item identity, creation time, kind and dataset provenance. It covers whole UTC days,
ending at midnight today or at `HISTORY_END=YYYY-MM-DD` (exclusive). The default path is
`output/history/github.json`. The tool stops on low quota, invalid pages or a page cap reached
before the start. Run `python3 tools/history.py --help` to change the cap. The last complete
snapshot remains intact on failure. Pagination is a point-in-time sample of public items.

The backfill stays outside the live outbox, Kafka and production activity tables. The offline
target is new issues and pull requests per hour for **one repository**. Live forecasts instead
cover all tracked providers for a technology. Do not use these errors to claim live accuracy.

Both paths share feature construction, standardization, Poisson regression, a chronological
holdout and a persistence baseline. Offline evaluation assigns zero to three-minute intervals
without creations within the captured range. Each test hour uses the preceding observable
hour of counts with a 33-minute gap. The newest 20% of complete hourly examples (at least
six) are held out. Training labels stop before the first test input cutoff. Later predictions
can use already observed test-period counts, but the fitted model stays fixed. Insufficient
training data returns `insufficient_history` without error estimates.

The bundled sample covers 19–25 December 2026 UTC, with 135 issues and 440 pull requests
from CPython. It yielded 132 training hours and 33 test hours. Lower error is better.

| Estimator | Mean absolute error (events/hour) | Root mean squared error (events/hour) |
| --- | ---: | ---: |
| Poisson regression | 2.653 | 3.340 |
| Last observable hour | 3.515 | 4.526 |

Each successful evaluation replaces `output/evaluation/github.json` with the summary,
input cutoffs, predictions and actual counts. Grafana shows the last scored run's errors
on the Decisions dashboard after the next scrape. An unscored run clears those readings.

## Monitoring

Run `make build` once after upgrading, then `make up` and `make monitoring-check` from WSL.
Use `make monitoring` to start just the monitoring services alongside an existing pipeline.
The check validates Prometheus rules, waits for the 12 scrape targets, queries the Grafana
data source and executes every dashboard expression. Allow a few minutes on a cold start.

- [Streaming](http://localhost:3000/d/devsignal-streaming) shows Kafka throughput and worker lag,
  Spark timings, watermark age, storage memory and database health.
- [Ingestion and quality](http://localhost:3000/d/devsignal-quality) compares per-feed requests,
  errors, queued records, dead letters, late notices and operator drops.
- [Agent execution](http://localhost:3000/d/devsignal-agents) covers handler latency, restarts,
  tool invocations and outstanding work.
- [Decision quality](http://localhost:3000/d/devsignal-decisions) covers evidence, policy levels,
  recommendations and forecast availability. Accuracy requires independently labeled outcomes.

Grafana provides anonymous read-only access on loopback. Change dashboards under
`monitoring/grafana/dashboards`. [Prometheus](http://localhost:9090/targets) scrapes every 15 seconds
and retains 15 days of metrics. [Alert rules](http://localhost:9090/alerts) run locally without
external notifications. After editing the scrape configuration or rules run
`docker compose restart prometheus`. Set `GRAFANA_PORT` or `PROMETHEUS_PORT` in `.env` for port conflicts.
Both UIs are intended for local development. Keep the unauthenticated ports private.

The worker counters reset when a process restarts. Rates need two samples and idle periods can
leave percentiles blank. A failed worker may restart between scrapes. Use the restart panel with
the logs. Kafka end-offset changes estimate message throughput including retries. Spark reads
from its own checkpoints, so the lag panel covers Kafka worker groups only. A late notice can
still be accepted and one event can generate multiple window drops.

## Project scope

Kafka starts in KRaft mode with seven pipeline topics, two quality topics and three partitions each. `make test` runs the Java collector tests during the image build, Python review and forecast tests, Spark aggregations and a two-batch stream join with out-of-order arrivals. It also checks duplicate handling, time boundaries, unrelated projects, cold starts and constant baselines. `make health` lists service status, per-source classified activity in the last day, investigation completion and Kafka consumer lag. `make quality` shows recent state-store drops and the end offsets of both quality topics. Use `make read TOPIC=data.deadletter` to inspect rejected messages and `make read TOPIC=decisions` for the evidence and recommendation.

This is a single-broker development stack. Long-term retention policies, high availability and calibrated decision scores remain deployment work.
