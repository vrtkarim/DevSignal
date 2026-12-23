# DevSignal

DevSignal tracks software activity across three public feeds. It groups events by technology and highlights five-minute windows with unusual volumes across multiple sources.

## Data sources

| Source | Default poll interval | Captured fields |
| --- | --- | --- |
| [PyPI release feed](https://docs.pypi.org/api/feeds/#project-release-feed) | 60 seconds | Project, version, publication time, release summary, and metadata from the JSON API for a bounded set of new releases |
| [Hacker News API](https://github.com/HackerNews/API) | 60 seconds | New stories, titles, URLs, scores, and comment counts at capture |
| [Stack Exchange API](https://api.stackexchange.com/docs/questions) | 10 minutes | Recent Stack Overflow questions, tags, answers, views, and scores |

All three sources use public endpoints. Polling intervals are configurable in `.env`. The collectors sample bounded batches and honor source backoff responses. Activity counts describe collected events. They depend on source coverage and polling cadence.

## Pipeline

```text
PyPI / Hacker News / Stack Overflow
             |
       Java collector
             |
       Kafka data.raw ---> Parquet raw archive
             |
         Java Spark
       parse, validate, deduplicate
             |
       Kafka data.cleaned ---> Parquet clean archive
             |
          PySpark
       event-time windows, source counts, evidence
             |
       Kafka data.features / events.detected + PostgreSQL
```

The Java collector stores events in SQLite before publishing them with the Kafka Java client. It marks each event as delivered after Kafka acknowledges it. Java Spark checks the JSON fields and timestamps, keeps source offsets, and deduplicates on event ID with a two-hour ingestion watermark. PySpark uses five-minute UTC windows and a 15-minute event-time watermark to accommodate different source delays. It keeps one evidence reference per source. A tagged window generates an alert when it has at least eight distinct events from two or more sources. The threshold is a starting heuristic. The minimum count is configurable through `ALERT_MIN_EVENTS`.

Arrival of newer events closes older windows. Results resume from persistent Spark checkpoints. Kafka can repeat an output after a failed batch, so consumers can deduplicate by `feature_id` or `event_id`.

## Run on WSL

Use Docker with Compose, GNU Make and an Ubuntu WSL terminal.

```sh
make test
make up
make ps
make data
```

The initial build resolves Java and Spark dependencies. Later runs of `make up` reuse locally built images. Run `make build` after changing the collector or Spark source code. `make logs` follows the three applications. Press Ctrl+C to close the viewer. `make read TOPIC=data.raw` shows input records, `make read` shows the Java output, and `make read TOPIC=data.features` shows the PySpark output. `make archive` lists the Parquet directories. `make down` stops the services and retains their data volumes.

If the collector logs API connection errors, check WSL internet access. For a project checked out on a Windows drive, run `make collect-host` from WSL to fetch one batch with a Windows Java 17+ installation and queue it for the collector. Spark adds PostgreSQL rows as newer event timestamps close five-minute windows.

Kafka binds to the WSL host on `127.0.0.1:29092`. Compose services use `kafka:19092`. PostgreSQL uses development credentials on the Compose network.

## Project scope

Kafka starts in KRaft mode with seven project topics and three partitions each. This implementation covers collection, normalization, storage, feature windows, and detection. Predictive modeling, the agent services, and monitoring dashboards are future work.
