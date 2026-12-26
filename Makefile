COMPOSE ?= docker compose
TOPIC ?= data.cleaned
HISTORY_REPO ?= python/cpython
HISTORY_DAYS ?= 7
HISTORY_END ?=
HISTORY_DIR ?= output/history
.PHONY: history evaluate
export TOPIC

WORKERS := observer investigator analytics critic decision
MONITORING := pipeline-exporter kafka-exporter postgres-exporter prometheus grafana
.PHONY: monitoring monitoring-check
.PHONY: check build up ps logs read data investigations decisions health collect-host archive test down collector-image spark-image agents-image
.PHONY: trends matches anomalies quality
SQL = $(COMPOSE) exec -T postgres psql -X -P pager=off -U devsignal -d devsignal -v ON_ERROR_STOP=1

check:
	$(COMPOSE) --profile tools config --quiet

build: check
	$(COMPOSE) build collector java-spark observer

collector-image:
	@docker image inspect devsignal-collector:java >/dev/null 2>&1 || $(COMPOSE) build collector

spark-image:
	@docker image inspect devsignal-spark:local >/dev/null 2>&1 || $(COMPOSE) build java-spark

agents-image:
	@docker image inspect devsignal-agents:local >/dev/null 2>&1 || $(COMPOSE) build observer

up: check collector-image spark-image agents-image
	@mkdir -p output/evaluation
	$(COMPOSE) up -d --wait kafka postgres
	$(COMPOSE) run --rm --no-deps kafka-init
	$(COMPOSE) up -d --no-deps --no-build --pull never collector java-spark pyspark $(WORKERS)
	$(COMPOSE) up -d $(MONITORING)

monitoring: check agents-image
	@mkdir -p output/evaluation
	$(COMPOSE) up -d $(MONITORING)

monitoring-check:
	$(COMPOSE) exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
	PROMETHEUS_PORT=$$($(COMPOSE) port prometheus 9090 | cut -d: -f2) \
	GRAFANA_PORT=$$($(COMPOSE) port grafana 3000 | cut -d: -f2) python3 monitoring/check.py

ps:
	$(COMPOSE) ps -a

logs:
	$(COMPOSE) logs --tail=60 --follow collector java-spark pyspark $(WORKERS) $(MONITORING)

read:
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server kafka:19092 --topic "$$TOPIC" --from-beginning

data:
	$(COMPOSE) exec -T postgres psql -X -P pager=off -U devsignal -d devsignal \
		-v ON_ERROR_STOP=1 -c "SELECT topic, window_start, window_minutes, events, sources, \
		(feature->'by_source'->>'github')::integer AS github, \
		(feature->'by_source'->>'hacker_news')::integer AS hacker_news, \
		(feature->'by_source'->>'stackoverflow')::integer AS stackoverflow, \
		(feature->'by_source'->>'devto')::integer AS devto, \
		(feature->'by_kind'->>'release')::integer AS releases, \
		(feature->'by_kind'->>'model')::integer AS models, \
		(feature->'by_kind'->>'dataset')::integer AS datasets \
		FROM activity WHERE window_minutes = 3 AND topic <> 'general' \
		ORDER BY window_start DESC, events DESC LIMIT 30;"

trends:
	$(SQL) -c "SELECT DISTINCT ON (topic, window_minutes) topic, window_minutes, window_start, \
		events, sources, previous_events, growth_pct FROM activity_growth \
		ORDER BY topic, window_minutes, window_start DESC;"

matches:
	$(SQL) -c "SELECT project, anchor_time, feature->'evidence'->0->>'event_id' AS anchor, \
		feature->'evidence'->1->>'event_id' AS followup, feature->>'delay_seconds' AS delay_seconds \
		FROM project_matches ORDER BY signal_time DESC LIMIT 30;"

anomalies:
	$(SQL) -c "SELECT topic, window_start, events, sources, feature->'detection'->>'median' AS median, \
		feature->'detection'->>'score' AS score, feature->'detection'->>'status' AS status, \
		feature->'detection'->>'alert' AS alerted FROM activity WHERE feature ? 'detection' \
		AND sources >= 2 ORDER BY window_start DESC LIMIT 30;"

quality:
	$(SQL) -c "SELECT stream, max(started_at) AS last_active_batch, max(watermark) AS watermark, \
		sum(dropped_rows) AS watermark_drops, max(duration_ms) AS slowest_batch_ms FROM stream_batches \
		WHERE started_at >= now() - interval '24 hours' GROUP BY stream ORDER BY stream;"
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
		--bootstrap-server kafka:19092 --topic 'data[.](late|deadletter)' --time latest

investigations:
	$(COMPOSE) exec -T postgres psql -X -P pager=off -U devsignal -d devsignal \
		-v ON_ERROR_STOP=1 -c "SELECT event_id, requested_at, completed_at, \
		jsonb_array_length(result->'supporting_records') AS evidence_records, result_published_at, \
		analysis->'forecast'->>'status' AS forecast_status, \
		analysis->'forecast'->>'expected_events' AS expected_events_next_hour, analysis_published_at \
		FROM investigations ORDER BY requested_at DESC LIMIT 30;"

decisions:
	$(COMPOSE) exec -T postgres psql -X -P pager=off -U devsignal -d devsignal \
		-v ON_ERROR_STOP=1 -c "SELECT event_id, decision->>'recommended_action' AS action, \
		decision->>'confidence' AS confidence, critique->'flags' AS flags, decision_published_at \
		FROM investigations WHERE decision IS NOT NULL ORDER BY requested_at DESC LIMIT 20;"

health:
	$(COMPOSE) ps -a
	$(COMPOSE) exec -T postgres psql -X -P pager=off -U devsignal -d devsignal \
		-v ON_ERROR_STOP=1 -c "SELECT key AS source, sum(value::bigint) AS events, \
		max(window_start) AS last_active_window FROM activity, \
		LATERAL jsonb_each_text(feature->'by_source') \
		WHERE window_minutes = 3 AND window_start >= now() - interval '24 hours' \
		AND value::bigint > 0 GROUP BY key ORDER BY key; \
		SELECT count(*) AS investigations, count(result) AS investigated, \
		count(analysis) AS analyzed, count(critique) AS reviewed, \
		count(decision_published_at) AS published FROM investigations;"
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
		--bootstrap-server kafka:19092 --all-groups --describe

archive:
	$(COMPOSE) exec -T java-spark ls /data/lake

test: build
	python3 -m unittest discover -s tools -p 'test_*.py'
	$(COMPOSE) run --rm --no-deps -v "$(CURDIR)/agents:/app:ro" --entrypoint python observer -m unittest -v test_agents test_evaluation
	$(COMPOSE) run --rm --no-deps -v "$(CURDIR)/spark:/checks:ro" pyspark /checks/test_analytics.py

history:
	python3 tools/history.py --repo "$(HISTORY_REPO)" --days "$(HISTORY_DAYS)" $(if $(HISTORY_END),--end "$(HISTORY_END)") -o "$(HISTORY_DIR)/github.json"

evaluate: agents-image
	@test -s "$(HISTORY_DIR)/github.json" || { echo "Run make history or use HISTORY_DIR=examples/cpython-week"; exit 1; }
	@mkdir -p output/evaluation
	@set -eu; result=$$(mktemp output/evaluation/result.XXXXXX); \
		trap 'rm -f "$$result"' EXIT; \
		$(COMPOSE) run -T --rm --no-deps -v "$(CURDIR)/agents:/app:ro" \
			-v "$(abspath $(HISTORY_DIR)):/history:ro" --entrypoint python \
			observer /app/evaluate.py /history/github.json > "$$result"; \
		python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); d.pop("predictions",None); print(json.dumps(d,indent=2))' "$$result"; \
		mv "$$result" output/evaluation/github.json

collect-host:
	@mkdir -p output
	@set -eu; dir=$$(mktemp -d output/collector.XXXXXX); \
		trap 'rm -f "$$dir/collector.jar" "$$dir/snapshot.json"; rmdir "$$dir"' EXIT; \
		$(COMPOSE) cp collector:/app/collector.jar "$$dir/collector.jar"; \
		WSLENV="$${WSLENV:+$$WSLENV:}GITHUB_TOKEN/w:GITHUB_REPOSITORIES/w" \
			java.exe -jar "$$dir/collector.jar" --snapshot > "$$dir/snapshot.json"; \
		$(COMPOSE) exec -T collector java -jar /app/collector.jar --enqueue < "$$dir/snapshot.json"; \
		python3 tools/report.py "$$dir/snapshot.json" -o output/latest.html; \
		cp "$$dir/snapshot.json" output/latest.json

down:
	$(COMPOSE) down
