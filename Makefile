COMPOSE ?= docker compose
TOPIC ?= data.cleaned
export TOPIC

.PHONY: check build up ps logs read data collect-host archive test down collector-image spark-image

check:
	$(COMPOSE) --profile tools config --quiet

build: check
	$(COMPOSE) build collector java-spark

collector-image:
	@docker image inspect devsignal-collector:java >/dev/null 2>&1 || $(COMPOSE) build collector

spark-image:
	@docker image inspect devsignal-spark:local >/dev/null 2>&1 || $(COMPOSE) build java-spark

up: check collector-image spark-image
	$(COMPOSE) up -d --wait kafka postgres
	$(COMPOSE) run --rm --no-deps kafka-init
	$(COMPOSE) up -d --no-deps --no-build --pull never collector java-spark pyspark

ps:
	$(COMPOSE) ps -a

logs:
	$(COMPOSE) logs --tail=60 --follow collector java-spark pyspark

read:
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server kafka:19092 --topic "$$TOPIC" --from-beginning

data:
	$(COMPOSE) exec -T postgres psql -X -P pager=off -U devsignal -d devsignal \
		-v ON_ERROR_STOP=1 -c "SELECT topic, window_start, events, sources, \
		(feature->'by_source'->>'pypi')::integer AS pypi, \
		(feature->'by_source'->>'hacker_news')::integer AS hacker_news, \
		(feature->'by_source'->>'stackoverflow')::integer AS stackoverflow \
		FROM activity ORDER BY window_start DESC, events DESC LIMIT 30;"

archive:
	$(COMPOSE) exec -T java-spark ls /data/lake

test:
	$(COMPOSE) build collector

collect-host:
	@mkdir -p output
	@set -eu; dir=$$(mktemp -d output/collector.XXXXXX); \
		trap 'rm -f "$$dir/collector.jar" "$$dir/snapshot.json"; rmdir "$$dir"' EXIT; \
		$(COMPOSE) cp collector:/app/collector.jar "$$dir/collector.jar"; \
		java.exe -jar "$$dir/collector.jar" --snapshot > "$$dir/snapshot.json"; \
		$(COMPOSE) exec -T collector java -jar /app/collector.jar --enqueue < "$$dir/snapshot.json"

down:
	$(COMPOSE) down
