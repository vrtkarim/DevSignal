COMPOSE ?= docker compose
TOPIC ?= data.cleaned
export TOPIC

.PHONY: check build up ps logs read data archive test down

check:
	$(COMPOSE) --profile tools config --quiet

build: check
	$(COMPOSE) build collector java-spark

up: build
	$(COMPOSE) up -d --wait kafka postgres
	$(COMPOSE) run --rm --no-deps kafka-init
	$(COMPOSE) up -d --no-deps collector java-spark pyspark

ps:
	$(COMPOSE) ps -a

logs:
	$(COMPOSE) logs --tail=60 --follow collector java-spark pyspark

read:
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server kafka:19092 --topic "$$TOPIC" --from-beginning

data:
	$(COMPOSE) exec -T postgres psql -X -P pager=off -U devsignal -d devsignal \
		-v ON_ERROR_STOP=1 -c 'SELECT topic, window_start, events, sources FROM activity ORDER BY window_start DESC, events DESC LIMIT 30;'

archive:
	$(COMPOSE) exec -T java-spark ls /data/lake

test:
	$(COMPOSE) run --rm --build --no-deps collector python -m unittest -v test_sources

down:
	$(COMPOSE) down
