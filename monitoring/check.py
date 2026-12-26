"""Exercise live HTTP APIs. Only the two loopback ports need to be exposed."""
import json
import os
import sys
from pathlib import Path
from time import monotonic, sleep
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import urlopen

PROM = "http://127.0.0.1:" + os.environ.get("PROMETHEUS_PORT", "9090")
GRAFANA = "http://127.0.0.1:" + os.environ.get("GRAFANA_PORT", "3000")
PROXY = GRAFANA + "/api/datasources/proxy/uid/devsignal-prom"
DASHBOARDS = Path(__file__).parent / "grafana" / "dashboards"


def read(base, path):
    with urlopen(base + path, timeout=10) as response:
        return json.load(response)


def query(base, expr):
    result = read(base, "/api/v1/query?" + urlencode({"query": expr}))
    if result["status"] != "success":
        raise RuntimeError(f"PromQL error: {expr}")
    return result["data"]["result"]


def ready():
    if read(GRAFANA, "/api/health")["database"] != "ok":
        raise RuntimeError("Grafana database is unavailable")
    expected = {"collector:9101", "java-spark:4040", "pyspark:4040", "kafka-exporter:9308",
                "postgres-exporter:9187", "pipeline-exporter:9101", "localhost:9090"}
    expected.update(role + ":9101" for role in ("observer", "investigator", "analytics", "critic", "decision"))
    targets = read(PROM, "/api/v1/targets")["data"]["activeTargets"]
    missing = expected - {t["labels"]["instance"] for t in targets if t["health"] == "up"}
    if missing:
        raise RuntimeError("Not scraping: " + ", ".join(sorted(missing)))
    for metric in ("pg_up == 1", "devsignal_metrics_db_up == 1", "kafka_brokers > 0",
                   "count(spark_info) == 2", "count(devsignal_polls_total) >= 6",
                   "count(devsignal_agent_messages_total{outcome=\"handled\"}) == 5"):
        if not query(PROXY, metric):
            raise RuntimeError(f"No matching data through Grafana: {metric}")
    print(f"{len(targets)} targets healthy. Grafana can query Prometheus.")


def main():
    end = monotonic() + 150
    while True:
        try:
            ready()
            break
        except (URLError, ConnectionError, TimeoutError, RuntimeError) as error:
            if monotonic() >= end:
                raise SystemExit(str(error))
            print(error, file=sys.stderr)
            sleep(5)
    for path in sorted(DASHBOARDS.glob("*.json")):
        local = json.loads(path.read_text(encoding="utf8"))
        board = read(GRAFANA, "/api/dashboards/uid/" + local["uid"])["dashboard"]
        expressions = lambda d: [t["expr"] for p in d["panels"] for t in p["targets"]]
        if expressions(board) != expressions(local):
            raise SystemExit(f"Reload stale dashboard {local['uid']}")
        # An idle pipeline may legitimately have no new alert or latency samples.
        for expr in expressions(board):
            query(PROM, expr)
        print(f"{board['title']} — {len(board['panels'])} panels checked")


if __name__ == "__main__":
    main()
