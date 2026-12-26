"""Build a portable, offline explorer from one or more collector snapshots."""
import argparse
import json
from datetime import datetime
from pathlib import Path


def build(snapshots, output):
    records = {}
    rows = 0
    captured = None
    for snapshot in snapshots:
        for event in json.loads(snapshot.read_text(encoding="utf-8-sig")):
            rows += 1
            timestamp = datetime.fromisoformat(event["ingested_at"].replace("Z", "+00:00"))
            if captured is None or timestamp > captured:
                captured = timestamp
            # Keep first-seen metrics like the collector's outbox.
            records.setdefault(event["event_id"], event)
    if not records:
        raise ValueError("No records in the supplied snapshots")
    payload = json.dumps({"rows": rows, "events": list(records.values()),
                          "captured": captured.isoformat()}, ensure_ascii=False)
    # All remote titles, links and metadata are untrusted, including closing script tags.
    template = Path(__file__).with_name("report.html").read_text(encoding="utf-8")
    output.parent.mkdir(exist_ok=True, parents=True)
    output.write_text(template.replace("<!-- DATA -->", payload.replace("<", "\\u003c")), encoding="utf-8")
    print(f"{len(records)} unique events from {rows} input rows in {output}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshots", type=Path, nargs="+", help="JSON arrays from collector.jar --snapshot")
    parser.add_argument("-o", "--output", type=Path, default=Path("output/devsignal.html"))
    args = parser.parse_args()
    build(args.snapshots, args.output)
