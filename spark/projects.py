"""Resolve exact project identities, then join independent feeds in event time."""
from datetime import timedelta, timezone

from pyspark.sql import functions as F

# project: (GitHub repository, PyPI distribution). A language tag is deliberately
# separate from a similarly named distribution unless a mapping is provided.
PROJECTS = {
    "transformers": ("huggingface/transformers", "transformers"),
    "pytorch": ("pytorch/pytorch", "torch"),
    "numpy": ("numpy/numpy", "numpy"),
    "pandas": ("pandas-dev/pandas", "pandas"),
    "requests": ("psf/requests", "requests"),
    "cpython": ("python/cpython", None),
    "rust": ("rust-lang/rust", None),
    "go": ("golang/go", None),
    "typescript": ("microsoft/typescript", None),
    "kubernetes": ("kubernetes/kubernetes", None),
}
MATCH_MINUTES = 60


def timestamp(value):
    return value.replace(tzinfo=timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def mapping(entries):
    return F.create_map(*[F.lit(value) for pair in entries.items() for value in pair])


def project_matches(events):
    repos = mapping({repo: name for name, (repo, _) in PROJECTS.items()})
    packages = mapping({pkg: name for name, (_, pkg) in PROJECTS.items() if pkg})
    tags = mapping({**{name: name for name in PROJECTS}, "golang": "go", "torch": "pytorch"})
    source = F.col("source")
    kind = (F.when(source == "stackoverflow", "question").when(source == "hacker_news", "story")
            .otherwise(F.get_json_object("payload_json", "$.kind")))
    repo = repos[F.lower(F.get_json_object("payload_json", "$.repository"))]
    package = packages[F.lower(F.get_json_object("payload_json", "$.package"))]
    library = tags[F.lower(F.get_json_object("payload_json", "$.library_name"))]
    linked = repos[F.regexp_extract(F.lower("url"), r"^https?://github[.]com/([^/]+/[^/?#]+)", 1)]
    reference = F.struct("event_id", "source", "topic", "url", kind.alias("kind"))

    anchors = events.select(
        F.when(source == "pypi", package).when(source == "github", repo).alias("project"),
        F.col("event_time").alias("anchor_time"), reference.alias("anchor"),
    ).where("project IS NOT NULL").alias("a")
    keys = (F.when(source.isin("devto", "stackoverflow"),
                   F.array_distinct(F.transform("tags", lambda tag: tags[F.lower(tag)])))
            .when((source == "github") & (kind == "issue"), F.array(repo))
            .when(source == "huggingface", F.array(library))
            .when(source == "hacker_news", F.array(linked)))
    signals = events.select(
        F.explode(keys).alias("project"), F.col("event_time").alias("signal_time"), reference.alias("signal"),
    ).where("project IS NOT NULL").alias("s")
    return anchors.join(signals, F.expr(f"""
        a.project = s.project AND a.anchor.source <> s.signal.source
        AND s.signal_time >= a.anchor_time
        AND s.signal_time < a.anchor_time + INTERVAL {MATCH_MINUTES} MINUTES
    """), "inner").select("a.project", "anchor_time", "signal_time", "anchor", "signal")


def describe_match(row):
    anchor, signal = row.anchor.asDict(), row.signal.asDict()
    identifier = f"project:{row.project}:{anchor['event_id']}:{signal['event_id']}"
    return {
        "feature_id": identifier, "feature_type": "project_match", "topic": anchor["topic"],
        "project": row.project, "anchor_time": timestamp(row.anchor_time),
        "signal_time": timestamp(row.signal_time),
        "delay_seconds": int((row.signal_time - row.anchor_time).total_seconds()),
        "window_start": timestamp(row.anchor_time),
        "window_end": timestamp(row.anchor_time + timedelta(minutes=MATCH_MINUTES)),
        "window_minutes": MATCH_MINUTES, "events": 2, "sources": 2,
        "by_source": {anchor["source"]: 1, signal["source"]: 1},
        "by_kind": {anchor["kind"]: 1, signal["kind"]: 1},
        "evidence": [anchor, signal],
    }


def release_followup(match):
    anchor, signal = match["evidence"]
    if anchor["source"] == "pypi" and signal["source"] in ("github", "stackoverflow"):
        return {**match, "event_type": "release_followup", "event_id": "followup:" + match["feature_id"]}
    return None
