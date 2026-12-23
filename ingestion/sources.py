import asyncio
import html
import logging
import re
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import quote, urlsplit
from xml.etree import ElementTree

import httpx

HN = "https://hacker-news.firebaseio.com/v0"
PYPI = "https://pypi.org"
STACK = "https://api.stackexchange.com/2.3/questions"
LOG = logging.getLogger("sources")
TOPICS = ("kubernetes", "docker", "pyspark", "spark", "postgresql", "javascript",
          "typescript", "rust", "python", "java", "kafka", "linux", "react", "go")


def utc(value):
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def classify(title, tags, default="general"):
    exact_tags = {tag.lower() for tag in tags}
    for topic in TOPICS:
        if topic in exact_tags:
            return "spark" if topic == "pyspark" else topic
    for topic in TOPICS:
        if topic == "go":
            continue
        if re.search(rf"\b{topic}\b", title, re.I):
            return "spark" if topic == "pyspark" else topic
    return default


def event(source, identity, when, title, url, tags, payload, default="general"):
    return {
        "event_id": f"{source}:{identity}", "source": source,
        "topic": classify(title, tags, default), "event_time": utc(when),
        "ingested_at": utc(datetime.now(timezone.utc)), "title": title.strip(),
        "url": url, "tags": tags, "payload": payload,
    }


def retry_delay(response, default):
    if response is None:
        return default
    value = response.headers.get("Retry-After", "")
    if value.isdecimal():
        return int(value)
    if value:
        try:
            return max(0, (parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds())
        except (ValueError, TypeError, OverflowError):
            pass
    return default


async def get(client, url, **kwargs):
    for attempt in range(3):
        response = None
        try:
            response = await client.get(url, **kwargs)
            if response.status_code not in {429, 500, 502, 503, 504} or attempt == 2:
                response.raise_for_status()
                return response
        except httpx.TransportError:
            if attempt == 2:
                raise
        await asyncio.sleep(retry_delay(response, 2 ** attempt))


async def fetch_details(client, jobs, concurrency=5):
    slots = asyncio.Semaphore(concurrency)

    async def fetch(url):
        async with slots:
            try:
                return (await get(client, url)).json()
            except (httpx.HTTPError, ValueError) as error:
                LOG.warning("missing detail from %s: %s", urlsplit(url).netloc, error)
                return None

    return await asyncio.gather(*(fetch(url) for url in jobs))


def pypi_items(content):
    for item in ElementTree.fromstring(content).findall("./channel/item"):
        url = item.findtext("link") or ""
        name, version = "", ""
        path = urlsplit(url).path.strip("/").split("/")
        if len(path) == 3 and path[0] == "project":
            _, name, version = path
        if not re.fullmatch(r"[a-zA-Z0-9_.-]+", name) or not version:
            continue
        try:
            when = parsedate_to_datetime(item.findtext("pubDate") or "")
        except ValueError:
            continue
        identity = re.sub(r"[-_.]+", "-", name).lower() + ":" + version
        yield identity, name, version, url, when, item.findtext("description") or ""


async def pypi(client, known):
    response = await get(client, f"{PYPI}/rss/updates.xml")
    items = [item for item in pypi_items(response.content) if not known(f"pypi:{item[0]}")][:25]
    details = await fetch_details(client, [
        f"{PYPI}/pypi/{quote(name, safe='')}/{quote(version, safe='')}/json"
        for _, name, version, _, _, _ in items[:8]
    ])
    records = []
    for i, (identity, name, version, url, when, description) in enumerate(items):
        detail = details[i] if i < len(details) else None
        info = (detail or {}).get("info") or {}
        summary = info.get("summary") or description
        records.append(event("pypi", identity, when, f"{name} {version}", url, ["python"], {
            "package": name, "version": version, "summary": summary[:1000],
            "license": info.get("license_expression") or info.get("license"),
            "requires_python": info.get("requires_python"),
            "files": [file["filename"] for file in (detail or {}).get("urls", [])],
        }, "python"))
    return records, 0


async def hacker_news(client, known):
    response = await get(client, f"{HN}/newstories.json")
    ids = [ident for ident in response.json() if not known(f"hacker_news:{ident}")][:25]
    details = await fetch_details(client, [f"{HN}/item/{ident}.json" for ident in ids])
    records = []
    for item in details:
        if not item or item.get("deleted") or item.get("dead") or not item.get("title"):
            continue
        discussion = f"https://news.ycombinator.com/item?id={item['id']}"
        records.append(event(
            "hacker_news", item["id"], datetime.fromtimestamp(item["time"], timezone.utc),
            html.unescape(item["title"]), item.get("url") or discussion, [],
            {"score": item.get("score", 0), "comments": item.get("descendants", 0), "discussion_url": discussion},
        ))
    return records, 0


async def stack_overflow(client, known):
    fromdate = (int(datetime.now(timezone.utc).timestamp()) // 600) * 600 - 14400
    response = await get(client, STACK, params={
        "site": "stackoverflow", "order": "desc", "sort": "creation",
        "pagesize": 50, "fromdate": fromdate,
    })
    feed = response.json()
    records = []
    for item in feed.get("items", []):
        if known(f"stackoverflow:{item['question_id']}"):
            continue
        records.append(event(
            "stackoverflow", item["question_id"], datetime.fromtimestamp(item["creation_date"], timezone.utc),
            html.unescape(item["title"]), item["link"], item.get("tags", []),
            {key: item.get(key) for key in ("score", "answer_count", "view_count", "is_answered")},
        ))
    backoff = feed.get("backoff", 0)
    if feed.get("quota_remaining") == 0:
        LOG.warning("Stack Exchange quota exhausted; pausing its collector")
        backoff = max(backoff, 3600)
    return records, backoff
