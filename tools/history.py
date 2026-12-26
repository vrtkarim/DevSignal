"""Download public GitHub issue and PR creation times for complete UTC days."""
import argparse
import gzip
import json
import os
import re
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

UTC = timezone.utc


def get_page(repo, page):
    url = (f"https://api.github.com/repos/{repo}/issues?state=all&sort=created"
           f"&direction=desc&per_page=100&page={page}")
    request = Request(url, headers={"User-Agent": "DevSignal-History/1.0",
                                    "Accept": "application/vnd.github+json", "Accept-Encoding": "gzip"})
    for attempt in range(3):
        try:
            with urlopen(request, timeout=45) as response:
                body = response.read()
                if response.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
                return (json.loads(body), 'rel="next"' in response.headers.get("Link", ""),
                        int(response.headers.get("X-RateLimit-Remaining", "60")))
        except HTTPError as error:
            if error.code in (403, 429):
                raise RuntimeError(f"GitHub denied or throttled the request. Retry-After "
                                   f"{error.headers.get('Retry-After')}, reset epoch "
                                   f"{error.headers.get('X-RateLimit-Reset')}") from error
            if error.code < 500 or attempt == 2:
                raise
        except (URLError, TimeoutError, ConnectionError):
            if attempt == 2:
                raise
        time.sleep(2 ** (attempt + 1))


def capture(repo, start, end, max_pages, fetch=get_page, pause=time.sleep):
    if not re.fullmatch(r"[\w.-]+/[\w.-]+", repo, flags=re.ASCII) or ".." in repo:
        raise ValueError("Expected an owner/repository name")
    if not 1 <= (end - start).days <= 14 or end > datetime.now(UTC).date():
        raise ValueError("Select 1 to 14 complete UTC days")
    events = {}
    for page in range(1, max_pages + 1):
        items, more, remaining = fetch(repo, page)
        if not isinstance(items, list) or not items:
            raise ValueError("GitHub returned an empty or invalid page")
        reached_start = False
        for item in items:
            if not isinstance(item["id"], int) or item["id"] <= 0:
                raise ValueError("Invalid GitHub event ID")
            created = datetime.fromisoformat(item["created_at"].replace("Z", "+00:00"))
            if created.tzinfo is None:
                raise ValueError("Missing timezone")
            created = created.astimezone(UTC)
            if created.date() < start:
                reached_start = True
                continue
            if created.date() < end:
                key = f"github:{item['id']}"
                events[key] = {"event_id": key, "event_time": created.isoformat(),
                               "kind": "pull_request" if item.get("pull_request") is not None else "issue"}
        print(f"{repo} page {page}, {len(events)} distinct in range, {remaining} requests left", flush=True)
        if reached_start or not more:
            break
        if remaining <= 5:
            raise RuntimeError("Stopping with five or fewer GitHub requests remaining. Retry after reset.")
        if page < max_pages:
            pause(2)
    else:
        raise RuntimeError("Incomplete range. Increase --max-pages or shorten the requested period.")
    if not events:
        raise ValueError("No publications in the selected interval")
    return {"schema": 1, "source": "github", "repository": repo, "pages": page,
            "start_utc": start.isoformat(), "end_utc_exclusive": end.isoformat(),
            "captured_at": datetime.now(UTC).isoformat(),
            "events": sorted(events.values(), key=lambda e: (e["event_time"], e["event_id"]))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", default="python/cpython")
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--end", type=date.fromisoformat, default=datetime.now(UTC).date())
    parser.add_argument("--max-pages", type=int, default=15)
    parser.add_argument("-o", "--output", type=Path, default=Path("output/history/github.json"))
    args = parser.parse_args()
    result = capture(args.repo, args.end - timedelta(days=args.days), args.end, args.max_pages)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile("w", encoding="utf-8", dir=args.output.parent, delete=False) as handle:
        json.dump(result, handle, indent=2)
        handle.write("\n")
    os.replace(handle.name, args.output)
    print(f"Wrote {args.output} covering {result['start_utc']} to {result['end_utc_exclusive']} (exclusive)")


if __name__ == "__main__":
    main()
