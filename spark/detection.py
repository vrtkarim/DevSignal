"""Score a finalized window using only preceding observations of the same topic."""
from itertools import combinations
from math import sqrt
from statistics import correlation, median

MIN_HISTORY = 10


def detect(feature, history, minimum, threshold):
    # The caller supplies up to one hour of preceding, nonempty three-minute windows.
    # A source with no records in an observed window contributes zero to that series.
    values = [row["events"] for row in history]
    candidate = feature["events"] >= minimum and feature["sources"] >= 2
    result = {"prior_windows": len(values), "minimum_events": minimum, "threshold": threshold,
              "status": "insufficient_history", "score": None, "source_correlations": [],
              "alert": candidate}
    if len(values) < MIN_HISTORY:
        return result

    center = median(values)
    mad = median(abs(value - center) for value in values)
    # The count noise floor also handles a constant baseline (MAD = 0).
    scale = max(1, sqrt(center), 1.4826 * mad)
    score = (feature["events"] - center) / scale
    result.update(status="scored", median=center, mad=mad, scale=round(scale, 4),
                  score=round(score, 4), alert=candidate and score >= threshold)

    breakdowns = [row["by_source"] for row in history]
    for left, right in combinations(sorted(feature["by_source"]), 2):
        # Exclude legacy windows that predate either provider's coverage.
        pairs = [(counts[left], counts[right]) for counts in breakdowns if left in counts and right in counts]
        if len(pairs) < MIN_HISTORY:
            continue
        x, y = zip(*pairs)
        if min(x) == max(x) or min(y) == max(y):
            continue
        result["source_correlations"].append({
            "sources": [left, right], "windows": len(pairs), "pearson_r": round(correlation(x, y), 4),
        })
    return result
