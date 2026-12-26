from datetime import timedelta, timezone

from sklearn.linear_model import PoissonRegressor
from sklearn.metrics import mean_absolute_error, root_mean_squared_error
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

MODEL_VERSION = "poisson-hour-v2"
WINDOW_MINUTES = 3
WINDOW = timedelta(minutes=WINDOW_MINUTES)
HORIZON = timedelta(hours=1)
HOUR_WINDOWS = HORIZON // WINDOW
MINIMUM_LAG = timedelta(minutes=30) + WINDOW
MAXIMUM_LAG = timedelta(hours=1)
LOOKBACK = timedelta(days=14)
MIN_TRAIN_HOURS = 24
MIN_HOLDOUT_HOURS = 6
MIN_ACTIVE_TRAIN_HOURS = 5
SOURCES = ("github", "hacker_news", "stackoverflow", "pypi", "devto", "huggingface")
EMPTY_WINDOW = (0,) * (1 + len(SOURCES))


def features(windows):
    return [sum(window[column] for window in windows) for column in range(len(EMPTY_WINDOW))] + [
        sum(window[0] for window in windows[-5:])
    ]


def hourly_examples(windows, lag_windows):
    # Work back from the latest complete target hour on this three-minute grid.
    target_starts = range(len(windows) - HOUR_WINDOWS, HOUR_WINDOWS + lag_windows - 1, -HOUR_WINDOWS)
    examples = []
    for start in reversed(target_starts):
        input_end = start - lag_windows
        inputs = features(windows[input_end - HOUR_WINDOWS:input_end])
        count = sum(window[0] for window in windows[start:start + HOUR_WINDOWS])
        examples.append((start, inputs, count))
    return examples


def fit(examples):
    model = make_pipeline(StandardScaler(), PoissonRegressor(alpha=1.0, max_iter=200))
    model.fit([inputs for _, inputs, _ in examples], [count for _, _, count in examples])
    return model


def evaluate(windows, first, lag_windows, *, include_predictions=False):
    """One chronological split. No holdout labels enter the model or standardizer."""
    if not MINIMUM_LAG // WINDOW <= lag_windows <= MAXIMUM_LAG // WINDOW:
        raise ValueError("Observation lag must be between 33 and 60 minutes")
    examples = hourly_examples(windows, lag_windows)
    holdout_size = max(MIN_HOLDOUT_HOURS, len(examples) // 5)
    holdout = examples[-holdout_size:]
    # Labels used in training must already be observable at the first test origin.
    cutoff = holdout[0][0] - lag_windows if holdout else 0
    training = [row for row in examples[:-holdout_size] if row[0] + HOUR_WINDOWS <= cutoff]
    active_hours = sum(count > 0 for _, _, count in training)
    metrics = {
        "model_version": MODEL_VERSION, "lag_minutes": lag_windows * WINDOW_MINUTES,
        "training_hours": len(training), "holdout_hours": len(holdout),
        "active_training_hours": active_hours,
    }
    if len(training) < MIN_TRAIN_HOURS or active_hours < MIN_ACTIVE_TRAIN_HOURS:
        return {**metrics, "status": "insufficient_history", "reason": "too_few_training_hours"}
    actual = [count for _, _, count in holdout]
    predictions = fit(training).predict([inputs for _, inputs, _ in holdout])
    baseline = [inputs[0] for _, inputs, _ in holdout]
    metrics.update(
        status="ready",
        training_end=(first + (training[-1][0] + HOUR_WINDOWS) * WINDOW).isoformat(),
        holdout_start=(first + holdout[0][0] * WINDOW).isoformat(),
        holdout_end=(first + (holdout[-1][0] + HOUR_WINDOWS) * WINDOW).isoformat(),
    )
    for name, estimates in (("model", predictions), ("baseline", baseline)):
        metrics[name + "_mae"] = round(float(mean_absolute_error(actual, estimates)), 3)
        metrics[name + "_rmse"] = round(float(root_mean_squared_error(actual, estimates)), 3)
    if include_predictions:
        metrics["predictions"] = [
            {"hour_start": (first + index * WINDOW).isoformat(),
             "input_end": (first + (index - lag_windows) * WINDOW).isoformat(),
             "actual": count, "model": round(float(prediction), 6), "baseline": previous}
            for (index, _, count), prediction, previous in zip(holdout, predictions, baseline)
        ]
    return metrics


def forecast_activity(db, topic, issued_at):
    issued_at = issued_at.astimezone(timezone.utc)
    forecast_start = issued_at.replace(
        minute=issued_at.minute // WINDOW_MINUTES * WINDOW_MINUTES, second=0, microsecond=0
    ) + WINDOW
    latest_input_end = forecast_start - MINIMUM_LAG
    oldest = latest_input_end - LOOKBACK
    outcome = {
        "status": "insufficient_history",
        "model_version": MODEL_VERSION,
        "issued_at": issued_at.isoformat(),
        "forecast_start": forecast_start.isoformat(),
        "forecast_end": (forecast_start + HORIZON).isoformat(),
    }
    first, latest = db.execute("""
        SELECT min(window_start), max(window_start) FROM activity
        WHERE window_minutes = %s AND window_start >= %s AND window_start < %s
    """, (WINDOW_MINUTES, oldest, forecast_start)).fetchone()
    if latest is None:
        return {**outcome, "reason": "no_finalized_activity"}

    input_end = min(latest + WINDOW, latest_input_end)
    if first >= input_end:
        return {**outcome, "reason": "no_finalized_activity"}
    outcome["data_through"] = input_end.isoformat()
    lag = forecast_start - input_end
    if lag > MAXIMUM_LAG:
        return {**outcome, "reason": "stale_finalized_activity"}

    rows = db.execute("""
        SELECT window_start, events, feature->'by_source' FROM activity
        WHERE window_minutes = %s AND topic = %s AND window_start >= %s AND window_start < %s
    """, (WINDOW_MINUTES, topic, first, input_end))
    counts = {
        start: (events, *((by_source or {}).get(source, 0) for source in SOURCES))
        for start, events, by_source in rows
    }
    outcome["observed_topic_windows"] = len(counts)
    windows = [counts.get(first + index * WINDOW, EMPTY_WINDOW)
               for index in range((input_end - first) // WINDOW)]
    lag_windows = lag // WINDOW
    outcome.update(evaluate(windows, first, lag_windows))
    if outcome["status"] != "ready":
        return outcome
    # Refit only for the future forecast after measuring both holdout errors.
    model = fit(hourly_examples(windows, lag_windows))
    latest_features = features(windows[-HOUR_WINDOWS:])
    return {
        **outcome,
        "status": "ready",
        "expected_events": round(float(model.predict([latest_features])[0]), 2),
        "baseline_expected_events": latest_features[0],
    }
