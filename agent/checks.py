"""Rule-based checks that run before the AI agent. Only 'unusual' days go to the agent.

Run from the repo root:  python agent/checks.py
"""
import json
from pathlib import Path
from statistics import median

METRICS = ["events", "dau", "actions_per_user", "sessions_per_account",
           "posts", "replies", "likes", "reposts", "follows"]

# Starting values, to be reviewed once real history exists.
MIN_COVERAGE = 0.98   # share of the day's 1,440 minutes that have data
MIN_HISTORY = 7       # complete days needed before judging a change
MAX_HISTORY = 28
MIN_CHANGE = 0.15     # ignore changes smaller than 15%
MIN_SCORE = 3.5       # distance from normal, in robust standard deviations


def coverage(day):
    return day["minutes_with_data"] / 1440


def check_day(day, earlier):
    """Return the verdict for one day, given all days before it."""
    result = {"day": day["day"], "coverage": round(coverage(day), 3), "unusual_metrics": []}
    if coverage(day) < MIN_COVERAGE:
        return result | {"verdict": "incomplete_data"}

    history = [d for d in earlier if coverage(d) >= MIN_COVERAGE][-MAX_HISTORY:]
    if len(history) < MIN_HISTORY:
        return result | {"verdict": "not_enough_history"}

    for metric in METRICS:
        values = [d[metric] for d in history]
        normal = median(values)
        spread = 1.4826 * median(abs(v - normal) for v in values)
        difference = day[metric] - normal
        if abs(difference) > MIN_CHANGE * normal and abs(difference) > MIN_SCORE * spread:
            result["unusual_metrics"].append(
                {"metric": metric, "value": day[metric], "normal": normal,
                 "change_pct": round(100 * difference / normal, 1)})
    return result | {"verdict": "unusual" if result["unusual_metrics"] else "normal"}


def check_all(days):
    return [check_day(day, days[:i]) for i, day in enumerate(days)]


if __name__ == "__main__":
    for r in check_all(json.loads(Path("data/agent/daily.json").read_text())):
        print(json.dumps(r))
