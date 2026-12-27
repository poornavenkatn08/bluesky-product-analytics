"""Planted incidents on made-up data.  Run:  python agent/test_checks.py"""
import random

from checks import METRICS, check_all, check_day

BASE = {"events": 4_000_000, "dau": 130_000, "actions_per_user": 20, "sessions_per_account": 3,
        "posts": 300_000, "replies": 200_000, "likes": 1_500_000, "reposts": 250_000, "follows": 150_000}


def made_up_days(n, seed=1):
    """n days with a 10% weekend dip and 3% random noise."""
    rng = random.Random(seed)
    return [{"day": f"day-{i:02d}", "minutes_with_data": 1440,
             **{m: v * (0.9 if i % 7 in (5, 6) else 1) * rng.gauss(1, 0.03) for m, v in BASE.items()}}
            for i in range(n)]


def last_verdict(days):
    return check_day(days[-1], days[:-1])


def flagged(result):
    return {m["metric"] for m in result["unusual_metrics"]}


# Mac asleep for 5 hours: every total falls, but it must not be called a user change
days = made_up_days(29)
days[-1]["minutes_with_data"] -= 300
for m in METRICS:
    days[-1][m] *= 0.79
assert last_verdict(days)["verdict"] == "incomplete_data"

# Users post 40% less while collection is complete
days = made_up_days(29)
days[-1]["posts"] *= 0.6
assert last_verdict(days)["verdict"] == "unusual" and flagged(last_verdict(days)) == {"posts"}

# Likes double
days = made_up_days(29)
days[-1]["likes"] *= 2
assert flagged(last_verdict(days)) == {"likes"}

# Half the events are lost but every minute still has some data: must still be noticed
days = made_up_days(29)
for m in ("events", "posts", "replies", "likes", "reposts", "follows"):
    days[-1][m] *= 0.5
assert {"events", "posts", "likes"} <= flagged(last_verdict(days))

# Six earlier days are too few; an incomplete day must not count as history
assert last_verdict(made_up_days(7))["verdict"] == "not_enough_history"
days = made_up_days(8)
days[0]["minutes_with_data"] = 700
assert last_verdict(days)["verdict"] == "not_enough_history"
assert last_verdict(made_up_days(8))["verdict"] in ("normal", "unusual")

print("All planted incidents handled correctly")

# False alarms on ordinary days, for information
results = [r for s in range(200) for r in check_all(made_up_days(42, seed=s))]
judged = [r for r in results if r["verdict"] in ("normal", "unusual")]
alarms = sum(r["verdict"] == "unusual" for r in judged)
print(f"False alarms on ordinary made-up days: {alarms} of {len(judged)} ({100 * alarms / len(judged):.1f}%)")
