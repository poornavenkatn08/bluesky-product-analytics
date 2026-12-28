"""Score the agent on planted incidents (made-up data). Calls Bedrock, so it uses credits.

Run from the repo root:  python agent/evaluate.py
"""
import json
import random
from pathlib import Path

from checks import check_day
from investigate import bedrock_model, investigate

ACTIONS = {"posts": 300_000, "replies": 200_000, "likes": 1_500_000, "reposts": 250_000, "follows": 150_000}


def incident(seed, factors=None, accounts=1.0, start_hour=0):
    """29 days of made-up data. On the last day, from start_hour, multiply activity by `factors`."""
    rng = random.Random(seed)
    daily, hourly = [], []
    for i in range(29):
        day, last = f"2026-03-{i + 1:02d}", i == 28
        size = (0.9 if i % 7 in (5, 6) else 1) * rng.gauss(1, 0.02)
        totals = dict.fromkeys(ACTIONS, 0)
        for hour in range(24):
            for action, amount in ACTIONS.items():
                n = amount / 24 * size * rng.gauss(1, 0.03)
                if last and hour >= start_hour:
                    n *= (factors or {}).get(action, 1)
                totals[action] += round(n)
                if i >= 21:
                    hourly.append({"day": day, "hour": hour, "action": action, "events": round(n)})
        events = sum(totals.values())
        dau = round(130_000 * size * rng.gauss(1, 0.01) * (accounts if last else 1))
        daily.append({"day": day, "minutes_with_data": 1440, "events": events, "dau": dau,
                      "actions_per_user": events / dau, "sessions_per_account": 3 * rng.gauss(1, 0.02), **totals})
    return daily, hourly


def everything(factor):
    return dict.fromkeys(ACTIONS, factor)


# (name, expected verdict, how the last day differs)
CASES = [
    ("posts and replies fall", "real_change", dict(factors={"posts": 0.55, "replies": 0.6})),
    ("likes double", "real_change", dict(factors={"likes": 2})),
    ("follow spike from 14:00", "real_change", dict(factors={"follows": 4}, start_hour=14)),
    ("reposts fall", "real_change", dict(factors={"reposts": 0.5})),
    ("half of events lost from 08:00", "data_problem", dict(factors=everything(0.5), accounts=0.97, start_hour=8)),
    ("70% of events lost from 15:00", "data_problem", dict(factors=everything(0.3), accounts=0.96, start_hour=15)),
    ("events counted twice from 10:00", "data_problem", dict(factors=everything(2), start_hour=10)),
    ("40% of events lost from 04:00", "data_problem", dict(factors=everything(0.6), accounts=0.98, start_hour=4)),
    ("everything and accounts fall", "not_enough_evidence", dict(factors=everything(0.5), accounts=0.5)),
    ("everything and accounts fall from 12:00", "not_enough_evidence",
     dict(factors=everything(0.3), accounts=0.6, start_hour=12)),
]


def main():
    model, results = bedrock_model(), []
    for seed, (name, expected, change) in enumerate(CASES):
        daily, hourly = incident(seed, **change)
        assert check_day(daily[-1], daily[:-1])["verdict"] == "unusual", name
        answer = investigate(daily, hourly, model)
        correct = answer["verdict"] == expected
        results.append({"case": name, "expected": expected, "correct": correct, **answer})
        print(f"{'OK   ' if correct else 'WRONG'} {name}: expected {expected}, got {answer['verdict']}")
    print(f"\n{sum(r['correct'] for r in results)} of {len(results)} correct, "
          f"{sum(r['tokens'] for r in results):,} tokens")
    Path("data/agent/evaluation.json").write_text(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
