"""AI agent that investigates a day flagged 'unusual' by checks.py.

The model chooses what to look at and gives a verdict. Code does all the maths, and
fills in the numbers shown as evidence, so the model cannot invent them.

Run from the repo root:  python agent/investigate.py
"""
import json
from pathlib import Path
from statistics import median
from typing import Literal

import boto3
from pydantic import BaseModel, Field
from strands import Agent, tool
from strands.models import BedrockModel

from checks import METRICS, MIN_COVERAGE, check_all, coverage

MODEL_ID = "us.amazon.nova-2-lite-v1:0"

SYSTEM_PROMPT = """You are a careful product analyst. Bluesky activity on one day looked unusual.
Decide which explanation the data supports:

- real_change: people behaved differently. Usually some kinds of activity move and others do not.
- data_problem: our collection lost or duplicated events. Every kind of activity moves by a similar
  percentage and starts or stops abruptly, while the number of active accounts moves much less.
- not_enough_evidence: the data fits more than one explanation. If every kind of activity AND the
  number of active accounts fall together, a Bluesky outage and a collection failure look the same
  here, so choose this.

Use the tools before deciding. Do not name an outside cause such as a news event, because you have no
data about it. Do not put numbers in the reason; list the metrics as evidence instead.
not_enough_evidence is a good answer when it is true."""


class Verdict(BaseModel):
    verdict: Literal["real_change", "data_problem", "not_enough_evidence"]
    reason: str = Field(description="Two or three plain sentences, without numbers")
    evidence: list[Literal[tuple(METRICS)]] = Field(min_length=1, description="Metrics that support the verdict")


def compare(day, history):
    """Each metric against its median on earlier complete days."""
    rows = {}
    for m in METRICS:
        normal = median(d[m] for d in history)
        rows[m] = {"value": day[m], "normal": normal, "change_pct": round(100 * (day[m] - normal) / normal, 1)}
    return rows


def bedrock_model():
    session = boto3.Session(profile_name="bluesky-agent", region_name="us-east-1")
    return BedrockModel(boto_session=session, model_id=MODEL_ID)


def investigate(daily, hourly, model):
    """Investigate the last day in `daily`."""
    day, history = daily[-1], [d for d in daily[:-1] if coverage(d) >= MIN_COVERAGE]
    comparison = compare(day, history)

    @tool
    def compare_metrics() -> str:
        """Compare every metric on the unusual day with its normal value."""
        return json.dumps(comparison)

    @tool
    def hourly_change() -> str:
        """For each hour and kind of activity: percent change from the median of the same hour on earlier days."""
        complete = {d["day"] for d in history}
        today, earlier = {}, {}
        for r in hourly:
            key = (r["hour"], r["action"])
            if r["day"] == day["day"]:
                today[key] = r["events"]
            elif r["day"] in complete:
                earlier.setdefault(key, []).append(r["events"])
        table = {}
        for (hour, action), values in sorted(earlier.items()):
            normal = median(values)
            table.setdefault(hour, {})[action] = round(100 * (today.get((hour, action), 0) - normal) / normal)
        return json.dumps(table)

    @tool
    def recent_days(metric: str) -> str:
        """Daily values of one metric for up to 28 earlier complete days, then the unusual day."""
        if metric not in METRICS:
            return f"Unknown metric. Choose from {METRICS}"
        return json.dumps([[d["day"], d[metric]] for d in history[-28:] + [day]])

    agent = Agent(model=model, system_prompt=SYSTEM_PROMPT, callback_handler=None,
                  tools=[compare_metrics, hourly_change, recent_days])
    result = agent(f"Investigate {day['day']}.", structured_output_model=Verdict)
    answer = result.structured_output
    return {"day": day["day"], "verdict": answer.verdict, "reason": answer.reason,
            "evidence": {m: comparison[m] for m in answer.evidence},
            "tools_used": list(result.metrics.tool_metrics),
            "tokens": result.metrics.accumulated_usage["totalTokens"], "model": MODEL_ID}


if __name__ == "__main__":
    daily = json.loads(Path("data/agent/daily.json").read_text())
    hourly = json.loads(Path("data/agent/hourly.json").read_text())
    latest = check_all(daily)[-1]
    if latest["verdict"] != "unusual":
        print(f"{latest['day']}: {latest['verdict']}. Nothing for the agent to investigate.")
    else:
        print(json.dumps(investigate(daily, hourly, bedrock_model()), indent=2))
