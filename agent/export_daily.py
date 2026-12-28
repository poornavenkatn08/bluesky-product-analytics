"""Export daily totals (no post content, no account IDs) for finished UTC days.

Run from the repo root with .env loaded:  python agent/export_daily.py
Writes data/agent/daily.json and data/agent/hourly.json. Only reads from ClickHouse.
"""
import json
import os
import subprocess
from pathlib import Path

WINDOW_START = "2026-12-26"  # first full day of the official collection run
OUT = Path("data/agent")

DAILY_SQL = f"""
SELECT
    toString(c.activity_date) AS day,
    c.minutes_with_data AS minutes_with_data,
    c.events AS events,
    e.dau_sampled AS dau,
    e.actions_per_active_user AS actions_per_user,
    e.sessions_per_account AS sessions_per_account,
    a.posts AS posts,
    a.replies AS replies,
    a.likes AS likes,
    a.reposts AS reposts,
    a.follows AS follows
FROM bluesky_dbt.int_daily_coverage AS c
INNER JOIN bluesky_dbt.fct_daily_engagement AS e ON e.activity_date = c.activity_date
INNER JOIN (
    SELECT activity_date, sum(posts) AS posts, sum(replies) AS replies,
           sum(likes) AS likes, sum(reposts) AS reposts, sum(follows) AS follows
    FROM bluesky_dbt.int_user_daily_activity
    GROUP BY activity_date
) AS a ON a.activity_date = c.activity_date
WHERE c.activity_date >= toDate('{WINDOW_START}')
  AND c.activity_date < toDate(now('UTC'))
ORDER BY day
SETTINGS output_format_json_quote_64bit_integers = 0
FORMAT JSONEachRow
"""


# Last 8 finished days, so the agent can see when in the day a change started
HOURLY_SQL = f"""
SELECT toString(event_date) AS day, toHour(event_time) AS hour,
       ifNull(toString(action_type), 'none') AS action, count() AS events
FROM bluesky_dbt.stg_events
WHERE event_date >= greatest(toDate('{WINDOW_START}'), toDate(now('UTC')) - 8)
  AND event_date < toDate(now('UTC'))
GROUP BY day, hour, action
ORDER BY day, hour, action
SETTINGS output_format_json_quote_64bit_integers = 0
FORMAT JSONEachRow
"""


def query(sql):
    result = subprocess.run(
        ["docker", "exec", "clickhouse", "clickhouse-client",
         "--user", os.environ["CLICKHOUSE_USER"],
         "--password", os.environ["CLICKHOUSE_PASSWORD"], "-q", sql],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        raise SystemExit(result.stderr)  # not check=True: its error would print the password
    return [json.loads(line) for line in result.stdout.splitlines()]


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    daily, hourly = query(DAILY_SQL), query(HOURLY_SQL)
    (OUT / "daily.json").write_text(json.dumps(daily, indent=2))
    (OUT / "hourly.json").write_text(json.dumps(hourly))
    print(f"Wrote {len(daily)} finished day(s) and {len(hourly)} hourly rows to {OUT}")


if __name__ == "__main__":
    main()
