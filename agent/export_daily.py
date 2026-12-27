"""Export daily totals (no post content, no account IDs) for finished UTC days.

Run from the repo root with .env loaded:  python agent/export_daily.py
Writes data/agent/daily.json. Only reads from ClickHouse.
"""
import json
import os
import subprocess
from pathlib import Path

WINDOW_START = "2026-12-26"  # first full day of the official collection run
OUT = Path("data/agent/daily.json")

SQL = f"""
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


def main():
    result = subprocess.run(
        ["docker", "exec", "clickhouse", "clickhouse-client",
         "--user", os.environ["CLICKHOUSE_USER"],
         "--password", os.environ["CLICKHOUSE_PASSWORD"], "-q", SQL],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        raise SystemExit(result.stderr)  # not check=True: its error would print the password
    days = [json.loads(line) for line in result.stdout.splitlines()]
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(days, indent=2))
    print(f"Wrote {len(days)} finished day(s) to {OUT}")


if __name__ == "__main__":
    main()
