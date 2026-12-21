# Setup

Requires Docker Desktop on your Mac (free for personal use).

```bash
# 1. Secrets: copy the template and set both passwords
cp .env.example .env
#    edit .env and replace each «choose-a-password»

# 2. Start the stack (first run downloads images, a few minutes)
docker compose up -d

# 3. Check status: redpanda and clickhouse should show "(healthy)"
docker compose ps
```

## Verify (Phase 0 checklist)

| Check | Command / URL | Expected |
|---|---|---|
| ClickHouse login | `curl -u analytics:<password> 'http://localhost:8123/?query=SHOW%20DATABASES'` | list includes `bluesky` |
| ClickHouse UI | http://localhost:8123/play | query editor opens |
| Kafka round-trip | `docker exec redpanda rpk topic create t1 && echo hi \| docker exec -i redpanda rpk topic produce t1 && docker exec redpanda rpk topic consume t1 -n 1` | prints `hi` (then `docker exec redpanda rpk topic delete t1`) |
| Grafana | http://localhost:3000 (admin / your password) | login works |
| Grafana → ClickHouse | Connections → Data sources → ClickHouse → **Save & test** | "Data source is working" |

## Everyday commands

```bash
docker compose stop        # pause (keeps data)
docker compose start       # resume
docker compose down        # remove containers (keeps data volumes)
docker compose down -v     # remove containers AND all data (careful)
```

## Ports

| Port | Service |
|---|---|
| 19092 | Kafka API (Python consumer connects here) |
| 8123 | ClickHouse HTTP (dbt, browser UI) |
| 9000 | ClickHouse native |
| 3000 | Grafana |

## Phase 1: stream reader

One-time setup:

```bash
# Kafka topic: 3 partitions, keep 3 days of events
docker exec redpanda rpk topic create bsky.events -p 3 -c retention.ms=259200000

# Python environment (use this project's .venv, not conda base)
conda deactivate                 # only if your prompt shows (base)
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Run it (leave the terminal open; Ctrl+C stops it cleanly and saves the cursor):

```bash
source .venv/bin/activate
python ingestion/consumer.py
```

Every 60 seconds it logs a line like:

```
events/s=460 kept/s=48 kept=10.2% last_event_time=2026-12-07T15:26:08Z cursor=28254482274
```

- `kept` should hover around **10%** (the user sample)
- `last_event_time` should be within a second or two of the current UTC time
- After a restart, the log shows `resumed: cursor=N first seq=N (gap=0)`

Check what has landed in Redpanda:

```bash
docker exec redpanda rpk topic describe bsky.events -p     # message counts per partition
docker exec redpanda rpk topic consume bsky.events -n 2     # peek at 2 messages
```

The cursor is saved in `data/cursor.json` (gitignored). Delete it to start again from the live edge.

## Phase 2: load into ClickHouse

One-time: create the tables. Safe to re-run; every statement uses `IF NOT EXISTS`.

```bash
set -a; source .env; set +a
docker exec -i clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery < clickhouse/001_raw_events.sql
```

From then on, ClickHouse reads the topic continuously, including events already waiting in Redpanda. Nothing else to run.

Check it (open http://localhost:8123/play, log in, and run):

```sql
-- Should keep growing; unique_seq ≈ rows (a few duplicates are normal)
SELECT count() AS rows, uniqExact(seq) AS unique_seq, max(event_time) AS newest
FROM bluesky.raw_events;

-- Freshness: seconds from Bluesky's server time to a stored row (expect ~4–8 s)
SELECT quantile(0.5)(dateDiff('millisecond', event_time, ingested_at)) / 1000 AS median_lag_s
FROM bluesky.raw_events
WHERE ingested_at > now() - INTERVAL 5 MINUTE;
```

Duplicates are removed by background merges. For exact counts before a merge, add `FINAL` (`FROM bluesky.raw_events FINAL`).

Storage: about 110 bytes per event compressed, so ~0.45 GB/day at a 10% sample and ~19 GB over 6 weeks.

## Phase 3: dbt models

One-time: install dbt into the project's environment.

```bash
source .venv/bin/activate
pip install -r requirements.txt
```

Run (from the `dbt/` folder, with the passwords loaded):

```bash
cd dbt
set -a; source ../.env; set +a
dbt build                   # builds all models and runs all tests
dbt source freshness        # warns if the newest event is >5 min old, errors at >30 min
```

`dbt build` should end with `ERROR=0`. Models are written to the `bluesky_dbt` database; raw data stays in `bluesky`.

| Model | Grain | What it's for |
|---|---|---|
| `stg_events` (view) | event | Deduplicated events + action type + app namespace |
| `int_user_daily_activity` | account × day | Counts of posts, replies, likes, reposts, follows |
| `int_sessions` | session | Bursts of public actions (30-min gap, split at UTC midnight) |
| `int_daily_coverage` | day | Share of minutes with data; flags incomplete days |
| `fct_daily_engagement` | day | DAU / WAU / MAU, stickiness, sessions (Q2) |
| `fct_creator_concentration` | day | Top 1% / 10% share of original posts (Q3) |
| `fct_ecosystem_share` | day × app | Share of actions by app namespace (Q4) |
| `ops_ingestion_health` (view) | 5 min | Events and lag, last 48 h |

The `int_*` models and `fct_ecosystem_share` are incremental: each run rebuilds only the last 2 days. To rebuild everything from scratch: `dbt build --full-refresh`.

Reading the numbers: `*_sampled` counts are the ~10% sample; `*_estimated` multiplies by 10. Only compare days where `is_complete_day = 1`. WAU needs `has_full_7d_window = 1`, and stickiness is NULL until 28 complete days exist.

Quick look (http://localhost:8123/play):

```sql
SELECT * FROM bluesky_dbt.fct_daily_engagement ORDER BY activity_date DESC LIMIT 7;
```

## Phase 4: account creation dates

One-time: create the table.

```bash
set -a; source .env; set +a
docker exec -i clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery < clickhouse/002_plc_genesis.sql
```

Sync (pages through the PLC directory's public export at ≤2 requests/sec and stores only account-creation rows):

```bash
python ingestion/plc_genesis.py --start 2026-12-14T00:00:00Z   # first run only: where the window starts
python ingestion/plc_genesis.py                                # later runs: resume from data/plc_cursor.json
```

Each run catches up to now and exits. The export carries ~2M operations/day (~2,300 pages, ~1.7 GB of downloads), so catching up on one hour takes about a minute. Run it at least daily (Phase 5 schedules it).

Verify:

```bash
python ingestion/plc_genesis.py --check 10     # expect "0 mismatches out of 20 checked"
cd dbt && dbt build                            # dim_accounts + test that no account acts before it was created
```

`dim_accounts.is_new_in_window`: `true` = created after the window start (a new account), `false` = created before, `NULL` = not a did:plc account. Changing the window start means deleting `data/plc_cursor.json` and truncating `bluesky.plc_genesis` first.

## Phase 5: dashboards and scheduling

### Dashboards

Grafana loads two dashboards from `grafana/dashboards/` on start (folder **Bluesky**). After adding them, restart Grafana once so it picks up the new folder mount:

```bash
docker compose up -d grafana
```

Open http://localhost:3000 → Dashboards → Bluesky:

| Dashboard | Reads | Refresh | What to look for |
|---|---|---|---|
| **Live pipeline** | `bluesky.raw_events` | 10 s | "Seconds since last event" green (< 30 s); red at ≥ 120 s means collection stopped |
| **Product metrics** | `bluesky_dbt` marts | 15 min | DAU appears after the first complete UTC day; WAU after 7; MAU and stickiness after 28 |

Panels you edit in the UI are kept, but they're overwritten by the JSON files when Grafana restarts. To keep a change, export the dashboard JSON (Share → Export) into `grafana/dashboards/`.

### Scheduler

One process keeps the models fresh: the PLC sync every 60 min and `dbt build` + `dbt source freshness` every 15 min. It reads `.env` itself. Run it in its own Terminal tab, next to the stream reader:

```bash
cd ~/Documents/GitHub/bluesky-product-analytics
source .venv/bin/activate
caffeinate -i python ingestion/scheduler.py
```

Each job logs one line, e.g. `dbt build ok in 4s | Done. PASS=35 ... ERROR=0`. A failed job is logged with its error lines and retried at the next interval; the loop keeps going. Ctrl+C stops it within a second.

So the full system is now three things: `docker compose up -d`, the stream reader tab, and the scheduler tab.
