# 🦋 Bluesky Product Analytics: a real-time pipeline on live social data

A streaming analytics pipeline that reads every public action on Bluesky as it happens, samples 10% of accounts, and models product metrics (active users, stickiness, creator concentration, new-account activation) with tested dbt models and live Grafana dashboards.

> **Status:** pipeline built and tested (Phases 0–5). The six-week collection run started on December 26, 2026 (UTC); retention and activation results need about five weeks of continuous data and will be added when they exist. See [Limitations](#️-limitations).

![Live pipeline dashboard](docs/images/live-dashboard.png)

---

## 🎯 Problem

Most product analytics portfolio projects use a static file. Real product teams work with event streams: data arrives continuously, duplicates happen, pipelines go down, and "how many active users did we have?" depends on definitions written down before anyone looks at the numbers.

This project asks product questions of a real consumer app, using live public data:

| # | Question | Metric |
|---|---|---|
| Q1 | Which first-week behaviors are associated with new accounts still being active in week 4? | W4 retention by first-week behavior (correlational) |
| Q2 | How sticky is the product? | DAU / WAU / MAU, DAU÷MAU |
| Q3 | How concentrated is content creation? | Share of original posts from the top 1% and 10% of posters |
| Q4 | How much activity comes from apps other than Bluesky? | Share of public actions by app namespace |

## 🛠️ Solution

```mermaid
flowchart LR
    A[Bluesky Jetstream<br/>live WebSocket] --> B[Python reader<br/>10% account sample<br/>drops post text]
    B --> C[Redpanda<br/>Kafka API]
    C --> D[ClickHouse<br/>Kafka engine + MV<br/>dedup on seq]
    E[PLC directory export<br/>account creation dates] --> D
    D --> F[dbt<br/>9 models, 26 tests]
    F --> G[Grafana<br/>Live + Product dashboards]
    D --> G
```

| Layer | What it does |
|---|---|
| **Ingestion** (`ingestion/consumer.py`) | Reads Jetstream v2 (~460 events/sec). Keeps every event from accounts where `sha256(did) % 10 == 0`, so per-user metrics stay valid. Never stores post text, handles, or third-party record contents. Saves its stream position only after Redpanda confirms delivery, so a restart can't skip events. |
| **Landing** (`clickhouse/001_raw_events.sql`) | ClickHouse reads the topic continuously. A `ReplacingMergeTree` on the stream sequence number removes the duplicates an at-least-once stream produces. |
| **Enrichment** (`ingestion/plc_genesis.py`) | Pages through the PLC directory's public export (≤ 2 requests/sec) and stores each account's creation time. Accounts not found were created before the window: no per-account lookups needed. |
| **Modeling** (`dbt/`) | Staging → user-day activity, sessions, daily coverage → engagement, creator concentration, ecosystem share, account dimension. Incremental models rebuild only the last 2 days. |
| **Dashboards** (`grafana/`) | **Live pipeline:** freshness, ingest lag, events by action, apps writing to the network. **Product metrics:** DAU/WAU/MAU, stickiness, engagement, concentration, new accounts, completeness. |
| **Scheduling** (`ingestion/scheduler.py`) | dbt and the PLC sync every hour (configurable in `.env`); each job has a time limit, and failures are logged and retried. |

Metric definitions were fixed before analysis: see [`docs/PROJECT_PLAN.md`](docs/PROJECT_PLAN.md) §6.

## 📊 Key Results

### Engineering (measured)

| Check | Result |
|---|---|
| Event freshness | Median **4.1 s**, max **7.7 s** from Bluesky's server time to a stored row |
| Volume | ~4.1M sampled events/day, ~110 bytes/event compressed (~0.45 GB/day) |
| Restart safety | Reader resumes at the exact saved stream position (`gap=0`) |
| Deduplication | A deliberately resent event produced one row after merge |
| DAU / WAU / MAU accuracy | Recomputed with hand-written SQL on the raw table across 31 test days (1 live, 30 synthetic history to exercise the 7- and 28-day windows): **0 mismatches** |
| Incremental models | Incremental runs byte-identical to a full rebuild across the 6 tables checked |
| Account creation dates | Spot-checked against each account's own audit log: **0 mismatches** out of 20 |
| Data quality | 9 dbt models, 26 tests including reconciliation, uniqueness and "no account acts before it was created" |

### Finding so far: a new account ID is not a new user

To label new accounts, the pipeline reads the public directory where Bluesky account IDs (`did:plc`) are registered. In samples taken from December 12 to 15, 2026, between about **90,000 and 375,000 new IDs were registered per day**, against about **24,000 on December 10**. Most of the new IDs pointed to a single server outside Bluesky, while accounts on Bluesky's own servers stayed at roughly 13,000–31,000 per day. In a one-hour test, all 10 new accounts that posted, liked or followed in the sample were hosted by Bluesky.

So the project counts an account as new only if it was created inside the collection window **and** takes a public action. Mass-registered IDs that never act never enter the metrics.

### Product results

Coming after the collection run: DAU/WAU/MAU, stickiness, creator concentration, ecosystem share, and week-4 retention by first-week behavior, each with the date range and number of complete days it covers.

## ⚠️ Limitations

- **Only public write actions.** No views, scrolls, reads or app opens. "Active" means "did something public", which undercounts people who only read.
- **Correlation, not causation.** Q1 compares behaviors; there is no experiment, so it can't show that a behavior causes retention.
- **Sampled totals are estimates.** Counts marked "estimated" are the 10% sample × 10. Rates and shares are unaffected by sampling.
- **Bots aren't separated.** There is no reliable bot flag in the data.
- **Sessions are bursts of public actions** with no 30-minute gap, split at UTC midnight. They are not app sessions.
- **Gaps are excluded, not filled.** Days with under 95% minute coverage are flagged and left out of day-to-day comparisons.
- **Outside view.** These are events Bluesky publishes publicly. This is not Bluesky's internal analytics.
- **Privacy.** No post text or handles are stored, and nothing at the account level is published.

## 🧰 Technical Toolkit

| Area | Tools |
|---|---|
| Streaming | Bluesky Jetstream v2 (WebSocket), Python `websockets`, Redpanda (Kafka API), `confluent-kafka` |
| Storage | ClickHouse 26.3 (Kafka engine, materialized views, ReplacingMergeTree) |
| Transformation | dbt Core 1.12 + dbt-clickhouse (incremental `insert_overwrite`, generic and singular tests, source freshness) |
| Enrichment | PLC directory export (account creation dates) |
| Visualization | Grafana 13 (dashboards provisioned as code) |
| Infrastructure | Docker Compose |

Run it yourself: [`docs/SETUP.md`](docs/SETUP.md).

## 🔗 Related Repositories

| Project | What it shows |
|---|---|
| [Credit Risk Analytics](https://github.com/poornavenkatn08/Credit_Risk_Analytics) | ~307K loan applications modeled in dbt on BigQuery, ~25 automated tests, Tableau dashboard |
| [Maritime Chokepoint Analytics](https://github.com/poornavenkatn08/Maritime_Chokepoint_Anlaytics) | Difference-in-differences event study on satellite AIS shipping data, Databricks + PySpark |

## 🤝 Let's Connect

- LinkedIn: [pneelakantam](https://www.linkedin.com/in/pneelakantam)
- Portfolio: [poornavenkatn08.github.io](https://poornavenkatn08.github.io)
- Email: poornavenkat.n@gmail.com
