# 🦋 Bluesky Product Analytics — Project Plan

**Repo (proposed):** `bluesky-product-analytics`
**Owner:** Poorna Venkat Neelakantam
**Status:** Plan, written 2026-12-06. Source checks were run live on that date (see §2).

---

## 1. Goal

Build a **real-time product analytics pipeline** on live public events from a real consumer app (Bluesky), and use it to answer product questions the way a growth or product-analytics team would.

### Product questions

| # | Question | Main metric |
|---|---|---|
| Q1 | **Activation:** which first-week behaviors are associated with new accounts still being active in week 4? | W4 retention by first-week behavior (correlational) |
| Q2 | **Engagement health:** how sticky is the product, and when do people use it? | DAU/MAU stickiness; activity by hour (UTC) |
| Q3 | **Creator concentration:** how much content comes from a small share of users? | Share of posts from the top 1% / 10% of posters |
| Q4 | **Ecosystem:** how much network activity comes from apps other than Bluesky itself? | Share of events from non-`app.bsky.*` collections |

---

## 2. Data source: verified facts

Checked live on 2026-12-06:

| Item | Finding |
|---|---|
| Endpoint | Jetstream v2: `wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents` (no auth) |
| Volume | ~407 events/sec for `app.bsky.*` (10-second sample), ~677 bytes/event as JSON |
| Daily estimate | ~35M events/day, ~24 GB/day raw JSON at full volume. Re-measure over 24h in Phase 1 |
| Envelope | `{"$type": "message", "payload": {...}}` |
| Commit fields | `did`, `seq`, `time`, `operation` (create/update/delete), `collection`, `rkey`, `cid`, `record` |
| Identity events | Arrive even with a collection filter: `did`, `identity`, `seq`, `time`, `witnessedAt` |
| Delivery | At-least-once, so duplicates are expected |
| Account creation date | `https://plc.directory/{did}/log/audit`: the first entry's `createdAt` is the DID creation time (tested, works) |

**To confirm in Phase 1:**
- What `time` and `witnessedAt` each mean exactly.
- How long the cursor replay window is (the docs don't say).

---

## 3. Architecture

```
Jetstream v2 (WebSocket)
   │
   ▼
Python consumer ──► Redpanda (Kafka API) ──► ClickHouse (Kafka engine + materialized view)
 - 10% user sampling                              │
 - drops post text                                ├──► Grafana: live tiles (seconds-fresh)
 - saves cursor                                   │
                                                  ▼
                                          dbt (dbt-clickhouse), every «15» min
                                                  │
                                                  ▼
                                          Marts ──► Grafana: product metrics (minutes-fresh)

PLC enrichment job (hourly): creation dates for newly seen DIDs ──► ClickHouse dim table
```

### Why each piece

| Component | Reason it's here |
|---|---|
| **Redpanda** | Buffers events if ClickHouse is down or restarting, so nothing is lost. Kafka-compatible, so it draws on your OpenText Kafka experience. Runs as one container |
| **ClickHouse** | Columnar database built for event analytics. Materialized views give the live tiles without needing dbt |
| **dbt** | Tested, documented models for sessions, daily activity and retention. Your existing strength, on a new database |
| **Grafana** | Built for live dashboards, with an official ClickHouse plugin. Tableau Public can't show live data |
| **Docker Compose** | One file runs the whole stack on your Mac or on a cloud VM |

**Honest framing of "real-time":** events reach ClickHouse within seconds (measured in Phase 2: median 4.1 s, max 7.7 s from Bluesky's server time to a stored row, set by ClickHouse's 7.5 s Kafka batch interval). Modeled metrics (retention, stickiness) are refreshed every ~15 minutes, and that's normal for product analytics.

---

## 4. Sampling and privacy

- **Sampling by user:** keep a DID only if `hash(did) % 10 == 0`, so about 10% of users and *all* of their actions are kept. Retention and per-user metrics stay valid. Totals (e.g. DAU) are estimates: multiply by 10 and label them "estimated."
  - Side effect: likes *received* are only partially seen (the people liking a post are also sampled). Q3 therefore uses posts *made*, not likes received.
- **Privacy:** post text is never stored. DIDs are hashed in marts. Only aggregates are published. No handles or individual accounts appear in the dashboard or README.

---

## 5. Data model (dbt)

| Layer | Model | Grain | Notes |
|---|---|---|---|
| Raw | `raw_events` (ClickHouse, ReplacingMergeTree) | one row per `seq` | Deduplicates repeated deliveries on `seq` |
| Staging | `stg_commits` | one event | Typed columns, `event_ts` taken from `time` (server-side), not `record.createdAt` (set by the client app and can be backdated) |
| Staging | `stg_identity` | one event | |
| Intermediate | `int_user_daily_activity` | user × day | Counts of posts, likes, reposts, follows, deletes |
| Intermediate | `int_sessions` | session | New session after a «30»-min gap |
| Dimension | `dim_users` | user | First seen, PLC `created_at`, `is_new_in_window`, DID method |
| Mart | `fct_daily_engagement` | day | DAU/WAU/MAU, stickiness |
| Mart | `fct_new_user_cohorts` | creation week | Activation behaviors + W1–W4 retention |
| Mart | `fct_creator_concentration` | day / week | Top-1% / top-10% share of posts |
| Mart | `fct_ecosystem_share` | day × collection namespace | Q4 |
| Ops | `ops_ingestion_health` | 5-min bucket | Events/min, lag (`now − max(event_ts)`), gaps |

**dbt tests:**
- `unique` + `not_null` on `seq`
- `accepted_values` on `operation`
- `relationships` from activity to `dim_users`
- source freshness: warn at 5 min, error at 30 min

---

## 6. Metric definitions (fixed before analysis)

| Metric | Definition |
|---|---|
| **Active user (day d, UTC)** | DID with ≥1 `create` of a post, like, repost or follow on day d. Profile edits, deletes and identity events don't count |
| **DAU / WAU / MAU** | Distinct active users over 1 / 7 / 28 days (rolling) |
| **Stickiness** | Average DAU over the last 28 days ÷ MAU over the same 28 days |
| **New user** | `did:plc` account whose PLC creation date falls inside the collection window. `did:web` accounts are excluded and counted separately |
| **W4 retained** | New user active on at least one day in days 22–28 after creation «confirm window» |
| **Activation candidates** | First-7-day counts of follows, posts, likes and replies. Thresholds are picked on the first half of cohorts and checked on the second half |

---

## 7. Hosting

| Option | Pros | Cons |
|---|---|---|
| **MacBook** | Free, already set up | Collection stops while it sleeps, leaving gaps in DAU and retention |
| **Oracle Cloud Always Free (Arm VM)** | Free, always on | Limit is now 2 OCPU / 12 GB RAM (halved in 2026). Users report free capacity being unavailable in some regions |

**Plan:** build Phases 0–4 on the Mac, then move the same Docker Compose stack to an always-on VM for the long collection run (Phase 6). «your hosting decision»

**Storage estimate (to re-measure):** ~24 GB/day raw × 10% sample ≈ 2.4 GB/day before compression, and less once post text is dropped and ClickHouse compresses it. Phase 1 measures the real number before anything is decided.

---

## 8. Phases

| Phase | Work | Verify |
|---|---|---|
| **0. Setup** | Repo, `.gitignore` (data folders excluded *before* the first commit), `docker-compose.yml` (Redpanda, ClickHouse, Grafana) | All 3 containers healthy, and ClickHouse and Grafana UIs open |
| **1. Ingestion** | Python consumer: connect, sample, drop text, produce to Redpanda, save the cursor every N events, reconnect with backoff | 1-hour run with a stable events/min. Kill and restart: resumes from the cursor, and the `seq` gap is reported. Duplicate rate measured. 24h volume measured |
| **2. Landing** | ClickHouse Kafka engine table + materialized view into `raw_events` | Rows in ClickHouse match messages produced, minus duplicates |
| **3. dbt models** | Staging → intermediate → marts (§5) | `dbt build` passes all tests, and spot-checked DAU matches a hand-written SQL query |
| **4. Enrichment** | Hourly PLC lookup for newly seen DIDs (cached, rate-limited, polite user agent) | % of DIDs resolved. Failures logged, not dropped |
| **5. Dashboards** | Grafana live page (events/min, today's estimated DAU, lag) + product page (stickiness, cohorts, concentration, ecosystem) | Lag tile < 1 min, and the freshness alert fires when the consumer is stopped |
| **6. Collection run** | Run ≥ **6 weeks** on an always-on host | Gap log reviewed weekly |
| **7. Analysis + docs** | `METRICS.md`, `FINDINGS.md` (with limitations), `README.md` in house style | Every number in the README traces to a query in the repo |

**Timeline note:** Q1 (W4 retention) needs new-user cohorts that are at least 4 weeks old. The first activation results are possible about **5 weeks after collection starts.** Q2–Q4 have usable results within the first week.

---

## 9. Limitations (README will state these)

- **Only public write actions.** No views, scrolls, reads, app opens or sign-up funnels. "Active" means "did something public," which undercounts people who only read.
- **No experiments.** Q1 is correlational. It can't show that following more accounts *causes* retention.
- **Bots** can't be reliably separated. A heuristic filter (e.g. extreme actions/hour) is used as a sensitivity check, not as ground truth.
- **Sampled totals** are estimates (×10).
- **Gaps** in collection (outages, restarts beyond the replay window) are logged and excluded from affected metrics rather than filled in.
- **Third-party source:** these are public events that Bluesky publishes. This is an outside view of the network, not Bluesky's internal analytics.
- **New account IDs ≠ new users** (found in Phase 4): in mid-December 2026, most new did:plc IDs (~200k–375k/day vs ~24k/day on Dec 10) pointed to a single non-Bluesky server. The project counts an account as new only if it was created inside the PLC window **and** acts publicly in the sampled stream; IDs that never post, like, repost or follow never enter the metrics.

---

## 10. Repo layout

```
bluesky-product-analytics/
├── docker-compose.yml
├── ingestion/            # consumer.py, sampling, cursor store, PLC enrichment
├── clickhouse/           # DDL: Kafka engine, raw table, materialized views
├── dbt/                  # models/{staging,intermediate,marts,ops}, tests
├── grafana/              # provisioned dashboards (JSON) + datasource
├── docs/                 # METRICS.md, FINDINGS.md, architecture diagram
└── README.md
```

---

## 11. Open decisions for Poorna

1. Hosting for the collection run (§7)
2. Sample rate: 10% proposed (§4)
3. Session gap: 30 min proposed (§5)
4. W4 retention window: days 22–28 proposed (§6)
