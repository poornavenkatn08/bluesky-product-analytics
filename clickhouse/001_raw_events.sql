-- Phase 2: Redpanda -> ClickHouse landing.
-- Safe to re-run: every statement uses IF NOT EXISTS.
--
--   kafka_events (Kafka engine: reads the topic, stores nothing)
--        │  mv_kafka_to_raw (materialized view: parses each message)
--        ▼
--   raw_events (ReplacingMergeTree on seq: duplicates collapse on merge)

CREATE DATABASE IF NOT EXISTS bluesky;

-- 1. Raw landing table. One row per stream event (seq).
--    Duplicates (the stream is at-least-once) are removed by ReplacingMergeTree
--    during background merges; queries that must be exact use FINAL.
CREATE TABLE IF NOT EXISTS bluesky.raw_events
(
    seq                UInt64,
    event_time         DateTime64(6, 'UTC'),      -- Jetstream server time, not client-set createdAt
    did                String,
    kind               LowCardinality(String),    -- commit | identity | account | sync
    operation          LowCardinality(String),    -- create | update | delete ('' if not a commit)
    collection         LowCardinality(String),
    rkey               String,
    record_type        LowCardinality(String),
    record_created_at  Nullable(DateTime64(3, 'UTC')),  -- client-set; kept for comparison only
    subject            String,                    -- liked/reposted post URI, or followed/blocked DID
    is_reply           Nullable(Bool),
    embed_type         LowCardinality(String),
    langs              Array(LowCardinality(String)),
    account_active     Nullable(Bool),
    account_status     LowCardinality(String),
    raw                String CODEC(ZSTD(3)),     -- slimmed JSON as received, for reprocessing
    ingested_at        DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMMDD(event_time)
ORDER BY seq;

-- 2. Kafka engine table: a live reader on the topic. Each message as one string.
CREATE TABLE IF NOT EXISTS bluesky.kafka_events
(
    msg String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'bsky.events',
    kafka_group_name = 'clickhouse_raw_events',
    kafka_format = 'JSONAsString',
    kafka_num_consumers = 1;

-- 3. Materialized view: parses each message into raw_events as it arrives.
--    Uses OrNull parsing so one malformed message can't stall the stream.
CREATE MATERIALIZED VIEW IF NOT EXISTS bluesky.mv_kafka_to_raw
TO bluesky.raw_events
AS
SELECT
    JSONExtractUInt(msg, 'seq')                                             AS seq,
    ifNull(parseDateTime64BestEffortOrNull(JSONExtractString(msg, 'time'), 6, 'UTC'),
           now64(6, 'UTC'))                                                AS event_time,
    JSONExtractString(msg, 'did')                                           AS did,
    splitByChar('#', JSONExtractString(msg, '$type'))[-1]                   AS kind,
    JSONExtractString(msg, 'operation')                                     AS operation,
    JSONExtractString(msg, 'collection')                                    AS collection,
    JSONExtractString(msg, 'rkey')                                          AS rkey,
    JSONExtractString(msg, 'record', 'type')                                AS record_type,
    parseDateTime64BestEffortOrNull(JSONExtractString(msg, 'record', 'created_at'), 3, 'UTC')
                                                                            AS record_created_at,
    JSONExtractString(msg, 'record', 'subject')                             AS subject,
    if(JSONHas(msg, 'record', 'is_reply'),
       JSONExtractBool(msg, 'record', 'is_reply'), NULL)                    AS is_reply,
    JSONExtractString(msg, 'record', 'embed_type')                          AS embed_type,
    JSONExtract(msg, 'record', 'langs', 'Array(String)')                    AS langs,
    if(JSONHas(msg, 'active'), JSONExtractBool(msg, 'active'), NULL)        AS account_active,
    JSONExtractString(msg, 'status')                                        AS account_status,
    msg                                                                     AS raw
FROM bluesky.kafka_events;
