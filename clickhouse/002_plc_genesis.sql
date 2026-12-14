-- Phase 4: account creation dates from the PLC directory export.
-- One row per did:plc account created since the sync started (its "genesis" operation).
-- Safe to re-run.

CREATE TABLE IF NOT EXISTS bluesky.plc_genesis
(
    did         String,
    created_at  DateTime64(3, 'UTC'),
    pds_host    LowCardinality(String),   -- server hosting the account at creation, e.g. bsky.network
    loaded_at   DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(loaded_at)    -- re-fetched pages collapse to one row per DID
ORDER BY did;
