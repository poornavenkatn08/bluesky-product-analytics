"""Phase 4: record when accounts were created, from the PLC directory's public export.

The export lists every DID operation in time order. An account's first ("genesis")
operation has prev = null, and its timestamp is the account's creation time. This
script pages through the export from a start time and stores only genesis rows.

Any sampled account that is NOT in plc_genesis was created before the sync started.
That avoids one lookup per account.

Usage:
  python ingestion/plc_genesis.py                    # catch up to now, then exit
  python ingestion/plc_genesis.py --start 2026-12-13T00:00:00Z   # first run only
  python ingestion/plc_genesis.py --check 20         # spot-check against per-account audit logs
"""

import argparse
import base64
import json
import logging
import os
import random
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

PLC = "https://plc.directory"
PAGE = 1000                                   # max operations per export request
PAUSE_SECS = 0.5                              # politeness: at most 2 requests per second
CURSOR_FILE = Path(os.getenv("PLC_CURSOR_FILE", "data/plc_cursor.json"))
CH_URL = os.getenv("CLICKHOUSE_HTTP", "http://localhost:8123/")
USER_AGENT = "bluesky-product-analytics (portfolio project; github.com/poornavenkatn08)"

log = logging.getLogger("plc")


def http_get(url: str, retries: int = 6) -> bytes:
    for attempt in range(retries):
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise
            wait = min(2 ** attempt * 5, 300)
            log.warning("HTTP %s from PLC; retrying in %ss", e.code, wait)
        except (urllib.error.URLError, TimeoutError) as e:
            wait = min(2 ** attempt * 5, 300)
            log.warning("network error %r; retrying in %ss", e, wait)
        time.sleep(wait)
    raise RuntimeError(f"giving up on {url}")


def clickhouse(query: str, body: bytes | None = None) -> str:
    auth = base64.b64encode(
        f"{os.environ['CLICKHOUSE_USER']}:{os.environ['CLICKHOUSE_PASSWORD']}".encode()
    ).decode()
    req = urllib.request.Request(
        CH_URL + "?" + urllib.parse.urlencode({"query": query}),
        data=body, headers={"Authorization": f"Basic {auth}"},
    )
    with urllib.request.urlopen(req, timeout=120) as r:
        return r.read().decode()


def parse_ts(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def fmt_ts(d: datetime) -> str:
    return d.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def pds_host(op: dict) -> str:
    endpoint = ((op.get("services") or {}).get("atproto_pds") or {}).get("endpoint", "")
    return urllib.parse.urlparse(endpoint).hostname or ""


def default_start() -> str:
    """Start of the earliest hour that has events in raw_events."""
    first = clickhouse("SELECT toStartOfHour(min(event_time)) FROM bluesky.raw_events FORMAT TSV").strip()
    if not first or first.startswith("1970"):
        raise SystemExit("raw_events is empty; start the stream reader first or pass --start")
    return first.replace(" ", "T") + "Z"


def sync(start: str | None) -> None:
    if CURSOR_FILE.exists():
        after = json.loads(CURSOR_FILE.read_text())["after"]
    else:
        after = start or default_start()
        log.info("first run: starting from %s", after)

    pages = genesis_total = 0
    while True:
        lines = http_get(f"{PLC}/export?count={PAGE}&after={urllib.parse.quote(after)}").splitlines()
        ops = [json.loads(l) for l in lines if l.strip()]
        if not ops:
            break
        rows = [
            {"did": o["did"], "created_at": o["createdAt"].replace("T", " ").rstrip("Z"),
             "pds_host": pds_host(o["operation"])}
            for o in ops
            if o["operation"].get("prev") is None and o["did"].startswith("did:plc:")
        ]
        if rows:
            clickhouse("INSERT INTO bluesky.plc_genesis (did, created_at, pds_host) FORMAT JSONEachRow",
                       "\n".join(json.dumps(r) for r in rows).encode())
        # Step back 1 ms so operations sharing the last timestamp aren't skipped.
        # The repeats this causes collapse in ReplacingMergeTree.
        last = parse_ts(ops[-1]["createdAt"])
        after = fmt_ts(last - timedelta(milliseconds=1))
        CURSOR_FILE.parent.mkdir(parents=True, exist_ok=True)
        CURSOR_FILE.write_text(json.dumps({"after": after}))  # saved only after the insert succeeded

        pages += 1
        genesis_total += len(rows)
        if pages % 50 == 0:
            log.info("pages=%d genesis=%d now at %s", pages, genesis_total, after)
        if len(ops) < PAGE:
            break  # caught up with the live edge
        time.sleep(PAUSE_SECS)
    log.info("done: pages=%d genesis rows=%d cursor=%s", pages, genesis_total, after)


def check(n: int) -> None:
    """Compare stored creation dates with each account's own audit log."""
    mismatches = 0
    new = clickhouse(f"SELECT did, toString(created_at) FROM bluesky.plc_genesis FINAL "
                     f"ORDER BY rand() LIMIT {n} FORMAT TSV").split("\n")
    for line in filter(None, new):
        did, stored = line.split("\t")
        first = json.loads(http_get(f"{PLC}/{did}/log/audit"))[0]["createdAt"]
        ok = parse_ts(first) == parse_ts(stored.replace(" ", "T") + "Z")
        mismatches += not ok
        print(f"{'OK ' if ok else 'BAD'} new  {did}  stored={stored}  audit={first}")
        time.sleep(PAUSE_SECS)

    start = clickhouse("SELECT min(created_at) FROM bluesky.plc_genesis FORMAT TSV").strip()
    old = clickhouse(
        f"SELECT DISTINCT did FROM bluesky.raw_events WHERE startsWith(did, 'did:plc:') "
        f"AND did NOT IN (SELECT did FROM bluesky.plc_genesis) ORDER BY rand() LIMIT {n} FORMAT TSV"
    ).split("\n")
    for did in filter(None, old):
        first = json.loads(http_get(f"{PLC}/{did}/log/audit"))[0]["createdAt"]
        ok = parse_ts(first) < parse_ts(start.replace(" ", "T") + "Z")
        mismatches += not ok
        print(f"{'OK ' if ok else 'BAD'} old  {did}  audit={first}  (sync start {start})")
        time.sleep(PAUSE_SECS)
    print(f"\n{mismatches} mismatches out of {2 * n} checked")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", help="ISO time to start from on the first run (default: first hour of raw_events)")
    ap.add_argument("--check", type=int, metavar="N", help="spot-check N new and N older accounts")
    args = ap.parse_args()
    if args.check:
        check(args.check)
    else:
        sync(args.start)


if __name__ == "__main__":
    main()
