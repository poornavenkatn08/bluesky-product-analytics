"""Phase 1: Bluesky Jetstream v2 -> 10% user sample -> slimmed events -> Redpanda.

- Keeps every event from ~10% of accounts (stable hash of the DID), so per-user
  metrics such as retention stay valid.
- Never forwards post text or third-party app record contents.
- Saves the stream cursor (seq) only after Redpanda has acknowledged everything
  sent so far, so a restart can't skip events. Delivery is at-least-once;
  duplicates are removed downstream on `seq`.
"""

import asyncio
import hashlib
import json
import logging
import os
import signal
import time
from pathlib import Path

import websockets
from confluent_kafka import KafkaException, Producer

JETSTREAM_URL = os.getenv(
    "JETSTREAM_URL",
    "wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents",
)
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
TOPIC = os.getenv("KAFKA_TOPIC", "bsky.events")
SAMPLE_MOD = int(os.getenv("SAMPLE_MOD", "10"))  # keep 1 in N accounts
CURSOR_FILE = Path(os.getenv("CURSOR_FILE", "data/cursor.json"))
CHECKPOINT_SECS = 5
STATS_SECS = int(os.getenv("STATS_SECS", "60"))
USER_AGENT = "bluesky-product-analytics (portfolio project; github.com/poornavenkatn08)"

log = logging.getLogger("consumer")


def in_sample(did: str) -> bool:
    """Stable across runs and machines: same DID -> same answer."""
    return int.from_bytes(hashlib.sha256(did.encode()).digest()[:8], "big") % SAMPLE_MOD == 0


def slim(p: dict) -> dict:
    """Keep only the fields the models need. Drops text, handles, media, and
    anything inside records from non-Bluesky apps."""
    out = {k: p[k] for k in ("$type", "did", "seq", "time") if k in p}
    if "operation" in p:  # commit
        out.update({k: p.get(k) for k in ("operation", "collection", "rkey")})
        rec = p.get("record") or {}
        if (p.get("collection") or "").startswith("app.bsky.") and rec:
            subj = rec.get("subject")
            slim_rec = {
                "type": rec.get("$type"),
                "created_at": rec.get("createdAt"),
                # like/repost: {"uri", "cid"} -> uri; follow/block: a DID string
                "subject": subj.get("uri") if isinstance(subj, dict) else subj,
            }
            if p.get("collection") == "app.bsky.feed.post":
                slim_rec["is_reply"] = "reply" in rec
                slim_rec["embed_type"] = (rec.get("embed") or {}).get("$type")
                slim_rec["langs"] = rec.get("langs")
            out["record"] = slim_rec
    elif "active" in p:  # account status change
        out.update({"active": p.get("active"), "status": p.get("status")})
    return out


def load_cursor():
    if CURSOR_FILE.exists():
        return json.loads(CURSOR_FILE.read_text())["seq"]
    return None


def save_cursor(seq: int) -> None:
    CURSOR_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = CURSOR_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps({"seq": seq, "saved_at": time.time()}))
    tmp.replace(CURSOR_FILE)  # atomic: never leaves a half-written file


class Stats:
    def __init__(self):
        self.reset()
        self.delivery_errors = 0

    def reset(self):
        self.seen = self.kept = 0
        self.started = time.monotonic()
        self.last_event_time = None


async def run(stop: asyncio.Event) -> None:
    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "enable.idempotence": True,   # no duplicates from producer retries
        "compression.type": "zstd",
        "linger.ms": 50,
    })
    # Fail fast with a clear message if Redpanda or the topic isn't there.
    try:
        topics = producer.list_topics(timeout=10).topics
    except KafkaException as exc:
        raise SystemExit(
            f"Can't reach Redpanda at {KAFKA_BOOTSTRAP}. Is Docker Desktop open and does "
            f"`docker compose ps` show redpanda as healthy? ({exc})"
        )
    if TOPIC not in topics:
        raise SystemExit(
            f"Topic '{TOPIC}' doesn't exist yet. Create it with:\n"
            f"  docker exec redpanda rpk topic create {TOPIC} -p 3 -c retention.ms=259200000"
        )

    stats = Stats()

    def on_delivery(err, _msg):
        if err is not None:
            stats.delivery_errors += 1
            log.error("delivery failed: %s", err)

    cursor = load_cursor()
    last_seq = cursor
    backoff = 1
    next_ckpt = time.monotonic() + CHECKPOINT_SECS
    next_stats = time.monotonic() + STATS_SECS

    def checkpoint():
        remaining = producer.flush(30)
        if remaining or stats.delivery_errors:
            # Don't advance the cursor past events Redpanda hasn't confirmed.
            raise RuntimeError(f"{remaining} undelivered, {stats.delivery_errors} delivery errors")
        if last_seq is not None:
            save_cursor(last_seq)

    while not stop.is_set():
        url = JETSTREAM_URL + (f"?cursor={last_seq}" if last_seq is not None else "")
        log.info("connecting (cursor=%s)", last_seq)
        try:
            async with websockets.connect(
                url, max_size=2**22, ping_interval=20, user_agent_header=USER_AGENT
            ) as ws:
                backoff = 1
                first = True
                async for frame in ws:
                    payload = json.loads(frame).get("payload") or {}
                    seq, did = payload.get("seq"), payload.get("did")
                    if seq is None or did is None:
                        log.warning("skipping frame without seq/did: %s", str(frame)[:200])
                        continue
                    if first:
                        if last_seq is not None:
                            log.info("resumed: cursor=%s first seq=%s (gap=%s)", last_seq, seq, seq - last_seq)
                        first = False

                    stats.seen += 1
                    stats.last_event_time = payload.get("time")
                    if in_sample(did):
                        value = json.dumps(slim(payload), separators=(",", ":"))
                        while True:
                            try:
                                producer.produce(TOPIC, key=did, value=value, on_delivery=on_delivery)
                                break
                            except BufferError:  # local queue full: let it drain
                                producer.poll(0.5)
                        stats.kept += 1
                    producer.poll(0)
                    last_seq = seq

                    now = time.monotonic()
                    if now >= next_ckpt:
                        checkpoint()
                        next_ckpt = now + CHECKPOINT_SECS
                    if now >= next_stats:
                        secs = now - stats.started
                        log.info(
                            "events/s=%.0f kept/s=%.0f kept=%.1f%% last_event_time=%s cursor=%s",
                            stats.seen / secs, stats.kept / secs,
                            100 * stats.kept / max(stats.seen, 1), stats.last_event_time, last_seq,
                        )
                        stats.reset()
                        next_stats = now + STATS_SECS
                    if stop.is_set():
                        break
        except (websockets.ConnectionClosed, websockets.InvalidStatus, OSError, asyncio.TimeoutError) as exc:
            log.warning("connection problem: %r; retrying in %ss", exc, backoff)
            checkpoint()
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    checkpoint()
    log.info("stopped cleanly at cursor=%s", last_seq)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = asyncio.Event()
    loop = asyncio.new_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    loop.run_until_complete(run(stop))


if __name__ == "__main__":
    main()
