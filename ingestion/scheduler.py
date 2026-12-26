"""Phase 5: keeps the models fresh.

- every 60 min: PLC account-creation sync (ingestion/plc_genesis.py)
- every 15 min: dbt build (models + tests), then dbt source freshness

Runs both once at start. A failed run is logged and retried at the next interval;
it never stops the loop. Ctrl+C stops it after the current job finishes.

Usage (from the repo root, with .venv active):
  caffeinate -i python ingestion/scheduler.py
"""

import logging
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DBT = str(Path(sys.executable).with_name("dbt"))  # the dbt installed in this same .venv

log = logging.getLogger("scheduler")
stopping = False


def load_env() -> None:
    """Read ../.env so the scheduler works without `source .env`."""
    env_file = ROOT / ".env"
    if not env_file.exists():
        raise SystemExit(f"{env_file} not found: copy .env.example to .env first")
    for line in env_file.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())


def run(name: str, cmd: list[str], cwd: Path, timeout_secs: int) -> bool:
    log.info("%s started", name)
    started = time.monotonic()
    try:
        # stdin=DEVNULL: a job can never sit waiting for keyboard input
        proc = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True,
                              stdin=subprocess.DEVNULL, timeout=timeout_secs)
    except subprocess.TimeoutExpired:
        log.error("%s TIMED OUT after %d min; stopped it, will retry next interval", name, timeout_secs // 60)
        return False
    secs = time.monotonic() - started
    lines = (proc.stdout + proc.stderr).strip().splitlines()
    summary = next((l for l in reversed(lines) if "Done." in l or "done:" in l), lines[-1] if lines else "")
    if proc.returncode == 0:
        log.info("%s ok in %.0fs | %s", name, secs, summary.strip())
        return True
    problems = [l for l in lines if "ERROR" in l or "FAIL" in l or "Error" in l][:10]
    log.error("%s FAILED (exit %s) in %.0fs | %s", name, proc.returncode, secs, summary.strip())
    for line in problems:
        log.error("  %s", line.strip())
    return False


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_env()
    # Read the intervals only after .env is loaded, so settings there take effect.
    dbt_every_secs = int(os.getenv("DBT_EVERY_MINUTES", "15")) * 60
    plc_every_secs = int(os.getenv("PLC_EVERY_MINUTES", "60")) * 60
    os.environ.setdefault("DBT_USE_COLORS", "false")  # keep colour codes out of the log
    # dbt's anonymous usage stats make a network call on every run; on some networks it stalls.
    os.environ.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    if not Path(DBT).exists():
        raise SystemExit(f"dbt not found at {DBT}: activate .venv and pip install -r requirements.txt")

    def stop(*_):
        global stopping
        stopping = True
        log.info("stopping after the current job...")

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    next_plc = next_dbt = 0.0
    log.info("scheduler started: dbt every %d min, PLC sync every %d min",
             dbt_every_secs // 60, plc_every_secs // 60)
    while not stopping:
        now = time.monotonic()
        if now >= next_plc:
            run("plc sync", [sys.executable, "ingestion/plc_genesis.py"], ROOT, timeout_secs=50 * 60)
            next_plc = now + plc_every_secs
        if not stopping and now >= next_dbt:
            run("dbt build", [DBT, "build"], ROOT / "dbt", timeout_secs=10 * 60)
            run("freshness", [DBT, "source", "freshness"], ROOT / "dbt", timeout_secs=5 * 60)
            next_dbt = now + dbt_every_secs
        for _ in range(30):  # sleep in short steps so Ctrl+C is quick
            if stopping:
                break
            time.sleep(1)
    log.info("stopped")


if __name__ == "__main__":
    main()
