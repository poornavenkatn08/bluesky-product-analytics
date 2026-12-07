# Setup (Phase 0)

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

Note: Grafana logs a warning about a missing `provisioning/dashboards` folder. That's expected until Phase 5 adds dashboards.
