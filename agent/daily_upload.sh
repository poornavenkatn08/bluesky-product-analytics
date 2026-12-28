#!/bin/bash
# Export finished days and upload the totals to S3. Run daily by launchd at 7:30 PM Chicago time
# (1:30 AM UTC in winter), after dbt has processed the finished UTC day.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a

echo "--- $(date)"
.venv/bin/python agent/export_daily.py
for file in hourly daily; do
  aws s3 cp "data/agent/$file.json" "s3://bluesky-analytics-poorna-2026/daily/$file.json" --profile bluesky-uploader --no-progress
done
