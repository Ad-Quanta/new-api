#!/usr/bin/env bash

set -euo pipefail

analysis_dir=/data/stacks/new-api/src/analytics/llm_turn_analysis
ray_cli=${RAY_JOB_CLI:-/opt/ray/.venv/bin/ray}
ray_api_address=${RAY_API_ADDRESS:-http://127.0.0.1:8265}
window_start=${1:-1970-01-01 00:00:00+08:00}
window_end=${2:-$(date '+%Y-%m-%d %H:%M:%S%:z')}
window_date=${window_start%% *}
window_key=${window_date//-/}
submission_id=${RAY_JOB_SUBMISSION_ID:-llm-turn-${window_key}-$(date '+%Y%m%d%H%M%S')}

if [[ ! -x "$ray_cli" ]]; then
    printf 'Ray Jobs CLI not found: %s\n' "$ray_cli" >&2
    exit 1
fi

printf 'Submitting %s for [%s, %s)\n' \
    "$submission_id" "$window_start" "$window_end"

exec "$ray_cli" job submit \
    --address "$ray_api_address" \
    --submission-id "$submission_id" \
    --log-style record \
    --log-color false \
    --runtime-env-json '{"env_vars":{"RAY_DEDUP_LOGS":"0"}}' \
    --working-dir "$analysis_dir" \
    -- \
    python pipeline.py \
        --from "$window_start" \
        --to "$window_end" \
        --clickhouse-env-file /ray/home/llm-analysis/clickhouse.env \
        --skip-schema
