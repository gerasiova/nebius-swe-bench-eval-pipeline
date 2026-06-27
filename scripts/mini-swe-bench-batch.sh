#!/usr/bin/env bash
set -euo pipefail

SPLIT="${SPLIT:-test}"
SUBSET="${SUBSET:-verified}"
TASK_SLICE="${TASK_SLICE:-0:3}"
MODEL="${MODEL:-nebius/moonshotai/Kimi-K2.6}"
WORKERS="${WORKERS:-3}"
OUTPUT_DIR="${OUTPUT_DIR:-trajectories}"

MSWEA_CONFIG=$(set +o pipefail; find /mlops-assignment/.venv/lib /opt/project/.venv/lib /home/airflow/.local/lib /usr/local/lib -name "swebench.yaml" -path "*/minisweagent/config/benchmarks/*" 2>/dev/null | head -1)

MSWEA_COST_TRACKING=ignore_errors mini-extra swebench \
    --subset "$SUBSET" \
    --split "$SPLIT" \
    --slice "$TASK_SLICE" \
    --model "$MODEL" \
    --config "$MSWEA_CONFIG" \
    --workers "$WORKERS" \
    -o "$OUTPUT_DIR"
