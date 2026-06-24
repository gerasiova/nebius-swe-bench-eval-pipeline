#!/usr/bin/env bash
set -euo pipefail

SPLIT="${SPLIT:-test}"
SUBSET="${SUBSET:-verified}"
TASK_SLICE="${TASK_SLICE:-0:3}"
MODEL="${MODEL:-nebius/moonshotai/Kimi-K2.6}"
WORKERS="${WORKERS:-3}"
OUTPUT_DIR="${OUTPUT_DIR:-trajectories}"

SITE_PACKAGES=$(python -c "import site; print(site.getsitepackages()[0])")
MSWEA_CONFIG="$SITE_PACKAGES/minisweagent/config/benchmarks/swebench.yaml"

MSWEA_COST_TRACKING=ignore_errors mini-extra swebench \
    --subset "$SUBSET" \
    --split "$SPLIT" \
    --slice "$TASK_SLICE" \
    --model "$MODEL" \
    --config "$MSWEA_CONFIG" \
    --workers "$WORKERS" \
    -o "$OUTPUT_DIR"
