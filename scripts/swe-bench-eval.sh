#!/usr/bin/env bash
set -euo pipefail

PREDICTIONS_PATH="${PREDICTIONS_PATH:-trajectories/preds.json}"
WORKERS="${WORKERS:-3}"
RUN_ID="${RUN_ID:-test}"

python -m swebench.harness.run_evaluation \
    --dataset_name princeton-nlp/SWE-bench_Verified \
    --predictions_path "$PREDICTIONS_PATH" \
    --max_workers "$WORKERS" \
    --run_id "$RUN_ID"
