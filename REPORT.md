# Report: Evaluation Pipeline for Coding-Agent Experiments

## Architecture

The pipeline is implemented as an Airflow DAG (`dags/evaluate_agent.py`) with four sequential tasks:

```
prepare_run → run_agent → run_eval → summarize_and_log
```

**`prepare_run`** reads Airflow parameters, generates a `run_id` (timestamp-based if not provided), creates the run directory `runs/<run-id>/`, and writes `config.json` with all experiment parameters.

**`run_agent`** calls `scripts/mini-swe-bench-batch.sh` via subprocess, passing parameters as environment variables. The script runs `mini-extra swebench` (mini-swe-agent) against the selected SWE-bench instances. Results (trajectories, `preds.json`) are written directly to `runs/<run-id>/run-agent/`.

**`run_eval`** calls `scripts/swe-bench-eval.sh` via subprocess, pointing it to `preds.json` from the previous step. The SWE-bench harness applies each patch in an isolated Docker container and runs the relevant unit tests. Evaluation logs and the summary report are moved to `runs/<run-id>/run-eval/`.

**`summarize_and_log`** parses the evaluation summary, writes `runs/<run-id>/metrics.json` and `manifest.json`, then logs parameters and metrics to MLflow.

The scripts (`mini-swe-bench-batch.sh`, `swe-bench-eval.sh`) are fully parametrized via environment variables with sensible defaults, so they can also be run manually outside Airflow.

## Setup

**Prerequisites:** Docker installed and running, `uv` installed.

```bash
git clone <repo-url>
cd <repo-folder>
cp .env.example .env
# Add your NEBIUS_API_KEY to .env
uv sync
```

**Pre-pull Docker images** (one-time, images are cached after first pull):

The SWE-bench harness pulls per-instance Docker images on first use. For the default slice (`0:3` of `verified/test`), pre-pull the three astropy images:

```bash
docker pull docker.io/swebench/sweb.eval.x86_64.astropy_1776_astropy-12907:latest
docker pull docker.io/swebench/sweb.eval.x86_64.astropy_1776_astropy-13033:latest
docker pull docker.io/swebench/sweb.eval.x86_64.astropy_1776_astropy-13236:latest
```

## Docker Compose Deployment

Альтернативный способ запуска — весь стек в контейнерах одной командой.

**Services:**
- `postgres` — metadata DB for Airflow
- `mlflow` — MLflow tracking server at `http://localhost:5000`
- `airflow-webserver` — Airflow UI at `http://localhost:8080`
- `airflow-scheduler` — DAG scheduler

The project directory is bind-mounted into Airflow containers at `/opt/project`, so DAGs, scripts, and the host `.venv` (with mini-swe-agent and swebench) are available without rebuilding the image. Run artifacts appear under `runs/` on the host as usual.

**First-time setup:**

```bash
docker compose build
docker compose run --rm airflow-init   # init DB + create admin user
```

**Start all services:**

```bash
docker compose up -d
```

**Stop:**

```bash
docker compose down
```

MLflow data persists in `mlruns.db` and `mlruns_artifacts/` in the project directory (bind-mounted into all containers), so it survives container restarts. To reset MLflow state: `rm mlruns.db`.

**Credentials:** Airflow UI login is `admin` / `admin`.

> **Note:** `NEBIUS_API_KEY` and `DOCKER_GID` are read automatically from `.env`. Find your Docker GID with `getent group docker | cut -d: -f3` and add it to `.env`.

## Screenshots

**Airflow DAG — completed pipeline run:**

![Airflow DAG](screenshots/airflow_dag.png)

**Airflow — run history:**

![Airflow Runs](screenshots/airflow_runs.png)

**MLflow — logged evaluation runs:**

![MLflow Runs](screenshots/mlflow_runs.png)

## Running the Pipeline (Docker Compose)

Start all services:

```bash
docker compose up -d
```

Open Airflow at `http://localhost:8080` (login: `admin` / `admin`), find `evaluate_agent`, click **Trigger DAG w/ config**. MLflow UI is at `http://localhost:5000`.

## Running the Pipeline (standalone)

Start Airflow (runs on port 8080):

```bash
bash run-airflow-standalone.sh
```

Open `http://localhost:8080` (login: `admin` / `admin`), find the `evaluate_agent` DAG, and click **Trigger DAG w/ config**. The default parameters run 3 instances from `verified/test` with model `nebius/moonshotai/Kimi-K2.6`:

```json
{
  "split": "test",
  "subset": "verified",
  "workers": 3,
  "model": "nebius/moonshotai/Kimi-K2.6",
  "task_slice": "0:3",
  "run_id": "",
  "cost_limit": 0
}
```

Leave `run_id` empty to auto-generate a timestamp-based ID.

## Artifact Layout

Each run produces a self-contained directory:

```
runs/<run-id>/
  config.json              # full experiment parameters
  metrics.json             # resolved_count, resolved_rate, per-instance status
  manifest.json            # paths to all artifacts for this run
  run-agent/
    preds.json             # generated patches (one per instance)
    <instance-id>/
      <instance-id>.traj.json   # full agent trajectory
    exit_statuses_*.yaml   # mini-swe-agent exit codes
    minisweagent.log       # agent runtime log
  run-eval/
    logs/
      <model>/<instance-id>/
        report.json        # pass/fail per test
        patch.diff         # applied patch
        test_output.txt    # raw test runner output
        run_instance.log   # harness log
    reports/
      <model>.<run-id>.json    # summary: totals, resolved_ids, unresolved_ids
```

To reproduce any run from its directory: the `config.json` contains all parameters needed to re-trigger the same experiment via the Airflow UI (or by calling the scripts directly with the same env vars).

## MLflow Tracking

Start the MLflow UI:

```bash
uv run mlflow ui --backend-store-uri sqlite:///mlruns.db
```

Open `http://localhost:5000`, navigate to experiment **swe-bench-eval**. Each DAG run creates one MLflow run named by `run_id` with:

- **Parameters:** `split`, `subset`, `workers`, `model`, `task_slice`, `cost_limit`, `run_id`
- **Metrics:** `submitted_instances`, `resolved_instances`, `resolved_rate`
- **Artifacts:** `metrics.json`, `config.json`

## Completed Run Example

### Docker Compose run

**Run ID:** `20260625_203000`  
**Model:** `nebius/moonshotai/Kimi-K2.6`  
**Dataset:** SWE-bench Verified, test split, slice `0:3` (astropy instances)  
**Workers:** 3  
**Deployment:** docker-compose

| Instance | Patch size | Resolved |
|---|---:|---|
| `astropy__astropy-12907` | 504 chars | ❌ No |
| `astropy__astropy-13033` | 1020 chars | ❌ No |
| `astropy__astropy-13236` | 1924 chars | ❌ No |

**Results:** 0/3 resolved. The agent generated non-empty patches for all three instances; none passed the unit tests on this run.

All artifacts are under `runs/20260625_203000/`.

### Standalone run (best result)

**Run ID:** `20260624_161934`  
**Deployment:** standalone Airflow (`run-airflow-standalone.sh`)

| Instance | Resolved |
|---|---|
| `astropy__astropy-12907` | ✅ Yes |
| `astropy__astropy-13033` | ❌ No |
| `astropy__astropy-13236` | ✅ Yes |

**Results:** 2/3 resolved, `resolved_rate = 0.6667`. Artifacts under `runs/20260624_161934/`.

LLM outputs are non-deterministic; resolved rate varies between runs.

## Rerun Instructions

To reproduce this exact run:

1. Ensure Docker images are cached (see Setup above)
2. Trigger the DAG with:
```json
{
  "split": "test",
  "subset": "verified",
  "workers": 3,
  "model": "nebius/moonshotai/Kimi-K2.6",
  "task_slice": "0:3",
  "run_id": "20260624_161934_repro",
  "cost_limit": 0
}
```

Results may differ slightly due to LLM non-determinism, but the same instances will be evaluated.

To run a different slice or model, change `task_slice` (e.g. `"3:6"`) or `model` in the trigger config.
