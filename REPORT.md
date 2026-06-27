# Report: Evaluation Pipeline for Coding-Agent Experiments

## Architecture

The pipeline is implemented as an Airflow DAG (`dags/evaluate_agent.py`) with six sequential tasks:

```
prepare_run → run_agent → run_eval → collect_eval_output → summarize_and_log → upload_artifacts
```

**`prepare_run`** reads Airflow parameters, generates a `run_id` (timestamp-based if not provided), creates the run directory `runs/<run-id>/`, and writes `config.json` with all experiment parameters.

**`run_agent`** executes `scripts/mini-swe-bench-batch.sh` inside the `swe-bench-runner` Docker image via DockerOperator. The script runs `mini-extra swebench` (mini-swe-agent) against the selected SWE-bench instances. Results (trajectories, `preds.json`) are written to `runs/<run-id>/run-agent/` on the host via a bind mount.

**`run_eval`** executes `scripts/swe-bench-eval.sh` inside the same runner image via DockerOperator. The SWE-bench harness applies each patch in a sibling Docker container and runs the relevant unit tests. Evaluation logs and the summary report are written to `runs/<run-id>/run-eval/`.

**`collect_eval_output`** moves evaluation output files into the run directory. Because the runner container runs as root, this step uses `shutil.copytree` to copy root-owned files that the Airflow process (UID 50000) cannot rename directly.

**`summarize_and_log`** parses the evaluation summary, writes `runs/<run-id>/metrics.json` and `manifest.json`, then logs parameters and metrics to MLflow.

**`upload_artifacts`** uploads the entire `runs/<run-id>/` directory to S3-compatible object storage (MinIO by default, Nebius Object Storage in production) using `boto3`. The bucket is created automatically if it does not exist.

The scripts (`mini-swe-bench-batch.sh`, `swe-bench-eval.sh`) are fully parametrized via environment variables with sensible defaults, so they can also be run manually outside Airflow.

### DockerOperator (DooD)

`run_agent` and `run_eval` use DockerOperator with Docker-out-of-Docker (DooD): the Airflow container mounts `/var/run/docker.sock`, so DockerOperator spawns sibling containers on the host Docker daemon. Key configuration choices:

- `mount_tmp_dir=False` — prevents DockerOperator from creating a host-incompatible tmpfs mount
- `template_ext=()` — disables Jinja template file loading for `.sh` paths passed as commands
- `HOST_PROJECT_ROOT` env var — the bind mount source must be a host-absolute path (not a container path)

## Setup

**Prerequisites:** Docker installed and running, `uv` installed.

```bash
git clone <repo-url>
cd <repo-folder>
cp .env.example .env
# Fill in NEBIUS_API_KEY, DOCKER_GID, HOST_PROJECT_ROOT in .env
uv sync
```

**Build the runner image** (one-time, needed before triggering the DAG):

```bash
docker build -t swe-bench-runner:latest .
```

**Pre-pull SWE-bench evaluation images** (one-time, images are cached after first pull):

```bash
docker pull docker.io/swebench/sweb.eval.x86_64.astropy_1776_astropy-12907:latest
docker pull docker.io/swebench/sweb.eval.x86_64.astropy_1776_astropy-13033:latest
docker pull docker.io/swebench/sweb.eval.x86_64.astropy_1776_astropy-13236:latest
```

## Docker Compose Deployment

The full stack (Airflow + MLflow + PostgreSQL) runs with a single command.

**Services:**
- `postgres` — metadata DB for Airflow
- `mlflow` — MLflow tracking server at `http://localhost:5000`
- `airflow-webserver` — Airflow UI at `http://localhost:8080`
- `airflow-scheduler` — DAG scheduler
- `minio` — S3-compatible object storage at `http://localhost:9000` (UI at `http://localhost:9001`)
- `minio-init` — one-shot container that creates the `swe-bench-artifacts` bucket on first start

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

> **Note:** `NEBIUS_API_KEY`, `DOCKER_GID`, and `HOST_PROJECT_ROOT` are read automatically from `.env`.
> Find your Docker GID with `getent group docker | cut -d: -f3`.
> Set `HOST_PROJECT_ROOT` to the absolute path of this directory on the host (e.g. `echo "HOST_PROJECT_ROOT=$(pwd)" >> .env`).
>
> MinIO credentials default to `minioadmin` / `minioadmin` and need not be changed for local use.
> To use Nebius Object Storage instead, set `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `S3_ENDPOINT_URL`, and `S3_BUCKET_NAME` in `.env`.

## Screenshots

**Airflow DAG — completed pipeline run:**

![Airflow DAG](screenshots/airflow_dag.png)

**Airflow — run history:**

![Airflow Runs](screenshots/airflow_runs.png)

**MLflow — logged evaluation runs:**

![MLflow Runs](screenshots/mlflow_runs.png)

**Object Storage (MinIO) — uploaded run artifacts:**

![Object Storage Artifacts](screenshots/object_storage_artifacts.png)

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

**Run ID:** `20260627_115527`
**Model:** `nebius/moonshotai/Kimi-K2.6`
**Dataset:** SWE-bench Verified, test split, slice `0:3` (astropy instances)
**Workers:** 3
**Deployment:** docker-compose with DockerOperator

| Instance | Resolved |
|---|---|
| `astropy__astropy-12907` | ✅ Yes |
| `astropy__astropy-13033` | ❌ No |
| `astropy__astropy-13236` | ✅ Yes |

**Results:** 2/3 resolved, `resolved_rate = 0.6667`. All six pipeline tasks completed successfully. Artifacts under `runs/20260627_115527/` and uploaded to object storage at `s3://swe-bench-artifacts/runs/20260627_115527/` (MinIO endpoint: `http://localhost:9000`).

LLM outputs are non-deterministic; resolved rate varies between runs.

## Rerun Instructions

To reproduce this run from a fresh clone:

```bash
git clone <repo-url>
cd <repo-folder>
cp .env.example .env
# Fill in NEBIUS_API_KEY, DOCKER_GID, and HOST_PROJECT_ROOT in .env
# HOST_PROJECT_ROOT must be the absolute host path, e.g.:
echo "HOST_PROJECT_ROOT=$(pwd)" >> .env
```

Pre-pull the SWE-bench evaluation images (one-time, ~2 GB total):

```bash
docker pull docker.io/swebench/sweb.eval.x86_64.astropy_1776_astropy-12907:latest
docker pull docker.io/swebench/sweb.eval.x86_64.astropy_1776_astropy-13033:latest
docker pull docker.io/swebench/sweb.eval.x86_64.astropy_1776_astropy-13236:latest
```

Build all images and start the stack:

```bash
docker build -t swe-bench-runner:latest .
docker compose build
docker compose run --rm airflow-init
docker compose up -d
```

Open Airflow at `http://localhost:8080` (admin / admin), find `evaluate_agent`, click **Trigger DAG w/ config** and paste:

```json
{
  "split": "test",
  "subset": "verified",
  "workers": 3,
  "model": "nebius/moonshotai/Kimi-K2.6",
  "task_slice": "0:3",
  "run_id": "20260627_115527_repro",
  "cost_limit": 0
}
```

Results may differ slightly due to LLM non-determinism, but the same instances will be evaluated. Artifacts are uploaded to MinIO at `http://localhost:9001` after the run completes.

To run a different slice or model, change `task_slice` (e.g. `"3:6"`) or `model` in the trigger config.
