import json
import os
import shutil
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RUNS_DIR = PROJECT_ROOT / "runs"


def _env(extra: dict) -> dict:
    """Build subprocess env with the right PATH for both standalone and Docker modes."""
    paths = [os.environ.get("PATH", "")]
    # ~/.local/bin: pip --user installs go here (e.g. mini-extra inside Docker)
    local_bin = Path.home() / ".local" / "bin"
    if local_bin.exists():
        paths.insert(0, str(local_bin))
    # .venv/bin: standalone mode only. In Docker, shebangs inside .venv point to
    # host-absolute paths that don't exist in the container, so skip it.
    if not Path("/.dockerenv").exists():
        venv_bin = PROJECT_ROOT / ".venv" / "bin"
        if venv_bin.exists():
            paths.insert(0, str(venv_bin))
    env = {**os.environ, "PATH": ":".join(paths), **extra}
    # Airflow Docker image sets PYTHONNOUSERSITE=True, hiding ~/.local packages.
    env.pop("PYTHONNOUSERSITE", None)
    return env


@dag(
    dag_id="evaluate_agent",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    params={
        "split": "test",
        "subset": "verified",
        "workers": 3,
        "model": "nebius/moonshotai/Kimi-K2.6",
        "task_slice": "0:3",
        "run_id": "",
        "cost_limit": 0,
    },
)
def evaluate_agent():

    @task(execution_timeout=timedelta(minutes=5))
    def prepare_run(**context):
        params = context["params"]
        run_id = params.get("run_id") or datetime.now().strftime("%Y%m%d_%H%M%S")

        run_config = {
            "run_id": run_id,
            "split": params["split"],
            "subset": params["subset"],
            "workers": int(params["workers"]),
            "model": params["model"],
            "task_slice": params["task_slice"],
            "cost_limit": int(params["cost_limit"]),
        }

        run_dir = RUNS_DIR / run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        (run_dir / "config.json").write_text(json.dumps(run_config, indent=2))

        return run_config

    @task(execution_timeout=timedelta(hours=2))
    def run_agent(run_config: dict):
        run_id = run_config["run_id"]
        run_agent_dir = RUNS_DIR / run_id / "run-agent"
        run_agent_dir.mkdir(parents=True, exist_ok=True)

        subprocess.run(
            ["bash", str(PROJECT_ROOT / "scripts" / "mini-swe-bench-batch.sh")],
            cwd=PROJECT_ROOT,
            env=_env({
                "SPLIT": run_config["split"],
                "SUBSET": run_config["subset"],
                "TASK_SLICE": run_config["task_slice"],
                "MODEL": run_config["model"],
                "WORKERS": str(run_config["workers"]),
                "OUTPUT_DIR": str(run_agent_dir),
                "MSWEA_COST_TRACKING": "ignore_errors",
            }),
            check=True,
        )

        return run_config

    @task(execution_timeout=timedelta(hours=1))
    def run_eval(run_config: dict):
        run_id = run_config["run_id"]
        preds_path = RUNS_DIR / run_id / "run-agent" / "preds.json"

        subprocess.run(
            ["bash", str(PROJECT_ROOT / "scripts" / "swe-bench-eval.sh")],
            cwd=PROJECT_ROOT,
            env=_env({
                "PREDICTIONS_PATH": str(preds_path),
                "WORKERS": str(run_config["workers"]),
                "RUN_ID": run_id,
            }),
            check=True,
        )

        # Move eval output into runs/<run_id>/run-eval/
        run_eval_dir = RUNS_DIR / run_id / "run-eval"
        run_eval_dir.mkdir(parents=True, exist_ok=True)

        eval_logs_src = PROJECT_ROOT / "logs" / "run_evaluation" / run_id
        if eval_logs_src.exists():
            shutil.move(str(eval_logs_src), str(run_eval_dir / "logs"))

        reports_dir = run_eval_dir / "reports"
        reports_dir.mkdir(exist_ok=True)
        model_escaped = run_config["model"].replace("/", "__")
        summary_src = PROJECT_ROOT / f"{model_escaped}.{run_id}.json"
        if summary_src.exists():
            shutil.move(str(summary_src), str(reports_dir / summary_src.name))

        return run_config

    @task(execution_timeout=timedelta(minutes=10), retries=2)
    def summarize_and_log(run_config: dict):
        import mlflow

        run_id = run_config["run_id"]
        run_dir = RUNS_DIR / run_id

        model_escaped = run_config["model"].replace("/", "__")
        summary_path = (
            run_dir / "run-eval" / "reports"
            / f"{model_escaped}.{run_id}.json"
        )
        summary = json.loads(summary_path.read_text())

        submitted = summary.get("submitted_instances", 0)
        resolved = summary.get("resolved_instances", 0)

        metrics = {
            "submitted_instances": submitted,
            "resolved_instances": resolved,
            "resolved_rate": round(resolved / submitted, 4) if submitted > 0 else 0.0,
            "resolved_ids": summary.get("resolved_ids", []),
            "unresolved_ids": summary.get("unresolved_ids", []),
        }
        (run_dir / "metrics.json").write_text(json.dumps(metrics, indent=2))

        manifest = {
            "run_id": run_id,
            "config": str(run_dir / "config.json"),
            "predictions": str(run_dir / "run-agent" / "preds.json"),
            "trajectories": str(run_dir / "run-agent"),
            "eval_logs": str(run_dir / "run-eval" / "logs"),
            "eval_reports": str(run_dir / "run-eval" / "reports"),
            "metrics": str(run_dir / "metrics.json"),
        }
        (run_dir / "manifest.json").write_text(json.dumps(manifest, indent=2))

        mlflow.set_tracking_uri(
            os.environ.get("MLFLOW_TRACKING_URI", f"sqlite:///{PROJECT_ROOT}/mlruns.db")
        )
        mlflow.set_experiment("swe-bench-eval")

        with mlflow.start_run(run_name=run_id):
            mlflow.log_params({
                "run_id": run_id,
                "split": run_config["split"],
                "subset": run_config["subset"],
                "workers": run_config["workers"],
                "model": run_config["model"],
                "task_slice": run_config["task_slice"],
                "cost_limit": run_config["cost_limit"],
            })
            mlflow.log_metrics({
                "submitted_instances": float(submitted),
                "resolved_instances": float(resolved),
                "resolved_rate": metrics["resolved_rate"],
            })
            mlflow.log_artifact(str(run_dir / "metrics.json"))
            mlflow.log_artifact(str(run_dir / "config.json"))

    config = prepare_run()
    config = run_agent(config)
    config = run_eval(config)
    summarize_and_log(config)


evaluate_agent()
