import json
import os
import shutil
from datetime import datetime, timedelta
from pathlib import Path

from typing import Sequence

from airflow.decorators import dag, task
from airflow.providers.docker.operators.docker import DockerOperator as _DockerOperator
from docker.types import Mount


class DockerOperator(_DockerOperator):
    # Prevent Airflow from trying to load .sh paths as Jinja template files.
    template_ext: Sequence[str] = ()

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RUNS_DIR = PROJECT_ROOT / "runs"

# Host-side project path — needed for DockerOperator volume mounts.
# Inside docker-compose containers PROJECT_ROOT is /opt/project, but
# DockerOperator talks to the host Docker daemon which requires the real host path.
HOST_ROOT = os.environ.get("HOST_PROJECT_ROOT", str(PROJECT_ROOT))

RUNNER_IMAGE = "swe-bench-runner:latest"


def _docker_mounts() -> list:
    return [
        Mount(source="/var/run/docker.sock", target="/var/run/docker.sock", type="bind"),
        Mount(source=HOST_ROOT, target="/opt/project", type="bind"),
    ]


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

    # run_agent runs mini-swe-agent inside an isolated Docker container.
    # The runner image is built from the project Dockerfile (docker build -t swe-bench-runner .).
    # It receives all experiment params via environment variables and writes
    # trajectories + preds.json to /opt/project/runs/<run_id>/run-agent/
    # (bind-mounted from the host).
    run_agent = DockerOperator(
        task_id="run_agent",
        image=RUNNER_IMAGE,
        command=["bash", "/mlops-assignment/scripts/mini-swe-bench-batch.sh"],
        working_dir="/opt/project",
        environment={
            "NEBIUS_API_KEY": os.environ.get("NEBIUS_API_KEY", ""),
            "SPLIT": "{{ dag_run.conf.get('split', params.split) }}",
            "SUBSET": "{{ dag_run.conf.get('subset', params.subset) }}",
            "TASK_SLICE": "{{ dag_run.conf.get('task_slice', params.task_slice) }}",
            "MODEL": "{{ dag_run.conf.get('model', params.model) }}",
            "WORKERS": "{{ dag_run.conf.get('workers', params.workers) }}",
            "MSWEA_COST_TRACKING": "ignore_errors",
            "OUTPUT_DIR": "/opt/project/runs/{{ ti.xcom_pull(task_ids='prepare_run')['run_id'] }}/run-agent",
        },
        mounts=_docker_mounts(),
        docker_url="unix:///var/run/docker.sock",
        mount_tmp_dir=False,
        auto_remove="success",
        do_xcom_push=False,
        retries=1,
        execution_timeout=timedelta(hours=2),
    )

    # run_eval evaluates the generated patches using the SWE-bench harness.
    # Like run_agent, it runs in the same runner image with Docker socket access
    # so the harness can spin up per-instance evaluation containers.
    run_eval = DockerOperator(
        task_id="run_eval",
        image=RUNNER_IMAGE,
        command=["bash", "/mlops-assignment/scripts/swe-bench-eval.sh"],
        working_dir="/opt/project",
        environment={
            "PREDICTIONS_PATH": "/opt/project/runs/{{ ti.xcom_pull(task_ids='prepare_run')['run_id'] }}/run-agent/preds.json",
            "WORKERS": "{{ dag_run.conf.get('workers', params.workers) }}",
            "RUN_ID": "{{ ti.xcom_pull(task_ids='prepare_run')['run_id'] }}",
        },
        mounts=_docker_mounts(),
        docker_url="unix:///var/run/docker.sock",
        mount_tmp_dir=False,
        auto_remove="success",
        do_xcom_push=False,
        retries=1,
        execution_timeout=timedelta(hours=1),
    )

    @task(execution_timeout=timedelta(minutes=10), retries=2)
    def collect_eval_output(**context):
        """Move eval logs and reports into runs/<run_id>/run-eval/ structure."""
        run_config = context["ti"].xcom_pull(task_ids="prepare_run")
        run_id = run_config["run_id"]
        run_dir = RUNS_DIR / run_id

        run_eval_dir = run_dir / "run-eval"
        run_eval_dir.mkdir(parents=True, exist_ok=True)

        eval_logs_src = PROJECT_ROOT / "logs" / "run_evaluation" / run_id
        if eval_logs_src.exists():
            shutil.copytree(str(eval_logs_src), str(run_eval_dir / "logs"), dirs_exist_ok=True)

        reports_dir = run_eval_dir / "reports"
        reports_dir.mkdir(exist_ok=True)
        model_escaped = run_config["model"].replace("/", "__")
        summary_src = PROJECT_ROOT / f"{model_escaped}.{run_id}.json"
        if summary_src.exists():
            shutil.copy2(str(summary_src), str(reports_dir / summary_src.name))

        return run_config

    @task(execution_timeout=timedelta(minutes=10), retries=2)
    def summarize_and_log(**context):
        import mlflow

        run_config = context["ti"].xcom_pull(task_ids="collect_eval_output")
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

        return run_config

    @task(execution_timeout=timedelta(minutes=15), retries=2)
    def upload_artifacts(**context):
        import boto3
        from botocore.exceptions import ClientError

        run_config = context["ti"].xcom_pull(task_ids="summarize_and_log")
        run_id = run_config["run_id"]
        run_dir = RUNS_DIR / run_id

        endpoint = os.environ.get("S3_ENDPOINT_URL", "http://minio:9000")
        bucket = os.environ.get("S3_BUCKET_NAME", "swe-bench-artifacts")
        prefix = f"runs/{run_id}/"

        s3 = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
            aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        )

        try:
            s3.head_bucket(Bucket=bucket)
        except ClientError:
            s3.create_bucket(Bucket=bucket)

        uploaded = 0
        for local_path in sorted(run_dir.rglob("*")):
            if not local_path.is_file():
                continue
            s3_key = prefix + local_path.relative_to(run_dir).as_posix()
            s3.upload_file(str(local_path), bucket, s3_key)
            uploaded += 1

        print(f"Uploaded {uploaded} files to s3://{bucket}/{prefix}")

    prepare = prepare_run()
    logged = summarize_and_log()
    prepare >> run_agent >> run_eval >> collect_eval_output() >> logged >> upload_artifacts()


evaluate_agent()
