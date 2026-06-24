set -euo pipefail

# Load NEBIUS_API_KEY and other secrets from .env
if [ -f .env ]; then
    set -a
    source .env
    set +a
fi

export AIRFLOW_HOME=~/airflow
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=false

mkdir -p $AIRFLOW_HOME

echo '{"admin": "admin"}' > $AIRFLOW_HOME/simple_auth_manager_passwords.json.generated

uv tool run --with mlflow apache-airflow standalone
