import os
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.bash import BashOperator


LOAD_DATE = "{{ dag_run.conf.get('load_date', '2026-03-01') }}"

DAG_DIR = Path(__file__).resolve().parent


def load_env_file(path):
    if not path.exists():
        return

    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip("'\""))


load_env_file(DAG_DIR / "runtime.env")

POSTGRES_CONN_ID = os.getenv("POSTGRES_CONN_ID", "edu_dwh_postgres")

S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "https://storage.yandexcloud.net")
S3_ACCESS_KEY_ID = os.getenv("S3_ACCESS_KEY_ID", "")
S3_SECRET_ACCESS_KEY = os.getenv("S3_SECRET_ACCESS_KEY", "")
S3_SOURCE_BUCKET = os.getenv("S3_SOURCE_BUCKET", "gsbdwhdata")
S3_SOURCE_PREFIX = os.getenv("S3_SOURCE_PREFIX", "flights_us_data")

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "")
CLICKHOUSE_HTTP_PORT = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
CLICKHOUSE_DATABASE = os.getenv("CLICKHOUSE_DATABASE", "default")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")
CLICKHOUSE_TABLE_PREFIX = os.getenv("CLICKHOUSE_TABLE_PREFIX", "team_kkkk")

POSTGRES_STG_SCHEMA = os.getenv("POSTGRES_STG_SCHEMA", "team_kkkk_stg")
POSTGRES_DDS_SCHEMA = os.getenv("POSTGRES_DDS_SCHEMA", "team_kkkk_dds")
POSTGRES_DM_SCHEMA = os.getenv("POSTGRES_DM_SCHEMA", "team_kkkk_dm")

PROJECT_ROOT = DAG_DIR if (DAG_DIR / "scripts").exists() else Path("/opt/airflow")
SCRIPTS_DIR = PROJECT_ROOT / "scripts"
DBT_DIR = PROJECT_ROOT / "dbt_flights"
PROFILES_DIR = PROJECT_ROOT / "profiles"
DBT_VENV_DIR = "/tmp/team_kkkk_dbt_venv"
DBT_BIN = f"{DBT_VENV_DIR}/bin/dbt"
DBT_VERSION_MARKER = f"{DBT_VENV_DIR}/.dbt_core_1_8_2_postgres_1_8_2"

DBT_BASE_COMMAND = f"{DBT_BIN} --log-path /tmp/dbt_logs "
DBT_PROJECT_ARGS = f"--project-dir {DBT_DIR} --profiles-dir {PROFILES_DIR} "
DBT_INIT_COMMAND = f"""
set -e
PYTHON_BIN="$(command -v python3 || command -v python)"
if [ ! -x {DBT_BIN} ] || [ ! -f {DBT_VERSION_MARKER} ]; then
    rm -rf {DBT_VENV_DIR}
    "$PYTHON_BIN" -m venv {DBT_VENV_DIR}
    {DBT_VENV_DIR}/bin/python -m pip install --upgrade pip
    {DBT_VENV_DIR}/bin/pip install --no-cache-dir --default-timeout=120 --retries=10 dbt-core==1.8.2 dbt-postgres==1.8.2
    touch {DBT_VERSION_MARKER}
fi
{DBT_BIN} --version
"""


def postgres_env():
    try:
        conn = BaseHook.get_connection(POSTGRES_CONN_ID)
        return {
            "POSTGRES_HOST": conn.host,
            "POSTGRES_PORT": str(conn.port or 5432),
            "POSTGRES_DB": conn.schema,
            "POSTGRES_USER": conn.login,
            "POSTGRES_PASSWORD": conn.password,
        }
    except Exception:
        return {
            "POSTGRES_HOST": os.getenv("POSTGRES_HOST", ""),
            "POSTGRES_PORT": os.getenv("POSTGRES_PORT", "5432"),
            "POSTGRES_DB": os.getenv("POSTGRES_DB", ""),
            "POSTGRES_USER": os.getenv("POSTGRES_USER", ""),
            "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", ""),
        }


PIPELINE_ENV = {
    **postgres_env(),
    "S3_ENDPOINT_URL": S3_ENDPOINT_URL,
    "S3_ACCESS_KEY_ID": S3_ACCESS_KEY_ID,
    "S3_SECRET_ACCESS_KEY": S3_SECRET_ACCESS_KEY,
    "S3_SOURCE_BUCKET": S3_SOURCE_BUCKET,
    "S3_SOURCE_PREFIX": S3_SOURCE_PREFIX,
    "CLICKHOUSE_HOST": CLICKHOUSE_HOST,
    "CLICKHOUSE_HTTP_PORT": CLICKHOUSE_HTTP_PORT,
    "CLICKHOUSE_DATABASE": CLICKHOUSE_DATABASE,
    "CLICKHOUSE_USER": CLICKHOUSE_USER,
    "CLICKHOUSE_PASSWORD": CLICKHOUSE_PASSWORD,
    "CLICKHOUSE_TABLE_PREFIX": CLICKHOUSE_TABLE_PREFIX,
    "POSTGRES_STG_SCHEMA": POSTGRES_STG_SCHEMA,
    "POSTGRES_DDS_SCHEMA": POSTGRES_DDS_SCHEMA,
    "POSTGRES_DM_SCHEMA": POSTGRES_DM_SCHEMA,
}

with DAG(
    dag_id="team_kkkk_flights_dwh_pipeline",
    start_date=datetime(2026, 5, 27),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "team_kkkk",
        "retries": 2,
    },
    tags=["team_kkkk", "flights", "dwh"],
) as dag:
    init_postgres = BashOperator(
        task_id="init_postgres",
        bash_command=f"python {SCRIPTS_DIR / 'init_postgres.py'}",
        env=PIPELINE_ENV,
        append_env=True,
    )

    load_airports = BashOperator(
        task_id="load_airports",
        bash_command=f"python {SCRIPTS_DIR / 'load_airports.py'}",
        env=PIPELINE_ENV,
        append_env=True,
    )

    load_flights = BashOperator(
        task_id="load_flights",
        bash_command=f"python {SCRIPTS_DIR / 'load_flights.py'} --date {LOAD_DATE}",
        env=PIPELINE_ENV,
        append_env=True,
    )

    init_dbt_env = BashOperator(
        task_id="init_dbt_env",
        bash_command=DBT_INIT_COMMAND,
        env=PIPELINE_ENV,
        append_env=True,
    )

    dbt_run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=(
            DBT_BASE_COMMAND
            + "run --target-path /tmp/dbt_target "
            + DBT_PROJECT_ARGS
            + "--select path:models/staging"
        ),
        env=PIPELINE_ENV,
        append_env=True,
    )

    dbt_run_dds = BashOperator(
        task_id="dbt_run_dds",
        bash_command=(
            DBT_BASE_COMMAND
            + "run --target-path /tmp/dbt_target "
            + DBT_PROJECT_ARGS
            + "--select path:models/dds"
        ),
        env=PIPELINE_ENV,
        append_env=True,
    )

    dbt_run_dm = BashOperator(
        task_id="dbt_run_dm",
        bash_command=(
            DBT_BASE_COMMAND
            + "run --target-path /tmp/dbt_target "
            + DBT_PROJECT_ARGS
            + "--select path:models/dm"
        ),
        env=PIPELINE_ENV,
        append_env=True,
    )

    export_dm_to_clickhouse = BashOperator(
        task_id="export_dm_to_clickhouse",
        bash_command=f"python {SCRIPTS_DIR / 'export_dm_to_clickhouse.py'}",
        env=PIPELINE_ENV,
        append_env=True,
    )

    init_postgres >> load_airports >> load_flights >> init_dbt_env >> dbt_run_staging >> dbt_run_dds >> dbt_run_dm >> export_dm_to_clickhouse
