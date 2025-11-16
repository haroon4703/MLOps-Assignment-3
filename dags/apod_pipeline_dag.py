# Syed Haroon Rasheed #
from __future__ import annotations

import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import psycopg2
import requests
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, get_current_context
from dotenv import load_dotenv

load_dotenv(dotenv_path="/opt/airflow/.env", override=False)

NASA_API_URL = "https://api.nasa.gov/planetary/apod?api_key=DEMO_KEY"
AIRFLOW_HOME = Path(os.environ.get("AIRFLOW_HOME", "/opt/airflow"))
DATA_DIR = AIRFLOW_HOME / "data"
CSV_PATH = DATA_DIR / "apod_data.csv"


def extract_apod():
    context = get_current_context()
    response = requests.get(NASA_API_URL, timeout=30)
    response.raise_for_status()
    payload = response.json()
    context["ti"].xcom_push(key="raw_apod", value=payload)
    return payload


def transform_apod():
    context = get_current_context()
    raw = context["ti"].xcom_pull(task_ids="extract_apod", key="raw_apod")
    if not raw:
        raise ValueError("No APOD payload found in XCom.")

    cleaned = {
        "date": raw.get("date"),
        "title": raw.get("title"),
        "url": raw.get("hdurl") or raw.get("url"),
        "explanation": raw.get("explanation"),
    }

    missing = [k for k, v in cleaned.items() if not v]
    if missing:
        raise ValueError(f"APOD payload missing required fields: {', '.join(missing)}")

    context["ti"].xcom_push(key="clean_apod", value=cleaned)
    return cleaned


def load_apod():
    context = get_current_context()
    record = context["ti"].xcom_pull(task_ids="transform_apod", key="clean_apod")
    if not record:
        raise ValueError("No transformed APOD record available.")

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    frame = pd.DataFrame([record])
    frame.to_csv(CSV_PATH, index=False)

    conn = psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        dbname=os.environ.get("POSTGRES_DB", "airflow"),
        user=os.environ.get("POSTGRES_USER", "airflow"),
        password=os.environ.get("POSTGRES_PASSWORD", "airflow"),
        port=os.environ.get("POSTGRES_PORT", 5432),
    )

    upsert_sql = """
        INSERT INTO apod_data (date, title, url, explanation)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (date) DO UPDATE
        SET title = EXCLUDED.title,
            url = EXCLUDED.url,
            explanation = EXCLUDED.explanation;
    """

    with conn:
        with conn.cursor() as cur:
            cur.execute(upsert_sql, (record["date"], record["title"], record["url"], record["explanation"]))


def dvc_track():
    subprocess.run(
        ["dvc", "add", str(CSV_PATH), "--force"],
        cwd=str(AIRFLOW_HOME),
        check=True,
    )


default_args = {
    "owner": "mlops",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="apod_pipeline_dag",
    description="Daily NASA APOD ETL feeding Postgres and DVC-tracked CSV.",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["apod", "etl", "dvc"],
) as dag:
    extract_task = PythonOperator(
        task_id="extract_apod",
        python_callable=extract_apod,
    )

    transform_task = PythonOperator(
        task_id="transform_apod",
        python_callable=transform_apod,
    )

    load_task = PythonOperator(
        task_id="load_apod",
        python_callable=load_apod,
    )

    dvc_track_task = PythonOperator(
        task_id="dvc_track",
        python_callable=dvc_track,
    )

    git_commit_task = BashOperator(
        task_id="git_commit",
        bash_command="""
            set -euo pipefail
            cd /opt/airflow
            git config user.name "${GIT_USER_NAME:-airflow-bot}"
            git config user.email "${GIT_USER_EMAIL:-airflow@example.com}"
            REMOTE_NAME="origin"
            if [ -n "${GIT_REMOTE_URL:-}" ]; then
              if git remote | grep -q airflow-remote; then
                git remote set-url airflow-remote "$GIT_REMOTE_URL"
              else
                git remote add airflow-remote "$GIT_REMOTE_URL"
              fi
              REMOTE_NAME="airflow-remote"
            fi
            git add data/apod_data.csv.dvc
            if git diff --cached --quiet; then
              echo "No DVC changes to commit."
            else
              git commit -m "Updated APOD data"
              git push "$REMOTE_NAME" HEAD
            fi
        """,
    )

    extract_task >> transform_task >> load_task >> dvc_track_task >> git_commit_task
