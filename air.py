from datetime import datetime
import os
import json
import pandas as pd
import requests

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

BASE_DIR = os.path.dirname(__file__)
DATA_DIR = os.path.join(BASE_DIR, "data")


def download_csv(ds, **kwargs):
    """Download a sample CSV file."""
    execution_date = ds  # Airflow runtime date (YYYY-MM-DD)
    url = "https://people.sc.fsu.edu/~jburkardt/data/csv/airtravel.csv"

    raw_dir = f"{DATA_DIR}/raw"
    os.makedirs(raw_dir, exist_ok=True)

    filepath = f"{raw_dir}/data_{execution_date}.csv"
    resp = requests.get(url)
    resp.raise_for_status()

    with open(filepath, "wb") as f:
        f.write(resp.content)

    print(f"✔ Downloaded CSV to {filepath}")


def clean_and_summarize(ds, **kwargs):
    """Read CSV → clean → generate summary JSON."""
    execution_date = ds
    raw_path = f"{DATA_DIR}/raw/data_{execution_date}.csv"

    processed_dir = f"{DATA_DIR}/processed"
    os.makedirs(processed_dir, exist_ok=True)

    summary_path = f"{processed_dir}/summary_{execution_date}.json"

    df = pd.read_csv(raw_path)

    # Simple summary
    summary = {
        "rows": len(df),
        "columns": list(df.columns),
        "preview": df.head().to_dict(orient="records"),
    }

    with open(summary_path, "w") as f:
        json.dump(summary, f, indent=2)

    print(f"✔ Summary saved to {summary_path}")


# ------------------ DAG Definition ------------------

with DAG(
    dag_id="csv_download_and_summary",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["example", "csv"],
) as dag:

    t1 = PythonOperator(
        task_id="download_csv_file",
        python_callable=download_csv,
    )

    t2 = PythonOperator(
        task_id="clean_and_generate_summary",
        python_callable=clean_and_summarize,
    )

    t1 >> t2   # set task order
