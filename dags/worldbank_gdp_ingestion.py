
import csv
import os
import tempfile
import requests

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)

PROJECT_ID = "project-87517f57-ac55-4e6e-9d0"
BUCKET_NAME = "worldbank-raw-data"
DATASET = "raw_worldbank"
TABLE = "indicators"

COUNTRIES = ["MAR", "TUN", "DZA", "EGY", "FRA"]

INDICATORS = {
    "NY.GDP.MKTP.CD": "GDP (current US$)",
    "FP.CPI.TOTL.ZG": "Inflation",
    "SP.POP.TOTL": "Population",
    "SL.UEM.TOTL.ZS": "Unemployment",
    "SP.DYN.LE00.IN": "Life expectancy",
}


def extract_and_upload(**context):
    execution_date = context["ds"]
    all_data = []

    for country in COUNTRIES:
        for indicator_code, indicator_label in INDICATORS.items():

            url = (
                f"https://api.worldbank.org/v2/country/"
                f"{country}/indicator/{indicator_code}"
            )

            response = requests.get(
                url,
                params={"format": "json", "per_page": 1000},
                timeout=60,
            )
            response.raise_for_status()

            data = response.json()

            if (
                not isinstance(data, list)
                or len(data) < 2
                or not isinstance(data[1], list)
            ):
                raise ValueError(
                    f"Invalid World Bank response: "
                    f"{country} - {indicator_code}: {data}"
                )

            # Detect World Bank API error messages
            if isinstance(data[0], dict) and "message" in data[0]:
                raise ValueError(f"World Bank API error: {data[0]}")

            for obs in data[1]:
                if obs["value"] is not None:
                    all_data.append({
                        "country_code": obs["countryiso3code"],
                        "country_name": obs["country"]["value"],
                        "indicator_code": indicator_code,
                        "indicator_label": indicator_label,
                        "year": int(obs["date"]),
                        "value": float(obs["value"]),
                        "load_date": execution_date,
                    })

            print(f"Finished: {country} - {indicator_code}")

    if not all_data:
        raise ValueError("No data extracted from World Bank API.")

    fieldnames = [
        "country_code",
        "country_name",
        "indicator_code",
        "indicator_label",
        "year",
        "value",
        "load_date",
    ]

    with tempfile.NamedTemporaryFile(
        mode="w",
        suffix=".csv",
        newline="",
        encoding="utf-8",
        delete=False,
    ) as temp_file:

        writer = csv.DictWriter(temp_file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(all_data)
        local_path = temp_file.name

    try:
        object_name = f"worldbank/{execution_date}/indicators.csv"

        gcs_hook = GCSHook(
            gcp_conn_id="google_cloud_default"
        )

        gcs_hook.upload(
            bucket_name=BUCKET_NAME,
            object_name=object_name,
            filename=local_path,
        )

        print(f"Uploaded: gs://{BUCKET_NAME}/{object_name}")
        print(f"Total rows: {len(all_data)}")

    finally:
        os.remove(local_path)


SCHEMA_FIELDS = [
    {"name": "country_code", "type": "STRING", "mode": "NULLABLE"},
    {"name": "country_name", "type": "STRING", "mode": "NULLABLE"},
    {"name": "indicator_code", "type": "STRING", "mode": "NULLABLE"},
    {"name": "indicator_label", "type": "STRING", "mode": "NULLABLE"},
    {"name": "year", "type": "INT64", "mode": "NULLABLE"},
    {"name": "value", "type": "FLOAT64", "mode": "NULLABLE"},
    {"name": "load_date", "type": "DATE", "mode": "NULLABLE"},
]


with DAG(
    dag_id="worldbank_gdp_ingestion",
    schedule="@weekly",
    start_date=datetime(2026, 11, 26),
    catchup=False,
    tags=["worldbank", "gcp", "bootcamp"],
) as dag:

    extract_and_upload_task = PythonOperator(
        task_id="extract_and_upload",
        python_callable=extract_and_upload,
    )

    load_to_bigquery = GCSToBigQueryOperator(
        task_id="load_to_bigquery",
        bucket=BUCKET_NAME,
        source_objects=["worldbank/{{ ds }}/indicators.csv"],
        destination_project_dataset_table=(
            f"{PROJECT_ID}.{DATASET}.{TABLE}"
        ),
        schema_fields=SCHEMA_FIELDS,
        source_format="CSV",
        skip_leading_rows=1,
        write_disposition="WRITE_TRUNCATE",
        create_disposition="CREATE_IF_NEEDED",
        location="europe-west9",
    )

    extract_and_upload_task >> load_to_bigquery
