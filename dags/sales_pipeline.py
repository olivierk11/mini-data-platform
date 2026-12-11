"""
Sales pipeline: MinIO (raw CSV) -> clean/transform -> PostgreSQL (analytics).

Flow (every 5 minutes):
    create_tables            make sure the analytics tables exist
    create_views             (re)create the reporting views used by Metabase
    detect_new_files         sensor: lists CSVs in MinIO that are not yet in etl_file_log
    process_file (mapped)    one task per new file: clean, transform, load, log
    data_quality_check       sanity checks on the loaded table
"""
from __future__ import annotations

import io
import logging
import os
from datetime import timedelta

import pandas as pd
import pendulum
from airflow.decorators import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.base import PokeReturnValue
from minio import Minio
from psycopg2.extras import execute_values

from sales_etl.transform import OUTPUT_COLUMNS, clean_sales

log = logging.getLogger(__name__)

POSTGRES_CONN_ID = "postgres_analytics"   # defined by AIRFLOW_CONN_POSTGRES_ANALYTICS
BUCKET = os.getenv("MINIO_BUCKET", "raw-data")
PREFIX = "sales/"


def to_python(value):
    """Convert pandas/numpy scalars to plain Python types psycopg2 can store."""
    if pd.isna(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    return value.item() if hasattr(value, "item") else value


def minio_client() -> Minio:
    return Minio(
        os.getenv("MINIO_ENDPOINT", "minio:9000"),
        access_key=os.getenv("MINIO_ACCESS_KEY"),
        secret_key=os.getenv("MINIO_SECRET_KEY"),
        secure=False,
    )


@dag(
    dag_id="sales_pipeline",
    description="Ingest sales CSVs from MinIO, clean them and load into PostgreSQL",
    schedule="*/5 * * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-platform", "retries": 2,
                  "retry_delay": timedelta(seconds=30)},
    tags=["sales", "minio", "postgres"],
)
def sales_pipeline():

    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=POSTGRES_CONN_ID,
        sql="sql/create_tables.sql",
    )

    create_views = SQLExecuteQueryOperator(
        task_id="create_views",
        conn_id=POSTGRES_CONN_ID,
        sql="sql/create_views.sql",
    )

    @task.sensor(poke_interval=30, timeout=240, mode="reschedule", soft_fail=True)
    def detect_new_files() -> PokeReturnValue:
        """Done when MinIO holds CSVs that have not been processed yet."""
        client = minio_client()
        if not client.bucket_exists(BUCKET):
            log.info("Bucket %s does not exist yet", BUCKET)
            return PokeReturnValue(is_done=False)

        in_minio = {
            obj.object_name
            for obj in client.list_objects(BUCKET, prefix=PREFIX, recursive=True)
            if obj.object_name.endswith(".csv")
        }
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        processed = {row[0] for row in hook.get_records("SELECT file_name FROM etl_file_log")}

        new_files = sorted(in_minio - processed)
        log.info("Files in MinIO: %d | already processed: %d | new: %d",
                 len(in_minio), len(processed & in_minio), len(new_files))
        return PokeReturnValue(is_done=bool(new_files), xcom_value=new_files)

    @task(max_active_tis_per_dag=4)
    def process_file(object_name: str) -> dict:
        """Download one CSV, clean it and load it - all in one DB transaction."""
        response = minio_client().get_object(BUCKET, object_name)
        try:
            raw = pd.read_csv(io.BytesIO(response.read()), dtype=str)
        finally:
            response.close()
            response.release_conn()

        clean, rejected, stats = clean_sales(raw)
        log.info("%s -> %s", object_name, stats)

        records = [
            tuple(to_python(v) for v in row) + (object_name,)
            for row in clean[OUTPUT_COLUMNS].itertuples(index=False, name=None)
        ]
        columns = ", ".join(OUTPUT_COLUMNS + ["source_file"])

        conn = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()
        try:
            with conn, conn.cursor() as cur:     # commits on success, rolls back on error
                if records:
                    execute_values(
                        cur,
                        f"INSERT INTO sales ({columns}) VALUES %s "
                        "ON CONFLICT (order_id) DO NOTHING",
                        records,
                    )
                cur.execute(
                    """
                    INSERT INTO etl_file_log
                        (file_name, rows_raw, rows_duplicate, rows_rejected, rows_loaded, status)
                    VALUES (%s, %s, %s, %s, %s, 'success')
                    """,
                    (object_name, stats["rows_raw"], stats["rows_duplicate"],
                     stats["rows_rejected"], stats["rows_loaded"]),
                )
        finally:
            conn.close()

        stats["file"] = object_name
        return {k: v for k, v in stats.items() if k != "reject_reasons"}

    @task
    def data_quality_check(results: list[dict]) -> None:
        """Fail the run if the loaded data breaks basic expectations."""
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        checks = {
            "table is not empty": "SELECT COUNT(*) = 0 FROM sales",
            "no non-positive quantities": "SELECT COUNT(*) > 0 FROM sales WHERE quantity <= 0",
            "no negative amounts": "SELECT COUNT(*) > 0 FROM sales WHERE net_amount < 0",
            "net <= gross": "SELECT COUNT(*) > 0 FROM sales WHERE net_amount > gross_amount",
        }
        failed = [name for name, sql in checks.items() if hook.get_first(sql)[0]]
        loaded = sum(r["rows_loaded"] for r in results)
        log.info("Run summary: %d file(s), %d row(s) loaded", len(results), loaded)
        if failed:
            raise ValueError(f"Data quality checks failed: {failed}")
        log.info("All data quality checks passed")

    new_files = detect_new_files()
    results = process_file.expand(object_name=new_files)
    create_tables >> create_views >> new_files
    data_quality_check(results)


sales_pipeline()
