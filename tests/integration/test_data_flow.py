"""
End-to-end data flow test:

    MinIO (ingestion) -> Airflow (processing) -> PostgreSQL (storage) -> Metabase (API)

Uploads a small CSV with KNOWN contents, triggers the DAG, then checks that exactly
the expected rows arrived in Postgres and that Metabase can query them.

Needs the full stack running. Run with:  docker compose run --rm tests
"""
import io
import os
import time
import uuid
from datetime import datetime, timezone

import psycopg2
import pytest
import requests
from minio import Minio

pytestmark = pytest.mark.integration

# ---------- configuration (defaults = service names on the Docker network) ----------
PG = dict(
    host=os.getenv("POSTGRES_HOST", "postgres"),
    port=int(os.getenv("POSTGRES_PORT", "5432")),
    dbname=os.getenv("POSTGRES_DB", "analytics"),
    user=os.getenv("POSTGRES_USER", "platform"),
    password=os.getenv("POSTGRES_PASSWORD", "platform123"),
)
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
BUCKET = os.getenv("MINIO_BUCKET", "raw-data")

AIRFLOW_URL = os.getenv("AIRFLOW_URL", "http://airflow-webserver:8080")
AIRFLOW_AUTH = (os.getenv("AIRFLOW_USER", "admin"), os.getenv("AIRFLOW_PASSWORD", "admin"))
DAG_ID = "sales_pipeline"

METABASE_URL = os.getenv("METABASE_URL", "http://metabase:3000")
MB_EMAIL = os.getenv("MB_ADMIN_EMAIL", "admin@example.com")
MB_PASSWORD = os.getenv("MB_ADMIN_PASSWORD", "Platf0rm!Metabase")
MB_DB_NAME = "Analytics"

PIPELINE_TIMEOUT = int(os.getenv("PIPELINE_TIMEOUT", "420"))   # seconds

# ---------- known test data ----------
RUN_ID = uuid.uuid4().hex[:8]
OBJECT_NAME = f"sales/it_test_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}_{RUN_ID}.csv"
O1, O2, O3, O4, O5, O6 = (f"it-{RUN_ID}-{i}" for i in range(1, 7))
HEADER = ("order_id,order_date,customer_id,product,category,quantity,"
          "unit_price,discount,region,channel,payment_method")
TEST_CSV = f"""{HEADER}
{O1},2026-11-01 10:00:00,CUST-00001,Laptop,Electronics,2,899.99,0.1,North,Online,Card
{O2},2026-11-02 11:00:00,CUST-00002,Desk,Furniture,1,320.0,0,South,In-Store,Cash
{O1},2026-11-01 10:00:00,CUST-00001,Laptop,Electronics,2,899.99,0.1,North,Online,Card
{O3},2026-11-03 12:00:00,cust-00003,  laptop ,electronics,1,,0,NORTH,online,card
{O4},2026-11-04 09:00:00,CUST-00004,Blender,Appliances,-1,59.99,0,East,Online,Card
{O5},N/A,CUST-00005,Jacket,Apparel,1,140.0,0,West,Online,Card
{O6},2026-11-06 09:00:00,,Coffee Maker,Appliances,1,79.9,0,Central,Online,Card
"""
EXPECTED = {"rows_raw": 7, "rows_duplicate": 1, "rows_rejected": 3, "rows_loaded": 3}
EXPECTED_NET_TOTAL = 1619.98 + 320.00 + 899.99


# ---------- helpers ----------
def wait_for(check, timeout, interval=5, what="condition"):
    deadline = time.time() + timeout
    last_error = None
    while time.time() < deadline:
        try:
            result = check()
            if result:
                return result
        except Exception as exc:  # noqa: BLE001 - service may still be starting
            last_error = exc
        time.sleep(interval)
    pytest.fail(f"Timed out after {timeout}s waiting for {what}. Last error: {last_error}")


def pg_query(sql, params=None):
    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def minio_client():
    return Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS_KEY,
                 secret_key=MINIO_SECRET_KEY, secure=False)


# ---------- 0. all services are up ----------
def test_services_are_healthy():
    assert pg_query("SELECT 1") == [(1,)]
    minio_client().list_buckets()                          # raises if MinIO is unreachable

    health = wait_for(lambda: requests.get(f"{AIRFLOW_URL}/health", timeout=10).json(),
                      120, what="Airflow health")
    assert health["metadatabase"]["status"] == "healthy"
    assert health["scheduler"]["status"] == "healthy"

    mb = wait_for(lambda: requests.get(f"{METABASE_URL}/api/health", timeout=10).json(),
                  240, what="Metabase health")
    assert mb["status"] == "ok"


# ---------- 1. ingestion: upload to MinIO ----------
def test_1_upload_to_minio():
    client = minio_client()
    if not client.bucket_exists(BUCKET):
        client.make_bucket(BUCKET)
    data = TEST_CSV.encode()
    client.put_object(BUCKET, OBJECT_NAME, io.BytesIO(data), len(data), content_type="text/csv")
    assert client.stat_object(BUCKET, OBJECT_NAME).size == len(data)


# ---------- 2. processing: Airflow picks the file up ----------
def test_2_airflow_processes_file():
    started = datetime.now(timezone.utc)

    resp = requests.patch(f"{AIRFLOW_URL}/api/v1/dags/{DAG_ID}",
                          json={"is_paused": False}, auth=AIRFLOW_AUTH, timeout=30)
    assert resp.status_code == 200, f"Airflow API auth/unpause failed: {resp.text}"

    resp = requests.post(f"{AIRFLOW_URL}/api/v1/dags/{DAG_ID}/dagRuns",
                         json={"conf": {"triggered_by": "integration-test"}},
                         auth=AIRFLOW_AUTH, timeout=30)
    assert resp.status_code == 200, f"Could not trigger DAG: {resp.text}"

    # Whichever run (scheduled or ours) processes the file, it must end up logged.
    wait_for(
        lambda: pg_query("SELECT status FROM etl_file_log WHERE file_name = %s", (OBJECT_NAME,)),
        PIPELINE_TIMEOUT, what=f"{OBJECT_NAME} to be processed by Airflow",
    )

    runs = requests.get(f"{AIRFLOW_URL}/api/v1/dags/{DAG_ID}/dagRuns",
                        params={"order_by": "-start_date", "limit": 10,
                                "start_date_gte": started.isoformat()},
                        auth=AIRFLOW_AUTH, timeout=30).json()["dag_runs"]
    failed = [r["dag_run_id"] for r in runs if r["state"] == "failed"]
    assert not failed, f"DAG runs failed during the test: {failed}"


# ---------- 3. storage: correct rows in Postgres ----------
def test_3_postgres_has_expected_data():
    (log,) = pg_query(
        "SELECT rows_raw, rows_duplicate, rows_rejected, rows_loaded, status "
        "FROM etl_file_log WHERE file_name = %s", (OBJECT_NAME,))
    assert dict(zip(["rows_raw", "rows_duplicate", "rows_rejected", "rows_loaded"], log[:4])) \
        == EXPECTED
    assert log[4] == "success"

    rows = pg_query(
        "SELECT order_id, product, region, customer_id, unit_price, net_amount "
        "FROM sales WHERE source_file = %s ORDER BY order_id", (OBJECT_NAME,))
    by_id = {r[0]: r for r in rows}
    assert set(by_id) == {O1, O2, O3}                      # rejected + duplicate rows absent
    assert float(by_id[O1][5]) == pytest.approx(1619.98)  # 2 x 899.99 - 10%
    assert by_id[O3][1:4] == ("Laptop", "North", "CUST-00003")   # text normalised
    assert float(by_id[O3][4]) == pytest.approx(899.99)   # missing price imputed

    (total,) = pg_query("SELECT SUM(net_amount) FROM sales WHERE source_file = %s",
                        (OBJECT_NAME,))[0]
    assert float(total) == pytest.approx(EXPECTED_NET_TOTAL)


# ---------- 4. visualisation: Metabase can query the data ----------
def metabase_session() -> requests.Session:
    s = requests.Session()
    props = s.get(f"{METABASE_URL}/api/session/properties", timeout=30).json()

    if not props.get("has-user-setup"):          # fresh Metabase (e.g. in CI): run setup
        resp = s.post(f"{METABASE_URL}/api/setup", timeout=60, json={
            "token": props["setup-token"],
            "user": {"email": MB_EMAIL, "password": MB_PASSWORD,
                     "first_name": "Platform", "last_name": "Admin",
                     "site_name": "Mini Data Platform"},
            "prefs": {"site_name": "Mini Data Platform", "allow_tracking": False},
        })
        assert resp.status_code == 200, f"Metabase setup failed: {resp.text}"

    resp = s.post(f"{METABASE_URL}/api/session", timeout=30,
                  json={"username": MB_EMAIL, "password": MB_PASSWORD})
    assert resp.status_code == 200, (
        "Metabase login failed - set MB_ADMIN_EMAIL / MB_ADMIN_PASSWORD in .env "
        f"to your Metabase admin login. Response: {resp.text}")
    s.headers["X-Metabase-Session"] = resp.json()["id"]
    return s


def metabase_database_id(s: requests.Session) -> int:
    dbs = s.get(f"{METABASE_URL}/api/database", timeout=30).json()
    dbs = dbs.get("data", dbs) if isinstance(dbs, dict) else dbs
    for db in dbs:
        details = db.get("details") or {}
        if db["name"] == MB_DB_NAME or details.get("dbname") == PG["dbname"]:
            return db["id"]

    resp = s.post(f"{METABASE_URL}/api/database", timeout=120, json={
        "engine": "postgres", "name": MB_DB_NAME,
        "details": {"host": "postgres", "port": 5432, "dbname": PG["dbname"],
                    "user": PG["user"], "password": PG["password"], "ssl": False},
    })
    assert resp.status_code == 200, f"Could not add database to Metabase: {resp.text}"
    return resp.json()["id"]


def metabase_sql(s, db_id, sql):
    resp = s.post(f"{METABASE_URL}/api/dataset", timeout=120, json={
        "database": db_id, "type": "native", "native": {"query": sql}})
    assert resp.status_code in (200, 202), resp.text
    body = resp.json()
    assert body.get("status") == "completed", body.get("error")
    return body["data"]["rows"]


def test_4_metabase_api_sees_data():
    wait_for(lambda: requests.get(f"{METABASE_URL}/api/health", timeout=10).json()
             .get("status") == "ok", 240, what="Metabase health")
    s = metabase_session()
    db_id = metabase_database_id(s)

    rows = metabase_sql(
        s, db_id,
        f"SELECT COUNT(*), SUM(net_amount) FROM sales WHERE source_file = '{OBJECT_NAME}'")
    count, total = rows[0]
    assert count == EXPECTED["rows_loaded"]
    assert float(total) == pytest.approx(EXPECTED_NET_TOTAL)

    kpi = metabase_sql(s, db_id, "SELECT total_orders, total_revenue FROM vw_kpi_summary")
    assert kpi[0][0] >= EXPECTED["rows_loaded"]
