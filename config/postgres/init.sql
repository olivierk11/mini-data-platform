-- Runs once, on first start of an empty postgres volume.
-- analytics DB is created by POSTGRES_DB; these hold Airflow and Metabase metadata.
CREATE DATABASE airflow;
CREATE DATABASE metabase;
