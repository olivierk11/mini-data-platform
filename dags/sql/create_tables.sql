-- Analytics schema (idempotent: safe to run on every DAG run)

-- Clean, analytics-ready sales orders
CREATE TABLE IF NOT EXISTS sales (
    order_id        VARCHAR(36)    PRIMARY KEY,
    order_date      TIMESTAMP      NOT NULL,
    order_day       DATE           NOT NULL,
    customer_id     VARCHAR(20)    NOT NULL,
    product         VARCHAR(100)   NOT NULL,
    category        VARCHAR(50)    NOT NULL,
    quantity        INTEGER        NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(10, 2) NOT NULL CHECK (unit_price >= 0),
    discount        NUMERIC(4, 2)  NOT NULL DEFAULT 0,
    gross_amount    NUMERIC(12, 2) NOT NULL,
    net_amount      NUMERIC(12, 2) NOT NULL,
    region          VARCHAR(50),
    channel         VARCHAR(50),
    payment_method  VARCHAR(50),
    source_file     VARCHAR(255)   NOT NULL,
    loaded_at       TIMESTAMP      NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sales_order_day ON sales (order_day);
CREATE INDEX IF NOT EXISTS idx_sales_category  ON sales (category);

-- One row per processed MinIO file: used to detect NEW files and to audit data quality
CREATE TABLE IF NOT EXISTS etl_file_log (
    file_name       VARCHAR(255) PRIMARY KEY,
    rows_raw        INTEGER      NOT NULL,
    rows_duplicate  INTEGER      NOT NULL,
    rows_rejected   INTEGER      NOT NULL,
    rows_loaded     INTEGER      NOT NULL,
    status          VARCHAR(20)  NOT NULL,
    processed_at    TIMESTAMP    NOT NULL DEFAULT NOW()
);
