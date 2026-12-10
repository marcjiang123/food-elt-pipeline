-- Source-system schema for the RDS Postgres instance `food-sources-db`,
-- database `sources`. Runs as the master user on every loader start, so every
-- statement is idempotent.
--
-- Columns hold values exactly as published: every column is TEXT except the
-- FDC primary key. Typing is the cleaning step's job (Step 4). A quoted empty
-- CSV field stays '' and an absent JSON key is NULL, so the extract can
-- reproduce the source byte for byte.

CREATE SCHEMA IF NOT EXISTS fdc;
CREATE SCHEMA IF NOT EXISTS fda;

-- USDA FoodData Central, Branded Foods release 2026-10-29: food.csv
CREATE TABLE IF NOT EXISTS fdc.food
(
    fdc_id           INTEGER PRIMARY KEY,
    data_type        TEXT,
    description      TEXT,
    food_category_id TEXT,
    publication_date TEXT,
    market_country   TEXT,
    trade_channel    TEXT,
    microbe_data     TEXT  -- JSON array serialized as a string, as in the CSV
);

-- USDA FoodData Central, Branded Foods release 2026-10-29: branded_food.csv
CREATE TABLE IF NOT EXISTS fdc.branded_food
(
    fdc_id                      INTEGER PRIMARY KEY REFERENCES fdc.food (fdc_id),
    brand_owner                 TEXT,
    brand_name                  TEXT,
    subbrand_name               TEXT,
    gtin_upc                    TEXT,
    ingredients                 TEXT,
    not_a_significant_source_of TEXT,
    serving_size                TEXT,
    serving_size_unit           TEXT,
    household_serving_fulltext  TEXT,
    branded_food_category       TEXT,
    data_source                 TEXT,
    package_weight              TEXT,
    modified_date               TEXT,
    available_date              TEXT,
    market_country              TEXT,
    discontinued_date           TEXT,
    preparation_state_code      TEXT,
    trade_channel               TEXT,
    short_description           TEXT,
    material_code               TEXT
);

-- openFDA food enforcement (recall) reports, export 2026-12-08. One row per
-- element of `results`, fields in openFDA's order. No key constraint: one record
-- has an empty recall_number, which Step 4 flags.
CREATE TABLE IF NOT EXISTS fda.food_enforcement
(
    status                     TEXT,
    city                       TEXT,
    state                      TEXT,
    country                    TEXT,
    classification             TEXT,
    openfda                    JSONB,
    product_type               TEXT,
    event_id                   TEXT,
    recalling_firm             TEXT,
    address_1                  TEXT,
    address_2                  TEXT,
    postal_code                TEXT,
    voluntary_mandated         TEXT,
    initial_firm_notification  TEXT,
    distribution_pattern       TEXT,
    recall_number              TEXT,
    product_description        TEXT,
    product_quantity           TEXT,
    reason_for_recall          TEXT,
    recall_initiation_date     TEXT,
    center_classification_date TEXT,
    report_date                TEXT,
    code_info                  TEXT,
    termination_date           TEXT,
    more_code_info             TEXT
);

-- One row per loaded table: lets a rerun skip a table already loaded from the
-- same file, and records the Step 2 baseline count.
CREATE TABLE IF NOT EXISTS public.load_audit
(
    table_name  TEXT PRIMARY KEY,
    source_file TEXT        NOT NULL,
    file_bytes  BIGINT      NOT NULL,
    row_count   BIGINT      NOT NULL,
    loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- etluser can connect and SELECT, nothing else: the extract job cannot modify
-- the source system.
DO
$$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'readonly') THEN
        CREATE ROLE readonly;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'etluser') THEN
        CREATE USER etluser WITH PASSWORD 'etlpassword';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE sources TO readonly;
GRANT USAGE ON SCHEMA fdc, fda, public TO readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA fdc, fda, public TO readonly;
GRANT readonly TO etluser;
