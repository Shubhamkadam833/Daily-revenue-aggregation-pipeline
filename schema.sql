/*
================================================================================
  FILE      : schema.sql
  PURPOSE   : Normalized PostgreSQL schema for the Financial Data Pipeline
  DATABASE  : PostgreSQL 14 and above
  AUTHOR    : Data Engineering Portfolio Sample

  HOW TO APPLY:
  Run this script once against your target database before the first pipeline
  execution. It is fully idempotent. Running it again on an existing database
  will not drop or alter any data.

    psql -U your_user -d finance_db -f schema.sql

================================================================================
*/


/* ============================================================
   SCHEMA
   All pipeline tables live in the "financial" schema to keep
   them isolated from other application tables in the same DB.
   ============================================================ */

CREATE SCHEMA IF NOT EXISTS financial;


/* ============================================================
   TABLE: financial.accounts
   Master list of accounts. Every transaction must reference
   a valid account_id from this table via foreign key.
   ============================================================ */

CREATE TABLE IF NOT EXISTS financial.accounts (
    account_id      TEXT        NOT NULL,
    account_name    TEXT        NOT NULL,
    account_type    TEXT        NOT NULL
                    CHECK (account_type IN (
                        'CHECKING', 'SAVINGS', 'CREDIT', 'INVESTMENT', 'ESCROW'
                    )),
    currency        TEXT        NOT NULL DEFAULT 'USD',
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_accounts PRIMARY KEY (account_id)
);

COMMENT ON TABLE  financial.accounts              IS 'Master account registry. All transactions reference this table.';
COMMENT ON COLUMN financial.accounts.account_id   IS 'Unique business key for the account, sourced from upstream systems.';
COMMENT ON COLUMN financial.accounts.account_type IS 'Controlled vocabulary enforced by CHECK constraint to prevent bad data.';


/* ============================================================
   TABLE: financial.transactions
   Core fact table. One row per unique financial transaction.
   The row_hash column is the deduplication key. The pipeline
   uses ON CONFLICT (row_hash) DO NOTHING so re ingesting the
   same file is always safe and never produces duplicates.
   ============================================================ */

CREATE TABLE IF NOT EXISTS financial.transactions (
    id               BIGSERIAL   NOT NULL,
    transaction_id   TEXT        NOT NULL,
    account_id       TEXT        NOT NULL,
    transaction_date DATE        NOT NULL,
    amount           NUMERIC(18, 4) NOT NULL
                     CHECK (amount != 0),
    currency         TEXT        NOT NULL
                     CHECK (currency IN ('USD', 'EUR', 'GBP', 'CAD', 'AUD')),
    transaction_type TEXT        NOT NULL
                     CHECK (transaction_type IN (
                         'CREDIT', 'DEBIT', 'FEE', 'REVERSAL', 'TRANSFER'
                     )),
    description      TEXT,
    source_system    TEXT        NOT NULL,
    row_hash         TEXT        NOT NULL,
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_transactions       PRIMARY KEY (id),
    CONSTRAINT uq_transactions_hash  UNIQUE (row_hash),
    CONSTRAINT fk_transactions_account
        FOREIGN KEY (account_id)
        REFERENCES financial.accounts (account_id)
        ON DELETE RESTRICT
        ON UPDATE CASCADE
);

COMMENT ON TABLE  financial.transactions                  IS 'Core transaction fact table. One row per unique financial event.';
COMMENT ON COLUMN financial.transactions.row_hash         IS 'SHA256 hash of transaction_id plus amount plus date. Used for idempotent upserts.';
COMMENT ON COLUMN financial.transactions.ingested_at      IS 'UTC timestamp of when this record was written by the pipeline, not the transaction time.';
COMMENT ON COLUMN financial.transactions.transaction_date IS 'Business date of the transaction as reported by the source system.';
COMMENT ON COLUMN financial.transactions.source_system    IS 'Name of the upstream system that originated this transaction for lineage tracking.';


/* ============================================================
   TABLE: financial.ingestion_runs
   Audit log of every pipeline execution. Stores counts,
   totals, reconciliation status, and any error messages.
   This table is the primary tool for operational monitoring.
   ============================================================ */

CREATE TABLE IF NOT EXISTS financial.ingestion_runs (
    run_id                  BIGSERIAL   NOT NULL,
    source_file             TEXT        NOT NULL,
    started_at              TIMESTAMPTZ NOT NULL,
    finished_at             TIMESTAMPTZ,
    raw_record_count        INTEGER,
    clean_record_count      INTEGER,
    rejected_record_count   INTEGER,
    inserted_record_count   INTEGER,
    source_total            NUMERIC(18, 4),
    db_total                NUMERIC(18, 4),
    reconciliation_status   TEXT
                            CHECK (reconciliation_status IN (
                                'PASSED', 'FAILED', 'SKIPPED'
                            )),
    pipeline_status         TEXT        NOT NULL DEFAULT 'STARTED'
                            CHECK (pipeline_status IN (
                                'STARTED', 'SUCCESS', 'FAILED',
                                'RECONCILIATION_FAILED'
                            )),
    error_message           TEXT,

    CONSTRAINT pk_ingestion_runs PRIMARY KEY (run_id)
);

COMMENT ON TABLE  financial.ingestion_runs                       IS 'Audit log for every pipeline run. Never delete rows from this table.';
COMMENT ON COLUMN financial.ingestion_runs.reconciliation_status IS 'Result of the post load reconciliation check. FAILED means data loss risk.';
COMMENT ON COLUMN financial.ingestion_runs.pipeline_status       IS 'Overall status of the pipeline run for operational dashboards.';


/* ============================================================
   TABLE: financial.rejected_records
   Quarantine table for records that failed validation.
   Every rejection is stored here with a reason so data
   quality issues can be investigated and corrected without
   losing the original data from the source.
   ============================================================ */

CREATE TABLE IF NOT EXISTS financial.rejected_records (
    rejection_id        BIGSERIAL   NOT NULL,
    run_id              BIGINT      NOT NULL,
    raw_transaction_id  TEXT,
    raw_account_id      TEXT,
    raw_transaction_date TEXT,
    raw_amount          TEXT,
    raw_currency        TEXT,
    raw_transaction_type TEXT,
    raw_description     TEXT,
    raw_source_system   TEXT,
    rejection_reason    TEXT        NOT NULL,
    rejected_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_rejected_records    PRIMARY KEY (rejection_id),
    CONSTRAINT fk_rejected_run
        FOREIGN KEY (run_id)
        REFERENCES financial.ingestion_runs (run_id)
        ON DELETE CASCADE
);

COMMENT ON TABLE  financial.rejected_records                IS 'Stores raw field values of every record that failed validation.';
COMMENT ON COLUMN financial.rejected_records.rejection_reason IS 'Human readable list of all validation rules that this record violated.';


/* ============================================================
   INDEXES
   These indexes are chosen to support the most common query
   patterns: lookups by account, date range filtering, source
   system reporting, and reconciliation queries by transaction ID.
   ============================================================ */

CREATE INDEX IF NOT EXISTS idx_txn_account_id
    ON financial.transactions (account_id);

CREATE INDEX IF NOT EXISTS idx_txn_date
    ON financial.transactions (transaction_date);

CREATE INDEX IF NOT EXISTS idx_txn_source_system
    ON financial.transactions (source_system);

CREATE INDEX IF NOT EXISTS idx_txn_type
    ON financial.transactions (transaction_type);

CREATE INDEX IF NOT EXISTS idx_txn_ingested_at
    ON financial.transactions (ingested_at);

CREATE INDEX IF NOT EXISTS idx_rejected_run_id
    ON financial.rejected_records (run_id);


/* ============================================================
   RECONCILIATION VIEW
   Convenience view that shows daily totals per source system.
   Finance teams use this to spot check ingested volumes against
   their own internal reports without writing SQL from scratch.
   ============================================================ */

CREATE OR REPLACE VIEW financial.v_daily_totals_by_source AS
SELECT
    source_system,
    transaction_date,
    currency,
    transaction_type,
    COUNT(*)                    AS transaction_count,
    SUM(amount)                 AS total_amount,
    SUM(CASE WHEN amount > 0 THEN amount ELSE 0 END) AS total_credits,
    SUM(CASE WHEN amount < 0 THEN amount ELSE 0 END) AS total_debits,
    MIN(ingested_at)            AS first_ingested_at,
    MAX(ingested_at)            AS last_ingested_at
FROM financial.transactions
GROUP BY
    source_system,
    transaction_date,
    currency,
    transaction_type
ORDER BY
    transaction_date DESC,
    source_system;

COMMENT ON VIEW financial.v_daily_totals_by_source IS
    'Daily aggregated totals per source system and transaction type for reconciliation dashboards.';
