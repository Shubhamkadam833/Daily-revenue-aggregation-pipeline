"""
================================================================================
  FILE        : pipeline.py
  PURPOSE     : Financial Data Ingestion and Reconciliation Pipeline
  DESCRIPTION : Extracts raw financial transaction CSV data, validates every
                field against strict business rules, loads clean records into
                a normalized PostgreSQL schema, and runs a reconciliation check
                to confirm that ingested totals match source record totals.
                Any mismatch triggers a loud error so silent data loss is
                impossible in this pipeline.
  AUTHOR      : Data Engineering Portfolio Sample
  PYTHON      : 3.10 and above
  DEPENDENCIES: pandas, psycopg2, sqlalchemy, python-dotenv
================================================================================
"""

import os
import logging
import hashlib
from datetime import datetime
from decimal import Decimal, InvalidOperation

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from sqlalchemy import create_engine
from dotenv import load_dotenv


# ==============================================================================
# LOGGING SETUP
# Configure a logger that writes to both the console and a rotating log file.
# Every validation failure, load event, and reconciliation result is recorded.
# ==============================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)s  %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("pipeline.log", mode="a"),
    ],
)
log = logging.getLogger(__name__)


# ==============================================================================
# CONFIGURATION
# Load database credentials from a .env file so no secrets are ever hardcoded.
# Copy .env.example to .env and fill in your real values before running.
# ==============================================================================

load_dotenv()

DB_HOST     = os.getenv("DB_HOST", "localhost")
DB_PORT     = os.getenv("DB_PORT", "5432")
DB_NAME     = os.getenv("DB_NAME", "finance_db")
DB_USER     = os.getenv("DB_USER", "pipeline_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")

DATABASE_URL = (
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)


# ==============================================================================
# CONSTANTS
# These constants define the exact rules the pipeline enforces on every record.
# Changing a rule here automatically applies it to every future ingestion run.
# ==============================================================================

REQUIRED_COLUMNS = [
    "transaction_id",
    "account_id",
    "transaction_date",
    "amount",
    "currency",
    "transaction_type",
    "description",
    "source_system",
]

VALID_CURRENCIES      = {"USD", "EUR", "GBP", "CAD", "AUD"}
VALID_TRANSACTION_TYPES = {"CREDIT", "DEBIT", "FEE", "REVERSAL", "TRANSFER"}
DATE_FORMAT           = "%Y-%m-%d"
MAX_DESCRIPTION_LEN   = 500


# ==============================================================================
# SECTION 1: EXTRACTION
# Read the raw CSV from disk into a Pandas DataFrame.
# The extractor is intentionally minimal. It reads and does nothing else.
# All business logic lives in the validator, not here.
# ==============================================================================

def extract(filepath: str) -> pd.DataFrame:
    """
    Read a raw financial transactions CSV file into a DataFrame.

    Parameters
    ----------
    filepath : str
        Absolute or relative path to the CSV file.

    Returns
    -------
    pd.DataFrame
        Raw, unvalidated records exactly as they appear in the source file.

    Raises
    ------
    FileNotFoundError
        If the CSV file does not exist at the given path.
    ValueError
        If the CSV is empty or missing required columns.
    """

    log.info(f"EXTRACT  Reading file: {filepath}")

    if not os.path.exists(filepath):
        raise FileNotFoundError(f"Source file not found: {filepath}")

    df = pd.read_csv(filepath, dtype=str)

    log.info(f"EXTRACT  Loaded {len(df)} raw records from source file")

    if df.empty:
        raise ValueError("Source CSV is empty. Nothing to process.")

    # Check that every required column is present before doing anything else.
    # A missing column at this stage means the source schema changed upstream.
    missing_cols = [col for col in REQUIRED_COLUMNS if col not in df.columns]
    if missing_cols:
        raise ValueError(
            f"Source file is missing required columns: {missing_cols}. "
            "Check whether the upstream schema has changed."
        )

    log.info("EXTRACT  All required columns confirmed present")
    return df


# ==============================================================================
# SECTION 2: VALIDATION
# Apply business rules row by row. Invalid rows are quarantined into a
# separate rejection DataFrame rather than silently dropped or corrupted.
# The pipeline always knows exactly how many records were rejected and why.
# ==============================================================================

def validate(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Validate every row in the raw DataFrame against business rules.

    Valid rows are returned as a clean DataFrame ready for loading.
    Invalid rows are returned in a separate rejection DataFrame with
    a column called rejection_reason explaining exactly what failed.

    Parameters
    ----------
    df : pd.DataFrame
        Raw records from the extract step.

    Returns
    -------
    tuple[pd.DataFrame, pd.DataFrame]
        (clean_df, rejected_df)
    """

    log.info("VALIDATE  Starting field level validation")

    clean_rows    = []
    rejected_rows = []

    for index, row in df.iterrows():

        errors = []

        # ------------------------------------------------------------------
        # RULE 1: Transaction ID must be present and non empty.
        # A missing transaction ID makes reconciliation impossible downstream.
        # ------------------------------------------------------------------
        transaction_id = str(row.get("transaction_id", "")).strip()
        if not transaction_id:
            errors.append("transaction_id is null or empty")

        # ------------------------------------------------------------------
        # RULE 2: Account ID must be present.
        # Every transaction must be associated with a known account.
        # ------------------------------------------------------------------
        account_id = str(row.get("account_id", "")).strip()
        if not account_id:
            errors.append("account_id is null or empty")

        # ------------------------------------------------------------------
        # RULE 3: Transaction date must parse correctly against DATE_FORMAT.
        # Dates in wrong formats are rejected rather than silently misread.
        # ------------------------------------------------------------------
        raw_date = str(row.get("transaction_date", "")).strip()
        parsed_date = None
        if not raw_date:
            errors.append("transaction_date is null or empty")
        else:
            try:
                parsed_date = datetime.strptime(raw_date, DATE_FORMAT).date()
            except ValueError:
                errors.append(
                    f"transaction_date '{raw_date}' does not match "
                    f"expected format {DATE_FORMAT}"
                )

        # ------------------------------------------------------------------
        # RULE 4: Amount must be a valid decimal and non zero.
        # String amounts, blank amounts, and zero amounts are all rejected.
        # ------------------------------------------------------------------
        raw_amount = str(row.get("amount", "")).strip()
        parsed_amount = None
        if not raw_amount:
            errors.append("amount is null or empty")
        else:
            try:
                parsed_amount = Decimal(raw_amount)
                if parsed_amount == 0:
                    errors.append("amount is zero which is not a valid transaction")
            except InvalidOperation:
                errors.append(
                    f"amount '{raw_amount}' cannot be parsed as a decimal number"
                )

        # ------------------------------------------------------------------
        # RULE 5: Currency must be one of the approved ISO codes.
        # Any unlisted currency code goes to the rejection queue.
        # ------------------------------------------------------------------
        currency = str(row.get("currency", "")).strip().upper()
        if currency not in VALID_CURRENCIES:
            errors.append(
                f"currency '{currency}' is not in the approved list "
                f"{VALID_CURRENCIES}"
            )

        # ------------------------------------------------------------------
        # RULE 6: Transaction type must match the controlled vocabulary.
        # Free text transaction types would break downstream reporting.
        # ------------------------------------------------------------------
        txn_type = str(row.get("transaction_type", "")).strip().upper()
        if txn_type not in VALID_TRANSACTION_TYPES:
            errors.append(
                f"transaction_type '{txn_type}' is not in "
                f"{VALID_TRANSACTION_TYPES}"
            )

        # ------------------------------------------------------------------
        # RULE 7: Description must not exceed the maximum allowed length.
        # Long descriptions would be silently truncated by PostgreSQL otherwise.
        # ------------------------------------------------------------------
        description = str(row.get("description", "")).strip()
        if len(description) > MAX_DESCRIPTION_LEN:
            errors.append(
                f"description length {len(description)} exceeds "
                f"maximum of {MAX_DESCRIPTION_LEN} characters"
            )

        # ------------------------------------------------------------------
        # RULE 8: Source system tag must be present.
        # This field is critical for audit trails and lineage tracking.
        # ------------------------------------------------------------------
        source_system = str(row.get("source_system", "")).strip()
        if not source_system:
            errors.append("source_system is null or empty")

        # ------------------------------------------------------------------
        # ROUTING: If any errors were found, send row to rejection queue.
        # Otherwise build the clean, typed record for loading.
        # ------------------------------------------------------------------
        if errors:
            rejected_row = row.to_dict()
            rejected_row["rejection_reason"] = " | ".join(errors)
            rejected_rows.append(rejected_row)
        else:
            # Generate a deterministic row hash for deduplication checks.
            # The hash is built from the transaction ID and amount only,
            # so identical resubmissions can be caught at load time.
            row_signature = f"{transaction_id}_{raw_amount}_{raw_date}"
            row_hash = hashlib.sha256(row_signature.encode()).hexdigest()

            clean_rows.append({
                "transaction_id"   : transaction_id,
                "account_id"       : account_id,
                "transaction_date" : parsed_date,
                "amount"           : float(parsed_amount),
                "currency"         : currency,
                "transaction_type" : txn_type,
                "description"      : description,
                "source_system"    : source_system,
                "row_hash"         : row_hash,
                "ingested_at"      : datetime.utcnow(),
            })

    clean_df    = pd.DataFrame(clean_rows)
    rejected_df = pd.DataFrame(rejected_rows)

    log.info(
        f"VALIDATE  Clean records: {len(clean_df)}  |  "
        f"Rejected records: {len(rejected_df)}"
    )

    if not rejected_df.empty:
        rejection_path = "rejected_records.csv"
        rejected_df.to_csv(rejection_path, index=False)
        log.warning(
            f"VALIDATE  {len(rejected_df)} records failed validation. "
            f"Details written to {rejection_path}"
        )

    return clean_df, rejected_df


# ==============================================================================
# SECTION 3: LOAD
# Insert clean records into the PostgreSQL transactions table.
# Uses ON CONFLICT DO NOTHING on the row_hash so re running the pipeline
# on the same file is always safe and never creates duplicates.
# ==============================================================================

def load(clean_df: pd.DataFrame, engine) -> int:
    """
    Load validated and cleaned records into the PostgreSQL transactions table.

    Uses an upsert pattern (ON CONFLICT DO NOTHING on row_hash) so the
    pipeline is fully idempotent. Running it twice on the same file
    will not create duplicate rows in the database.

    Parameters
    ----------
    clean_df : pd.DataFrame
        The validated records from the validate step.
    engine : sqlalchemy.engine.Engine
        A live SQLAlchemy engine connected to the target database.

    Returns
    -------
    int
        The number of rows actually inserted in this run.
    """

    if clean_df.empty:
        log.warning("LOAD  No clean records to load. Skipping database write.")
        return 0

    log.info(f"LOAD  Inserting {len(clean_df)} clean records into PostgreSQL")

    INSERT_SQL = """
        INSERT INTO financial.transactions (
            transaction_id,
            account_id,
            transaction_date,
            amount,
            currency,
            transaction_type,
            description,
            source_system,
            row_hash,
            ingested_at
        )
        VALUES %s
        ON CONFLICT (row_hash) DO NOTHING
    """

    records = [
        (
            row["transaction_id"],
            row["account_id"],
            row["transaction_date"],
            row["amount"],
            row["currency"],
            row["transaction_type"],
            row["description"],
            row["source_system"],
            row["row_hash"],
            row["ingested_at"],
        )
        for _, row in clean_df.iterrows()
    ]

    conn = engine.raw_connection()
    try:
        cursor = conn.cursor()
        execute_values(cursor, INSERT_SQL, records)
        inserted_count = cursor.rowcount
        conn.commit()
        log.info(f"LOAD  Successfully inserted {inserted_count} new records")
    except Exception as exc:
        conn.rollback()
        log.error(f"LOAD  Database insert failed. Transaction rolled back. Error: {exc}")
        raise
    finally:
        conn.close()

    return inserted_count


# ==============================================================================
# SECTION 4: RECONCILIATION
# After loading, verify that the sum of amounts in the database for this
# ingestion batch matches the sum of amounts in the clean source DataFrame.
# Any discrepancy here means something was lost or corrupted during the load.
# This function raises a hard error on mismatch so the issue cannot be ignored.
# ==============================================================================

def reconcile(clean_df: pd.DataFrame, engine, tolerance: float = 0.01) -> dict:
    """
    Cross check ingested totals in the database against the source DataFrame.

    Computes the sum of amounts from the clean source records, then queries
    the database for the sum of the same transaction IDs. If the two totals
    differ by more than the allowed tolerance, this function raises a
    ReconciliationError to halt downstream processing immediately.

    Parameters
    ----------
    clean_df : pd.DataFrame
        The same clean DataFrame that was passed to the load step.
    engine : sqlalchemy.engine.Engine
        A live SQLAlchemy engine connected to the target database.
    tolerance : float
        Maximum allowed absolute difference between source and DB totals.
        Defaults to 0.01 (one cent) to catch floating point rounding.

    Returns
    -------
    dict
        A reconciliation report containing source total, db total, difference,
        record counts, and a PASSED or FAILED status.

    Raises
    ------
    ReconciliationError
        If the absolute difference between source and DB totals exceeds
        the tolerance threshold.
    """

    log.info("RECONCILE  Starting post load reconciliation check")

    if clean_df.empty:
        log.warning("RECONCILE  No clean records to reconcile. Skipping.")
        return {"status": "SKIPPED", "reason": "No clean records in this batch"}

    source_total         = round(float(clean_df["amount"].sum()), 4)
    source_record_count  = len(clean_df)
    transaction_ids      = clean_df["transaction_id"].tolist()

    # Query the database for the sum of amounts for this exact set of IDs.
    # Using parameterized queries here to prevent any SQL injection risk.
    RECONCILE_SQL = """
        SELECT
            COUNT(*)       AS record_count,
            COALESCE(SUM(amount), 0) AS total_amount
        FROM financial.transactions
        WHERE transaction_id = ANY(%(ids)s)
    """

    with engine.connect() as conn:
        result = conn.execute(
            RECONCILE_SQL,
            {"ids": transaction_ids}
        ).fetchone()

    db_record_count = int(result[0])
    db_total        = round(float(result[1]), 4)
    difference      = round(abs(source_total - db_total), 4)

    report = {
        "status"              : "PASSED" if difference <= tolerance else "FAILED",
        "source_record_count" : source_record_count,
        "db_record_count"     : db_record_count,
        "source_total"        : source_total,
        "db_total"            : db_total,
        "difference"          : difference,
        "tolerance"           : tolerance,
        "reconciled_at"       : datetime.utcnow().isoformat(),
    }

    if difference > tolerance:
        log.error(
            f"RECONCILE  FAILED. Source total {source_total} does not match "
            f"DB total {db_total}. Difference of {difference} exceeds "
            f"tolerance of {tolerance}. Investigate immediately."
        )
        raise ReconciliationError(
            f"Reconciliation failed. Source: {source_total} | "
            f"DB: {db_total} | Difference: {difference}"
        )

    log.info(
        f"RECONCILE  PASSED. Source: {source_total} | DB: {db_total} | "
        f"Difference: {difference} | Records: {db_record_count}"
    )

    return report


# ==============================================================================
# CUSTOM EXCEPTION
# A dedicated exception type for reconciliation failures makes it easy to
# catch this specific error in orchestration layers like Airflow or Prefect
# without accidentally swallowing other exceptions.
# ==============================================================================

class ReconciliationError(Exception):
    """
    Raised when post load totals in the database do not match source totals.
    This exception should never be silently caught. It always requires human
    review to determine what caused the discrepancy.
    """
    pass


# ==============================================================================
# SECTION 5: ORCHESTRATION
# The run() function ties extract, validate, load, and reconcile together
# into a single callable pipeline. It returns a full run report dictionary
# suitable for logging, alerting, or storing in an audit table.
# ==============================================================================

def run(filepath: str) -> dict:
    """
    Execute the full pipeline: Extract, Validate, Load, Reconcile.

    Parameters
    ----------
    filepath : str
        Path to the source CSV file to process.

    Returns
    -------
    dict
        A complete run report with counts, totals, and reconciliation status.
    """

    log.info("=" * 72)
    log.info(f"PIPELINE  Starting run for file: {filepath}")
    log.info("=" * 72)

    run_report = {
        "file"            : filepath,
        "started_at"      : datetime.utcnow().isoformat(),
        "status"          : "STARTED",
    }

    engine = create_engine(DATABASE_URL, pool_pre_ping=True)

    try:
        # Step 1: Extract
        raw_df = extract(filepath)
        run_report["raw_record_count"] = len(raw_df)

        # Step 2: Validate
        clean_df, rejected_df = validate(raw_df)
        run_report["clean_record_count"]    = len(clean_df)
        run_report["rejected_record_count"] = len(rejected_df)

        # Step 3: Load
        inserted = load(clean_df, engine)
        run_report["inserted_record_count"] = inserted

        # Step 4: Reconcile
        recon_report = reconcile(clean_df, engine)
        run_report["reconciliation"] = recon_report
        run_report["status"]         = "SUCCESS"

    except ReconciliationError as exc:
        run_report["status"] = "RECONCILIATION_FAILED"
        run_report["error"]  = str(exc)
        log.error(f"PIPELINE  Reconciliation failure: {exc}")
        raise

    except Exception as exc:
        run_report["status"] = "FAILED"
        run_report["error"]  = str(exc)
        log.error(f"PIPELINE  Unexpected failure: {exc}")
        raise

    finally:
        run_report["finished_at"] = datetime.utcnow().isoformat()
        log.info(f"PIPELINE  Run report: {run_report}")
        log.info("=" * 72)

    return run_report


# ==============================================================================
# ENTRY POINT
# When run directly, process the file path passed as a command line argument
# or fall back to the default sample file for local testing.
# ==============================================================================

if __name__ == "__main__":
    import sys

    source_file = sys.argv[1] if len(sys.argv) > 1 else "sample_transactions.csv"
    run(source_file)
