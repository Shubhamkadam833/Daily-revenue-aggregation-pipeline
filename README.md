# Financial Data Ingestion and Reconciliation Pipeline

A production grade Python and PostgreSQL pipeline that extracts raw financial
transaction CSV data, validates every field against strict business rules, loads
clean records into a normalized relational schema, and runs a post load
reconciliation check to guarantee that ingested totals match source totals
exactly. Silent data loss is architecturally impossible in this design.

---

## Business Problem

Financial operations teams across banking, fintech, and enterprise finance
receive raw transaction exports from multiple upstream systems every day.
These files arrive with inconsistent formats, missing fields, duplicate
submissions, and invalid values. Most basic ETL tools either silently drop
bad records or load corrupt data without flagging it, creating invisible gaps
between source systems and reporting databases that only surface during audits.

This pipeline solves three specific business problems:

**1. Data Quality at Ingestion**
Every record is validated against a controlled set of business rules before
it touches the database. Bad records are quarantined with a written explanation
of exactly what failed, not dropped and not silently modified.

**2. Idempotent Loading**
The same source file can be re ingested any number of times without creating
duplicate records. A SHA256 hash of each transaction's key fields is used as
a deduplication key, so re running the pipeline on a file that has already
been processed is always safe.

**3. Reconciliation as a Hard Guarantee**
After every load, the pipeline computes the sum of amounts in the database for
the ingested batch and compares it to the sum in the source file. If they
differ by more than one cent, the pipeline raises a hard error and halts. This
makes data loss an exception you are forced to handle, not a silent failure
you discover three months later in an audit.

---

## Architecture

```
Raw CSV File
     |
     v
[ EXTRACT ]
  Read CSV into DataFrame
  Confirm required columns exist
     |
     v
[ VALIDATE ]
  Check each row against 8 business rules
  Route clean rows to load queue
  Route invalid rows to rejection queue
  Write rejection details to rejected_records.csv
     |
     v
[ LOAD ]
  Insert clean records into PostgreSQL
  ON CONFLICT DO NOTHING on row_hash
  Fully idempotent
     |
     v
[ RECONCILE ]
  Sum amounts in source DataFrame
  Sum amounts in database for same transaction IDs
  Compare totals within tolerance threshold
  PASS or raise ReconciliationError
     |
     v
[ RUN REPORT ]
  Full audit log written to pipeline.log
  Run metadata stored in financial.ingestion_runs
```

---

## PostgreSQL Schema

The database schema lives in `schema.sql` and creates four objects inside
the `financial` schema:

| Object | Type | Purpose |
|--------|------|---------|
| `financial.accounts` | Table | Master account registry. All transactions reference this. |
| `financial.transactions` | Table | Core fact table. One row per unique financial event. |
| `financial.ingestion_runs` | Table | Audit log of every pipeline execution with counts and totals. |
| `financial.rejected_records` | Table | Quarantine store for records that failed validation. |
| `financial.v_daily_totals_by_source` | View | Daily aggregated totals per source system for reconciliation dashboards. |

Key design decisions in the schema:

- `NUMERIC(18, 4)` is used for all monetary amounts instead of FLOAT to
  prevent floating point rounding errors that compound over large datasets.
- `CHECK` constraints on `currency` and `transaction_type` enforce the same
  controlled vocabulary at the database layer as the pipeline enforces at the
  application layer, giving you two independent guards against bad data.
- The `row_hash` unique constraint is the mechanism that makes idempotent
  loading possible without requiring a separate lookup query per record.
- Foreign key from `transactions` to `accounts` with `ON DELETE RESTRICT`
  prevents orphaned transaction records if an account is removed.

---

## Validation Rules

The pipeline enforces eight rules on every record. A record must pass all
eight to be loaded. Any failure sends the record to the rejection queue with
the specific rule listed.

| Rule | Field | Condition |
|------|-------|-----------|
| 1 | `transaction_id` | Must be present and non empty |
| 2 | `account_id` | Must be present and non empty |
| 3 | `transaction_date` | Must parse as YYYY MM DD |
| 4 | `amount` | Must be a valid decimal and non zero |
| 5 | `currency` | Must be one of USD, EUR, GBP, CAD, AUD |
| 6 | `transaction_type` | Must be one of CREDIT, DEBIT, FEE, REVERSAL, TRANSFER |
| 7 | `description` | Must not exceed 500 characters |
| 8 | `source_system` | Must be present and non empty |

---

## How Silent Data Loss Is Prevented

Most ETL pipelines fail silently in one of three ways:

1. A bad record raises an exception that is caught and logged nowhere visible
2. A type coercion silently rounds or truncates a financial amount
3. A successful insert is followed by a rollback that is never reported

This pipeline prevents all three:

**Problem 1** is solved by the validation step, which explicitly routes every
invalid record to a quarantine file with a written reason rather than catching
and discarding exceptions.

**Problem 2** is solved by using `NUMERIC(18, 4)` in PostgreSQL and Python's
`Decimal` type during validation. Neither rounds silently.

**Problem 3** is solved by the reconciliation step. Even if a database error
silently rolled back part of a batch, the reconciliation check would detect
the missing total and raise a `ReconciliationError` with the exact difference.

---

## Repository Structure

```
financial_pipeline/
    pipeline.py               Main ETL pipeline script
    schema.sql                PostgreSQL schema creation script
    sample_transactions.csv   Mock data file for local testing
    requirements.txt          Python package dependencies
    .env.example              Template for environment variable configuration
    .gitignore                Excludes secrets and runtime artifacts
    README.md                 This file
```

---

## Quick Start

**Step 1: Clone the repository**
```bash
git clone https://github.com/YOUR_USERNAME/financial-data-pipeline.git
cd financial-data-pipeline
```

**Step 2: Install dependencies**
```bash
pip install -r requirements.txt
```

**Step 3: Configure environment**
```bash
cp .env.example .env
# Edit .env with your real PostgreSQL credentials
```

**Step 4: Apply the database schema**
```bash
psql -U your_user -d finance_db -f schema.sql
```

**Step 5: Run the pipeline**
```bash
python pipeline.py sample_transactions.csv
```

**Step 6: Check the output**
```
pipeline.log            Full execution log with all validation results
rejected_records.csv    Any records that failed validation with reasons
```

---

## Sample Output

Running the included `sample_transactions.csv` will process 15 records:

- 10 records will pass validation and be loaded
- 5 records will be rejected for the following reasons:
  - TXN011: amount is null or empty
  - TXN012: currency XYZ is not in the approved list
  - TXN013: account_id is null or empty
  - TXN014: transaction_date BAD DATE does not match expected format
  - TXN015: amount is zero which is not a valid transaction

The reconciliation check will then confirm that the sum of the 10 loaded
records in the database matches the sum in the clean DataFrame exactly.

---

## Key SQL Techniques Demonstrated

- Normalized schema with foreign key constraints and check constraints
- NUMERIC type for monetary precision
- SHA256 hash based deduplication via UNIQUE constraint
- Idempotent upsert using ON CONFLICT DO NOTHING
- Audit logging table for operational monitoring
- Aggregation view for reconciliation reporting

---

## Key Python Techniques Demonstrated

- Pandas DataFrame validation with row level rejection routing
- Python Decimal type for safe monetary arithmetic
- SQLAlchemy connection pooling with pool_pre_ping for resilience
- psycopg2 execute_values for efficient bulk inserts
- Custom exception class for typed error handling
- Structured logging to file and console simultaneously
- Environment based configuration with python dotenv

---

*Portfolio sample for Data Engineering and Data Analyst job applications.
All data is mock and for demonstration purposes only.*
