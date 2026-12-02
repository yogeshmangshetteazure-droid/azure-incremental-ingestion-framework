# Automated Incremental Data Ingestion & Validation Framework

## Overview
A parameterized Azure Data Factory framework that loads data incrementally (watermark-based) from 15+ Azure SQL tables, processes it with PySpark and Delta Lake, and validates every load with automated data quality checks and audit logging.

## Architecture
```
Azure SQL Database (source tables)
        |
ADF: Lookup -> ForEach -> Copy -> Stored Procedure (update watermark)
        |
ADLS Gen2 / Delta Lake
        |
Databricks (PySpark): transform + optimize
        |
Data quality checks -> audit log table (Azure SQL)
```
Add your architecture diagram image to `/docs` and link it here.

## Tech Stack
Azure Data Factory, Azure SQL Database, PySpark, Delta Lake, Git

## Key Features
- Dynamic parameterized pipelines driven by a control table (Lookup + ForEach)
- Watermark-based incremental loading across 15+ relational tables
- Watermark updates through Stored Procedure activities
- PySpark tuning: partitioning, broadcast joins, Delta `OPTIMIZE` / `Z-ORDER` (about 35% lower batch time)
- Data quality checks: row-count reconciliation, null thresholds, schema drift detection
- Audit logging into Azure SQL Database

## Folder Structure
```
adf_pipelines/   ADF pipeline JSON (secrets removed)
notebooks/       PySpark transformation and validation notebooks
sql/             Control table, watermark and audit log scripts
docs/            Architecture diagram and screenshots
```

## How to Run
1. Run `sql/control_and_audit_tables.sql` on your Azure SQL Database.
2. Import the pipelines from `adf_pipelines/` and update linked services.
3. Trigger the master pipeline; it reads the control table and loads each table incrementally.
4. Run `notebooks/01_transform_optimize.py`, then `notebooks/02_data_quality_checks.py`.

## Sample Data
Only sample or dummy data is used. No real company data or credentials are included.

## Author
Yogesh Mangashette - Azure Data Engineer
