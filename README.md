# Ecommerce Spark Project

## Project Description

This repository contains a PySpark-based ecommerce data pipeline that ingests CSV datasets, cleans and casts order/customer/return records, and produces analytics outputs for revenue share, return analysis, top customers, and enriched order data.

The main entry point is `pipeline.py`, which calls `src.task_06.enriched_dataset()` and writes a final dataset to the `data/final_dt` output folder.

## Setup

1. Open the repository in WSL or a compatible Python environment.
2. Activate the project virtual environment:

```bash
source ecom_venv/bin/activate
```

3. Confirm that required data files exist under `data/`:

- `customers.csv`
- `orders.csv`
- `order_items.csv`
- `returns.csv`

4. If additional packages are needed, install them inside the venv:

```bash
python -m pip install pyspark pytest
```

## How to Run

Run the pipeline from the repository root:

```bash
python pipeline.py
```

If you prefer to use Spark directly, run:

```bash
spark-submit pipeline.py
```

## Outputs

The pipeline and helper tasks write outputs to the following folders under `data/`:

- `data/final_dt` — final enriched parquet dataset
- `data/enriched_orders` — enriched orders output
- `data/rev_share` — revenue share results
- `data/rich_orders` — customer spend ranking output
- `data/top_10_customers` — top customer refund totals
- `data/orphan` — orphaned order item records
- `data/malformed.parquet` — malformed records detected during casting

## Running Tests

Execute the available tests with:

```bash
pytest 
```

## Known Limitations and Assumptions

- The pipeline uses hard-coded CSV paths in the `data/` folder.
- Schema validation is limited to `try_cast()` conversions and simple null checks.
- Many modules write output as a side effect when imported or executed.
- The project is designed for local execution and not configured for cluster deployment.
- The code assumes CSV headers match expected column names and types.
- Negative and malformed amount handling is basic and may not cover all data quality cases.
- The repository currently includes minimal automated testing focused on utility functions.

## Notes

- The Spark session is created in `src.task_01`; running more than one Spark session in the same Python process may require cleanup.
- If using Windows directly, activate the venv with `ecom_venv\Scripts\Activate.ps1` or the appropriate activation script.
