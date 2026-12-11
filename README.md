Sales pipeline

Reads a CSV and totals sales by region with PySpark.
Needs Python 3.10-3.12 and Java 17.

Install: python -m pip install -e ".[test]"
Test: python -m pytest -q
Run: python -m scheduled_sales

Set SALES_INPUT and SALES_OUTPUT to the file paths.
Set SALES_SPARK_MASTER to local[2] for a local run.
The output folder must exist. No secrets are needed.
The CSV columns are region,amount_cents. Amounts are nonnegative whole cents.

Logs are JSON. Exit codes: 0 success, 1 runtime error, 2 config error, 3 bad input.
This example is for small files because it reads the input into memory.
Test output is saved in test-results.xml.

Local test run: 12 passed in 12.36s.
