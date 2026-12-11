import csv
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from pyspark.sql import functions as F


class InputError(ValueError):
    pass


def summarize_sales(sales):
    sales = sales.withColumn("region", F.trim("region"))
    totals = sales.groupBy("region").agg(
        F.count("*").alias("sale_count"),
        F.sum(F.col("amount_cents").cast("decimal(28,0)")).alias("total_cents"),
    )
    return totals.orderBy("region")


def read_sales(source):
    sales = []
    with source.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        try:
            if next(reader, None) != ["region", "amount_cents"]:
                raise InputError("CSV header must be region,amount_cents")
            for row in reader:
                if len(row) != 2:
                    raise InputError(f"CSV line {reader.line_num} must have two columns")
                region, amount = row
                if not region.strip() or not amount.isascii() or not amount.isdecimal():
                    raise InputError(
                        f"CSV line {reader.line_num} needs a region and a nonnegative whole number of cents"
                    )
                digits = amount.lstrip("0") or "0"
                if len(digits) > 19 or int(digits) > 2**63 - 1:
                    raise InputError(f"CSV line {reader.line_num} exceeds the cents limit")
                sales.append((region.strip(), int(digits)))
        except (csv.Error, UnicodeError) as exc:
            raise InputError(f"Invalid UTF-8 CSV near line {reader.line_num}") from exc
    return sales


def run(spark, source, destination):
    sales = spark.createDataFrame(read_sales(source), "region STRING, amount_cents LONG")
    summary = summarize_sales(sales)
    temporary = None
    count = 0
    try:
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=destination.parent, delete=False
        ) as stream:
            temporary = Path(stream.name)
            for row in summary.toLocalIterator():
                record = row.asDict()
                record["total_cents"] = int(record["total_cents"])
                stream.write(json.dumps(record) + "\n")
                count += 1
        os.replace(temporary, destination)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return count
