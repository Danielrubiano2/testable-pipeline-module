import json
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from scheduled_sales.__main__ import ConfigError, load_config, main
from scheduled_sales.job import InputError, run, summarize_sales


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("scheduled-sales-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_load_config_resolves_paths(tmp_path):
    source, output = tmp_path / "sales.csv", tmp_path / "summary.jsonl"
    assert load_config({"SALES_INPUT": str(source), "SALES_OUTPUT": str(output)}) == (
        source, output,
    )


def test_load_config_rejects_same_input_and_output(tmp_path):
    path = str(tmp_path / "sales.csv")
    with pytest.raises(ConfigError, match="different files"):
        load_config({"SALES_INPUT": path, "SALES_OUTPUT": path})


def test_missing_configuration_has_structured_log_and_exit_code(monkeypatch, capsys):
    monkeypatch.delenv("SALES_INPUT", raising=False)
    assert main() == 2
    record = json.loads(capsys.readouterr().err)
    assert (record["event"], record["level"]) == ("configuration_error", "ERROR")
    assert "SALES_INPUT" in record["reason"]


def test_missing_source_has_input_exit_code(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("SALES_INPUT", str(tmp_path / "missing.csv"))
    monkeypatch.setenv("SALES_OUTPUT", str(tmp_path / "summary.jsonl"))
    assert main() == 3
    assert json.loads(capsys.readouterr().err)["event"] == "input_error"


def test_spark_summarizes_and_sorts_regions(spark):
    sales = spark.createDataFrame(
        [("West", 7), (" East ", 20), ("East", 30)], ["region", "amount_cents"]
    )
    assert [tuple(row) for row in summarize_sales(sales).collect()] == [
        ("East", 2, Decimal(50)),
        ("West", 1, Decimal(7)),
    ]


def test_bad_amount_leaves_previous_report_intact(spark, tmp_path):
    source, output = tmp_path / "sales.csv", tmp_path / "summary.jsonl"
    source.write_text("region,amount_cents\nEast,3.50\n", encoding="utf-8")
    output.write_text("previous report", encoding="utf-8")
    with pytest.raises(InputError, match="whole number"):
        run(spark, source, output)
    assert output.read_text(encoding="utf-8") == "previous report"


def test_valid_csv_writes_json_lines(spark, tmp_path):
    source, output = tmp_path / "sales.csv", tmp_path / "summary.jsonl"
    source.write_text("region,amount_cents\nEast,20\nEast,30\n", encoding="utf-8")
    assert run(spark, source, output) == 1
    assert json.loads(output.read_text(encoding="utf-8")) == {
        "region": "East", "sale_count": 2, "total_cents": 50,
    }
