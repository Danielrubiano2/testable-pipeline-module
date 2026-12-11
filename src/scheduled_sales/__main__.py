import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from .job import InputError, run


class ConfigError(ValueError):
    pass


def load_config(env):
    if not env.get("SALES_INPUT", "").strip():
        raise ConfigError("SALES_INPUT is required")
    if not env.get("SALES_OUTPUT", "").strip():
        raise ConfigError("SALES_OUTPUT is required")

    source = Path(env["SALES_INPUT"]).expanduser().resolve()
    output = Path(env["SALES_OUTPUT"]).expanduser().resolve()
    if source == output:
        raise ConfigError("Input and output must be different files")
    return source, output


def log(level, event, **details):
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "event": event,
    }
    record.update(details)
    print(json.dumps(record), file=sys.stderr)


def main():
    spark = None
    try:
        source, output = load_config(os.environ)
        if not source.is_file():
            raise InputError("Input CSV does not exist")

        builder = SparkSession.builder.appName("scheduled-sales")
        master = os.environ.get("SALES_SPARK_MASTER")
        if master:
            builder = builder.master(master)
        spark = builder.getOrCreate()
        count = run(spark, source, output)

    except ConfigError as error:
        log("ERROR", "configuration_error", reason=str(error))
        return 2
    except InputError as error:
        log("ERROR", "input_error", reason=str(error))
        return 3
    except Exception as error:
        log("ERROR", "job_failed", error_type=type(error).__name__, reason=str(error))
        return 1
    finally:
        if spark is not None:
            try:
                spark.stop()
            except Exception as error:
                log("WARNING", "spark_cleanup_failed", reason=str(error))

    log("INFO", "job_completed", regions=count)
    return 0


if __name__ == "__main__":
    sys.exit(main())
