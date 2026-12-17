# Databricks notebook source
import json
import os
from pathlib import Path
import sys

from databricks.sdk.runtime import dbutils
from pyspark.sql.functions import col, lit

# A child notebook does not inherit the parent's environment, and fabricks finds its fabricksconfig.json by walking up
# from the cwd. On serverless the cwd is switched to ../serverless (next to the classic fabricksconfig.json) for the
# fabricks import only, like runtests.py does with its config_dir widget.
_cwd = Path.cwd()
_root = next(p for p in [_cwd, *_cwd.parents] if (p / "fabricksconfig.json").exists())
sys.path.insert(0, str(_root))  # tests/spark/databricks: the test-only safety module lives there
if os.environ.get("IS_SERVERLESS", "").upper() == "TRUE" or os.environ.get(
    "DATABRICKS_RUNTIME_VERSION", ""
).startswith("client."):
    os.chdir(_root / "serverless")
try:
    from fabricks.context import SPARK
    from fabricks.core import get_job
finally:
    os.chdir(_cwd)

from safety import assert_safe_to_write  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("topic", "")
dbutils.widgets.text("schedule_variables", "{}")

# COMMAND ----------

# Mirrors tests/spark/databricks/fixtures.py's _REGISTERED_DELTA_ROWS -- kept
# in sync manually since this notebook runs from bundle-synced workspace
# files, not a Databricks Repo, and can't import that test-suite module
# (Databricks puts a notebook's own containing folder on sys.path, not
# distant ancestors -- see fixtures.py's docstring for the same rationale).
_ROWS = {
    "king": (
        {"id": 1, "name": "Leopold I", "__operation": "upsert", "__timestamp": "2022-01-01T00:01:00"},
        {"id": 2, "name": "Leopold II", "__operation": "upsert", "__timestamp": "2022-01-01T00:01:00"},
    ),
    "queen": ({"id": 101, "name": "Louise", "__operation": "upsert", "__timestamp": "2022-01-01T00:01:00"},),
}

topic = dbutils.widgets.get("topic")
variables = json.loads(dbutils.widgets.get("schedule_variables"))
iter_ = variables.get("iter", 1)

job = get_job(step="bronze", topic=topic, item="scd1")
assert_safe_to_write({f"raw path of bronze.{topic}.scd1": job.data_path.string})
df = SPARK.createDataFrame([dict(row) for row in _ROWS[topic]])
df = df.withColumn("__source", lit(topic)).withColumn("__timestamp", col("__timestamp").cast("timestamp"))
if not iter_:
    df = df.where("1 = 2")
df.write.format("delta").mode("overwrite").save(job.data_path.string)
