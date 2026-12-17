# Databricks notebook source
import os
from pathlib import Path

from databricks.sdk.runtime import dbutils, spark

# A child notebook does not inherit the parent's environment, and fabricks finds its fabricksconfig.json by walking up
# from the cwd. On serverless the cwd is switched to ../serverless (next to the classic fabricksconfig.json) for the
# fabricks import only, like runtests.py does with its config_dir widget.
_cwd = Path.cwd()
if os.environ.get("IS_SERVERLESS", "").upper() == "TRUE" or os.environ.get(
    "DATABRICKS_RUNTIME_VERSION", ""
).startswith("client."):
    _root = next(p for p in [_cwd, *_cwd.parents] if (p / "fabricksconfig.json").exists())
    os.chdir(_root / "serverless")
try:
    from fabricks.metastore.view import View
finally:
    os.chdir(_cwd)

# COMMAND ----------

# Invoker._invoke_notebook always passes schema_only when called from
# Gold.get_data() -- dbutils.notebook.run() needs a matching widget declared
# here, unlike pre_run/post_run/timeout notebooks which never receive it.
dbutils.widgets.text("schema_only", "false")

# COMMAND ----------

df = spark.sql("select * from gold.dim_time")
uuid = View.create_or_replace(df)

# COMMAND ----------

dbutils.notebook.exit(uuid)  # type: ignore
