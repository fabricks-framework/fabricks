# Databricks notebook source
from databricks.sdk.runtime import dbutils

from fabricks.core.schedules import process

# COMMAND ----------

dbutils.widgets.text("step", "---")
dbutils.widgets.text("schedule_id", "---")
dbutils.widgets.text("schedule", "---")
dbutils.widgets.text("notebook", "")

# COMMAND ----------

process()

# COMMAND ----------

dbutils.notebook.exit(value="exit (0)")  # type: ignore
