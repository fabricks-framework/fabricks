# Databricks notebook source
# Ad-hoc pytest runner on the interactive cluster, for fast iteration without a full runtests.py pass.
# runjobs.py is the equivalent for fabricks jobs.

import logging
import os
from pathlib import Path
import sys

sys.dont_write_bytecode = True

from databricks.sdk.runtime import dbutils  # noqa: E402
import pytest  # noqa: E402

# fabricks reads its fabricksconfig.json by walking up from the cwd, and that import builds the Spark session, so the
# widgets are read first. `config_dir` (a folder with its own fabricksconfig.json, e.g. serverless) is the cwd for
# that import only. Children started through dbutils.notebook.run find the same folder themselves (see
# runtime/bronze/bronze/pre_run/notebook.py); the defaults (no config_dir, no catalog) are the classic job's.
dbutils.widgets.text("config_dir", "", "Folder with the fabricksconfig.json to use (empty: the default lookup)")
dbutils.widgets.text("catalog", "", "Catalog this run must be on (empty: the one the allow-list gives this runtime)")
config_dir = dbutils.widgets.get("config_dir")
widget_catalog = dbutils.widgets.get("catalog")

_cwd = Path.cwd()
if config_dir:
    os.chdir(config_dir)
try:
    from fabricks.context import CATALOG, IS_UNITY_CATALOG, SPARK
    from fabricks.context.log import DEFAULT_LOGGER
finally:
    os.chdir(_cwd)

from safety import assert_safe_to_write, expected_catalog  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("test_path", "test_scratch.py", label="Test path(s) (relative to this folder, ';'-separated)")
test_paths = [p.strip() for p in dbutils.widgets.get("test_path").split(";") if p.strip()]

dbutils.widgets.dropdown("run_fixtures", "False", ["True", "False"], label="Run notebook-deploy + schedule fixtures")
if dbutils.widgets.get("run_fixtures").lower() != "true":
    # conftest.py's session-scoped autouse fixtures would otherwise fire for every test, however self-contained.
    os.environ["FABRICKS_SKIP_FIXTURES"] = "true"

# COMMAND ----------

# The allow-list (safety.local.yml) of catalogs and storage; checks what fabricks resolved, whatever the widgets say.
assert_safe_to_write()

# Same live-catalog guard as runtests.py: a destructive scratch test on the wrong catalog is unrecoverable.
if IS_UNITY_CATALOG:
    current_catalog = SPARK.catalog.currentCatalog()
    target_catalog = widget_catalog or expected_catalog()
    assert current_catalog == target_catalog, (
        f"unity catalog run must target {target_catalog}, but spark is on {current_catalog!r} (config: {CATALOG!r})"
    )

# COMMAND ----------

# Silence fabricks logs; pytest output and _FailureCollector's summary are the signal.
DEFAULT_LOGGER.setLevel("CRITICAL")
logging.getLogger("dags").setLevel("CRITICAL")

# COMMAND ----------

from pytest_report import RunReport  # noqa: E402

report = RunReport()
res = pytest.main([*test_paths, "-vv", "--tb=long", "-s", "-p", "no:cacheprovider"], plugins=[report])
if res != 0:
    raise AssertionError(report.failure_message("test(s) failed"))

# COMMAND ----------

# the summary line, so the run's result shows the counts without opening its output
dbutils.notebook.exit(value=report.summary())  # type: ignore
