import os
from typing import Final

from fabricks.models.config import ConfigOptions
from fabricks.utils.path import GitPath

config = ConfigOptions()


def is_serverless() -> bool:
    """Databricks serverless: the `serverless` switch (FABRICKS_IS_SERVERLESS) wins, true or false, else the env.

    The switch exists for databricks-connect from a local machine (the Python process runs locally, so the
    environment variables below are missing) and for forcing a mode in tests. The env is checked because
    is_remote() is true on classic Spark Connect too."""
    if config.serverless is not None:
        return config.serverless

    runtime = os.environ.get("DATABRICKS_RUNTIME_VERSION", "")
    return os.environ.get("IS_SERVERLESS", "").upper() == "TRUE" or runtime.startswith("client.")


# Constants
CONFIG: Final[ConfigOptions] = config

PATH_VARIABLE: Final[GitPath | None] = config.resolved_paths.variable
PATH_CONFIG: Final[GitPath] = config.resolved_paths.config
PATH_RUNTIME: Final[GitPath] = config.resolved_paths.runtime
PATH_NOTEBOOKS: Final[GitPath] = config.resolved_paths.notebooks
IS_JOB_CONFIG_FROM_YAML: Final[bool] = config.job_config_from_yaml
IS_DEBUGMODE: Final[bool] = config.debugmode
IS_DEVMODE: Final[bool] = config.devmode
IS_FUNMODE: Final[bool] = config.funmode
IS_TESTMODE: Final[bool] = config.testmode
LOGLEVEL: Final[int] = config.loglevel
