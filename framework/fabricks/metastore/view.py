from typing import Any
from uuid import uuid4

import pandas as pd

from fabricks.context import SPARK, is_serverless
from fabricks.context.log import DEFAULT_LOGGER
from fabricks.metastore.dbobject import DbObject
from fabricks.utils._types import DataFrameLike, SparkSessionLike


class View(DbObject):
    @staticmethod
    def create_or_replace(
        df: DataFrameLike | pd.DataFrame,
        *dependencies: Any,  # noqa: ANN401 - classic/connect DataFrame union join overloads can't be typed precisely; see .limit()/.join() usage below
        spark: SparkSessionLike | None = None,
    ) -> str:
        if spark is None:
            spark = df.sparkSession if isinstance(df, DataFrameLike) else SPARK

        assert spark is not None

        uuid = str(uuid4().hex)
        df = spark.createDataFrame(df) if isinstance(df, pd.DataFrame) else df
        if dependencies:
            for d in dependencies:
                df = df.join(d.limit(0), how="leftanti")

        if is_serverless():
            # serverless refuses global temp views; a session view is only visible in this notebook
            df.createOrReplaceTempView(uuid)
        else:
            df.createOrReplaceGlobalTempView(uuid)
        return uuid


def create_or_replace_global_temp_view(
    name: str,
    df: DataFrameLike,
    uuid: bool | None = False,
    job: Any | None = None,  # noqa: ANN401 - opaque logging label; callers pass unrelated job/processor classes
) -> str:
    if uuid:
        name = f"{name}__{uuid4().hex!s}"

    if job is None:
        job = name.split("__")[0]

    if is_serverless():
        # serverless refuses global temp views (NOT_SUPPORTED_WITH_SERVERLESS)
        DEFAULT_LOGGER.debug(f"create temp view {name}", extra={"label": job})
        df.createOrReplaceTempView(name)
        return name

    DEFAULT_LOGGER.debug(f"create global temp view {name}", extra={"label": job})
    df.createOrReplaceGlobalTempView(name)

    return f"global_temp.{name}"


def drop_temp_view(spark: SparkSessionLike, name: str) -> None:
    if is_serverless():
        spark.catalog.dropTempView(name)
    else:
        spark.catalog.dropGlobalTempView(name)
