from pyspark.sql import SparkSession
from typing_extensions import deprecated

from fabricks.context import CATALOG, CONF_RUNTIME, IS_UNITY_CATALOG, SECRET_SCOPE, is_serverless
from fabricks.context.secret import add_secret_to_spark, get_secret_from_secret_scope
from fabricks.models import SparkOptions
from fabricks.utils.spark import get_dbutils, get_spark


def add_catalog_to_spark(spark: SparkSession | None = None) -> None:
    if spark is None:
        spark = get_spark()

    if CATALOG is not None:
        spark.sql(f"use catalog {CATALOG};")


def add_credentials_to_spark(spark: SparkSession | None = None) -> None:
    if spark is None:
        spark = get_spark()

    credentials = CONF_RUNTIME.credentials or {}
    for uri, secret in credentials.items():
        s = get_secret_from_secret_scope(secret_scope=SECRET_SCOPE, name=secret)
        add_secret_to_spark(secret=s, uri=uri, spark=spark)


def _set_sql(spark: SparkSession, key: str, value: object) -> None:
    try:
        spark.sql(f"set {key} = {value};")
    except Exception as e:
        # serverless refuses some settings; skip them so importing fabricks still works
        if "CONFIG_NOT_AVAILABLE" not in str(e):
            raise
        from fabricks.context.log import DEFAULT_LOGGER

        DEFAULT_LOGGER.warning(f"skip spark setting {key} (not available)")


def apply_spark_options(spark: SparkSession, options: SparkOptions | None) -> None:
    if not options:
        return

    for key, value in (options.sql or {}).items():
        _set_sql(spark, key, value)

    for key, value in (options.conf or {}).items():
        spark.conf.set(key, value)


def add_spark_options_to_spark(spark: SparkSession | None = None) -> None:
    if spark is None:
        spark = get_spark()

    # delta default options; serverless refuses them
    if not is_serverless():
        spark.sql("set spark.databricks.delta.schema.autoMerge.enabled = True;")
        spark.sql("set spark.databricks.delta.resolveMergeUpdateStructsByName.enabled = True;")

    # timezone configuration
    spark.conf.set("spark.sql.session.timeZone", CONF_RUNTIME.options.timezone)

    apply_spark_options(spark, CONF_RUNTIME.spark_options)


def build_spark_session(spark: SparkSession | None = None, app_name: str | None = "default") -> SparkSession:
    if app_name is None:
        app_name = "default"

    if spark is not None:
        _spark = spark
        _spark.builder.appName(app_name)

    else:
        _spark = (
            SparkSession.builder.appName(app_name)
            .config("spark.driver.allowMultipleContexts", "true")
            .enableHiveSupport()
            .getOrCreate()
        )

    if is_serverless():
        from fabricks.context.log import DEFAULT_LOGGER

        DEFAULT_LOGGER.warning("serverless is not fully supported: stream jobs and gold notebook jobs are skipped")

    add_catalog_to_spark(spark=_spark)
    if not IS_UNITY_CATALOG:
        add_credentials_to_spark(spark=_spark)

    add_spark_options_to_spark(spark=_spark)

    return _spark


@deprecated("use build_spark_session instead")
def init_spark_session(spark: SparkSession | None = None) -> SparkSession:
    if spark is None:
        spark = get_spark()

    return build_spark_session(spark=spark)


SPARK = build_spark_session(app_name="default")
DBUTILS = get_dbutils(SPARK)
