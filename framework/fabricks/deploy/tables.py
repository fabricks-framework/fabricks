from pyspark.sql.functions import expr
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType, VariantType

from fabricks.cdc import NoCDC
from fabricks.context import SPARK
from fabricks.context.log import DEFAULT_LOGGER
from fabricks.metastore.table import Table


def deploy_tables(drop: bool = False, update: bool = False) -> None:
    DEFAULT_LOGGER.info("create or replace fabricks (default) tables", extra={"label": "fabricks"})

    create_table_log(drop=drop, update=update)
    create_table_dummy(drop=drop, update=update)
    create_table_step(drop=drop, update=update)


# Could be a view over fabricks.runtime instead of a table.
def create_table_step(drop: bool = False, update: bool = False) -> None:
    table = Table("fabricks", "steps")
    schema = StructType(
        [
            StructField("step", StringType(), True),
            StructField("expand", StringType(), True),
            StructField("order", LongType(), True),
        ]
    )

    if drop:
        table.drop()

    if not table.exists():
        table.create(schema=schema, partitioning=True, partition_by=["expand"])
    elif update:
        table.overwrite_schema(schema=schema)


def create_table_log(drop: bool = False, update: bool = False) -> None:
    table = Table("fabricks", "logs")
    schema = StructType(
        [
            StructField("schedule_id", StringType(), True),
            StructField("schedule", StringType(), True),
            StructField("step", StringType(), True),
            StructField("job_id", StringType(), True),
            StructField("job", StringType(), True),
            StructField("notebook_id", StringType(), True),
            StructField("level", StringType(), True),
            StructField("status", StringType(), True),
            StructField("timestamp", TimestampType(), True),
            StructField(
                "exception",
                StructType(
                    [
                        StructField("type", StringType(), True),
                        StructField("message", StringType(), True),
                        StructField("traceback", StringType(), True),
                    ]
                ),
                True,
            ),
            StructField("json", VariantType(), True),
        ]
    )

    if drop:
        table.drop()

    if not table.exists():
        table.create(schema=schema, partitioning=True, partition_by=["schedule_id", "step"])
    elif update:
        table.overwrite_schema(schema=schema)


def repair_table_log() -> None:
    """Run once after upgrading from 4.0.7 - 4.1.6, with no schedule running; a no-op on a healthy logs table.

    Restores `json` as variant and the (schedule_id, step) partitioning, keeping the rows.
    """
    table = Table("fabricks", "logs")
    if not table.exists():
        return

    df = SPARK.read.format("delta").load(table.delta_path.string)
    is_string = dict(df.dtypes).get("json") == "string"
    if not is_string and table.get_details().collect()[0]["partitionColumns"] == ["schedule_id", "step"]:
        DEFAULT_LOGGER.info("nothing to repair", extra={"label": table})
        return

    if is_string:
        df = df.withColumn("json", expr("try_parse_json(json)"))
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("schedule_id", "step")
        .save(table.delta_path.string)
    )
    DEFAULT_LOGGER.info("repaired", extra={"label": table})


def create_table_dummy(drop: bool = False, update: bool = False) -> None:
    cdc = NoCDC("fabricks", "dummy")
    df = SPARK.sql(
        """
        select
        1 as __key,
        md5('1') as __hash,
        cast('1900-01-01' as timestamp) as __valid_from,
        cast('9999-12-31' as timestamp) as __valid_to
        """
    )

    if drop:
        cdc.drop()

    if not cdc.table.exists():
        cdc.overwrite(df)
    elif update:
        cdc.overwrite_schema(df)
