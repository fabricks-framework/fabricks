import re
from typing import Self

from azure.core.exceptions import AzureError
from delta.exceptions import (
    ConcurrentAppendException,
    ConcurrentDeleteDeleteException,
    ConcurrentDeleteReadException,
    ConcurrentTransactionException,
    ConcurrentWriteException,
    MetadataChangedException,
    ProtocolChangedException,
)
from pyspark.errors import PySparkException
from pyspark.sql import DataFrame
from pyspark.sql.functions import expr
from tenacity import (
    retry,
    retry_if_exception,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    wait_random_exponential,
)

from fabricks.context import FABRICKS_STORAGE, SPARK
from fabricks.core.dags.log import TABLE_LOG_HANDLER
from fabricks.core.dags.utils import get_connection_info
from fabricks.metastore.table import Table
from fabricks.utils.azure_table import AzureTable

DELTA_CONFLICTS = (
    ConcurrentAppendException,
    ConcurrentDeleteDeleteException,
    ConcurrentDeleteReadException,
    ConcurrentTransactionException,
    ConcurrentWriteException,
    MetadataChangedException,
    ProtocolChangedException,
)
# Spark Connect (serverless) never raises the delta.exceptions classes, only their error class or JVM name
CONNECT_CONFLICT = re.compile(
    r"DELTA_(CONCURRENT|METADATA_CHANGED|PROTOCOL_CHANGED)|io\.delta\.exceptions\.\w*(Concurrent|Changed)"
)


def _is_conflict(e: BaseException) -> bool:
    return isinstance(e, DELTA_CONFLICTS) or (
        isinstance(e, PySparkException) and bool(CONNECT_CONFLICT.search(str(e)))
    )


def _repair_logs(table: Table) -> None:
    """Restore `json` and the partitioning of a logs table rewritten by the former overwriteSchema fallback."""
    if not table.exists():
        return

    df = SPARK.read.format("delta").load(table.delta_path.string)
    is_string = dict(df.dtypes).get("json") == "string"
    if not is_string and table.get_details().collect()[0]["partitionColumns"] == ["schedule_id", "step"]:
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


class BaseDags:
    def __init__(self, schedule_id: str) -> None:
        self.schedule_id = schedule_id
        self._connection_info = None
        self._table = None

    @property
    def storage_account(self) -> str:
        return FABRICKS_STORAGE.get_storage_account()

    def get_connection_info(self) -> dict:
        if not self._connection_info:
            self._connection_info = get_connection_info(self.storage_account)
        return self._connection_info

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=10),
        retry=retry_if_exception_type((Exception, AzureError)),
        reraise=True,
    )
    def get_table(self) -> AzureTable:
        if not self._table:
            cs = self.get_connection_info()
            self._table = AzureTable(f"t{self.schedule_id}", **dict(cs))

        if self._table is None:
            raise ValueError("Azure table for logs not found")

        return self._table

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object, **kwargs: object) -> None:
        if self._table is not None:
            self._table.__exit__()

    def get_logs(self, step: str | None = None) -> DataFrame:
        q = f"PartitionKey eq '{self.schedule_id}'"
        if step:
            q += f" and Step eq '{step}'"

        d = TABLE_LOG_HANDLER.table.query(q)
        df = SPARK.createDataFrame(d)

        for column in ["Exception", "NotebookId", "Json"]:
            if column not in df.columns:
                df = df.withColumn(column, expr("null"))

        return SPARK.sql(
            """
            select
              ScheduleId as schedule_id,
              Schedule as schedule,
              Step as step,
              JobId as job_id,
              Job as job,
              NotebookId as notebook_id,
              `Level` as `level`,
              `Message` as `status`,
              to_timestamp(`Created`, 'dd/MM/yy HH:mm:ss') as `timestamp`,
              from_json(Exception, 'type STRING, message STRING, traceback STRING') as exception,
              try_parse_json(Json) as json
            from
              {df}
            """,
            df=df,
        )

    # overwriteSchema would turn the dynamic partition overwrite into a full table replace: retry only conflicts
    # jitter: processors of one step write the same partition and would otherwise collide again in lockstep
    @retry(
        stop=stop_after_attempt(10),
        wait=wait_random_exponential(multiplier=1, max=10),
        retry=retry_if_exception(_is_conflict),
        reraise=True,
    )
    def write_logs(self, df: DataFrame) -> None:
        table = Table("fabricks", "logs")
        _repair_logs(table)
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")
            .option("partitionOverwriteMode", "dynamic")
            .save(table.delta_path.string)
        )

    def remove_invalid_characters(self, s: str) -> str:
        return re.sub("[^a-zA-Z0-9]", "", s)
