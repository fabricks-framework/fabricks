from collections.abc import Sequence
import contextlib
from functools import cached_property
import re
from typing import Self, overload

from delta import DeltaTable
from pyspark.errors.exceptions.base import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import max
from pyspark.sql.types import StructType
from typing_extensions import deprecated

from fabricks.context import SPARK
from fabricks.context.log import DEFAULT_LOGGER
from fabricks.metastore._types import AddedColumn, ChangedColumn, DroppedColumn, SchemaDiff
from fabricks.metastore.dbobject import DbObject
from fabricks.models import ForeignKey, PrimaryKey
from fabricks.utils.helpers import backticks
from fabricks.utils.path import FileSharePath
from fabricks.utils.sqlglot import fix

# Compile regex patterns at module level for performance
_NAME_PATTERN = re.compile(r"(?<='name': ')[^']+(?=',)")
_SPECIAL_CHAR_PATTERN = re.compile(r"[^a-zA-Z0-9_]")


def _sql_quote(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "\\'")


INPUT_WATERMARKS = "fabricks.input_watermarks"  # see cdc/base/late.py


class Table(DbObject):
    @classmethod
    def from_step_topic_item(cls, step: str, topic: str, item: str, spark: SparkSession | None = SPARK) -> Self:
        return cls(step, topic, item, spark=spark)

    @cached_property
    def delta_path(self) -> FileSharePath:
        return self.database.delta_path.joinpath("/".join(self.levels))

    @property
    def delta_table(self) -> DeltaTable:
        # not cached: a DeltaTable handle goes stale once the schema changes (DELTA_SCHEMA_CHANGE_SINCE_ANALYSIS)
        return DeltaTable.forPath(self.spark, self.delta_path.string)

    @property
    @deprecated("Use delta_path instead.")
    def deltapath(self) -> FileSharePath:
        return self.delta_path

    @property
    @deprecated("Use delta_table instead.")
    def deltatable(self) -> DeltaTable:
        return self.delta_table

    @property
    def dataframe(self) -> DataFrame:
        assert self.registered, f"{self} not registered"

        return self.spark.table(self.qualified_name)

    @property
    def columns(self) -> list[str]:
        assert self.registered, f"{self} not registered"

        columns = self.get_spark_columns()
        return [c.name for c in columns]

    @property
    def rows(self) -> int:
        assert self.registered, f"{self} not registered"

        return self.spark.sql(f"select count(*) from {self}").collect()[0][0]

    @property
    def has_rows(self) -> bool:
        """Whether the table has at least one row. Cheaper than `rows > 0`:
        stops after the first row instead of aggregating a count across every
        file."""
        assert self.registered, f"{self} not registered"

        return self.spark.sql(f"select exists(select 1 from {self}) as has_rows").collect()[0][0]

    @property
    def last_version(self) -> int:
        assert self.registered, f"{self} not registered"

        df = self.describe_history()
        return df.select(max("version")).collect()[0][0]

    @cached_property
    def identity_enabled(self) -> bool:
        """Immutable, safe to cache."""
        return self.get_property_cached("delta.feature.identityColumns") == "supported"

    @cached_property
    def generated_columns_enabled(self) -> bool:
        """Immutable, safe to cache."""
        return self.get_property_cached("delta.feature.generatedColumns") == "supported"

    @cached_property
    def liquid_clustering_enabled(self) -> bool:
        """Immutable, safe to cache."""
        return self.get_property_cached("delta.feature.clustering") == "supported"

    @property
    def type_widening_enabled(self) -> bool:
        """Mutable, must query fresh."""
        return self.get_property("delta.enableTypeWidening") == "true"

    @property
    def auto_liquid_clustering_enabled(self) -> bool:
        """Mutable, must query fresh."""
        return self.get_property("delta.clusterByAuto") == "true"

    @property
    def vorder_enabled(self) -> bool:
        """Mutable, must query fresh."""
        return self.get_property("delta.parquet.vorder.enabled") == "true"

    @property
    def change_data_feed_enabled(self) -> bool:
        """Mutable, must query fresh."""
        return self.get_property("delta.enableChangeDataFeed") == "true"

    def drop(self) -> None:
        super().drop()

        if self.delta_path.exists():
            DEFAULT_LOGGER.debug("delete delta folder", extra={"label": self})
            self.delta_path.rm()

    @overload
    def create(
        self,
        df: DataFrame,
        *,
        partitioning: bool | None = False,
        partition_by: list[str] | str | None = None,
        identity: bool | None = False,
        liquid_clustering: bool | None = False,
        cluster_by: list[str] | str | None = None,
        properties: dict[str, str | bool | int] | None = None,
        masks: dict[str, str] | None = None,
        primary_key: dict[str, PrimaryKey] | None = None,
        foreign_keys: dict[str, ForeignKey] | None = None,
        generated_columns: dict[str, str] | None = None,
        comments: dict[str, str] | None = None,
    ) -> None: ...

    @overload
    def create(
        self,
        *,
        schema: StructType,
        partitioning: bool | None = False,
        partition_by: list[str] | str | None = None,
        identity: bool | None = False,
        liquid_clustering: bool | None = False,
        cluster_by: list[str] | str | None = None,
        properties: dict[str, str | bool | int] | None = None,
        masks: dict[str, str] | None = None,
        primary_key: dict[str, PrimaryKey] | None = None,
        foreign_keys: dict[str, ForeignKey] | None = None,
        generated_columns: dict[str, str] | None = None,
        comments: dict[str, str] | None = None,
    ) -> None: ...

    def create(  # noqa: PLR0913 - predates the limit
        self,
        df: DataFrame | None = None,
        schema: StructType | None = None,
        partitioning: bool | None = False,
        partition_by: list[str] | str | None = None,
        identity: bool | None = False,
        liquid_clustering: bool | None = False,
        cluster_by: list[str] | str | None = None,
        properties: dict[str, str | bool | int] | None = None,
        masks: dict[str, str] | None = None,
        primary_key: dict[str, PrimaryKey] | None = None,
        foreign_keys: dict[str, ForeignKey] | None = None,
        generated_columns: dict[str, str] | None = None,
        comments: dict[str, str] | None = None,
    ) -> None:
        self._create(
            df=df,
            schema=schema,
            partitioning=partitioning,
            partition_by=partition_by,
            identity=identity,
            liquid_clustering=liquid_clustering,
            cluster_by=cluster_by,
            properties=properties,
            masks=masks,
            primary_key=primary_key,
            foreign_keys=foreign_keys,
            generated_columns=generated_columns,
            comments=comments,
        )

    def _get_ddl_columns(
        self, df: DataFrame, masks: dict[str, str] | None, comments: dict[str, str] | None
    ) -> list[str]:
        def _backtick(name: str, dtype: str) -> str:
            json_value = df.schema[name].jsonValue()

            names = _NAME_PATTERN.findall(str(json_value))
            for n in names:
                escaped = re.escape(n)
                dtype = re.sub(f"(?<=,){escaped}(?=:)|(?<=<){escaped}(?=:)", f"`{n}`", dtype)

            return dtype

        out = []

        for name, dtype in df.dtypes:
            col = [f"`{name}`", _backtick(name, dtype)]

            if comments and name in comments:
                col.append(f"comment '{_sql_quote(comments[name])}'")

            if masks and name in masks:
                col.append(f"mask {masks[name]}")

            out.append(" ".join(col))

        return out

    def _create(  # noqa: PLR0913 - predates the limit
        self,
        df: DataFrame | None = None,
        schema: StructType | None = None,
        partitioning: bool | None = False,
        partition_by: list[str] | str | None = None,
        identity: bool | None = False,
        liquid_clustering: bool | None = False,
        cluster_by: list[str] | str | None = None,
        properties: dict[str, str | bool | int] | None = None,
        masks: dict[str, str] | None = None,
        primary_key: dict[str, PrimaryKey] | None = None,
        foreign_keys: dict[str, ForeignKey] | None = None,
        generated_columns: dict[str, str] | None = None,
        comments: dict[str, str] | None = None,
    ) -> None:
        if self.registered:
            DEFAULT_LOGGER.debug("table already exists, skipping creation", extra={"label": self})
            return

        DEFAULT_LOGGER.info("create table", extra={"label": self})
        if not df:
            assert schema is not None
            df = self.spark.createDataFrame([], schema)

        ddl_columns = ",\n\t".join(self._get_ddl_columns(df, masks=masks, comments=comments))
        ddl_identity = "-- no identity" if "__identity" not in df.columns else ""
        ddl_cluster_by = "-- no cluster by"
        ddl_partition_by = "-- no partitioned by"
        ddl_tblproperties = "-- not tblproperties"
        ddl_primary_key = "-- no primary key"
        ddl_foreign_keys = "-- no foreign keys"
        ddl_generated_columns = "-- no generated columns"

        if liquid_clustering:
            if cluster_by:
                if isinstance(cluster_by, str):
                    cluster_by = [cluster_by]
                cluster_by = backticks(cluster_by)
                ddl_cluster_by = "cluster by (" + ", ".join(cluster_by) + ")"

            else:
                ddl_cluster_by = "cluster by auto"

        if partitioning:
            assert partition_by
            if isinstance(partition_by, str):
                partition_by = [partition_by]
            partition_by = backticks(partition_by)
            ddl_partition_by = "partitioned by (" + ", ".join(partition_by) + ")"

        if identity:
            ddl_identity = "__identity bigint generated by default as identity (start with 1 increment by 1), "

        if primary_key:
            assert len(primary_key) == 1, "only one primary key allowed"

            for key, value in primary_key.items():
                keys = value.keys
                keys = ", ".join(backticks(keys))

                ddl_primary_key = f", constraint {key} primary key ({keys})"

        if foreign_keys:
            fks = []

            for key, value in foreign_keys.items():
                reference = value.reference
                keys = value.keys

                keys = ", ".join(backticks(keys))
                fk = f"constraint {key} foreign key ({keys}) references {reference}"
                fks.append(fk)

            ddl_foreign_keys = "," + ", ".join(fks)

        if generated_columns:
            cols = [f"`{col}` {expr}" for col, expr in generated_columns.items()]
            ddl_generated_columns = "," + ",\n\t".join(cols)

        if not properties:
            # Use pre-compiled pattern and any() for performance
            special_char = any(_SPECIAL_CHAR_PATTERN.search(c) for c in df.columns)

            if special_char:
                properties = {
                    "delta.columnMapping.mode": "name",
                    "delta.minReaderVersion": "2",
                    "delta.minWriterVersion": "5",
                }

        if properties:
            ddl_tblproperties = (
                "tblproperties (" + ",".join(f"'{key}' = '{value}'" for key, value in properties.items()) + ")"
            )

        sql = f"""
        create table {self.qualified_name}
        (
        {ddl_identity}
        {ddl_columns}
        {ddl_foreign_keys}
        {ddl_primary_key}
        {ddl_generated_columns}
        )
        using delta
        {ddl_tblproperties}
        {ddl_partition_by}
        {ddl_cluster_by}
        location '{self.delta_path}'
        """
        with contextlib.suppress(Exception):
            sql = fix(sql)

        DEFAULT_LOGGER.debug("ddl", extra={"label": self, "sql": sql})
        self.spark.sql(sql)

    @property
    def is_deltatable(self) -> bool:
        try:
            return DeltaTable.isDeltaTable(self.spark, str(self.delta_path))
        except Exception as e:
            if "PERMISSION_DENIED" in str(e) or "row filter or column mask" in str(e):
                return True
            raise e

    @property
    def column_mapping_enabled(self) -> bool:
        assert self.registered, f"{self} not registered"

        return self.get_property("delta.columnMapping.mode") == "name"

    def exists(self) -> bool:
        return self.is_deltatable and self.registered

    def register(self) -> None:
        DEFAULT_LOGGER.debug("register table", extra={"label": self})
        self.spark.sql(f"create table if not exists {self.qualified_name} using delta location '{self.delta_path}'")

    def restore_to_version(self, version: int) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.info(f"restore table to version {version}", extra={"label": self})
        self.spark.sql(f"restore table {self.qualified_name} to version as of {version}")

    def truncate(self) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.warning("truncate table", extra={"label": self})
        self.spark.sql(f"truncate table {self.qualified_name}")
        # the logged input watermarks describe rows that are gone
        self.spark.sql(f"alter table {self.qualified_name} unset tblproperties if exists ({INPUT_WATERMARKS})")

    def schema_drifted(
        self,
        df: DataFrame,
        exclude_columns_with_prefix: list[str] | None = None,
        exclude_columns: list[str] | None = None,
    ) -> bool:
        assert self.registered, f"{self} not registered"

        diffs = self.get_schema_differences(
            df, exclude_columns_with_prefix=exclude_columns_with_prefix, exclude_columns=exclude_columns
        )
        return len(diffs) > 0

    def get_schema_differences(
        self,
        df: DataFrame,
        exclude_columns_with_prefix: list[str] | None = None,
        exclude_columns: list[str] | None = None,
    ) -> Sequence[SchemaDiff]:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.debug("get schema differences", extra={"label": self, "df": df})

        df1 = self.dataframe
        if self.identity_enabled and "__identity" in df1.columns:
            df1 = df1.drop("__identity")

        if self.generated_columns_enabled:
            generated_cols = [c for c in df1.columns if c.startswith("__generated_")]
            df1 = df1.drop(*generated_cols)

        all_columns = set(df1.columns).union(set(df.columns))
        if exclude_columns_with_prefix:
            for excluded in exclude_columns_with_prefix:
                all_columns = {c for c in all_columns if not c.startswith(excluded)}
        if exclude_columns:
            all_columns = {c for c in all_columns if c not in exclude_columns}

        df1_dict = dict(df1.dtypes)
        df2_dict = dict(df.dtypes)

        diffs: list[SchemaDiff] = []

        for c in all_columns:
            old_datatype = df1_dict.get(c)
            new_datatype = df2_dict.get(c)

            if old_datatype is None and new_datatype is not None:
                diffs.append(AddedColumn(new_column=c, new_data_type=new_datatype))

            elif old_datatype is not None and new_datatype is None:
                diffs.append(DroppedColumn(column=c, data_type=old_datatype))

            elif old_datatype != new_datatype:
                assert old_datatype is not None
                assert new_datatype is not None
                diffs.append(ChangedColumn(column=c, data_type=old_datatype, new_data_type=new_datatype))

        if len(diffs) > 0:
            DEFAULT_LOGGER.warning("difference(s) with delta table", extra={"label": self, "df": df})
            for d in diffs:
                DEFAULT_LOGGER.debug(
                    f"{d.status} column {d.column} ({d.data_type} -> {d.new_data_type})", extra={"label": self}
                )

        return diffs

    def update_schema(
        self,
        df: DataFrame | None = None,
        schema: StructType | None = None,
        widen_types: bool = False,
        diffs: Sequence[SchemaDiff] | None = None,
    ) -> None:
        if df is None and schema is None:
            raise ValueError("Either df or schema must be provided")

        if df is None and schema is not None:
            df = self.spark.createDataFrame([], schema)

        assert df is not None
        assert self.registered, f"{self} not registered"

        if not self.column_mapping_enabled:
            self.enable_column_mapping()

        if not diffs:
            diffs = self.get_schema_differences(df)

        if widen_types:
            diffs = [d for d in diffs if d.type_widening_compatible]
            msg = "update schema (type widening only)"
        else:
            diffs = [d for d in diffs if d.status in ("added", "changed")]
            msg = "update schema"

        if diffs:
            DEFAULT_LOGGER.info(msg, extra={"label": self, "df": diffs})

            for row in diffs:
                if row.status == "changed":
                    data_type = f"{row.data_type} -> {row.new_data_type}"
                else:
                    data_type = f"{row.new_data_type}"

                DEFAULT_LOGGER.debug(
                    f"{row.status.replace('ed', 'ing')} {row.column} ({data_type})", extra={"label": self}
                )

                try:
                    # https://docs.databricks.com/aws/en/delta/type-widening#widen-types-with-automatic-schema-evolution
                    # Not automatic for byte/short/int/long to decimal/double: only ALTER TABLE applies these, to avoid
                    # accidentally promoting integers to decimals.
                    if row.data_type in ["byte", "short", "int", "long"] and row.new_data_type in [
                        "decimal",
                        "double",
                    ]:
                        self.change_column(row.column, row.new_data_type)

                    else:
                        update_df = df.select(row.column).limit(0)
                        (
                            self.delta_table.alias("dt")
                            .merge(update_df.alias("df"), "1 == 2")
                            .withSchemaEvolution()
                            .whenMatchedUpdateAll()
                            .whenNotMatchedInsertAll()
                            .execute()
                        )
                except Exception:
                    DEFAULT_LOGGER.warning(
                        "could not update column %s", row.column, exc_info=True, extra={"label": self}
                    )

    def overwrite_schema(self, df: DataFrame | None = None, schema: StructType | None = None) -> None:
        if df is None and schema is None:
            raise ValueError("Either df or schema must be provided")

        if df is None and schema is not None:
            df = self.spark.createDataFrame([], schema)

        assert df is not None
        assert self.registered, f"{self} not registered"

        if not self.column_mapping_enabled:
            # Ensure column mapping is enabled before making schema changes
            # (required for drop_column and change_column)
            self.enable_column_mapping()

        diffs = self.get_schema_differences(df)
        if diffs:
            self.update_schema(df, diffs=diffs)

            diffs = self.get_schema_differences(df)
            if diffs:
                DEFAULT_LOGGER.warning("overwrite schema", extra={"label": self, "df": diffs})

                for row in diffs:
                    if row.status == "added":
                        assert row.new_data_type is not None, "new_data_type must be defined for added columns"
                        self.add_column(row.column, row.new_data_type)

                    elif row.status == "dropped":
                        self.drop_column(row.column)

                    elif row.status == "changed":
                        assert row.new_data_type is not None, "new_data_type must be defined for changed columns"

                        try:
                            self.change_column(row.column, row.new_data_type)
                        except AnalysisException:
                            self.drop_column(row.column)
                            self.add_column(row.column, row.new_data_type)

    def vacuum(self, retention_days: int = 7) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.debug(f"vacuum table (removing files older than {retention_days} days)", extra={"label": self})
        self.spark.sql("SET self.spark.databricks.delta.retentionDurationCheck.enabled = False")

        try:
            retention_hours = retention_days * 24
            self.delta_table.vacuum(retention_hours)
        finally:
            # finally
            pass

        self.spark.sql("SET self.spark.databricks.delta.retentionDurationCheck.enabled = True")

    def optimize(self, columns: str | list[str] | None = None) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.info("optimize", extra={"label": self})

        # Cache property access for performance (accessed up to 6 times)
        qualified_name = self.qualified_name

        if self.liquid_clustering_enabled or self.auto_liquid_clustering_enabled:
            self.spark.sql(f"optimize {qualified_name}")

        elif columns is None:
            if self.vorder_enabled:
                DEFAULT_LOGGER.debug("vorder", extra={"label": self})
                self.spark.sql(f"optimize {qualified_name} vorder")
            else:
                self.spark.sql(f"optimize {qualified_name}")

        else:
            if isinstance(columns, str):
                columns = [columns]
            columns = backticks(columns)
            cols = ", ".join(columns)

            if self.vorder_enabled:
                DEFAULT_LOGGER.debug(f"zorder by {cols} vorder", extra={"label": self})
                self.spark.sql(f"optimize {qualified_name} zorder by ({cols}) vorder")

            else:
                DEFAULT_LOGGER.debug(f"zorder by {cols}", extra={"label": self})
                self.spark.sql(f"optimize {qualified_name} zorder by ({cols})")

    def analyze(self) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.debug("analyze", extra={"label": self})
        self.compute_statistics()
        self.compute_delta_statistics()

    def compute_statistics(self) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.debug("compute statistics", extra={"label": self})
        cols = [
            f"`{name}`"
            for name, dtype in self.dataframe.dtypes
            if not dtype.startswith("struct")
            and not dtype.startswith("array")
            and not dtype.startswith("variant")
            and not dtype.startswith("map")
            and name not in ["__metadata"]
        ]
        cols = ", ".join(sorted(cols))
        self.spark.sql(f"analyze table {self.qualified_name} compute statistics for columns {cols}")

    def compute_delta_statistics(self) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.debug("compute delta statistics", extra={"label": self})
        self.spark.sql(f"analyze table {self.qualified_name} compute delta statistics")

    def drop_column(self, name: str) -> None:
        assert self.registered, f"{self} not registered"
        assert self.column_mapping_enabled, "column mapping not enabled"

        DEFAULT_LOGGER.warning(f"drop column {name}", extra={"label": self})
        self.spark.sql(
            f"""
            alter table {self.qualified_name}
            drop column `{name}`
            """
        )

    def change_column(self, name: str, type: str) -> None:
        assert self.registered, f"{self} not registered"
        assert self.column_mapping_enabled, "column mapping not enabled"

        DEFAULT_LOGGER.info(f"change column {name} ({type})", extra={"label": self})
        self.spark.sql(
            f"""
            alter table {self.qualified_name}
            change column `{name}` `{name}` {type}
            """
        )

    def rename_column(self, old: str, new: str) -> None:
        assert self.registered, f"{self} not registered"
        assert self.column_mapping_enabled, "column mapping not enabled"

        DEFAULT_LOGGER.info(f"rename column {old} -> {new}", extra={"label": self})
        self.spark.sql(
            f"""
            alter table {self.qualified_name}
            rename column `{old}` to `{new}`
            """
        )

    def get_column_data_type(self, name: str) -> str:
        return self.get_description().where(f"col_name == '{name}'").select("data_type").collect()[0][0]

    def get_details(self) -> DataFrame:
        assert self.registered, f"{self} not registered"

        return self.spark.sql(f"describe detail {self.qualified_name}")

    def get_partitions(self) -> list[str]:
        assert self.registered, f"{self} not registered"

        try:
            return self.spark.sql(f"show partitions {self.qualified_name}").columns
        except AnalysisException:
            return []

    def get_properties(self) -> DataFrame:
        assert self.registered, f"{self} not registered"

        return self.spark.sql(f"show tblproperties {self.qualified_name}")

    def get_description(self) -> DataFrame:
        assert self.registered, f"{self} not registered"

        return self.spark.sql(f"describe extended {self.qualified_name}")

    def get_history(self, limit: int | None = None) -> DataFrame:
        assert self.registered, f"{self} not registered"

        sql = f"describe history {self.qualified_name}"
        if limit is not None:
            sql += f" limit {limit}"
        return self.spark.sql(sql)

    def get_last_version(self) -> int:
        assert self.registered, f"{self} not registered"

        return self.get_history(limit=1).select("version").collect()[0][0]

    def get_last_merge(self) -> int | None:
        assert self.registered, f"{self} not registered"

        df = self.get_history().where("operation == 'MERGE'")
        if df.count() == 0:
            return None

        return df.select(max("version")).collect()[0][0]

    def get_property_cached(self, key: str) -> str | None:
        """Get a table property value from the cache. Returns None if the property is not set."""
        # ponytail: per-instance cache dict instead of @lru_cache, which would leak Table instances
        # (the cache holds a strong ref to self for the process lifetime). Upgrade if profiling shows it matters.
        cache: dict[str, str | None] = self.__dict__.setdefault("_property_cache", {})
        if key not in cache:
            cache[key] = self.get_property(key)
        return cache[key]

    def get_property(self, key: str) -> str | None:
        assert self.registered, f"{self} not registered"

        try:
            df = self.spark.sql(f"show tblproperties {self.qualified_name} ('{key}')")
            value = df.select("value").collect()[0][0]
            if value is not None and isinstance(value, str) and "does not have property:" in value:
                return None

            return value

        except (IndexError, ValueError):
            return None

    def enable_change_data_feed(self) -> None:
        DEFAULT_LOGGER.info("enable change data feed", extra={"label": self})
        self.set_property("delta.enableChangeDataFeed", "true")

    def enable_column_mapping(self) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.info("enable column mapping", extra={"label": self})
        try:
            self.spark.sql(
                f"""
                alter table {self.qualified_name}
                set tblproperties ('delta.columnMapping.mode' = 'name')
                """
            )

        except Exception:
            DEFAULT_LOGGER.debug("update reader and writer version", extra={"label": self})
            self.spark.sql(
                f"""
                alter table {self.qualified_name}
                set tblproperties (
                    'delta.columnMapping.mode' = 'name',
                    'delta.minReaderVersion' = '2',
                    'delta.minWriterVersion' = '5'
                )
                """
            )

    def set_property(self, key: str | int, value: str | int) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.debug(f"set property {key} = {value}", extra={"label": self})
        self.spark.sql(
            f"""
            alter table {self.qualified_name}
            set tblproperties ({key} = '{value}')
            """
        )

    def add_constraint(self, name: str, expr: str) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.debug(f"add constraint ({name} check ({expr}))", extra={"label": self})
        self.spark.sql(
            f"""
            alter table {self.qualified_name}
            add constraint {name} check ({expr});
            """
        )

    def drop_comments(self) -> None:
        self.drop_table_comment()
        for col in self.columns:
            self.drop_column_comment(col)

    def drop_table_comment(self) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.debug("drop table comment", extra={"label": self})
        self.spark.sql(
            f"""
            comment on table {self.qualified_name}
            is null;
            """
        )

    def drop_column_comment(self, column: str) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.debug(f"drop comment from column {column}", extra={"label": self})
        self.spark.sql(
            f"""
            comment on column {self.qualified_name}.`{column}`
            is null;
            """
        )

    def add_column_comment(self, column: str, comment: str) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.debug(f"add comment '{comment}' to column {column}", extra={"label": self})
        self.spark.sql(
            f"""
            comment on column {self.qualified_name}.`{column}`
            is '{_sql_quote(comment)}';
            """
        )

    def add_table_comment(self, comment: str) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.debug(f"add comment '{comment}'", extra={"label": self})
        self.spark.sql(
            f"""
            comment on table {self.qualified_name}
            is '{_sql_quote(comment)}';
            """
        )

    def add_materialized_column(self, name: str, expr: str, type: str) -> None:
        assert self.registered, f"{self} not registered"
        assert self.column_mapping_enabled, "column mapping not enabled"

        DEFAULT_LOGGER.info(f"add materialized column ({name} {type})", extra={"label": self})
        self.spark.sql(
            f""""
            alter table {self.qualified_name}
            add columns (`{name}` {type} materialized {expr})
            """
        )

    def add_column(self, name: str, type: str, after: str | None = None) -> None:
        assert self.registered, f"{self} not registered"

        DEFAULT_LOGGER.info(f"add column {name} ({type})", extra={"label": self})
        ddl_after = "" if not after else f"after {after}"
        self.spark.sql(
            f"""
            alter table {self.qualified_name}
            add columns (`{name}` {type} {ddl_after})
            """
        )

    def create_bloomfilter_index(self, columns: str | list[str]) -> None:
        assert self.registered, f"{self} not registered"

        if isinstance(columns, str):
            columns = [columns]
        columns = backticks(columns)
        cols = ", ".join(columns)

        DEFAULT_LOGGER.info(f"bloomfilter by {cols}", extra={"label": self})
        self.spark.sql(
            f"""
            create bloomfilter index on table {self.qualified_name}
            for columns ({cols})
            """
        )

    def show_properties(self) -> DataFrame:
        assert self.registered, f"{self} not registered"

        return self.spark.sql(f"show tblproperties {self.qualified_name}")

    def describe_detail(self) -> DataFrame:
        assert self.registered, f"{self} not registered"

        return self.spark.sql(f"describe detail {self.qualified_name}")

    def describe_extended(self) -> DataFrame:
        assert self.registered, f"{self} not registered"

        return self.spark.sql(f"describe extended {self.qualified_name}")

    def describe_history(self) -> DataFrame:
        assert self.registered, f"{self} not registered"

        return self.spark.sql(f"describe history {self.qualified_name}")

    def enable_liquid_clustering(self, columns: str | list[str] | None = None, auto: bool | None = False) -> None:
        assert self.registered, f"{self} not registered"

        if auto:
            DEFAULT_LOGGER.info("cluster by auto", extra={"label": self})
            self.spark.sql(f"alter table {self.qualified_name} cluster by automatic")

        else:
            assert columns, "at least one clustering column must be specified"

            if isinstance(columns, str):
                columns = [columns]
            columns = backticks(columns)
            cols = ", ".join(columns)

            DEFAULT_LOGGER.info(f"cluster by {cols}", extra={"label": self})
            self.spark.sql(
                f"""
                alter table {self.qualified_name}
                cluster by ({cols})
                """
            )

    def update_clustering(self, columns: str | list[str] | None = None, auto: bool | None = False) -> None:
        assert self.registered, f"{self} not registered"

        if auto:
            self.enable_liquid_clustering(auto=True)

        elif columns is not None:
            self.enable_liquid_clustering(columns=columns)
