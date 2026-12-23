from __future__ import annotations

import contextlib
import re
from typing import Any
from uuid import uuid4

from jinja2 import Environment, PackageLoader
from pyspark.sql import DataFrame

from fabricks.cdc.base._types import AllowedSources
from fabricks.cdc.base.processor import Processor
from fabricks.context.config import IS_DEBUGMODE, is_serverless
from fabricks.context.log import DEFAULT_LOGGER
from fabricks.metastore.view import create_or_replace_global_temp_view, drop_temp_view
from fabricks.utils._types import DataFrameLike
from fabricks.utils.helpers import backticks
from fabricks.utils.sqlglot import fix as fix_sql

_MERGE_INTO = re.compile(r"\A\s*merge\s+into\b", re.IGNORECASE)


class Merger(Processor):
    def get_merge_context(self, src: DataFrame | str, **kwargs: Any) -> dict:  # noqa: ANN401 - heterogeneous options bag forwarded through the cdc query pipeline
        if isinstance(src, DataFrameLike):
            format = "dataframe"
            columns = self.get_columns(src, backtick=False, sort=False, check=False)  # already done in processor

        elif isinstance(src, str):
            format = "view"
            columns = self.get_columns(
                f"select * from {src}", backtick=False, sort=False, check=False
            )  # already done in processor

        else:
            raise ValueError(f"{src} not allowed")

        assert "__merge_key" in columns, "__merge_key not found"
        assert "__merge_condition" in columns, "__merge_condition not found"

        keys = kwargs.get("keys")
        if isinstance(keys, str):
            keys = [keys]

        has_historize_daily = bool(kwargs.get("historize_daily"))
        columns = [c for c in columns if c not in ["__merge_condition", "__merge_key"]]
        fields = [c for c in columns if not c.startswith("__")]
        where = kwargs.get("update_where") if self.table.rows > 0 else None
        soft_delete = "__is_deleted" in columns

        has_source = "__source" in columns
        has_key = "__key" in columns
        has_metadata = "__metadata" in columns
        has_hash = "__hash" in columns
        has_timestamp = "__timestamp" in columns
        has_identity = "__identity" in columns

        # 'NoneType' object is not iterable
        if keys:
            keys = backticks(keys)
        if columns:
            columns = backticks(columns)
        if fields:
            fields = backticks(fields)

        assert True, f"{self} - __key or keys not found"

        return {
            "debugmode": IS_DEBUGMODE,
            "src": src,
            "format": format,
            "tgt": self.table,
            "cdc": self.change_data_capture,
            "columns": columns,
            "fields": fields,
            "soft_delete": soft_delete,
            "has_source": has_source,
            "has_identity": has_identity,
            "has_key": has_key,
            "has_hash": has_hash,
            "keys": keys,
            "has_metadata": has_metadata,
            "has_timestamp": has_timestamp,
            "where": where,
            "has_historize_daily": has_historize_daily,
        }

    def get_merge_query(self, src: DataFrame | str, fix: bool | None = True, **kwargs: Any) -> str:  # noqa: ANN401 - heterogeneous options bag forwarded through the cdc query pipeline
        context = self.get_merge_context(src=src, **kwargs)
        environment = Environment(loader=PackageLoader("fabricks.cdc", "templates"))
        merge = environment.get_template("merge.sql.jinja")

        try:
            sql = merge.render(**context)
        except Exception as e:
            DEFAULT_LOGGER.debug("context", extra={"label": self, "content": context})
            raise e

        if fix:
            try:
                sql = sql.replace("{src}", "src")
                sql = fix_sql(sql)
                sql = sql.replace("`src`", "{src}")

                DEFAULT_LOGGER.debug("merge", extra={"label": self, "sql": sql})

            except Exception as e:
                DEFAULT_LOGGER.exception("fail to clean sql query", extra={"label": self, "sql": sql})
                raise e

        # added after fix_sql because sqlglot cannot parse it; explicit so serverless needs no autoMerge
        sql, n = _MERGE_INTO.subn("merge with schema evolution into", sql, count=1)
        assert n == 1, "merge query must start with merge into"

        return sql

    def _has_new_columns(self, df: DataFrame) -> bool:
        # the MERGE also evolves the schema, even without rows
        new = {c.lower() for c in df.columns} - {"__merge_key", "__merge_condition"}
        return bool(new - {c.lower() for c in self.table.columns})

    def merge(self, src: AllowedSources, **kwargs: Any) -> None:  # noqa: ANN401 - heterogeneous options bag forwarded through the cdc query pipeline
        # parallel merges into one table differ in scope: a shared view name lets one delete the other's rows (#288)
        kwargs.pop("uuid", None)
        suffix = kwargs["view_suffix"] = f"__{uuid4().hex}"

        df, cache = None, False
        try:
            if not self.table.exists():
                self.create_table(src, **kwargs)

            df = self.get_data(src, **kwargs)
            # with delete_missing the change set already holds the deletes, so no rows means an unchanged target
            check = bool(kwargs.get("delete_missing")) and not self._has_new_columns(df)
            cache = check and not is_serverless()
            if cache:
                df.cache()  # read twice: by the check and by the MERGE

            if check and df.isEmpty():
                DEFAULT_LOGGER.debug("no changes, merge skipped", extra={"label": self})
                return

            view = create_or_replace_global_temp_view(f"{self.qualified_name}__merge{suffix}", df, job=self)

            merge = self.get_merge_query(view, **kwargs)
            DEFAULT_LOGGER.debug("exec merge", extra={"label": self, "sql": merge})
            self.spark.sql(merge, src=view)

        finally:
            if cache:
                df.unpersist()

            for kind in ("merge", "current", "data"):
                # dropping also uncaches; a failed cleanup must not mask the merge error
                with contextlib.suppress(Exception):
                    drop_temp_view(self.spark, f"{self.qualified_name}__{kind}{suffix}")
