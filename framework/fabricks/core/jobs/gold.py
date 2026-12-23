from collections.abc import Sequence
from functools import cached_property
import re
import sys
from typing import Any, Literal, Self

from pyspark.sql import DataFrame
from pyspark.sql.functions import expr
from pyspark.sql.types import Row
from sqlglot import exp

from fabricks.cdc.base.late import check_late_rows, input_watermarks, log_input_watermarks
from fabricks.cdc.nocdc import NoCDC
from fabricks.context import is_serverless
from fabricks.context.log import DEFAULT_LOGGER
from fabricks.core.jobs.base.exception import NotAvailableOnServerlessWarning, SkipRunCheckWarning, UnchangedWarning
from fabricks.core.jobs.base.job import BaseJob
from fabricks.core.jobs.base.option_rules import resolve_historize_daily
from fabricks.core.udfs import UDF_PREFIX, is_registered, register_udf
from fabricks.metastore.view import create_or_replace_global_temp_view
from fabricks.models import JobDependency, JobGoldOptions, RegisterOptions, StepGoldConf, StepGoldOptions
from fabricks.utils.notebook import get_notebook_dependencies
from fabricks.utils.path.git import GitPath
from fabricks.utils.sqlglot import fix, get_tables, parse_script, parse_script_expressions

_UDF_PATTERN = re.compile(rf"(?<={UDF_PREFIX})\w*(?=\()")


def _match_udfs(string: str) -> list[str] | None:
    if UDF_PREFIX in string:
        matches = _UDF_PATTERN.findall(string)
        return list(set(matches)) if matches else None
    return None


class Gold(BaseJob):
    _table_modes = ("update", "append", "complete")
    _view_modes = ("memory",)

    _udf_registered: bool | None = None  # Keep mutable - state flag

    def __init__(
        self,
        step: str,
        topic: str | None = None,
        item: str | None = None,
        job_id: str | None = None,
        conf: dict | Row | None = None,
    ) -> None:
        super().__init__("gold", step=step, topic=topic, item=item, job_id=job_id, conf=conf)

    @classmethod
    def from_job_id(cls, step: str, job_id: str, *, conf: dict | Row | None = None) -> Self:  # noqa: ARG003 - `conf` kept to match BaseJob.from_job_id, called with conf= by get_job.py
        return cls(step=step, job_id=job_id)

    @classmethod
    def from_step_topic_item(cls, step: str, topic: str, item: str, *, conf: dict | Row | None = None) -> Self:  # noqa: ARG003 - `conf` kept to match BaseJob.from_step_topic_item, called with conf= by get_job.py
        return cls(step=step, topic=topic, item=item)

    @property
    def options(self) -> JobGoldOptions:
        """Direct access to typed gold job options."""
        return self.conf.options  # type: ignore

    @property
    def step_conf(self) -> StepGoldConf:
        """Direct access to typed gold step conf."""
        return self.base_step_conf  # type: ignore

    @property
    def step_options(self) -> StepGoldOptions:
        """Direct access to typed gold step options."""
        return self.base_step_conf.options  # type: ignore

    @property
    def register_options(self) -> RegisterOptions | None:
        """Direct access to typed register options."""
        return self.conf.register_options  # type: ignore

    @cached_property
    def is_auto_schema_drift(self) -> bool:
        _schema_drift = self.step_conf.options.schema_drift or False
        assert _schema_drift is not None
        return _schema_drift

    def get_sql(self) -> str:
        if self._resolver.mode == "register":
            assert self.register_options is not None, "register_options required for register mode"

            file_format = self.register_options.file_format or "delta"
            uri = self.register_options.uri
            assert uri is not None, "uri required for register mode"

            sql = f"select * from {file_format}.`{uri}`"

        else:
            sql = self._resolver.paths.to_runtime.get_sql()

        return fix(sql, keep_comments=False)

    def get_udfs(self) -> list[str] | None:
        updated_columns = getattr(self._resolver.updater_options, "columns", None)

        udfs = None
        if updated_columns:
            udfs = list({match for value in updated_columns.values() for match in (_match_udfs(value) or [])})

        # udf not allowed in invoke or register
        if self._resolver.mode in ["invoke", "register"] or self.options.notebook or self.options.table:
            return udfs

        matches = _match_udfs(self.get_sql()) or []
        if udfs:
            matches += udfs

        if len(matches) > 0:
            return list(set(matches))
        return None

    def register_udfs(self, force: bool | None = False) -> None:
        if not self._udf_registered or force:
            udfs = self.get_udfs()
            if udfs:
                for u in udfs:
                    if not is_registered(u, self.spark):
                        DEFAULT_LOGGER.debug(f"register udf {u}", extra={"label": self})
                        register_udf(u, spark=self.spark)

            self._udf_registered = True

    def base_transform(self, df: DataFrame) -> DataFrame:
        return df.transform(self._invoker.extend)

    def get_data(
        self,
        stream: bool = False,  # noqa: ARG002 - kept to match BaseJob.get_data, called with stream= by the base class
        transform: bool | None = False,
        schema_only: bool | None = False,
        **kwargs: Any,  # noqa: ANN401 - heterogeneous options bag forwarded through the job run pipeline
    ) -> DataFrame:
        if self.options.requirements:
            sys.path.append("/dbfs/mnt/fabricks/site-packages")

        if self._resolver.mode == "invoke":
            df = self.spark.createDataFrame([{}])

        elif self.options.notebook:
            path = self._notebook_path()
            global_temp_view = self._invoker.invoke_job(position="run", path=path, schema_only=schema_only, **kwargs)
            assert global_temp_view is not None, "global_temp_view not found"

            # the child notebook's global temp view; serverless never gets here (see check_serverless)
            df = self.spark.sql(f"select * from global_temp.{global_temp_view}")

        elif self.options.table:
            table = self.options.table
            df = self.spark.read.table(table)

        else:
            assert self.get_sql(), "sql not found"
            self.register_udfs()

            if self.options.script:
                parts = parse_script(self.get_sql())
                if parts:
                    for p in parts:
                        df = self.spark.sql(p)
                else:
                    df = self.spark.sql(self.get_sql())

            else:
                df = self.spark.sql(self.get_sql())

        if transform:
            df = self.base_transform(df)

        if schema_only:
            df = df.limit(0)

        return df

    def create_or_replace_view(self) -> None:
        assert self._resolver.mode == "memory", f"{self._resolver.mode} not allowed"

        df = self.spark.sql(self.get_sql())
        cdc_options = self.build_cdc_context(df)
        self.cdc.create_or_replace_view(self.get_sql(), **cdc_options)

    def get_dependencies(self) -> Sequence[JobDependency]:
        dependencies = []
        parsed = []  # make sure parsed is always defined to avoid unbound error in wait_for check

        parents = self.options.parents or []
        parents = [] if len(parents) == 1 and parents[0].lower() in ["none", "null", "0"] else parents
        if parents:
            for p in parents:
                d = JobDependency.from_parts(self.job_id, p, "parent")
                dependencies.append(d)

        else:
            if self._resolver.mode in ["invoke", "register"]:
                parsed = []
            elif self.options.notebook:
                parsed = self._get_notebook_dependencies()
            else:
                parsed = self._get_sql_dependencies()

            parsed = [p.replace("__current", "") for p in parsed]
            parsed = list(set(parsed))

            for d in parsed:
                d = JobDependency.from_parts(self.job_id, d, "parser")
                dependencies.append(d)

        wait_for = self.options.wait_for or []
        if wait_for:
            for w in wait_for:
                if w.lower() not in parsed:
                    d = JobDependency.from_parts(self.job_id, w, "wait_for")
                    dependencies.append(d)

        return dependencies

    def _get_sql_dependencies(self) -> list[str]:
        from fabricks.context import Steps

        sql = self.get_sql()
        # a blank file is a failed read, not "no parents": raising keeps the existing edges (#287)
        # a commented-out one does mean no parents, but get_sql() strips it to blank too, so look at the file
        if not sql.strip() and not self._resolver.paths.to_runtime.get_sql().strip():
            raise ValueError(f"{self}: blank sql, no parents can be derived")
        statements = parse_script_expressions(sql)
        if any(isinstance(s, exp.Command) for s in statements):
            DEFAULT_LOGGER.warning("opaque sql statement, declare its parents explicitly", extra={"label": self})

        steps = [str(s) for s in Steps]
        return get_tables(sql, allowed_databases=steps)

    def _notebook_path(self) -> GitPath:
        # option_rules: at most one run invoker when notebook is true
        invokers = self._resolver.invoker_options.run or [] if self._resolver.invoker_options else []

        path = None
        if invokers:
            from fabricks.context import PATH_RUNTIME

            path = PATH_RUNTIME.joinpath(invokers[0].notebook) if invokers[0].notebook else None

        if path is None:
            path = self._resolver.paths.to_runtime

        assert path is not None, "path could not be resolved"
        return path

    def _use_static_notebook_parser(self) -> bool:
        """Opt-in via runtime.yml's options.static_notebook_dependencies -- see
        fabricks/models/runtime/models.py:RuntimeOptions. Off by default."""
        return bool(self._resolver.runtime_options.static_notebook_dependencies)

    def _get_notebook_dependencies(self) -> list[str]:
        from fabricks.context import Steps

        if self._use_static_notebook_parser():
            base_path = self._notebook_path()
            # invoker._run_notebook resolves file format as [None, ".py", ".ipynb"], preferring
            # ".py" -- match that precedence so a ".py" notebook always falls back to execution
            # instead of silently parsing a stale/unrelated ".ipynb" sibling.
            ipynb_path = base_path.append(".ipynb")
            if not base_path.append(".py").exists() and ipynb_path.exists():
                steps = [str(s) for s in Steps]
                parsed = get_notebook_dependencies(ipynb_path.pathlibpath.read_text(), allowed_databases=steps)
                if parsed is not None:
                    return parsed

        return self._get_notebook_dependencies_by_execution()

    def _get_notebook_dependencies_by_execution(self) -> list[str]:
        """Falls back to executing the notebook and inspecting the resolved query plan of its
        global-temp-view output -- catches dependencies a static parse can't resolve (dynamic
        SQL, %run, DataFrame-API-only notebooks) at the cost of actually running the job."""
        from fabricks.context import CATALOG

        dependencies = []
        df = self.get_data(stream=self.is_stream)

        if df is not None:
            explain_plan = self.spark.sql("explain extended select * from {df}", df=df).collect()[0][0]

            if CATALOG is None:
                r = re.compile(r"(?<=SubqueryAlias spark_catalog\.)[^.]*\.[^.\n]*")
            else:
                r = re.compile(rf"(?:(?<=SubqueryAlias spark_catalog\.)|(?<=SubqueryAlias {CATALOG}\.))[^.]*\.[^.\n]*")

            matches = re.findall(r, explain_plan)
            dependencies = list(set(matches))

        return dependencies

    def build_cdc_context(  # noqa: PLR0912 - predates the limit
        self, df: DataFrame, reload: bool | None = None
    ) -> dict:
        # assume no duplicate in gold (to improve performance)
        deduplicate = self.options.deduplicate
        # assume no reload in gold (to improve performance)
        rectify = self.options.rectify_as_upserts
        # assume no soft delete in gold for scd1 and scd2 (unless specified otherwise)
        if self.options.hard_delete is not None:
            soft_delete = not self.options.hard_delete
        else:
            soft_delete = True if self._resolver.change_data_capture in ["scd1", "scd2"] else None

        add_metadata = self.options.metadata
        if add_metadata is None:
            add_metadata = self.step_conf.options.metadata or False

        context: dict[str, Any] = {
            "add_metadata": add_metadata,
            "soft_delete": soft_delete,
            "deduplicate_key": None,
            "deduplicate_hash": True if self._resolver.slowly_changing_dimension else None,
            "deduplicate": False,
            "rectify": False,
        }

        # force deduplicate
        if deduplicate is not None:
            context["deduplicate"] = deduplicate
            context["deduplicate_key"] = deduplicate
            context["deduplicate_hash"] = deduplicate

        # force rectify
        if rectify is not None:
            context["rectify"] = rectify

        # add key and hash when needed
        if self._resolver.mode == "update" and self._resolver.change_data_capture == "nocdc":
            if "__key" not in df.columns:
                context["add_key"] = True
            if "__hash" not in df.columns:
                context["add_hash"] = True

        # add key and hash when needed
        if self._resolver.slowly_changing_dimension:
            if "__key" not in df.columns:
                context["add_key"] = True
            if "__hash" not in df.columns:
                context["add_hash"] = True

        if self._resolver.slowly_changing_dimension and "__operation" not in df.columns:
            # assume no duplicate hash
            if deduplicate is None:
                context["deduplicate_hash"] = None

            if self._resolver.mode == "update":
                context["add_operation"] = "reload"
                if rectify is None:
                    context["rectify"] = True

            else:
                context["add_operation"] = "upsert"

        # filter to get latest data
        if not reload:
            if self._resolver.mode == "update" and self._resolver.change_data_capture == "scd2":
                context["slice"] = "update"

            if (
                self._resolver.mode == "update"
                and self._resolver.change_data_capture == "nocdc"
                and "__timestamp" in df.columns
            ):
                context["slice"] = "update"

            if self._resolver.mode == "append" and "__timestamp" in df.columns:
                context["slice"] = "update"

        if self.options.delete_missing:
            context["delete_missing"] = True

        if self._resolver.mode == "memory":
            context["mode"] = "complete"

        # correct __valid_from; off for historize_daily (an explicit true there is rejected by option_rules)
        if self._resolver.change_data_capture == "scd2":
            context["correct_valid_from"] = (
                self.options.correct_valid_from
                if self.options.correct_valid_from is not None
                else not self.historize_daily
            )

        if self.historize_daily:
            assert "__key" in df.columns, "historize_daily requires a __key column"
            context["historize_daily"] = True

        # add __timestamp
        if self.options.persist_last_timestamp:
            if self._resolver.change_data_capture == "scd1" and "__timestamp" not in df.columns:
                context["add_timestamp"] = True
            if self._resolver.change_data_capture == "scd2" and "__valid_from" not in df.columns:
                context["add_timestamp"] = True

        # add __updated
        if self.options.persist_last_updated_timestamp and "__last_updated" not in df.columns:
            context["add_last_updated"] = True
        if self.options.last_updated and "__last_updated" not in df.columns:
            context["add_last_updated"] = True

        if "__order_duplicate_by_asc" in df.columns:
            context["order_duplicate_by"] = {"__order_duplicate_by_asc": "asc"}
        elif "__order_duplicate_by_desc" in df.columns:
            context["order_duplicate_by"] = {"__order_duplicate_by_desc": "desc"}

        return context

    def _late_check_inputs(self, df: DataFrame) -> list[str]:
        """Tables to check for late rows (issue #275): empty unless one watermark is shared by the sql's inputs."""
        if (
            self._resolver.mode != "update"
            or self._resolver.change_data_capture not in ["scd1", "scd2"]
            or "__source" in df.columns
            or self.historize_daily
            or self.options.notebook
        ):
            return []

        try:
            tables = self._get_sql_dependencies()
        except FileNotFoundError:  # for_each_batch fed directly, without a sql file: no inputs to read
            return []
        return [t for t in tables if t != self.qualified_name and self.spark.catalog.tableExists(t)]

    def for_each_batch(self, df: DataFrame, batch: int | None = None, **kwargs: Any) -> None:  # noqa: ARG002, ANN401 - `batch` kept to match BaseJob.for_each_batch; heterogeneous options bag
        assert self.is_table, f"{self._resolver.mode} not allowed"

        reload = kwargs.get("reload")
        context = self.build_cdc_context(df=df, reload=reload)

        # if dataframe, reference is passed (BUG)
        name = f"{self.step}_{self.topic}_{self.item}"
        global_temp_view = create_or_replace_global_temp_view(name=name, df=df, job=self)
        sql = f"select * from {global_temp_view}"

        if not self._checker.batch_has_data(sql):
            raise UnchangedWarning("no data")

        # add_timestamp stamps current_date(), so the update slice (s.__timestamp > max(t.__timestamp)) would silently
        # drop every row of a same-day rerun (issue #254)
        stamped = {"scd1": "__timestamp", "scd2": "__valid_from"}.get(self._resolver.change_data_capture)
        if (
            not reload
            and context.get("add_timestamp")
            and self._resolver.mode == "update"
            and stamped
            and self.table.dataframe.where(f"{stamped} >= current_date()").limit(1).count()
        ):
            message = "already ran today (persist_last_timestamp stamps the day, a same-day rerun would drop all rows)"
            DEFAULT_LOGGER.warning(f"skip run, {message}", extra={"label": self})
            raise SkipRunCheckWarning(message)

        inputs = self._late_check_inputs(df)
        marks = input_watermarks(self.spark, inputs)
        if marks and not reload:
            check_late_rows(self.table, inputs, self._resolver.change_data_capture)

        if reload:
            DEFAULT_LOGGER.warning("force reload", extra={"label": self})
            self.cdc.complete(sql, **context)

        elif self._resolver.mode == "update":
            self.cdc.update(sql, **context)

        elif self._resolver.mode == "append":
            # option_rules: append is only valid with nocdc
            self.cdc.append(sql, **context)

        elif self._resolver.mode == "complete":
            # option_rules: complete is not valid with scd0
            self.cdc.complete(sql, **context)

        else:
            raise ValueError(f"{self._resolver.mode} - not allowed")

        self._checker.duplicate_key()
        self._checker.duplicate_hash()
        self._checker.duplicate_identity()

        if marks:
            log_input_watermarks(self.table, marks)

    def for_each_run(self, **kwargs: Any) -> None:  # noqa: ANN401 - heterogeneous options bag forwarded through the job run pipeline
        if self._resolver.mode == "invoke":
            schedule = kwargs.get("schedule")
            self._invoker.invoke_job(position="run", schedule=schedule)

        elif self._resolver.mode == "register":
            DEFAULT_LOGGER.debug("register (no run)", extra={"label": self})

        else:
            last_version = None

            # ponytail: reads __timestamp as of the pre-write version (one run behind)
            # to match legacy behavior; drop last_version here once legacy tests are updated.
            if self.options.persist_last_timestamp:
                last_version = self.table.get_last_version()
            if self.options.persist_last_updated_timestamp:
                last_version = self.table.get_last_version()
            if self._resolver.updater_options and self._resolver.updater_options.columns:
                last_version = self.table.get_last_version()

            super().for_each_run(**kwargs)

            if self.options.persist_last_timestamp:
                self._persist_timestamp(field="__timestamp", last_version=last_version)

            if self.options.persist_last_updated_timestamp:
                self._persist_timestamp(field="__last_updated", last_version=last_version)

            if self._resolver.updater_options and self._resolver.updater_options.columns:
                self._update_post_run(last_version=last_version)

    def create(self) -> None:
        if self._resolver.mode == "invoke":
            DEFAULT_LOGGER.info("invoke (no table nor view)", extra={"label": self})

        elif self._resolver.mode == "register":
            self.register_external_table()

        else:
            self.register_udfs()
            self._generator.create()

            if self.options.persist_last_timestamp:
                self._persist_timestamp(create=True)

            if self._resolver.updater_options and self._resolver.updater_options.columns:
                self._update__columns(drop=False)

    def register_external_table(self) -> None:
        DEFAULT_LOGGER.info("register", extra={"label": self})

        assert self.register_options is not None, "register_options required for register mode"

        file_format = self.register_options.file_format or "delta"
        uri = self.register_options.uri
        assert uri is not None, "uri required for register mode"

        self._generator.register_external_table(file_format=file_format, uri=uri)

    def register(self) -> None:
        if self.options.persist_last_timestamp:
            self.cdc_last_timestamp.table.register()

        if self._resolver.mode == "invoke":
            DEFAULT_LOGGER.info("invoke (no table nor view)", extra={"label": self})

        elif self._resolver.mode == "register":
            self.register_external_table()

        else:
            self._generator.register()

    def drop(self) -> None:
        if self.options.persist_last_timestamp:
            self.cdc_last_timestamp.drop()

        if self._resolver.mode == "register":
            self._generator.drop_external_table()

        self._generator.drop()

    def check_serverless(self) -> None:
        super().check_serverless()
        if is_serverless() and self.options.notebook:
            raise NotAvailableOnServerlessWarning(f"{self}: gold notebook jobs are not available on serverless")

    @property
    def historize_daily(self) -> bool:
        return resolve_historize_daily(
            self.options.historize_daily, self._resolver.change_data_capture, self.step_conf.options.historize_daily
        )

    @property
    def cdc_last_timestamp(self) -> NoCDC:
        # option_rules: persist_last_timestamp needs mode update with scd1 or scd2
        return NoCDC(self.step, self.topic, f"{self.item}__last_timestamp")

    def _persist_timestamp(
        self,
        field: Literal["__timestamp", "__last_updated"] = "__timestamp",
        last_version: int | None = None,
        create: bool = False,
    ) -> None:
        df = self.spark.sql(f"select * from {self} limit 1")

        fields = []

        if field == "__last_updated":
            fields.append("max(__last_updated) :: timestamp as __last_updated")

        elif field == "__timestamp":
            if self._resolver.change_data_capture == "scd1":
                fields.append("max(__timestamp) :: timestamp as __timestamp")
            elif self._resolver.change_data_capture == "scd2":
                fields.append("max(__valid_from) :: timestamp as __timestamp")

        if "__source" in df.columns:
            fields.append("__source")

        asof = None
        if last_version is not None:
            asof = f"version as of {last_version}"

        sql = f"select {', '.join(fields)} from {self} {asof} group by all"
        df = self.spark.sql(sql)

        if create:
            self.cdc_last_timestamp.table.create(df)
        else:
            self.cdc_last_timestamp.overwrite(df)

    def overwrite(self, schedule: str | None = None, invoke: bool | None = False) -> None:
        if self._resolver.mode == "invoke":
            DEFAULT_LOGGER.debug("invoke (no overwrite)", extra={"label": self})
            return

        if self._resolver.mode == "memory":
            DEFAULT_LOGGER.debug("memory (no overwrite)", extra={"label": self})
            self.create_or_replace_view()
            return

        self.overwrite_schema()
        self.run(reload=True, schedule=schedule, invoke=invoke)

    def _update_post_run(self, last_version: int | None = None) -> None:
        if self._resolver.updater_options and self._resolver.updater_options.columns:
            DEFAULT_LOGGER.info("update post run", extra={"label": self})

            columns = self._resolver.updater_options.columns

            # option_rules: updater_options.columns needs mode update with scd1
            assert "__key" in self.table.columns, "__key required for update post run"
            assert "__hash" in self.table.columns, "__hash required for update post run"

            if last_version is not None:
                df_last_version = self.spark.sql(f"select * from {self} version as of {last_version}")
                df_current = self.spark.sql(f"select * from {self}")

                df = self.spark.sql(
                    """
                    select
                        c.*
                    from
                        {df_current} c
                        left anti join {df_last_version} l
                          on c.__key = l.__key
                          and c.__hash = l.__hash
                    """,
                    df_current=df_current,
                    df_last_version=df_last_version,
                )

            else:
                df = self.spark.sql(f"select * from {self}")

            if not df.isEmpty():
                columns = self._resolver.updater_options.columns
                for c, expression in columns.items():
                    assert c.startswith("__updated_"), f"{c} not allowed, columns must start with __updated_"
                    df = df.withColumn(c, expr(expression).cast("variant"))

            name = f"{self.step}_{self.topic}_{self.item}"
            global_temp_view = create_or_replace_global_temp_view(name=f"{name}__update_post_run", df=df, job=self)

            merge = f"""
            merge into {self} t using {global_temp_view} s
              on t.__key = s.__key
              when
                matched then update set {", ".join([f"t.{c} = s.{c}" for c in columns])}
            """
            merge = fix(merge)

            DEFAULT_LOGGER.debug("exec merge", extra={"label": self, "sql": merge})
            self.spark.sql(merge)

    def _update__columns(self, drop: bool = False) -> None:
        if self._resolver.updater_options and self._resolver.updater_options.columns:
            columns = [c for c in self._resolver.updater_options.columns if c.startswith("__updated_")]

            if drop:
                # drop __columns (from the updater options) that are not in the table anymore
                for c in self.table.columns:
                    if c not in columns and c.startswith("__updated_"):
                        self.table.drop_column(c)

            # add __columns (from the updater options) that are not in the table yet
            for c in columns:
                if c not in self.table.columns:
                    self.table.add_column(c, type="variant")

    def overwrite_schema(self, df: DataFrame | None = None) -> None:
        if self._resolver.mode != "invoke":
            self._generator.overwrite_schema(df=df)
            self._update__columns(drop=True)

    def update_schema(self, df: DataFrame | None = None, widen_types: bool | None = False) -> None:
        if self._resolver.mode != "invoke":
            self._generator.update_schema(df=df, widen_types=widen_types)
            self._update__columns(drop=False)
