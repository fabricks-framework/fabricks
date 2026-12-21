from typing import Any

from jinja2 import Environment, PackageLoader
from pyspark.sql import DataFrame

from fabricks.cdc.base import BaseCDC
from fabricks.metastore.table import Table
from fabricks.metastore.view import create_or_replace_global_temp_view
from fabricks.utils._types import DataFrameLike


class LateRowsError(Exception):
    """A source row older than the target watermark never reached the target (issue #275)."""


class SCD(BaseCDC):
    def delete_missing(self, src: DataFrame | Table | str, **kwargs: Any) -> None:  # noqa: ANN401 - heterogeneous options bag forwarded through the cdc query pipeline
        kwargs["add_operation"] = "reload"
        kwargs["delete_missing"] = True
        kwargs["mode"] = "update"
        self.merge(src, **kwargs)

    def complete(self, src: DataFrame | Table | str, **kwargs: Any) -> None:  # noqa: ANN401 - heterogeneous options bag forwarded through the cdc query pipeline
        kwargs["mode"] = "complete"
        self.overwrite(src, **kwargs)

    def update(self, src: DataFrame | Table | str, **kwargs: Any) -> None:  # noqa: ANN401 - heterogeneous options bag forwarded through the cdc query pipeline
        kwargs["mode"] = "update"
        self.merge(src, **kwargs)
        if self.change_data_capture == "scd2":
            self._check_late_rows(src, **kwargs)

    def _late_keys(self, base: str, context: dict, *, compare_hash: bool) -> list[str]:
        """Keys of source rows that have no target version at their timestamp.

        With `compare_hash`, only those whose hash differs from the target version in effect at that timestamp, i.e.
        a skipped change rather than a row deduplicated because it repeats the previous state.
        """
        tgt = context["tgt"]
        if compare_hash and "__hash" not in self.get_columns(
            f"select * from {tgt}", backtick=False, sort=False, check=False
        ):
            # the target drops __hash from its output: rebuild it the way base.sql.jinja built the source's
            hash = (
                Environment(loader=PackageLoader("fabricks.cdc", "templates"))
                .from_string("{% import 'macros/hash.sql.jinja' as h %}{{ h.add_hash(fields=hashes) }}")
                .render(hashes=context["hashes"])
            )
            tgt = f"(select *, 'upsert' as __operation, {hash} as __hash from {tgt})"

        # deletes are excluded: a hard delete leaves no version starting at its timestamp
        if compare_hash:
            sql = f"""
                {base}
                __s as (
                    select __key, __timestamp as __ts, __hash from __base
                    where __key is not null and not (__operation <=> 'delete')
                ),
                __c as (
                    select s.* from __s s
                    left anti join {tgt} t on s.__key = t.__key and s.__ts = t.__valid_from
                )
                select c.__key from __c c left join {tgt} t on c.__key = t.__key and t.__valid_from <= c.__ts
                group by c.__key, c.__ts, c.__hash
                having not (max_by(t.__hash, t.__valid_from) <=> c.__hash)
                limit 20
                """
        else:
            sql = f"""
                {base}
                __s as (
                    select __key, __timestamp as __ts from __base
                    where __key is not null and not (__operation <=> 'delete')
                )
                select s.__key from __s s
                left anti join {tgt} t on s.__key = t.__key and s.__ts = t.__valid_from
                limit 1
                """
        return [r["__key"] for r in self.spark.sql(self.fix_sql(sql)).collect()]

    def _check_late_rows(self, src: DataFrame | Table | str, **kwargs: Any) -> None:  # noqa: ANN401 - options bag forwarded through the cdc query pipeline
        """Fail when source rows fell below the shared watermark and were silently skipped (issue #275).

        Run after the merge, so a raise restores the table. Stage 1 reads only key and timestamp and looks for source
        rows without a target version; stage 2, run only then, compares each one's hash with the version in effect,
        which tells a skipped change from a row deduplicated because its hash was unchanged. Covers history, not just
        the current row.
        """
        if isinstance(src, DataFrameLike):
            view = create_or_replace_global_temp_view(
                f"{self.qualified_name}__late", src, uuid=kwargs.get("uuid", False), job=self
            )
            src = f"select * from {view}"

        kwargs = {**kwargs, "slice": None, "exclude": list(kwargs.get("exclude", [])), "keys": kwargs.get("keys")}
        if kwargs["keys"] is not None:
            kwargs["keys"] = list(kwargs["keys"]) if not isinstance(kwargs["keys"], str) else [kwargs["keys"]]
        context = self.get_query_context(src, **kwargs)
        if context["has_source"] or context["historize_daily"] or "__timestamp" not in context["inputs"]:
            return  # per-source watermark, daily versions, or no per-row timestamp to compare

        environment = Environment(loader=PackageLoader("fabricks.cdc", "templates"))
        base = environment.get_template("ctes/base.sql.jinja").render(**context)

        if not self._late_keys(base, context, compare_hash=False):
            return
        skipped = self._late_keys(base, context, compare_hash=True)
        if skipped:
            raise LateRowsError(
                f"{self}: source rows older than the target watermark were skipped (e.g. __key {skipped[:3]}); "
                "add __source when unioning sources with independent load times"
            )
