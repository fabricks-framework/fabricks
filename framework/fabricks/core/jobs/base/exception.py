from collections.abc import Sequence
from typing import ClassVar

from pyspark.sql import DataFrame

from fabricks.metastore.table import SchemaDiff


class FabricksError(Exception):
    """Base of the errors Job.run() handles by declaration instead of by type.

    Restoring is the default so that a new error type fails safe and never leaves a half-written table.
    """

    is_stale: ClassVar[bool] = False  # expected outcome: logged at debug, not as an error
    should_restore: ClassVar[bool] = True  # roll the table back to the pre-run version
    should_retry: ClassVar[bool] = False  # a stream job re-runs once; only unexpected errors are worth a retry
    log_message: ClassVar[str] = "fail to run"


class CustomError(FabricksError):
    pass


class MaintenanceError(CustomError):
    """Maintenance failed after a committed load that it cannot change, so the job fails without a restore."""

    should_restore: ClassVar[bool] = False
    log_message: ClassVar[str] = "fail to maintain"


class JobConfigError(FabricksError):
    """The job's options contradict each other; raised before anything is read or written, so nothing to restore."""

    should_restore: ClassVar[bool] = False
    log_message: ClassVar[str] = "invalid job options"


class SharedSparkSessionError(JobConfigError):
    """An in-process job sets `spark_options`, but its spark session is shared with the other running jobs."""


class CheckError(FabricksError):
    is_stale: ClassVar[bool] = False
    should_restore: ClassVar[bool] = False
    log_message: ClassVar[str] = "fail to pass check"

    def __init__(self, message: str, dataframe: DataFrame | None = None) -> None:
        self.message = message
        self.dataframe = dataframe

        super().__init__(self.message)


class CheckWarning(CheckError):  # noqa: N818 - warning, not an error; kept as-is (widely used name, not part of this cleanup)
    is_stale: ClassVar[bool] = True


class PreRunCheckException(CheckError):  # noqa: N818 - widely used name across the codebase, not part of this cleanup
    should_restore: ClassVar[bool] = True


class PostRunCheckException(CheckError):  # noqa: N818 - widely used name across the codebase, not part of this cleanup
    should_restore: ClassVar[bool] = True


class PreRunCheckWarning(CheckWarning):
    pass


class PostRunCheckWarning(CheckWarning):
    pass


class InvokeException(CustomError):  # noqa: N818 - matches CustomError/CheckError's naming, not part of this cleanup
    should_restore: ClassVar[bool] = False
    log_message: ClassVar[str] = "fail to run invoker"


class PreRunInvokeException(InvokeException):
    pass


class PostRunInvokeException(InvokeException):
    pass


class SkipWarning(CheckError):  # noqa: N818 - warning, not an error; kept as-is (widely used name, not part of this cleanup)
    is_stale: ClassVar[bool] = True


class NotAvailableOnServerlessWarning(SkipWarning):
    """The job type cannot run on Databricks serverless, so the run is skipped before it touches anything."""


class SkipRunCheckWarning(SkipWarning):
    pass


class SkipRunTimeWarning(SkipWarning):
    pass


class UnchangedWarning(CheckWarning):
    """Raised when a job ran (or would have run) but found no new upstream
    data -- distinct from SkipWarning, which means the job was explicitly
    configured not to run at all (check_options.skip / time-window)."""


class SchemaDriftError(FabricksError):
    should_retry: ClassVar[bool] = True  # a stream job has always retried a drift once

    @staticmethod
    def from_diffs(_table: str, diffs: Sequence[SchemaDiff]) -> "SchemaDriftError":
        out = []
        type_widening_compatible = True

        added = [d.new_column or d.column for d in diffs if d.status == "added"]
        if added:
            type_widening_compatible = False
            out.append("added columns:\n" + "\n".join(f"\t- {col}" for col in added))

        removed = [d.column for d in diffs if d.status == "dropped"]
        if removed:
            type_widening_compatible = False
            out.append("removed columns:\n" + "\n".join(f"\t- {col}" for col in removed))

        changed = [f"{d.column} ({d.data_type} -> {d.new_data_type})" for d in diffs if d.status == "changed"]
        if changed:
            if False in [d.type_widening_compatible for d in diffs if d.status == "changed"]:
                type_widening_compatible = False

            out.append("changed columns:\n" + "\n".join(f"\t- {col}" for col in changed))

        out = "\n".join(out)

        if type_widening_compatible:
            return SchemaDriftError(f"type widening detected:\n {out}", diffs, type_widening_compatible)
        return SchemaDriftError(f"schema drift detected:\n {out}", diffs, type_widening_compatible)

    def __init__(self, message: str, diffs: Sequence[SchemaDiff], type_widening_compatible: bool = False) -> None:
        super().__init__(message)
        self.diffs = diffs
        self.type_widening_compatible = type_widening_compatible
