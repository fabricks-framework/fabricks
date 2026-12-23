from collections.abc import Callable
from datetime import UTC, datetime
from enum import StrEnum
import hashlib
import json
import logging
from logging import LogRecord
import sys
from typing import IO, ClassVar
from zoneinfo import ZoneInfo

from fabricks.utils.azure_table import AzureTable


class LogStatus(StrEnum):
    """Message literals that logs/logs_pivot and the dag terminator read back as the job status."""

    RUNNING = "running"
    DONE = "done"
    SKIPPED = "skipped"
    WARNED = "warned"
    STALE = "stale"
    FAILED = "failed"


class LogFormatter(logging.Formatter):
    def __init__(self, debugmode: bool | None = False, timezone: str | ZoneInfo | None = None) -> None:
        super().__init__(fmt="%(levelname)s%(prefix)s%(message)s [%(timestamp)s]%(extra)s")

        self.debugmode = False if debugmode is None else debugmode
        self.timezone = ZoneInfo(timezone) if isinstance(timezone, str) else (timezone or UTC)

    COLORS: ClassVar[dict[int, str]] = {
        logging.DEBUG: "\033[36m",
        logging.INFO: "\033[32m",
        logging.WARNING: "\033[33m",
        logging.ERROR: "\033[31m",
        logging.CRITICAL: "\033[41;31m",
    }

    RESET = "\033[0m"
    BRIGHT = "\033[1m"

    PADDINGS: ClassVar[dict[str, str]] = {
        "DEBUG": "   ",
        "INFO": "    ",
        "WARNING": " ",
        "ERROR": "   ",
        "CRITICAL": "",
    }

    def formatTime(self, record: LogRecord, datefmt: str | None = None) -> str:  # noqa: N802, ARG002 - overrides logging.Formatter.formatTime
        ct = datetime.fromtimestamp(record.created, tz=UTC).astimezone(self.timezone)
        s = ct.strftime("%d/%m/%y %H:%M:%S")
        return f"{self.COLORS[logging.DEBUG]}{s}{self.RESET}"

    def format(self, record: LogRecord) -> str:
        levelname = record.levelname
        padding = self.PADDINGS[levelname]
        levelname_formatted = f"{self.COLORS[record.levelno]}{levelname}:{padding}{self.RESET}"

        prefix = ""

        if hasattr(record, "label"):
            prefix = f"{record.__dict__.get('label')} - "
        elif hasattr(record, "job"):
            prefix = f"{record.__dict__.get('job')} - "  # keep for backward compatibility
        elif hasattr(record, "step"):
            prefix = f"{self.BRIGHT}{record.__dict__.get('step')}{self.RESET} - "

        extra = ""
        if hasattr(record, "exc_info") and record.exc_info and record.exc_info[0] is not None:
            exc_type = record.exc_info[0]
            extra += f" [{self.COLORS[logging.ERROR]}{exc_type.__name__}{self.RESET}]"

        if hasattr(record, "json"):
            json_data = record.__dict__.get("json")
            extra += f"\n---\n{json.dumps(json_data, indent=2, default=str)}\n---"

        if self.debugmode:
            if hasattr(record, "sql"):
                extra += f"\n---\n%sql\n{record.__dict__.get('sql')}\n---"

            if hasattr(record, "content"):
                extra += f"\n---\n{record.__dict__.get('content')}\n---"

            if hasattr(record, "context"):
                extra += f"\n---\n{json.dumps(record.__dict__.get('context'), indent=2, default=str)}\n---"

        record.levelname = levelname_formatted
        record.prefix = prefix
        record.timestamp = self.formatTime(record)
        record.extra = extra

        return super().format(record)


class AzureTableLogHandler(logging.Handler):
    def __init__(
        self,
        table: AzureTable | Callable[[], AzureTable],
        debugmode: bool | None = False,
        timezone: str | ZoneInfo | None = None,
    ) -> None:
        super().__init__()

        self.buffer = []
        # a factory defers storage-account and secret resolution until the first write, so importing
        # fabricks.core.dags.log does no I/O
        self._table_factory = None if isinstance(table, AzureTable) else table
        self._table: AzureTable | None = table if isinstance(table, AzureTable) else None

        self.debugmode = False if debugmode is None else debugmode
        self.timezone = ZoneInfo(timezone) if isinstance(timezone, str) else (timezone or UTC)

    @property
    def table(self) -> AzureTable:
        if self._table is None:
            assert self._table_factory is not None
            self._table = self._table_factory()
        return self._table

    def format_time(self, record: LogRecord) -> str:
        ct = datetime.fromtimestamp(record.created, tz=UTC).astimezone(self.timezone)
        return ct.strftime("%d/%m/%y %H:%M:%S")

    def emit(self, record: LogRecord) -> None:
        if hasattr(record, "target"):
            target = record.__dict__.get("target")

            level = record.levelname
            if "debug" in level.lower():
                level = "DEBUG"
            elif "info" in level.lower():
                level = "INFO"
            elif "warning" in level.lower():
                level = "WARNING"
            elif "error" in level.lower():
                level = "ERROR"
            elif "critical" in level.lower():
                level = "CRITICAL"
            else:
                level = "INFO"

            r = {
                "Created": self.format_time(record),  # timestamp not present when querying Azure Table
                "Level": level,
                "Message": record.message,
            }

            if hasattr(record, "job"):
                j = str(record.__dict__.get("job", ""))
                r["Job"] = j
                r["JobId"] = hashlib.md5(j.encode()).hexdigest()

            if hasattr(record, "table"):
                t = str(record.__dict__.get("table", ""))
                r["Job"] = t
                r["JobId"] = hashlib.md5(t.encode()).hexdigest()

            if hasattr(record, "step"):
                r["Step"] = record.__dict__.get("step", "")

            if hasattr(record, "schedule_id"):
                r["ScheduleId"] = record.__dict__.get("schedule_id", "")

            if hasattr(record, "schedule"):
                r["Schedule"] = record.__dict__.get("schedule", "")

            if hasattr(record, "notebook_id"):
                r["NotebookId"] = record.__dict__.get("notebook_id", "")

            if hasattr(record, "exc_info"):
                e = record.__dict__.get("exc_info", None)
                if e is not None:
                    d = {
                        "type": str(e[0].__name__)[:1000],
                        "message": str(e[1])[:1000],
                        "traceback": str(logging.Formatter.formatException(self, e))[:1000],  # type: ignore
                    }
                    r["Exception"] = json.dumps(d)

            if hasattr(record, "json"):
                r["Json"] = json.dumps(record.__dict__.get("json", ""))

            if self.debugmode:
                if hasattr(record, "content"):
                    r["Content"] = json.dumps(record.__dict__.get("content", ""))[:1000]
                if hasattr(record, "sql"):
                    r["Sql"] = record.__dict__.get("sql", "")[:1000]

            r["PartitionKey"] = record.__dict__.get("partition_key", "default")
            if hasattr(record, "row_key"):
                r["RowKey"] = record.__dict__.get("row_key", "")
            else:
                r["RowKey"] = hashlib.md5(json.dumps(r, sort_keys=True).encode()).hexdigest()

            if target == "table":
                self.table.upsert(r)
            else:
                self.buffer.append(r)

        else:
            pass

    def flush(self) -> None:
        # in-process job threads share this handler: unlocked, clear() drops rows logged during the upsert
        with self.lock:  # ty:ignore[invalid-context-manager]
            if not self.buffer:  # resolving the lazy table just to upsert nothing is I/O (also at logging.shutdown)
                return
            self.table.upsert(self.buffer)
            self.buffer.clear()

    def clear_buffer(self) -> None:
        self.buffer = []


class CustomConsoleHandler(logging.StreamHandler):
    def __init__(self, stream: IO[str] | None = None, debugmode: bool | None = False) -> None:
        super().__init__(stream or sys.stderr)

        self.debugmode = False if debugmode is None else debugmode

    def emit(self, record: LogRecord) -> None:
        if hasattr(record, "sql"):
            if self.debugmode:
                super().emit(record)
        else:
            super().emit(record)


def get_logger(
    name: str,
    level: int,
    table: AzureTable | Callable[[], AzureTable] | None = None,
    debugmode: bool | None = False,
    timezone: str | ZoneInfo | None = None,
) -> tuple[logging.Logger, AzureTableLogHandler | None]:
    logger = logging.getLogger(name)
    if logger.hasHandlers():
        logger.handlers.clear()

    root = logging.getLogger()
    if root.hasHandlers():
        root.handlers.clear()

    logger.setLevel(level)
    logger.propagate = False

    # Console handler
    console_handler = CustomConsoleHandler(debugmode=debugmode)
    console_handler.setLevel(level)
    console_format = LogFormatter(debugmode=debugmode, timezone=timezone)
    console_handler.setFormatter(console_format)

    if table is not None:
        # Azure Table handler
        azure_table_handler = AzureTableLogHandler(table=table, debugmode=debugmode, timezone=timezone)
        azure_table_handler.setLevel(level)
    else:
        azure_table_handler = None

    logger.addHandler(console_handler)
    if azure_table_handler is not None:
        logger.addHandler(azure_table_handler)

    return logger, azure_table_handler
