"""Job configuration models."""

from typing import Self

from pydantic import BaseModel, ConfigDict, Field, computed_field, model_validator

from fabricks.models.common import (
    AllowedChangeDataCaptures,
    AllowedModes,
    AllowedModesBronze,
    AllowedModesGold,
    AllowedModesSilver,
    AllowedOperations,
    AllowedTypes,
    ExtenderOptions,
    InvokerOptions,
    RegisterOptions,
    SparkOptions,
    UpdaterOptions,
)
from fabricks.models.config import config
from fabricks.models.table import TableOptions
from fabricks.models.utils import get_job_id


class CheckOptions(BaseModel):
    """Data quality check options for jobs."""

    model_config = ConfigDict(extra=config.extra_config, frozen=True)

    skip: bool | None = None
    pre_run: bool | None = None
    post_run: bool | None = None
    min_rows: int | None = None
    max_rows: int | None = None
    count_must_equal: str | None = None
    before: str | None = None
    after: str | None = None


class ParserOptions(BaseModel):
    """Parser options for bronze jobs."""

    model_config = ConfigDict(extra=config.extra_config, frozen=True)

    file_format: str | None = None
    read_options: dict[str, str | bool | int] | None = None
    clean: bool | None = None


class BaseOptions(BaseModel):
    """Base job options."""

    model_config = ConfigDict(extra=config.extra_config, frozen=True)

    mode: AllowedModes
    change_data_capture: AllowedChangeDataCaptures | None = Field(default="nocdc")

    parents: list[str] | None = None
    wait_for: list[str] | None = None
    optimize: bool | None = None
    compute_statistics: bool | None = None
    vacuum: bool | None = None
    no_drop: bool | None = None
    timeout: int | None = None
    skip_if_stale: bool | None = None

    @model_validator(mode="after")
    def _wait_for_is_not_a_parent(self) -> Self:
        parents = {p.lower() for p in self.parents or []}
        overlap = {w for w in self.wait_for or [] if w.lower() in parents}
        if overlap:
            raise ValueError(f"wait_for entries are already parents: {sorted(overlap)}")
        return self


class BronzeOptions(BaseOptions):
    """Bronze layer job options."""

    model_config = ConfigDict(extra=config.extra_config, frozen=True)

    mode: AllowedModesBronze
    type: AllowedTypes | None = None

    uri: str
    keys: list[str] | None = None

    parser: str | None = None
    source: str | bool | int | None = None
    filter_where: str | None = None
    encrypted_columns: list[str] | None = None
    calculated_columns: dict[str, str] | None = None
    operation: AllowedOperations | None = None


class SilverOptions(BaseOptions):
    """Silver layer job options."""

    model_config = ConfigDict(extra=config.extra_config, frozen=True)

    mode: AllowedModesSilver
    type: AllowedTypes | None = None

    filter_where: str | None = None
    deduplicate: bool | None = None
    stream: bool | None = None
    order_duplicate_by: dict[str, str] | None = None


class GoldOptions(BaseOptions):
    """Gold layer job options."""

    model_config = ConfigDict(extra=config.extra_config, frozen=True)

    mode: AllowedModesGold
    type: AllowedTypes | None = None

    update_where: str | None = None
    deduplicate: bool | None = None
    hard_delete: bool | None = None
    delete_missing: bool | None = Field(
        default=None,
        description=(
            "With mode update, delete target rows whose key is absent from the source. "
            "The source must be the complete dataset on every run, otherwise rows are deleted by mistake."
        ),
    )
    rectify_as_upserts: bool | None = None
    correct_valid_from: bool | None = None
    historize_daily: bool | None = Field(
        default=None,
        description=(
            "scd2 only: keep one version per key and day, the key's last operation of the day, with DATE validity "
            "and an inclusive __valid_to. An incremental run delivers the latest loaded day again: "
            "a version starting that day changes in place."
        ),
    )
    persist_last_timestamp: bool | None = None
    persist_last_updated_timestamp: bool | None = None
    table: str | None = None
    notebook: bool | None = None
    script: bool | None = None
    requirements: bool | None = None
    metadata: bool | None = None
    last_updated: bool | None = None


TOptions = BronzeOptions | SilverOptions | GoldOptions


class JobConfBase(BaseModel):
    """Base job configuration with computed fields."""

    model_config = ConfigDict(extra=config.extra_config, frozen=True)

    step: str
    topic: str
    item: str

    @computed_field  # type: ignore[misc]
    @property
    def job_id(self) -> str:
        """Computed job_id from step, topic, and item."""
        return get_job_id(step=self.step, topic=self.topic, item=self.item)

    options: TOptions
    table_options: TableOptions | None = None
    check_options: CheckOptions | None = None
    spark_options: SparkOptions | None = None
    invoker_options: InvokerOptions | None = None
    extender_options: list[ExtenderOptions] | None = None
    updater_options: UpdaterOptions | None = None
    tags: list[str] | None = None
    comment: str | None = None


class JobConfBronze(JobConfBase):
    """Bronze-specific job configuration."""

    options: BronzeOptions
    parser_options: ParserOptions | None = None


class JobConfSilver(JobConfBase):
    """Silver-specific job configuration."""

    options: SilverOptions


class JobConfGold(JobConfBase):
    """Gold-specific job configuration."""

    options: GoldOptions
    register_options: RegisterOptions | None = None


JobConf = JobConfBronze | JobConfSilver | JobConfGold
