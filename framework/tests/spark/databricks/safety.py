"""Write guard for the Databricks test notebooks.

The workspace under test can hold catalogs and storage that must never be touched, and the job runs with write
access to much of it. Armageddon drops schemas and deletes storage folders, deploys notebooks over a workspace
folder, and seeding writes raw Delta paths. So before any of that, check what fabricks actually resolved (not the
widgets, not the config's name) against the suite of the runtime we are really on: serverless may only touch its own
catalog and storage folder, classic only its own catalog and the rest of the test storage.

The allow-list (catalogs, storage prefix, folders) is read from `safety.local.yml`, a gitignored file deployed next to
this one (see `safety.example.yml`), not from the runtime variables: a wrong config must still be caught by a second,
independent source. It fails closed: a missing or incomplete file raises before anything runs. Raises, never warns."""

from collections.abc import Mapping
from dataclasses import dataclass
import os
from pathlib import Path
import posixpath
import re
from urllib.parse import unquote

import yaml

# the one path that may be a suite's root folder: armageddon only deletes named subfolders of it (tmp, ...)
_ROOT_KEY = "storage fabricks"

ALLOW_LIST_FILE = Path(__file__).with_name("safety.local.yml")

# this file is <bundle files root>/tests/spark/databricks/safety.py, wherever the bundle was synced to
FILES_ROOT = Path(__file__).resolve().parents[3]


class UnsafeTestTargetError(RuntimeError):
    """The resolved catalog, storage or workspace folder is not one the Databricks test suites may write to."""


@dataclass(frozen=True)
class AllowList:
    """What the Databricks test suites may write to. `storage_prefix` ends with a slash."""

    classic_catalog: str
    serverless_catalog: str
    storage_prefix: str
    serverless_folder: str
    excluded_folders: tuple[str, ...] = ()

    @property
    def serverless_prefix(self) -> str:
        return f"{self.storage_prefix}{self.serverless_folder}/"

    @property
    def excluded_prefixes(self) -> tuple[str, ...]:
        return (self.serverless_prefix, *(f"{self.storage_prefix}{folder}/" for folder in self.excluded_folders))

    def catalog(self, serverless: bool) -> str:
        return self.serverless_catalog if serverless else self.classic_catalog


_REQUIRED = ("classic_catalog", "serverless_catalog", "storage_prefix", "serverless_folder", "excluded_folders")


_FOLDER_NAME = re.compile(r"[A-Za-z0-9._-]+")


def _is_folder_name(value: object) -> bool:
    # a strict whitelist, not a blacklist of separators: storage paths are normalized (percent-decoded, backslashes
    # turned into /), folder names aren't, so `a\b` or `a%2fb` would never match the path they are meant to exclude
    return isinstance(value, str) and bool(_FOLDER_NAME.fullmatch(value)) and value not in (".", "..")


def load_allow_list(path: Path | None = None) -> AllowList:
    """The allow-list of `safety.local.yml`. Fails closed: a missing, unreadable or incomplete file raises."""
    path = path or ALLOW_LIST_FILE
    try:
        data = yaml.safe_load(path.read_text())
    except (OSError, yaml.YAMLError) as e:
        raise UnsafeTestTargetError(
            f"refusing to run: the allow-list {path.name} is missing or unreadable ({type(e).__name__}); "
            "copy safety.example.yml to safety.local.yml and fill it in"
        ) from e

    if not isinstance(data, dict):
        raise UnsafeTestTargetError(f"refusing to run: the allow-list {path.name} is not a mapping")

    problems = [f"missing or empty: {key}" for key in _REQUIRED if key not in data or data[key] in (None, "")]
    for key in ("classic_catalog", "serverless_catalog", "storage_prefix", "serverless_folder"):
        # every present value, falsy ones too: `false` or `0` must not skip the type check
        if data.get(key) not in (None, "") and not isinstance(data[key], str):
            problems.append(f"{key} must be a string")
    # required and a real list, so {} / false / null or a missing key can't silently drop the exclusions;
    # an explicit [] is a deliberate "no other suite shares this storage"
    folders = data.get("excluded_folders")
    if "excluded_folders" not in data:
        problems.append("missing: excluded_folders (use [] if no other suite shares the storage)")
    elif not isinstance(folders, list):
        problems.append("excluded_folders must be a list")
    else:
        bad = [f for f in folders if not _is_folder_name(f)]
        if bad:
            problems.append(f"excluded_folders entries must be plain folder names: {bad!r}")
    if data.get("serverless_folder") not in (None, "") and not _is_folder_name(data["serverless_folder"]):
        problems.append(f"serverless_folder must be a plain folder name: {data['serverless_folder']!r}")
    if problems:
        raise UnsafeTestTargetError(
            f"refusing to run: the allow-list {path.name} is incomplete:\n  " + "\n  ".join(problems)
        )

    try:
        prefix = normalize_abfss(data["storage_prefix"]).rstrip("/") + "/"
    except ValueError as e:
        raise UnsafeTestTargetError(f"refusing to run: storage_prefix of {path.name} is not allowed: {e}") from e
    if data["classic_catalog"] == data["serverless_catalog"]:
        raise UnsafeTestTargetError(f"refusing to run: {path.name} gives both suites the same catalog")

    return AllowList(
        classic_catalog=data["classic_catalog"],
        serverless_catalog=data["serverless_catalog"],
        storage_prefix=prefix,
        serverless_folder=data["serverless_folder"],
        excluded_folders=tuple(folders),
    )


def is_serverless_runtime() -> bool:
    """The runtime we are really on, from the env Databricks sets. Not fabricks' FABRICKS_IS_SERVERLESS override:
    that is a config switch the very config under test could flip."""
    return os.environ.get("IS_SERVERLESS", "").upper() == "TRUE" or os.environ.get(
        "DATABRICKS_RUNTIME_VERSION", ""
    ).startswith("client.")


def _decoded(text: str) -> str:
    for _ in range(4):
        again = unquote(text)
        if again == text:
            break
        text = again
    return text


def _has_traversal(text: str) -> bool:
    return ".." in _decoded(text).replace("\\", "/").split("/")


def normalize_abfss(path: str) -> str:
    """`abfss://<authority>/<normalized path>`, the path always starting with `/`. Raises on anything that is not a
    plain abfss uri (other scheme, traversal, encoded traversal)."""
    if not path.startswith("abfss://"):
        raise ValueError("not an abfss:// uri")
    if _has_traversal(path):
        raise ValueError("contains a '..' segment")

    authority, _, rest = path.removeprefix("abfss://").partition("/")
    clean = posixpath.normpath("/" + re.sub(r"/+", "/", _decoded(rest).replace("\\", "/")))
    return f"abfss://{authority.lower()}{clean}"


def _check_storage(name: str, path: str, *, serverless: bool, allow: AllowList) -> str | None:
    try:
        folder = normalize_abfss(path).rstrip("/") + "/"
    except ValueError as e:
        return f"storage path {name} = {path!r} is not allowed: {e}"

    suite_root = allow.serverless_prefix if serverless else allow.storage_prefix
    if not folder.startswith(suite_root):
        return f"storage path {name} = {path!r} must be under {suite_root}"
    if not serverless and folder.startswith(allow.excluded_prefixes):
        return f"storage path {name} = {path!r} must not be under {', '.join(allow.excluded_prefixes)}"
    if folder == suite_root and name != _ROOT_KEY:
        return f"storage path {name} = {path!r} is the root of the suite's storage, it must be a folder below it"
    return None


def _check_workspace(name: str, path: str, allowed: str) -> str | None:
    if _has_traversal(path):
        return f"workspace path {name} = {path!r} contains '..'"
    normal = posixpath.normpath(path)
    if normal != allowed and not normal.startswith(f"{allowed}/"):
        return f"workspace path {name} = {path!r} must be inside {allowed}"
    return None


def check_targets(
    *,
    catalog: str | None,
    session_catalog: str | None,
    paths: Mapping[str, str],
    serverless: bool,
    allow: AllowList,
    workspace_paths: Mapping[str, str] | None = None,
    files_root: Path | None = None,
) -> None:
    """`paths`: storage uris fabricks writes to. `workspace_paths`: `notebooks` (the folder armageddon deploys the
    orchestration notebooks over) and any other resolved workspace file path (all read-only, but constrained too)."""
    problems: list[str] = []
    suite = "serverless" if serverless else "classic"
    expected = allow.catalog(serverless)

    if catalog != expected:
        problems.append(f"fabricks catalog {catalog!r} must be {expected!r} on the {suite} runtime")
    if session_catalog != expected:
        problems.append(f"spark session catalog {session_catalog!r} must be {expected!r} on the {suite} runtime")

    for name, path in paths.items():
        if problem := _check_storage(name, path, serverless=serverless, allow=allow):
            problems.append(problem)

    if workspace_paths:
        databricks = ((files_root or FILES_ROOT) / "tests" / "spark" / "databricks").as_posix()
        own_notebooks = f"{databricks}/{'serverless' if serverless else 'runtime/fabricks'}/notebooks"
        for name, path in workspace_paths.items():
            allowed = own_notebooks if name == "notebooks" else f"{databricks}/runtime"
            if problem := _check_workspace(name, path, allowed):
                problems.append(problem)

    if problems:
        raise UnsafeTestTargetError(
            f"refusing to write, unsafe test target ({suite} runtime):\n  " + "\n  ".join(problems)
        )


def workspace_paths(notebooks, runtime, path_options, steps=()) -> dict[str, str]:
    """Every resolved workspace path of a runtime conf: the notebooks folder, the runtime and what hangs off it."""
    out = {"notebooks": notebooks.string, "runtime": runtime.string}
    for key in ("udfs", "parsers", "extenders", "schedules", "views", "requirements", "masks"):
        value = getattr(path_options, key, None)
        if value:
            out[key] = runtime.joinpath(value).string
    for step in steps:
        out[f"step {step.name}"] = runtime.joinpath(step.path_options.runtime).string
    return out


def resolved_paths(conf, runtime) -> dict[str, str]:
    """Every storage path of the runtime conf (fabricks, each step, each database) and the bronze jobs' raw uris."""
    from fabricks.utils.read.read_yaml import read_yaml

    paths = {f"storage {name}": p.string for name, p in conf.resolved_path_options.storages.items()}

    for job in read_yaml(path=runtime.joinpath("bronze"), root="job", variables=conf.variables, strict=True):
        uri = (job.get("options") or {}).get("uri")
        if uri:
            paths[f"raw uri of bronze.{job.get('topic')}.{job.get('item')}"] = uri

    return paths


def expected_catalog() -> str:
    """The catalog the runtime we are on is allowed to use, from the allow-list."""
    return load_allow_list().catalog(is_serverless_runtime())


def assert_safe_to_write(extra_paths: Mapping[str, str] | None = None) -> None:
    """Live check for the notebooks: what fabricks resolved and what the Spark session is on. Call it right before a
    write, with that write's own path in `extra_paths` (a path from the metastore can differ from the yaml)."""
    from fabricks.context import CATALOG, CONF_RUNTIME, PATH_NOTEBOOKS, PATH_RUNTIME, SPARK

    allow = load_allow_list()  # first: nothing is checked, let alone written, without it

    steps = [*(CONF_RUNTIME.bronze or []), *(CONF_RUNTIME.silver or []), *(CONF_RUNTIME.gold or [])]
    check_targets(
        catalog=CATALOG,
        session_catalog=SPARK.catalog.currentCatalog(),
        paths={**resolved_paths(CONF_RUNTIME, PATH_RUNTIME), **(extra_paths or {})},
        serverless=is_serverless_runtime(),
        allow=allow,
        workspace_paths=workspace_paths(PATH_NOTEBOOKS, PATH_RUNTIME, CONF_RUNTIME.path_options, steps),
    )
