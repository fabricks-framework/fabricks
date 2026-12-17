"""Write guard for the Databricks test notebooks.

The test workspace also hosts production catalogs and storage, and the job runs with write access to almost all of
it. Armageddon drops schemas and deletes storage folders, deploys notebooks over a workspace folder, and seeding
writes raw Delta paths. So before any of that, check what fabricks actually resolved (not the widgets, not the
config's name) against the suite of the runtime we are really on: serverless may only touch bms_dna_test_serverless
and `<test container>/serverless/...`, classic only bms_dna_test and the rest of the test container. Raises, never
warns."""

from collections.abc import Mapping
import os
from pathlib import Path
import posixpath
import re
from urllib.parse import unquote

CLASSIC_CATALOG = "bms_dna_test"
SERVERLESS_CATALOG = "bms_dna_test_serverless"

STORAGE_PREFIX = "abfss://test@bmsstatsteuwfabrickssnd.dfs.core.windows.net/"
SERVERLESS_PREFIX = f"{STORAGE_PREFIX}serverless/"
LEGACY_PREFIX = f"{STORAGE_PREFIX}legacy/"

# the one path that may be a suite's root folder: armageddon only deletes named subfolders of it (tmp, ...)
_ROOT_KEY = "storage fabricks"

# this file is <bundle files root>/tests/spark/databricks/safety.py, wherever the bundle was synced to
FILES_ROOT = Path(__file__).resolve().parents[3]


class UnsafeTestTargetError(RuntimeError):
    """The resolved catalog, storage or workspace folder is not one the Databricks test suites may write to."""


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


def _check_storage(name: str, path: str, *, serverless: bool) -> str | None:
    try:
        folder = normalize_abfss(path).rstrip("/") + "/"
    except ValueError as e:
        return f"storage path {name} = {path!r} is not allowed: {e}"

    suite_root = SERVERLESS_PREFIX if serverless else STORAGE_PREFIX
    if not folder.startswith(suite_root):
        return f"storage path {name} = {path!r} must be under {suite_root}"
    if not serverless and folder.startswith((SERVERLESS_PREFIX, LEGACY_PREFIX)):
        return f"storage path {name} = {path!r} must not be under {SERVERLESS_PREFIX} or {LEGACY_PREFIX}"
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
    workspace_paths: Mapping[str, str] | None = None,
    files_root: Path | None = None,
) -> None:
    """`paths`: storage uris fabricks writes to. `workspace_paths`: `notebooks` (the folder armageddon deploys the
    orchestration notebooks over) and any other resolved workspace file path (all read-only, but constrained too)."""
    problems: list[str] = []
    suite = "serverless" if serverless else "classic"
    expected = SERVERLESS_CATALOG if serverless else CLASSIC_CATALOG

    if catalog != expected:
        problems.append(f"fabricks catalog {catalog!r} must be {expected!r} on the {suite} runtime")
    if session_catalog != expected:
        problems.append(f"spark session catalog {session_catalog!r} must be {expected!r} on the {suite} runtime")

    for name, path in paths.items():
        if problem := _check_storage(name, path, serverless=serverless):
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


def assert_safe_to_write(extra_paths: Mapping[str, str] | None = None) -> None:
    """Live check for the notebooks: what fabricks resolved and what the Spark session is on. Call it right before a
    write, with that write's own path in `extra_paths` (a path from the metastore can differ from the yaml)."""
    from fabricks.context import CATALOG, CONF_RUNTIME, PATH_NOTEBOOKS, PATH_RUNTIME, SPARK

    steps = [*(CONF_RUNTIME.bronze or []), *(CONF_RUNTIME.silver or []), *(CONF_RUNTIME.gold or [])]
    check_targets(
        catalog=CATALOG,
        session_catalog=SPARK.catalog.currentCatalog(),
        paths={**resolved_paths(CONF_RUNTIME, PATH_RUNTIME), **(extra_paths or {})},
        serverless=is_serverless_runtime(),
        workspace_paths=workspace_paths(PATH_NOTEBOOKS, PATH_RUNTIME, CONF_RUNTIME.path_options, steps),
    )
