"""The write guard of the Databricks test notebooks (tests/spark/databricks/safety.py). Both real test confs must pass
it in their own runtime, and anything else must raise. The names are fake: the allow-list and the conf variables are
injected, never read from the gitignored files of a real workspace."""

import json
from pathlib import Path
import tempfile
from unittest.mock import patch

import pytest
import yaml

from fabricks.models import RuntimeConf
from fabricks.models.runtime import models
from fabricks.utils.path import GitPath, resolve_git_path
from tests.spark.databricks import safety
from tests.spark.databricks.safety import (
    AllowList,
    UnsafeTestTargetError,
    check_targets,
    load_allow_list,
    resolved_paths,
    workspace_paths,
)

CLASSIC_CATALOG = "test_catalog"
SERVERLESS_CATALOG = "test_catalog_serverless"
STORAGE_PREFIX = "abfss://test@teststorage.dfs.core.windows.net/"
ALLOW = AllowList(
    classic_catalog=CLASSIC_CATALOG,
    serverless_catalog=SERVERLESS_CATALOG,
    storage_prefix=STORAGE_PREFIX,
    serverless_folder="serverless",
    excluded_folders=("legacy",),
)

_FRAMEWORK = Path(__file__).parents[3]
_DATABRICKS = _FRAMEWORK / "tests" / "spark" / "databricks"
_RUNTIME = _DATABRICKS / "runtime"
# catalog -> (runtime conf, folder whose fabricksconfig.json selects it, runtime is serverless)
_SUITES = {
    CLASSIC_CATALOG: (_RUNTIME / "fabricks" / "conf.uc.fabricks.yml", _DATABRICKS, False),
    SERVERLESS_CATALOG: (_RUNTIME / "fabricks" / "conf.serverless.fabricks.yml", _DATABRICKS / "serverless", True),
}
_PROD_STORAGE = "abfss://prod@prodstorage.dfs.core.windows.net/gold"

# the values the confs' $variables resolve to, one variables file per suite like the gitignored real ones
_VARIABLES = {
    CLASSIC_CATALOG: {
        "$catalog": CLASSIC_CATALOG,
        "$secret_scope": "test_scope",
        "$standard": "teststorage.dfs.core.windows.net",
        "$raw": "raw",
    },
    SERVERLESS_CATALOG: {
        "$catalog": SERVERLESS_CATALOG,
        "$secret_scope": "test_scope",
        "$standard": "teststorage.dfs.core.windows.net",
        "$raw": "serverless/raw",
        "$encryption_key": "test_encryption_key",
    },
}
_VARIABLE_DIR = Path(tempfile.mkdtemp(prefix="fabricks_safety_"))
_VARIABLE_FILES = {}
for _catalog, _values in _VARIABLES.items():
    _VARIABLE_FILES[_catalog] = _VARIABLE_DIR / f"{_catalog}.yml"
    _VARIABLE_FILES[_catalog].write_text(yaml.safe_dump(_values))


def _load(catalog: str) -> tuple[RuntimeConf, dict[str, str], dict[str, str]]:
    conf_file, config_dir, _ = _SUITES[catalog]
    with patch.object(models.config, "variable", str(_VARIABLE_FILES[catalog])):
        conf = RuntimeConf.model_validate(next(d["conf"] for d in yaml.safe_load(conf_file.read_text())))
    cfg = json.loads((config_dir / "fabricksconfig.json").read_text())
    base = GitPath(str(config_dir))
    runtime = resolve_git_path(cfg["runtime"], base=base)
    notebooks = resolve_git_path(cfg["notebooks"], base=base)
    steps = [*(conf.bronze or []), *(conf.silver or []), *(conf.gold or [])]
    return (conf, resolved_paths(conf, runtime), workspace_paths(notebooks, runtime, conf.path_options, steps))


def _check(catalog, *, paths=None, workspace=None, session=None, serverless=None, config=None):
    """The guard for `config`'s suite (default: `catalog`'s), overriding any of its inputs."""
    conf, real_paths, real_workspace = _load(config or catalog)
    check_targets(
        catalog=catalog,
        session_catalog=session or catalog,
        paths=real_paths if paths is None else paths,
        serverless=_SUITES[catalog][2] if serverless is None else serverless,
        allow=ALLOW,
        workspace_paths=real_workspace if workspace is None else workspace,
        files_root=_FRAMEWORK,
    )
    return conf


@pytest.mark.parametrize("catalog", [CLASSIC_CATALOG, SERVERLESS_CATALOG])
def test_the_real_test_configs_pass_the_guard_in_their_own_runtime(catalog):
    conf = _check(catalog)

    assert conf.options.catalog == catalog
    _, paths, workspace = _load(catalog)
    assert any(name.startswith("raw uri of") for name in paths), "the seeded raw paths must be checked too"
    assert workspace["notebooks"].endswith(
        "serverless/notebooks" if catalog == SERVERLESS_CATALOG else "fabricks/notebooks"
    )


def test_the_two_suites_share_no_storage_path_and_no_notebooks_folder():
    classic, serverless = _load(CLASSIC_CATALOG), _load(SERVERLESS_CATALOG)

    assert not set(classic[1].values()) & set(serverless[1].values())
    assert classic[2]["notebooks"] != serverless[2]["notebooks"]


# -- the runtime decides the suite, not the selected catalog or config ------------------------------------------


@pytest.mark.parametrize(
    ("config", "serverless"),
    [
        pytest.param(CLASSIC_CATALOG, True, id="classic-config-on-serverless"),
        pytest.param(SERVERLESS_CATALOG, False, id="serverless-config-on-classic"),
    ],
)
def test_the_other_suites_config_is_rejected_whatever_the_catalog_widget_says(config, serverless):
    catalog = config  # the overridden widgets select the config's own (consistent) catalog

    with pytest.raises(UnsafeTestTargetError) as exc_info:
        _check(catalog, serverless=serverless)

    message = str(exc_info.value)
    assert "catalog" in message
    assert "storage path" in message
    assert "workspace path notebooks" in message


@pytest.mark.parametrize("prod_catalog", ["prod_catalog", "prod_catalog_two", "test_catalog_legacy"])
@pytest.mark.parametrize("own", [CLASSIC_CATALOG, SERVERLESS_CATALOG])
def test_a_production_catalog_raises(own, prod_catalog):
    with pytest.raises(UnsafeTestTargetError, match=prod_catalog):
        _check(own, session=prod_catalog)
    with pytest.raises(UnsafeTestTargetError, match=prod_catalog):
        check_targets(catalog=prod_catalog, session_catalog=own, paths={}, serverless=_SUITES[own][2], allow=ALLOW)


def test_a_session_on_the_other_suites_catalog_raises():
    with pytest.raises(UnsafeTestTargetError, match="spark session catalog"):
        _check(CLASSIC_CATALOG, session=SERVERLESS_CATALOG)
    with pytest.raises(UnsafeTestTargetError, match="spark session catalog"):
        _check(SERVERLESS_CATALOG, session=CLASSIC_CATALOG)


def test_the_runtime_is_read_from_the_env_not_from_fabricks_config(monkeypatch):
    for key in ("IS_SERVERLESS", "DATABRICKS_RUNTIME_VERSION", "FABRICKS_IS_SERVERLESS"):
        monkeypatch.delenv(key, raising=False)
    assert safety.is_serverless_runtime() is False

    monkeypatch.setenv("FABRICKS_IS_SERVERLESS", "true")
    assert safety.is_serverless_runtime() is False, "the config switch must not decide the suite"

    monkeypatch.setenv("IS_SERVERLESS", "TRUE")
    assert safety.is_serverless_runtime() is True
    monkeypatch.delenv("IS_SERVERLESS")
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "client.6.9")
    assert safety.is_serverless_runtime() is True


# -- storage ---------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "prod_path",
    [
        _PROD_STORAGE,
        "abfss://test@prodstorage.dfs.core.windows.net/serverless/gold",
        "abfss://x@otherprodstorage.dfs.core.windows.net/raw",
        "abfss://other@teststorage.dfs.core.windows.net/gold",
        "dbfs:/mnt/prod/gold",
    ],
)
@pytest.mark.parametrize("catalog", [CLASSIC_CATALOG, SERVERLESS_CATALOG])
def test_a_production_storage_path_raises(catalog, prod_path):
    with pytest.raises(UnsafeTestTargetError, match="storage gold"):
        _check(catalog, paths={**_load(catalog)[1], "storage gold": prod_path})


def test_the_classic_runtime_rejects_serverless_and_legacy_folders_and_the_reverse():
    for folder in ("serverless", "legacy"):
        path = f"{STORAGE_PREFIX}{folder}/gold"
        with pytest.raises(UnsafeTestTargetError, match="storage gold"):
            _check(CLASSIC_CATALOG, paths={"storage gold": path})
    with pytest.raises(UnsafeTestTargetError, match="storage gold"):
        _check(SERVERLESS_CATALOG, paths={"storage gold": f"{STORAGE_PREFIX}gold"})


@pytest.mark.parametrize(
    ("catalog", "path"),
    [
        pytest.param(SERVERLESS_CATALOG, f"{STORAGE_PREFIX}serverless/../bronze", id="serverless-dotdot"),
        pytest.param(SERVERLESS_CATALOG, f"{STORAGE_PREFIX}serverless/./../x", id="serverless-dot-dotdot"),
        pytest.param(SERVERLESS_CATALOG, f"{STORAGE_PREFIX}serverless/a/../../bronze", id="serverless-nested"),
        pytest.param(SERVERLESS_CATALOG, f"{STORAGE_PREFIX}serverless/%2e%2e/bronze", id="serverless-encoded"),
        pytest.param(
            SERVERLESS_CATALOG, f"{STORAGE_PREFIX}serverless/%252e%252e/bronze", id="serverless-double-encoded"
        ),
        pytest.param(SERVERLESS_CATALOG, f"{STORAGE_PREFIX}serverless\\..\\bronze", id="serverless-backslash"),
        pytest.param(CLASSIC_CATALOG, f"{STORAGE_PREFIX}bronze/../../other@elsewhere", id="classic-dotdot"),
        pytest.param(CLASSIC_CATALOG, f"{STORAGE_PREFIX}gold/%2E%2E/%2E%2E/x", id="classic-encoded"),
    ],
)
def test_path_traversal_is_rejected(catalog, path):
    with pytest.raises(UnsafeTestTargetError, match="storage gold"):
        _check(catalog, paths={"storage gold": path})


@pytest.mark.parametrize(
    ("catalog", "path"),
    [
        pytest.param(CLASSIC_CATALOG, STORAGE_PREFIX.rstrip("/"), id="classic-container-root"),
        pytest.param(CLASSIC_CATALOG, STORAGE_PREFIX, id="classic-container-root-slash"),
        pytest.param(CLASSIC_CATALOG, f"{STORAGE_PREFIX}//", id="classic-container-root-double-slash"),
        pytest.param(CLASSIC_CATALOG, "", id="empty"),
        pytest.param(SERVERLESS_CATALOG, f"{STORAGE_PREFIX}serverless", id="serverless-root"),
        pytest.param(SERVERLESS_CATALOG, f"{STORAGE_PREFIX}serverless/", id="serverless-root-slash"),
        pytest.param(SERVERLESS_CATALOG, STORAGE_PREFIX, id="serverless-container-root"),
    ],
)
def test_a_container_or_suite_root_is_rejected_except_as_the_fabricks_storage(catalog, path):
    with pytest.raises(UnsafeTestTargetError, match="storage gold"):
        _check(catalog, paths={"storage gold": path})


def test_trailing_slashes_and_repeated_slashes_are_still_inside_the_suite():
    _check(CLASSIC_CATALOG, paths={"storage gold": f"{STORAGE_PREFIX}gold/"})
    _check(CLASSIC_CATALOG, paths={"storage gold": f"{STORAGE_PREFIX}gold//x"})
    _check(SERVERLESS_CATALOG, paths={"storage gold": f"{STORAGE_PREFIX}serverless/gold/"})
    # the fabricks storage may be the suite root (armageddon only removes named subfolders of it)
    _check(CLASSIC_CATALOG, paths={"storage fabricks": STORAGE_PREFIX.rstrip("/")})
    _check(SERVERLESS_CATALOG, paths={"storage fabricks": f"{STORAGE_PREFIX}serverless"})


@pytest.mark.parametrize("catalog", [CLASSIC_CATALOG, SERVERLESS_CATALOG])
def test_a_seeding_path_outside_the_suite_raises(catalog):
    # what fixtures.py and the pre_run notebook pass right before writing: the job's data_path
    other = SERVERLESS_CATALOG if catalog == CLASSIC_CATALOG else CLASSIC_CATALOG
    outside = _load(other)[1]["raw uri of bronze.king.scd1"]

    with pytest.raises(UnsafeTestTargetError, match=r"raw path of bronze\.king\.scd1"):
        _check(catalog, paths={**_load(catalog)[1], "raw path of bronze.king.scd1": outside})
    with pytest.raises(UnsafeTestTargetError, match=r"raw path of bronze\.king\.scd1"):
        _check(catalog, paths={"raw path of bronze.king.scd1": _PROD_STORAGE})

    _check(catalog, paths={"raw path of bronze.king.scd1": _load(catalog)[1]["raw uri of bronze.king.scd1"]})


def test_every_seeding_write_is_guarded_right_where_it_happens():
    source = (_DATABRICKS / "fixtures.py").read_text()

    assert source.count("assert_safe_to_write(") == 2
    assert source.index("assert_safe_to_write(") < source.index("job.data_path.rm()")
    assert source.rindex("assert_safe_to_write(") < source.index(".save(job.data_path.string)")


# -- workspace paths --------------------------------------------------------------------------------------------


@pytest.mark.parametrize("catalog", [CLASSIC_CATALOG, SERVERLESS_CATALOG])
def test_a_notebooks_folder_outside_the_suites_own_is_rejected(catalog):
    _, _, real = _load(catalog)
    other = _load(SERVERLESS_CATALOG if catalog == CLASSIC_CATALOG else CLASSIC_CATALOG)[2]
    bundle = _FRAMEWORK.as_posix()

    for bad in (
        other["notebooks"],
        f"{bundle}/tests/spark/databricks/notebooks",
        "/Workspace/Shared/other/notebooks",
        f"{real['notebooks']}/../../notebooks_elsewhere",
        f"{real['notebooks']}_x",
    ):
        with pytest.raises(UnsafeTestTargetError, match="workspace path notebooks"):
            _check(catalog, workspace={**real, "notebooks": bad})


@pytest.mark.parametrize("catalog", [CLASSIC_CATALOG, SERVERLESS_CATALOG])
def test_other_workspace_paths_must_stay_in_the_runtime_folder(catalog):
    _, _, real = _load(catalog)

    for name in ("udfs", "masks", "views", "schedules", "runtime", "step gold"):
        with pytest.raises(UnsafeTestTargetError, match=f"workspace path {name}"):
            _check(catalog, workspace={**real, name: "/Workspace/Shared/elsewhere"})
        with pytest.raises(UnsafeTestTargetError, match=f"workspace path {name}"):
            _check(catalog, workspace={**real, name: f"{real[name]}/../../../.."})


def test_the_bundle_files_root_comes_from_the_guard_file_not_the_config():
    assert safety.FILES_ROOT == _FRAMEWORK


# -- the allow-list file: fails closed --------------------------------------------------------------------------

_COMPLETE = {
    "classic_catalog": CLASSIC_CATALOG,
    "serverless_catalog": SERVERLESS_CATALOG,
    "storage_prefix": STORAGE_PREFIX,
    "serverless_folder": "serverless",
    "excluded_folders": ["legacy"],
}


def _write(tmp_path, data):
    path = tmp_path / "safety.local.yml"
    path.write_text(yaml.safe_dump(data) if not isinstance(data, str) else data)
    return path


def test_a_complete_allow_list_file_loads(tmp_path):
    allow = load_allow_list(_write(tmp_path, _COMPLETE))

    assert allow == ALLOW
    assert allow.serverless_prefix == f"{STORAGE_PREFIX}serverless/"
    assert allow.catalog(serverless=True) == SERVERLESS_CATALOG


def test_an_explicitly_empty_exclusion_list_is_allowed(tmp_path):
    allow = load_allow_list(_write(tmp_path, {**_COMPLETE, "excluded_folders": []}))

    assert allow.excluded_folders == ()


def test_a_missing_allow_list_file_fails_closed(tmp_path):
    with pytest.raises(UnsafeTestTargetError, match="missing or unreadable"):
        load_allow_list(tmp_path / "absent.yml")


@pytest.mark.parametrize("key", [k for k in _COMPLETE if k != "excluded_folders"])
def test_an_incomplete_allow_list_file_fails_closed(tmp_path, key):
    data = {k: v for k, v in _COMPLETE.items() if k != key}

    with pytest.raises(UnsafeTestTargetError, match=f"missing or empty: {key}"):
        load_allow_list(_write(tmp_path, data))
    with pytest.raises(UnsafeTestTargetError, match=f"missing or empty: {key}"):
        load_allow_list(_write(tmp_path, {**_COMPLETE, key: ""}))


@pytest.mark.parametrize(
    ("content", "match"),
    [
        pytest.param("- just\n- a list\n", "not a mapping", id="not-a-mapping"),
        pytest.param("", "not a mapping", id="empty-file"),
        pytest.param("a: [unclosed", "missing or unreadable", id="invalid-yaml"),
        pytest.param({**_COMPLETE, "storage_prefix": "dbfs:/mnt/x/"}, "storage_prefix", id="not-abfss"),
        pytest.param({**_COMPLETE, "serverless_catalog": CLASSIC_CATALOG}, "same catalog", id="same-catalog"),
        pytest.param({**_COMPLETE, "excluded_folders": "legacy"}, "must be a list", id="folders-not-a-list"),
        # falsy non-lists used to become [] and silently drop every exclusion
        pytest.param({**_COMPLETE, "excluded_folders": {}}, "must be a list", id="folders-empty-mapping"),
        pytest.param({**_COMPLETE, "excluded_folders": False}, "must be a list", id="folders-false"),
        pytest.param({**_COMPLETE, "excluded_folders": None}, "must be a list", id="folders-null"),
        pytest.param(
            {k: v for k, v in _COMPLETE.items() if k != "excluded_folders"},
            "missing: excluded_folders",
            id="folders-missing",
        ),
        pytest.param({**_COMPLETE, "excluded_folders": [""]}, "plain folder names", id="folders-empty-entry"),
        pytest.param({**_COMPLETE, "excluded_folders": ["/"]}, "plain folder names", id="folders-slash-entry"),
        pytest.param({**_COMPLETE, "excluded_folders": ["a/b"]}, "plain folder names", id="folders-nested-entry"),
        pytest.param({**_COMPLETE, "excluded_folders": [".."]}, "plain folder names", id="folders-parent-entry"),
        pytest.param({**_COMPLETE, "excluded_folders": [1]}, "plain folder names", id="folders-non-string-entry"),
        # separators that storage paths normalize but folder names wouldn't, so the exclusion would never match
        pytest.param(
            {**_COMPLETE, "excluded_folders": ["legacy\\nested"]}, "plain folder names", id="folders-backslash"
        ),
        pytest.param(
            {**_COMPLETE, "excluded_folders": ["legacy%2f"]}, "plain folder names", id="folders-encoded-slash"
        ),
        pytest.param(
            {**_COMPLETE, "excluded_folders": ["legacy%2F"]}, "plain folder names", id="folders-encoded-upper"
        ),
        pytest.param({**_COMPLETE, "excluded_folders": ["%2e%2e"]}, "plain folder names", id="folders-encoded-dots"),
        pytest.param({**_COMPLETE, "excluded_folders": ["."]}, "plain folder names", id="folders-dot"),
        pytest.param({**_COMPLETE, "excluded_folders": ["leg acy"]}, "plain folder names", id="folders-space"),
        pytest.param(
            {**_COMPLETE, "serverless_folder": "serverless\\x"},
            "serverless_folder must be a plain",
            id="serverless-folder-backslash",
        ),
        pytest.param(
            {**_COMPLETE, "serverless_folder": "server%2fless"},
            "serverless_folder must be a plain",
            id="serverless-folder-encoded",
        ),
        pytest.param(
            {**_COMPLETE, "serverless_folder": "a/b"},
            "serverless_folder must be a plain",
            id="serverless-folder-nested",
        ),
        # falsy non-strings used to skip both the type and the folder-name check
        pytest.param({**_COMPLETE, "serverless_folder": False}, "serverless_folder must be a string", id="sf-false"),
        pytest.param({**_COMPLETE, "serverless_folder": 0}, "serverless_folder must be a string", id="sf-zero"),
        pytest.param({**_COMPLETE, "classic_catalog": 0}, "classic_catalog must be a string", id="catalog-zero"),
        pytest.param({**_COMPLETE, "serverless_catalog": False}, "serverless_catalog must be a string", id="sc-false"),
        pytest.param({**_COMPLETE, "storage_prefix": False}, "storage_prefix must be a string", id="prefix-false"),
    ],
)
def test_a_broken_allow_list_file_fails_closed(tmp_path, content, match):
    with pytest.raises(UnsafeTestTargetError, match=match):
        load_allow_list(_write(tmp_path, content))


def test_the_live_guard_stops_before_anything_when_the_allow_list_file_is_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(safety, "ALLOW_LIST_FILE", tmp_path / "absent.yml")

    with pytest.raises(UnsafeTestTargetError, match="missing or unreadable"):
        safety.assert_safe_to_write()
    with pytest.raises(UnsafeTestTargetError, match="missing or unreadable"):
        safety.expected_catalog()


# -- the committed *.example files stay in step with what reads them ---------------------------------------------


def test_the_example_files_have_every_key_their_readers_need():
    example = yaml.safe_load((_DATABRICKS / "safety.example.yml").read_text())
    assert set(example) == set(_COMPLETE), "safety.example.yml must list exactly the allow-list keys"

    for catalog, name in ((CLASSIC_CATALOG, "test"), (SERVERLESS_CATALOG, "serverless")):
        keys = set(yaml.safe_load((_RUNTIME / "fabricks" / f"variables.{name}.example.yml").read_text()))
        assert keys == set(_VARIABLES[catalog]), f"variables.{name}.example.yml must list the variables the conf reads"


def test_no_workspace_specific_value_is_committed_in_the_runtime_confs():
    # the confs only reference $variables; the values live in the gitignored files
    for name in ("conf.uc.fabricks.yml", "conf.serverless.fabricks.yml"):
        text = (_RUNTIME / "fabricks" / name).read_text()
        assert "dfs.core.windows.net" not in text
        assert "secret_scope: $secret_scope" in text
        assert "catalog: $catalog" in text
