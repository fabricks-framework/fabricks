"""The Databricks test notebooks return pytest's summary line as their exit value
(tests/spark/databricks/pytest_report.py); run a real pytest session with the plugin and compare it with pytest's."""

from pathlib import Path
import subprocess
import sys
import textwrap

PLUGIN_DIR = Path(__file__).resolve().parents[2] / "spark" / "databricks"

RUNNER = textwrap.dedent(
    """
    import sys

    import pytest

    sys.path.insert(0, sys.argv[1])
    from pytest_report import RunReport

    report = RunReport()
    code = pytest.main([sys.argv[2], "-q", "-p", "no:cacheprovider"], plugins=[report])
    print("SUMMARY=" + report.summary())
    print("FAILURES=" + str(len(report.failures)))
    print("MESSAGE_HEAD=" + report.failure_message("tests failed").splitlines()[0])
    print("CODE=" + str(code))
    """
)

SAMPLE = textwrap.dedent(
    """
    import pytest

    def test_ok(): pass
    def test_ok_too(): pass
    def test_bad(): assert 1 == 2
    @pytest.mark.skip(reason="x")
    def test_skipped(): pass
    @pytest.mark.xfail(reason="x")
    def test_xfail(): assert False
    @pytest.fixture
    def broken(): raise RuntimeError("setup")
    def test_error(broken): pass
    """
)


def _run(tmp_path: Path, sample: str) -> dict[str, str]:
    (tmp_path / "test_sample.py").write_text(sample)
    runner = tmp_path / "runner.py"
    runner.write_text(RUNNER)
    out = subprocess.run(
        [sys.executable, str(runner), str(PLUGIN_DIR), str(tmp_path / "test_sample.py")],
        capture_output=True,
        text=True,
        cwd=tmp_path,
        check=False,
    ).stdout
    return dict(line.split("=", 1) for line in out.splitlines() if "=" in line and line.split("=", 1)[0].isupper())


def test_summary_counts_every_outcome_like_pytest(tmp_path):
    result = _run(tmp_path, SAMPLE)

    counts, _, duration = result["SUMMARY"].rpartition(" in ")
    assert counts == "1 failed, 2 passed, 1 skipped, 1 xfailed, 1 error"
    assert duration.endswith("s")
    assert result["FAILURES"] == "2"  # the failed test and the setup error, each with its detail
    assert result["MESSAGE_HEAD"] == result["SUMMARY"]
    assert result["CODE"] == "1"


def test_summary_of_a_green_run(tmp_path):
    result = _run(tmp_path, "def test_ok(): pass\ndef test_ok_too(): pass\n")

    assert result["SUMMARY"].startswith("2 passed in ")
    assert result["FAILURES"] == "0"
    assert result["CODE"] == "0"
