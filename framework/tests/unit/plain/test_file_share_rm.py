"""https://github.com/fabricks-framework/fabricks/issues/280: rm() is one recursive delete, not one call per file."""

from pathlib import Path

from fabricks.utils.path.file_share import FileSharePath


def test_rm_deletes_the_folder_in_a_single_recursive_call(semblance, monkeypatch, tmp_path: Path):
    target = tmp_path / "table"
    (target / "prefix").mkdir(parents=True)
    (target / "prefix" / "part.parquet").write_text("x")
    (target / "f.json").write_text("x")

    fs = semblance.dbutils.fs
    real_rm = fs.rm
    calls = []

    def recording_rm(dir, recurse=False):
        calls.append((dir, recurse))
        return real_rm(dir, recurse)

    monkeypatch.setattr(fs, "rm", recording_rm)

    FileSharePath(str(target)).rm()

    assert calls == [(str(target), True)]
    assert not target.exists()
