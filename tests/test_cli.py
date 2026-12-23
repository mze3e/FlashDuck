from __future__ import annotations

from click.testing import CliRunner

from flashduck.cli import cli


def run(*args, code=0):
    result = CliRunner().invoke(cli, [str(a) for a in args])
    assert result.exit_code == code, result.output
    return result.output


def test_commands(tmp_path):
    source = tmp_path / "people.csv"
    source.write_text("id,name\n1,Ann\n2,Bo\n")
    store, remote = tmp_path / "store", tmp_path / "remote"
    run("init", store, "--remote", remote)
    assert "Imported 2" in run("import", store, source, "--table", "people", "--key", "id")
    run("import", store, source, "--table", "people", code=1)  # duplicates
    assert "Ann" in run("sql", store, "SELECT * FROM people ORDER BY id")
    run("sql", store, "DELETE FROM people", code=1)
    run("compact", store)
    run("backup", store, tmp_path / "bk")
    assert run("copies", tmp_path / "bk").startswith("1\t")
    run("restore", tmp_path / "again", tmp_path / "bk")
    assert '"name":"Bo"' in run("sql", tmp_path / "again", "SELECT * FROM people", "--format", "json")
    run("restore", tmp_path / "again", tmp_path / "bk", code=1)
    run("unlock", remote)


def test_doctor(tmp_path, s3, monkeypatch):
    url, endpoint = s3
    args = ["--remote", url] + (["--endpoint-url", endpoint] if endpoint else [])
    assert run("doctor", *args).count("ok") == 4
