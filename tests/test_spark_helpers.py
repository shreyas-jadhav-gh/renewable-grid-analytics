"""Fast tests (no Spark, no network) for pipelines.common.spark: JDBC options, the pinned jar, Java check."""

import hashlib
from pathlib import Path

import pytest

from pipelines.common import spark as sp

SECRET = "s3cr3t-pw-VALUE"


@pytest.fixture(autouse=True)
def dummy_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    """Made-up credentials: the tests never read .env values (load_dotenv does not override existing variables)."""
    monkeypatch.setenv("PIPELINE_DB_USER", "test_user")
    monkeypatch.setenv("PIPELINE_DB_PASSWORD", SECRET)
    monkeypatch.setenv("DB_HOST", "dbhost")
    monkeypatch.setenv("DB_PORT", "5544")
    monkeypatch.setenv("DB_NAME", "some_db")


def test_url_is_built_from_the_db_config_without_credentials() -> None:
    options = sp.jdbc_options()
    assert options["url"] == "jdbc:postgresql://dbhost:5544/some_db"
    assert SECRET not in options["url"] and "test_user" not in options["url"]
    assert (options["user"], options["password"]) == ("test_user", SECRET)  # Spark gets the real values as separate options
    assert options["driver"] == "org.postgresql.Driver"
    assert options["sessionInitStatement"] == "SET TIME ZONE 'UTC'"


def test_read_defaults_set_fetchsize_only() -> None:
    options = sp.jdbc_options("read")
    assert options["fetchsize"] == "10000"
    assert "batchsize" not in options and "reWriteBatchedInserts" not in options


def test_write_defaults_set_batchsize_and_rewrite_batched_inserts() -> None:
    options = sp.jdbc_options("write")
    assert (options["batchsize"], options["reWriteBatchedInserts"]) == ("10000", "true")
    assert "fetchsize" not in options


def test_unknown_mode_is_refused() -> None:
    with pytest.raises(ValueError, match="mode must be"):
        sp.jdbc_options("append")  # type: ignore[arg-type]


def test_the_password_never_appears_in_any_text_form(caplog: pytest.LogCaptureFixture) -> None:
    options = sp.jdbc_options("write")
    caplog.set_level("DEBUG")
    sp.logger.info("options: %s | %r", options, options)
    for text in (repr(options), str(options), f"{options}", caplog.text, repr({"o": options})):
        assert SECRET not in text and "test_user" not in text
    assert "***" in repr(options)


def test_it_still_works_as_keyword_options_for_spark() -> None:
    def takes(**kw: str) -> dict:
        return kw

    assert takes(**sp.jdbc_options("read"))["password"] == SECRET


def test_missing_credentials_fail_with_the_variable_name_only(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PIPELINE_DB_PASSWORD")
    monkeypatch.setattr("pipelines.common.db.load_dotenv", lambda: None)
    with pytest.raises(RuntimeError, match="PIPELINE_DB_PASSWORD") as info:
        sp.jdbc_options()
    assert SECRET not in str(info.value)


# ---------- the pinned jar ----------


def make_file(tmp_path: Path, content: bytes = b"pretend this is a jar") -> tuple[Path, str, str]:
    path = tmp_path / "src" / "driver.jar"
    path.parent.mkdir()
    path.write_bytes(content)
    return path, hashlib.sha1(content).hexdigest(), hashlib.sha256(content).hexdigest()


def test_fetch_verifies_both_checksums_then_installs(tmp_path: Path) -> None:
    src, sha1, sha256 = make_file(tmp_path)
    dest = tmp_path / "jars" / "driver.jar"
    assert sp.fetch_jdbc_jar(dest, src.as_uri(), sha1, sha256) == dest
    assert dest.read_bytes() == src.read_bytes() and not list(dest.parent.glob("*.part"))


@pytest.mark.parametrize("which", ["sha1", "sha256"])
def test_fetch_rejects_a_wrong_checksum_and_leaves_nothing_behind(tmp_path: Path, which: str) -> None:
    src, sha1, sha256 = make_file(tmp_path)
    bad = {"sha1": ("0" * 40, sha256), "sha256": (sha1, "0" * 64)}[which]
    dest = tmp_path / "jars" / "driver.jar"
    with pytest.raises(sp.JdbcJarError, match="does not match"):
        sp.fetch_jdbc_jar(dest, src.as_uri(), *bad)
    assert not dest.exists() and not list(dest.parent.glob("*.part"))


def test_fetch_does_not_replace_a_good_file_and_flags_a_corrupt_one(tmp_path: Path) -> None:
    src, sha1, sha256 = make_file(tmp_path)
    dest = tmp_path / "jars" / "driver.jar"
    sp.fetch_jdbc_jar(dest, src.as_uri(), sha1, sha256)
    sp.fetch_jdbc_jar(dest, "file:///does/not/exist", sha1, sha256)  # a good file means no download at all
    dest.write_bytes(b"corrupted")
    with pytest.raises(sp.JdbcJarError, match="does not match"):
        sp.fetch_jdbc_jar(dest, src.as_uri(), sha1, sha256)
    assert dest.read_bytes() == b"corrupted"  # never silently replaced


def test_verify_says_how_to_fix_a_missing_jar(tmp_path: Path) -> None:
    with pytest.raises(sp.JdbcJarError, match="python -m pipelines.common.spark fetch-jdbc"):
        sp.verify_jar(tmp_path / "nope.jar")


def test_the_real_pinned_jar_matches_its_checksums() -> None:
    if not sp.JDBC_JAR.is_file():
        pytest.skip("run: python -m pipelines.common.spark fetch-jdbc")
    sp.verify_jar()
    assert sp.JDBC_JAR.name == "postgresql-42.7.14.jar" and len(sp.JDBC_SHA256) == 64 and len(sp.JDBC_SHA1) == 40


def test_the_jar_folder_is_git_ignored() -> None:
    assert "jars/" in (sp.REPO_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()


# ---------- Java ----------


def test_check_java_needs_java_home(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv("JAVA_HOME", raising=False)
    with pytest.raises(RuntimeError, match="JAVA_HOME is not set"):
        sp.check_java()
    monkeypatch.setenv("JAVA_HOME", str(tmp_path))
    with pytest.raises(RuntimeError, match="has no bin"):
        sp.check_java()


def test_check_java_accepts_the_real_installation() -> None:
    assert sp.check_java().is_file()


def test_cli_rejects_unknown_commands(capsys: pytest.CaptureFixture) -> None:
    assert sp.main(["bogus"]) == 2
