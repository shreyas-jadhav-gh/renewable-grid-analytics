"""Spark helper: one local-mode session, the pinned PostgreSQL JDBC driver, and JDBC options from our db config.

Why this module exists: every Spark job needs the same Windows-specific setup (Python interpreter, Java,
time zone, driver jar), and none of it should be repeated or forgotten. Credentials are read by
pipelines.common.db from .env; they appear here only inside a JdbcOptions object whose repr is redacted.

Command line:  python -m pipelines.common.spark fetch-jdbc   (downloads and verifies the pinned jar once)
"""

from __future__ import annotations

import hashlib
import logging
import os
import sys
import urllib.request
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from pipelines.common import db
from pipelines.ingestion.entsoe_common import REPO_ROOT

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

# --- the pinned JDBC driver -------------------------------------------------------------------------
# A file in a git-ignored folder, not spark.jars.packages: Ivy would resolve over the network on every
# session start, and a cleared ~/.ivy2 cache would break an unattended run. Maven Central publishes only
# SHA-1 and MD5 for jars, so the download is checked against Maven's SHA-1 AND against the SHA-256 we pinned.
JDBC_VERSION = "42.7.14"
JDBC_JAR = REPO_ROOT / "jars" / f"postgresql-{JDBC_VERSION}.jar"
JDBC_URL = f"https://repo1.maven.org/maven2/org/postgresql/postgresql/{JDBC_VERSION}/postgresql-{JDBC_VERSION}.jar"
JDBC_SHA1 = "0e7c94ce80cb1dd9875ff44ffe6a40a8aaa3eefd"  # as published next to the jar on Maven Central
JDBC_SHA256 = "73914527305a40cce504b0d3d90b23caf565136912d607ae8ae7c5895512332c"  # computed by us after the SHA-1 matched
JDBC_DRIVER_CLASS = "org.postgresql.Driver"

# --- session settings -------------------------------------------------------------------------------
DRIVER_MEMORY = "4g"  # a 16 GB laptop also runs PostgreSQL, the IDE and a browser
LOCAL_CORES = 4
SHUFFLE_PARTITIONS = 8  # Spark's default of 200 is for clusters; it makes small local jobs slow
SPARK_TMP_DIR = REPO_ROOT / "data" / "spark_tmp"  # git-ignored (data/)
SPARK_WAREHOUSE_DIR = REPO_ROOT / "data" / "spark_warehouse"
FETCH_SIZE = "10000"  # rows per round trip when reading
BATCH_SIZE = "10000"  # rows per batch when writing


class JdbcJarError(RuntimeError):
    """The pinned JDBC jar is missing or does not match its pinned checksums."""


def _digests(path: Path) -> tuple[str, str]:
    data = path.read_bytes()
    return hashlib.sha1(data).hexdigest(), hashlib.sha256(data).hexdigest()  # noqa: S324 - SHA-1 only to compare with Maven's file


def verify_jar(path: Path = JDBC_JAR, sha1: str = JDBC_SHA1, sha256: str = JDBC_SHA256) -> None:
    """Raise JdbcJarError unless the file exists and both pinned checksums match."""
    if not path.is_file():
        raise JdbcJarError(f"JDBC driver {path.name} not found; run:  python -m pipelines.common.spark fetch-jdbc")
    got1, got256 = _digests(path)
    if got1 != sha1 or got256 != sha256:
        raise JdbcJarError(f"{path.name} does not match its pinned checksum (SHA-1 {got1}, SHA-256 {got256}); delete it and fetch again")


def fetch_jdbc_jar(dest: Path = JDBC_JAR, url: str = JDBC_URL, sha1: str = JDBC_SHA1, sha256: str = JDBC_SHA256) -> Path:
    """Download the driver once, verify both checksums, and only then move it into place. Never overwrites a good file."""
    if dest.is_file():
        verify_jar(dest, sha1, sha256)
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_suffix(dest.suffix + ".part")
    try:
        with urllib.request.urlopen(url, timeout=60) as response, part.open("wb") as out:  # noqa: S310 - fixed https URL (or file:// in tests)
            out.write(response.read())
        verify_jar(part, sha1, sha256)
        part.replace(dest)
    finally:
        part.unlink(missing_ok=True)
    logger.info("Downloaded and verified %s", dest.name)
    return dest


# --- JDBC options -----------------------------------------------------------------------------------


class JdbcOptions(dict):
    """A dict of Spark JDBC options whose repr/str hide the password, so printing or logging it is safe.

    Pass it as `.options(**opts)`. It still holds the real password for Spark; only the text forms are masked.
    """

    def _masked(self) -> dict:
        return {k: ("***" if k.lower() in {"password", "user"} else v) for k, v in self.items()}

    def __repr__(self) -> str:
        return f"JdbcOptions({self._masked()!r})"

    __str__ = __repr__


def jdbc_options(mode: Literal["read", "write"] | None = None) -> JdbcOptions:
    """Spark JDBC options for grid_analytics, built from the existing db config (.env).

    The URL has no credentials; user and password are separate options. `read` adds fetchsize=10000;
    `write` adds batchsize=10000 and reWriteBatchedInserts=true (the driver folds batched INSERTs into
    multi-row statements). The session time zone is set to UTC on every connection.
    """
    url = db.build_url()
    options = JdbcOptions(
        url=f"jdbc:postgresql://{url.host}:{url.port}/{url.database}",
        user=url.username,
        password=url.password,
        driver=JDBC_DRIVER_CLASS,
        sessionInitStatement="SET TIME ZONE 'UTC'",
    )
    if mode == "read":
        options["fetchsize"] = FETCH_SIZE
    elif mode == "write":
        options["batchsize"] = BATCH_SIZE
        options["reWriteBatchedInserts"] = "true"
    elif mode is not None:
        raise ValueError(f"mode must be 'read', 'write' or None, got {mode!r}")
    return options


# --- the session ------------------------------------------------------------------------------------


def check_java() -> Path:
    """Return the java executable under JAVA_HOME, or raise a clear error (Spark's own message is cryptic on Windows)."""
    home = os.environ.get("JAVA_HOME")
    if not home:
        raise RuntimeError("JAVA_HOME is not set; Spark needs Java 17 or 21 (this project uses Temurin 21)")
    java = Path(home) / "bin" / ("java.exe" if sys.platform == "win32" else "java")
    if not java.is_file():
        raise RuntimeError(f"JAVA_HOME={home} has no bin/{java.name}")
    return java


def get_spark(app_name: str = "grid-analytics", driver_memory: str = DRIVER_MEMORY, cores: int = LOCAL_CORES) -> SparkSession:
    """A local-mode SparkSession with the pinned JDBC driver, UTC everywhere and the venv's Python.

    Settings only take effect when this call starts the JVM; if a session already exists, Spark returns it
    unchanged (so call spark.stop() before asking for different memory or cores).
    """
    check_java()
    verify_jar()
    # Must be set before the JVM starts: without them Windows launches the Python workers with whatever
    # `python` is first on PATH, which is not the venv.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    SPARK_TMP_DIR.mkdir(parents=True, exist_ok=True)
    SPARK_WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)
    from pyspark.sql import SparkSession  # imported here so importing this module needs no Spark

    utc_jvm = "-Duser.timezone=UTC"
    spark = (
        SparkSession.builder.master(f"local[{cores}]")
        .appName(app_name)
        .config("spark.driver.memory", driver_memory)
        .config("spark.driver.extraJavaOptions", utc_jvm)
        .config("spark.executor.extraJavaOptions", utc_jvm)
        .config("spark.sql.session.timeZone", "UTC")
        # The driver jar goes on the classpath directly, NOT through spark.jars. On Windows spark.jars fails twice:
        # a plain path "C:/..." is read by Hadoop as scheme "C" ("No FileSystem for scheme C"), and even as a
        # file: URI Spark then copies the jar into the executor's directory and chmods it, which needs
        # winutils.exe ("HADOOP_HOME and hadoop.home.dir are unset"). In local mode the driver JVM is the
        # executor, so the classpath settings are enough and no winutils is needed.
        .config("spark.driver.extraClassPath", str(JDBC_JAR))
        .config("spark.executor.extraClassPath", str(JDBC_JAR))
        .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")  # the progress bars fill log files with carriage returns
        .config("spark.local.dir", str(SPARK_TMP_DIR))  # native path: "C:/..." makes Spark warn about a 'suspicious URI'
        .config("spark.sql.warehouse.dir", SPARK_WAREHOUSE_DIR.as_uri())
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def describe_session(spark: SparkSession) -> Mapping[str, str]:
    """The settings that matter for correctness, for the smoke report (no secrets)."""
    jvm_tz = spark.sparkContext._jvm.java.lang.System.getProperty("user.timezone")  # noqa: SLF001
    return {
        "spark": spark.version,
        "master": spark.sparkContext.master,
        "session_time_zone": spark.conf.get("spark.sql.session.timeZone"),
        "jvm_user_timezone": str(jvm_tz),
        "driver_memory": spark.conf.get("spark.driver.memory"),
        "python": spark.conf.get("spark.pyspark.python", os.environ.get("PYSPARK_PYTHON", "?")),
    }


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    if args != ["fetch-jdbc"]:
        print("usage: python -m pipelines.common.spark fetch-jdbc", file=sys.stderr)
        return 2
    try:
        path = fetch_jdbc_jar()
    except (JdbcJarError, OSError) as exc:
        logger.error("%s", exc)
        return 1
    logger.info("JDBC driver ready: %s", path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
