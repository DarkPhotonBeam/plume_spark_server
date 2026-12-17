import os
import time
import urllib.error
import urllib.request
from pyspark.sql import SparkSession

FIXTURES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")


DATA_CLIENT = "http://127.0.0.1:7777"   # plume-experiments' tools/data-client, serving ~/data
FIXTURE_URL = os.environ.get("PLUME_FIXTURE_URL", f"{DATA_CLIENT}/plume_spark_fixtures")


def upload_fixture(name: str) -> str:
    """Store client_queries/data/<name> under $PLUME_FIXTURE_URL unless it is already there; returns its URL.

    The data-client writes the body of a POST to that path below its storage path."""
    url = f"{FIXTURE_URL.rstrip('/')}/{name}"
    with open(os.path.join(FIXTURES, name), "rb") as f:
        content = f.read()
    try:
        try:
            with urllib.request.urlopen(url, timeout=10) as r:
                if r.read() == content:
                    return url
        except urllib.error.HTTPError as e:
            if e.code != 404:
                raise
        with urllib.request.urlopen(urllib.request.Request(url, data=content, method="POST"), timeout=10):
            return url
    except OSError as e:   # includes URLError and HTTPError
        raise RuntimeError(f"cannot upload the fixture to {url} ({e}); is plume-experiments' data-client running?") from e


def fixture(name: str, remote: bool = False) -> str:
    """A file from client_queries/data/, by its absolute local path.

    With remote=True the plume target gets a URL instead: the file is uploaded to the data-client
    (under $PLUME_FIXTURE_URL) if needed. Spark reads the local file either way."""
    if remote and os.environ.get("PLUME_TARGET") == "plume":
        return upload_fixture(name)
    return os.path.join(FIXTURES, name)


TPCH_DIR = os.environ.get("PLUME_TPCH_DIR", os.path.expanduser("~/data/tpch1"))
TPCH_URL = os.environ.get("PLUME_TPCH_URL", f"{DATA_CLIENT}/tpch1")


def tpch(table: str, local: bool = False) -> str:
    """A TPC-H table's parquet file (one file per table, e.g. lineitem/lineitem.1.parquet).

    Spark reads it under $PLUME_TPCH_DIR (default ~/data/tpch1); the plume target gets the same
    path under $PLUME_TPCH_URL (default http://127.0.0.1:7777/tpch1, plume-experiments' data-client,
    which serves ~/data with range requests). With local=True both targets get the filesystem path
    (the plume server must run on this machine)."""
    files = sorted(f for f in os.listdir(os.path.join(TPCH_DIR, table)) if f.endswith(".parquet"))
    if len(files) != 1:
        raise RuntimeError(f"expected one parquet file for TPC-H table '{table}', found {files}")
    if not local and os.environ.get("PLUME_TARGET") == "plume":
        return f"{TPCH_URL.rstrip('/')}/{table}/{files[0]}"
    return os.path.join(TPCH_DIR, table, files[0])


def emit(df) -> None:
    start = time.perf_counter()
    pdf = df.toPandas()   # plan + execute + Arrow transfer: the part worth timing
    elapsed = time.perf_counter() - start
    print(pdf)
    print()
    print(pdf.dtypes)
    print(f"\nquery time: {elapsed:.3f}s")
    if path := os.environ.get("PLUME_DUMP"):
        pdf.to_pickle(path)
    if path := os.environ.get("PLUME_TIMING"):
        with open(path, "w") as f:
            f.write(f"{elapsed}\n")


def session() -> SparkSession:
    url = os.environ.get("PLUME_REMOTE", "sc://localhost:15002")
    spark = SparkSession.builder.remote(url).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("plume.dandelionUrl", "http://localhost:9090")
    return spark
