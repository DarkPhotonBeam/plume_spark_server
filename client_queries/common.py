import os
import time
from pyspark.sql import SparkSession

DEFAULT_DATA_PREFIX = "http://localhost:8000/"


def data(name: str) -> str:
    """Resolve a dataset name (e.g. 'small.parquet') against $PLUME_DATA_PREFIX.

    The prefix is a URL for the plume backend and a filesystem path for spark;
    run.sh sets it per target."""
    prefix = os.environ.get("PLUME_DATA_PREFIX", DEFAULT_DATA_PREFIX)
    return prefix.rstrip("/") + "/" + name.lstrip("/")


FIXTURES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")


def local_data(name: str) -> str:
    """A dataset by its local filesystem path, on both targets (the plume server must run on this machine).
    The directory comes from $PLUME_LOCAL_PREFIX, which run.sh sets to the spark data prefix."""
    prefix = os.environ["PLUME_LOCAL_PREFIX"]
    return prefix.rstrip("/") + "/" + name.lstrip("/")


def fixture(name: str, remote: bool = False) -> str:
    """A file from client_queries/data/, by its absolute local path.

    With remote=True the plume target gets its URL under $PLUME_FIXTURE_URL instead (default
    http://localhost:8001/, e.g. `python3 -m http.server -d client_queries/data 8001`); spark reads
    the local file either way."""
    if remote and os.environ.get("PLUME_TARGET") == "plume":
        return os.environ.get("PLUME_FIXTURE_URL", "http://localhost:8001/").rstrip("/") + "/" + name
    return os.path.join(FIXTURES, name)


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
