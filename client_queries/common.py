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
    return spark
