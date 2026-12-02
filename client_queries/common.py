import os
from pyspark.sql import SparkSession


def emit(df) -> None:
	pdf = df.toPandas()
	print(pdf)
	print()
	print(pdf.dtypes)
	if path := os.environ.get("PLUME_DUMP"):
		pdf.to_pickle(path)

def session() -> SparkSession:
    url = os.environ.get("PLUME_REMOTE", "sc://localhost:15002")
    spark = SparkSession.builder.remote(url).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark
