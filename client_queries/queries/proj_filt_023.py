#!/usr/bin/env python3
# mixed int/bigint/double operands and unary minus
from common import session, emit, fixture
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(fixture("orders.parquet", remote=True))
emit(df.select("order_id", (F.col("customer_id") + F.col("order_id")).alias("s"), (F.col("customer_id") * F.col("amount")).alias("p"), (-F.col("amount")).alias("neg"), (-F.col("customer_id")).alias("negc"), (F.col("amount") % 7.5).alias("fm")))
