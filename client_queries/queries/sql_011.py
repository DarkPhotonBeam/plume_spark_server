#!/usr/bin/env python3
from common import session, emit, tpch

spark = session()
src = tpch("orders")
spark.sql(f"SELECT * FROM parquet.`{src}` WHERE o_orderkey < 40000").createOrReplaceTempView("orders")
spark.sql("SELECT o_custkey, sum(o_totalprice) AS total FROM orders GROUP BY o_custkey").createOrReplaceTempView("totals")
# replaced by a view over its old definition
spark.sql("SELECT * FROM orders WHERE o_totalprice > 200000").createOrReplaceTempView("orders")
emit(
	spark.table("totals").join(spark.table("orders"), "o_custkey").select("o_orderkey", "o_custkey", "total")
)
