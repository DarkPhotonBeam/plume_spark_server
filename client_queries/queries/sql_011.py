#!/usr/bin/env python3
from common import session, emit, data

spark = session()
src = data('small.parquet')
spark.sql(f"SELECT * FROM parquet.`{src}`").createOrReplaceTempView("orders")
spark.sql("SELECT customer_id, sum(amount) AS total FROM orders GROUP BY customer_id").createOrReplaceTempView("totals")
# replaced by a view over its old definition
spark.sql("SELECT * FROM orders WHERE amount > 20").createOrReplaceTempView("orders")
emit(
	spark.table("totals").join(spark.table("orders"), "customer_id").select("order_id", "customer_id", "total")
)
