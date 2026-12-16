#!/usr/bin/env python3
# compare: ordered
# a limit over a total order (without one, which rows a limit keeps is undefined)
from common import session, emit, data

spark = session()
emit(spark.read.parquet(data("small.parquet")).orderBy("order_id").limit(10))
