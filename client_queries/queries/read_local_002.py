#!/usr/bin/env python3
# local CSV without a header: strings named _c0, _c1, ... (the first row is data)
from common import session, emit, fixture
from pyspark.sql import functions as F

spark = session()
emit(spark.read.csv(fixture("orders_noheader.csv")).filter(F.col("_c4") == "true"))
