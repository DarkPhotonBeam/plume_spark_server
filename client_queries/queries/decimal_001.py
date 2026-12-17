#!/usr/bin/env python3
# decimal column passthrough and comparison with an int literal
from decimal import Decimal as D
from datetime import date
from common import session, emit, data, fixture
from pyspark.sql import functions as F

spark = session()
t = spark.read.parquet(fixture("decimals.parquet", remote=True))
emit(t.filter(F.col("dec") > 3).select("dec", "i32"))
