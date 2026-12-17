#!/usr/bin/env python3
# decimal literals: PySpark declares decimal(10,0), the value's digits widen it
from decimal import Decimal as D
from datetime import date
from common import session, emit, data, fixture
from pyspark.sql import functions as F

spark = session()
emit(spark.range(2).select("id", F.lit(D("0.05")).alias("a"), F.lit(D("-123.4500")).alias("b"),
    F.lit(D("1E+3")).alias("c"), F.lit(D("12345678901234567890.12")).alias("d"), F.lit(D("0")).alias("e")))
