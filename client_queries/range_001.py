#!/usr/bin/env python3
from common import session, emit

spark = session()
emit(spark.range(10))
