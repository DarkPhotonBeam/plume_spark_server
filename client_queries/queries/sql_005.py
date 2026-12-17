#!/usr/bin/env python3
from common import session, emit, data

spark = session()
emit(
	spark.sql("SELECT id, id * id AS sq FROM range(1, 20, 3) WHERE id > 4 ORDER BY 2 DESC")
)
