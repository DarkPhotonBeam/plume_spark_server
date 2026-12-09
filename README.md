# Spark Connect Server for Plume

This is a Spark Connect server that supports execution via [Plume](https://github.com/eth-easl/plume) and [Dandelion](https://github.com/eth-easl/dandelion).

## Basic Usage:

A Dandelion server with Plume's functions registered is required. See the Plume repo for details.

Use a Spark Connect client (like Python's pyspark) to connect to the server and issue commands:

```python
from pyspark.sql import SparkSession, functions as F

server_url = "sc://localhost:15003" # currently this server uses 15003 as the port

spark = SparkSession.builder.remote(remote_url).getOrCreate()

spark.conf.set("plume.dandelionUrl", "http://localhost:8080")

orders = spark.read.parquet("orders.parquet")
customers = spark.read.parquet("customers.parquet")

orders
    .join(customers, on="customer_id")
    .groupBy("status")
    .agg(
        F.count("*").alias("count"), 
        F.avg("amount").alias("avg_amount")
    )
    .filter(F.col("avg_amount") > 100)
    .select("status", "count", "avg_amount")
    .orderBy(F.col("avg_amount").asc())
    .limit(10)
    .show()
```

Currently only a subset of the Spark Connect DataFrame API is supported and SQL strings are not supported.



## Building

Requires vcpkg and CMake.

Set the vcpkg toolchain file with -DCMAKE_TOOLCHAIN_FILE to build.