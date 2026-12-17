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

Currently only a subset of the Spark Connect DataFrame API is supported. `spark.sql()` takes Spark SQL, parsed with
Spark's own grammar and resolved like a DataFrame plan, so it supports the same subset of expressions and
operators: queries with WITH (CTEs), SELECT, FROM (temporary views, files as ``parquet.`path` `` or
``csv.`path` ``, joins, `range(n)`), WHERE, GROUP BY (expressions, positions, select aliases, ALL), aggregate
functions, HAVING, DISTINCT, ORDER BY, LIMIT and OFFSET. Temporary views are made with
`DataFrame.createOrReplaceTempView` and can also be read with `spark.table()`. The parser follows
`spark.sql.ansi.enabled`, `spark.sql.ansi.enforceReservedKeywords` and `spark.sql.ansi.doubleQuotedIdentifiers`.
Set operations, subqueries and SQL statements other than queries are not supported yet; set `plume.sql.dialect`
to `duckdb` to run such queries in DuckDB's dialect, compiled by Plume directly.

## Configuration

Set with `spark.conf.set(key, value)`; settings are per session.

| Key | Default | Description |
|---|---|---|
| `plume.dandelionUrl` | `http://localhost:8080` | Dandelion instance queries run on. |
| `plume.fetcherThreads` | `10` | Threads used to fetch file metadata (footers, sizes) when resolving read sources. |
| `plume.sql.dialect` | `spark` | SQL dialect of `spark.sql()`: `spark`, or `duckdb` for DuckDB's SQL compiled by Plume directly. |
| `plume.converter.projectionPushdown` | `true` | Read only the columns a query needs. |
| `plume.converter.filterPushdown` | `true` | Push filters into the reader so row groups can be pruned by statistics. |
| `plume.converter.preAggregate` | `true` | Two-phase aggregation: a partial aggregate in the producing stage, then a final one. |
| `plume.converter.optimizeRemoteFetching` | `true` | Optimize how remote data is fetched. |
| `plume.converter.maxSplits` | `1` | Upper limit on the number of output splits. |
| `plume.converter.targetRowsPerSplit` | `1048576` | Rows each split should ideally get. |
| `plume.converter.maxRegionSize` | `0` | Upper limit on the input bytes of a source region (0 = unlimited); overrides `maxSplits`. |
| `plume.converter.coalesceDistance` | `1024` | Largest gap (bytes) between requests that are merged into one. |
| `plume.converter.dynamicFilter` | `true` | Attach runtime dynamic filters to joins. |
| `plume.converter.dynamicFilterMaxMatchFraction` | `0.5` | Attach a dynamic filter only if it's estimated to keep at most this fraction of probe rows. |
| `plume.converter.dynamicFilterSelectivityThreshold` | `0.2` | Otherwise, only if the build side is at most this fraction of the probe side. |
| `plume.converter.dynamicFilterMaxRowgroupCoverage` | `0.5` | Wait for the filter to prune row groups before fetching only if a row group spans at most this fraction of the key range on average. |
| `plume.converter.dynamicFilterMaxValues` | `256` | Most exact distinct build keys a dynamic filter carries (0 = none). |
| `plume.converter.dynamicFilterBloomBitsPerKey` | `10` | Bloom filter bits per build row (0 = no Bloom filter). |
| `plume.converter.dynamicFilterMaxBloomBytes` | `4194304` | Upper limit on a Bloom filter's size. |
| `plume.converter.dynamicFilterMaxChainDepth` | `2` | Longest chain of dynamic filters feeding each other. |

Booleans are `true`/`false` (any case). An invalid value makes queries fail with an error naming the key.



## Building

Requires vcpkg, CMake and a Java runtime (11 or newer). Java runs ANTLR at build time to generate the Spark SQL
parser from Spark's grammar in `core/grammar`; CMake downloads the ANTLR tool at configure time, or set
`-DPLUME_SPARK_ANTLR_JAR=<path>` to an `antlr4-4.13.2-complete.jar` to build offline.
`scripts/fetch_grammar.py` updates that grammar to another Spark version.

Set the vcpkg toolchain file with -DCMAKE_TOOLCHAIN_FILE to build.