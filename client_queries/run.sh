#!/usr/bin/env bash

plume_host="${PLUME_SERVER_HOST:-sc://localhost:15003}"
spark_host="${SPARK_SERVER_HOST:-sc://localhost:15002}"

plume_src_prefix="${PLUME_SRC_PREFIX:-http://localhost:8000/}"
spark_src_prefix="${SPARK_SRC_PREFIX:-/home/dan/dev/empty/examples/parquet-test-data/data/}"

[[ "$#" -gt 0 ]] || {
	printf 'Usage: %s <script> [src] [target:(spark|plume)]\n' "$0"
	exit 1
}

target="${3:-plume}"
src="${2:-small.parquet}"

if [[ "$target" == "spark" ]]; then
	printf 'Running %s with spark backend and src %s\n' "$1" "$spark_src_prefix$src"
	PLUME_REMOTE="$spark_host" uv run "$1" "$spark_src_prefix$src"
else
	printf 'Running %s with plume backend and src %s\n' "$1" "$plume_src_prefix$src"
	PLUME_REMOTE="$plume_host" uv run "$1" "$plume_src_prefix$src"
fi
