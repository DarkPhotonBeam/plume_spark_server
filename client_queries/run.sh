#!/usr/bin/env bash

plume_host="${PLUME_SERVER_HOST:-sc://localhost:15003}"
spark_host="${SPARK_SERVER_HOST:-sc://localhost:15002}"

plume_src_prefix="${PLUME_SRC_PREFIX:-http://localhost:8000/}"
spark_src_prefix="${SPARK_SRC_PREFIX:-/home/dan/dev/empty/examples/parquet-test-data/data/}"

[[ "$#" -gt 0 ]] || {
	printf 'Usage: %s <script> [src] [target:(spark|plume)]\n' "$0"
	printf '  <script> is a path, or a name in queries/ (e.g. limit_001 or limit_001.py)\n'
	exit 1
}

here="$(cd "$(dirname "$0")" && pwd)"
# Query scripts live in queries/ but import common.py from this directory.
export PYTHONPATH="$here${PYTHONPATH:+:$PYTHONPATH}"

script="$1"
if [[ ! -f "$script" ]]; then
	if [[ -f "$here/queries/$script" ]]; then
		script="$here/queries/$script"
	elif [[ -f "$here/queries/$script.py" ]]; then
		script="$here/queries/$script.py"
	fi
fi

target="${3:-plume}"
src="${2:-small.parquet}"

if [[ "$target" == "spark" ]]; then
	printf 'Running %s with spark backend and src %s\n' "$script" "$spark_src_prefix$src"
	PLUME_REMOTE="$spark_host" uv run --project "$here" "$script" "$spark_src_prefix$src"
else
	printf 'Running %s with plume backend and src %s\n' "$script" "$plume_src_prefix$src"
	PLUME_REMOTE="$plume_host" uv run --project "$here" "$script" "$plume_src_prefix$src"
fi
