#!/usr/bin/env bash

plume_host="${PLUME_SERVER_HOST:-sc://localhost:15003}"
spark_host="${SPARK_SERVER_HOST:-sc://localhost:15002}"

plume_src_prefix="${PLUME_SRC_PREFIX:-http://localhost:8000/}"
spark_src_prefix="${SPARK_SRC_PREFIX:-/home/dan/dev/empty/examples/parquet-test-data/data/}"

[[ "$#" -gt 0 ]] || {
	printf 'Usage: %s <script> [target:(spark|plume)]\n' "$0"
	printf '  <script> is a path, or a name in queries/ (e.g. limit_001 or limit_001.py)\n'
	printf '  Queries name their data via common.data("file.parquet"); the prefix comes from\n'
	printf '  SPARK_SRC_PREFIX / PLUME_SRC_PREFIX depending on the target.\n'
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

target="${2:-plume}"

if [[ "$target" == "spark" ]]; then
	remote="$spark_host" prefix="$spark_src_prefix"
else
	remote="$plume_host" prefix="$plume_src_prefix"
fi

printf 'Running %s with %s backend and data prefix %s\n' "$script" "$target" "$prefix"
PLUME_TARGET="$target" PLUME_LOCAL_PREFIX="$spark_src_prefix" PLUME_REMOTE="$remote" PLUME_DATA_PREFIX="$prefix" uv run --project "$here" "$script"
