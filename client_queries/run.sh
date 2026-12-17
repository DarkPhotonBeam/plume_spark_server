#!/usr/bin/env bash

plume_host="${PLUME_SERVER_HOST:-sc://localhost:15003}"
spark_host="${SPARK_SERVER_HOST:-sc://localhost:15002}"

[[ "$#" -gt 0 ]] || {
	printf 'Usage: %s <script> [target:(spark|plume)]\n' "$0"
	printf '  <script> is a path, or a name in queries/ (e.g. limit_001 or limit_001.py)\n'
	printf '  Queries name their data via common.tpch("table") or common.fixture("file"); the plume\n'
	printf '  target reads it from the data-client of plume-experiments (see the README).\n'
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
	remote="$spark_host"
else
	remote="$plume_host"
fi

printf 'Running %s with %s backend\n' "$script" "$target"
PLUME_TARGET="$target" PLUME_REMOTE="$remote" uv run --project "$here" "$script"
