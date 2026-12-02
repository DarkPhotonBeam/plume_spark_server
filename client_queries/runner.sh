#!/usr/bin/env bash

# Run query scripts on the spark and plume backends and compare the results.
# Usage: ./runner.sh [-s src.parquet] script.py [script.py ...]
#   e.g. ./runner.sh queries/*.py   (bare names like limit_001 also work; see run.sh)
set -u
cd "$(dirname "$0")"

src="small.parquet"
if [[ "${1:-}" == "-s" ]]; then src="$2"; shift 2; fi
[[ $# -gt 0 ]] || { printf 'Usage: %s [-s src] <script.py>...\n' "$0"; exit 2; }

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

pass=0
failed=()
for script in "$@"; do
    name="$(basename "$script" .py)"
    ok=1
    for target in spark plume; do
        out="$tmp/$name.$target"
        if ! PLUME_DUMP="$out.pkl" ./run.sh "$script" "$src" "$target" >"$out.log" 2>&1; then
            printf 'FAIL %s: %s run failed:\n' "$name" "$target"; tail -n 15 "$out.log"; ok=0
        elif [[ ! -f "$out.pkl" ]]; then
            printf 'FAIL %s: no result saved (does the script call emit()?)\n' "$name"; ok=0
        fi
    done
    if (( ok )) && ! uv run compare.py "$tmp/$name.spark.pkl" "$tmp/$name.plume.pkl" >"$tmp/$name.diff" 2>&1; then
        printf 'FAIL %s: results differ:\n' "$name"; cat "$tmp/$name.diff"; ok=0
    fi
    if (( ok )); then printf 'PASS %s\n' "$name"; pass=$((pass + 1)); else failed+=("$name"); fi
done

printf '\n%d passed, %d failed\n' "$pass" "${#failed[@]}"
(( ${#failed[@]} == 0 )) || { printf 'failed: %s\n' "${failed[*]}"; exit 1; }
