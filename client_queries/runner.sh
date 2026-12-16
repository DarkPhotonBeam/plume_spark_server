#!/usr/bin/env bash

# Run query scripts on the spark and plume backends and compare the results.
# Usage: ./runner.sh script.py [script.py ...]
#   e.g. ./runner.sh queries/*.py   (bare names like limit_001 also work; see run.sh)
#
# Rows are compared as sets (sorted first), since row order is undefined without orderBy. A query
# whose order is total and part of the result marks itself with a `# compare: ordered` line.
#
# Times shown are query execution only (df.toPandas() in common.emit), not process
# startup. Each query runs once in a fresh client, so small timings are noisy.
set -u
cd "$(dirname "$0")"

[[ $# -gt 0 ]] || { printf 'Usage: %s <script.py>...\n' "$0"; exit 2; }

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

# resolve <script>: its path, as run.sh resolves it (a path, or a name in queries/)
resolve() {
    if [[ -f "$1" ]]; then printf '%s' "$1"
    elif [[ -f "queries/$1" ]]; then printf '%s' "queries/$1"
    else printf '%s' "queries/$1.py"; fi
}

# fmt_time <file>: the time in <file> as "0.123s", or "-" if missing
fmt_time() { [[ -s "$1" ]] && awk '{ printf "%.3fs", $1 }' "$1" || printf -- '-'; }

pass=0
failed=()
spark_total=0
plume_total=0
for script in "$@"; do
    name="$(basename "$script" .py)"
    ok=1
    reason=""
    compare_args=()
    grep -qx '# compare: ordered' "$(resolve "$script")" 2>/dev/null && compare_args+=(--ordered)
    for target in spark plume; do
        out="$tmp/$name.$target"
        if ! PLUME_DUMP="$out.pkl" PLUME_TIMING="$out.time" ./run.sh "$script" "$target" >"$out.log" 2>&1; then
            printf '%s: %s run failed:\n' "$name" "$target"; tail -n 15 "$out.log"; ok=0; reason="$target run failed"
        elif [[ ! -f "$out.pkl" ]]; then
            printf '%s: no %s result saved (does the script call emit()?)\n' "$name" "$target"; ok=0; reason="no result"
        fi
    done
    if (( ok )) && ! uv run compare.py "$tmp/$name.spark.pkl" "$tmp/$name.plume.pkl" "${compare_args[@]}" >"$tmp/$name.diff" 2>&1; then
        printf '%s: results differ:\n' "$name"; cat "$tmp/$name.diff"; ok=0; reason="results differ"
    fi

    st="$tmp/$name.spark.time" pt="$tmp/$name.plume.time"
    # Only sum queries timed on both backends, so the totals compare like with like.
    if [[ -s "$st" && -s "$pt" ]]; then
        spark_total="$(awk -v t="$spark_total" '{ print t + $1 }' "$st")"
        plume_total="$(awk -v t="$plume_total" '{ print t + $1 }' "$pt")"
    fi
    if (( ok )); then status=PASS; pass=$((pass + 1)); else status=FAIL; failed+=("$name"); fi
    printf '%s %-16s spark %8s   plume %8s%s\n' "$status" "$name" "$(fmt_time "$st")" "$(fmt_time "$pt")" \
        "${reason:+   ($reason)}"
done

printf '\n%d passed, %d failed  |  total query time: spark %.3fs, plume %.3fs\n' \
    "$pass" "${#failed[@]}" "$spark_total" "$plume_total"
(( ${#failed[@]} == 0 )) || { printf 'failed: %s\n' "${failed[*]}"; exit 1; }
