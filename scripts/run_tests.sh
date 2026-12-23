#!/usr/bin/env bash
# The full test suite, in parallel parts (about a minute; one file takes most of it).
#
# Never names tests/manual/: naming a file bypasses pytest.ini's norecursedirs, and those
# tests call live APIs (on 2026-12-23 that spent TenneT's day quota). Excludes the `manual`
# marker too (live ENTSO-E, can hang). tests/integration/ still calls a few keyless public
# APIs live. Fails if a part fails or if the passes do not add up to what pytest collects.
# Does not check the 20% coverage floor; CI (.github/workflows/test.yml) does.
set -euo pipefail
cd "$(dirname "$(readlink -f "$0")")/.."
unset PYTEST_ADDOPTS   # an inherited -k would shrink both the run and the expected count
PY=venv/bin/python
[ -x "$PY" ] || { echo "no venv: $PY" >&2; exit 1; }
cores=$(nproc)
PARTS=${1:-$(( cores < 12 ? cores : 12 ))}
[[ $PARTS =~ ^[1-9][0-9]?$ ]] || { echo "usage: $0 [number of parts, 1-99]" >&2; exit 2; }

mapfile -t files < <(find tests -name 'test_*.py' -not -path 'tests/manual/*' | sort)
[ "${#files[@]}" -gt 0 ] || { echo "no test files found" >&2; exit 1; }

# "N/M tests collected (K deselected)" or "N tests collected"
expected=$("$PY" -m pytest tests/ --co -q --no-cov -m "not manual" | tail -1 | grep -oE '[0-9]+(/[0-9]+)? tests? collected' | grep -oE '^[0-9]+') \
    || { echo "could not collect the suite" >&2; exit 1; }

out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
pids=()
for ((p = 0; p < PARTS; p++)); do
    part=()
    for ((i = p; i < ${#files[@]}; i += PARTS)); do part+=("${files[$i]}"); done
    [ "${#part[@]}" -gt 0 ] || continue
    "$PY" -m pytest "${part[@]}" -q -o addopts="--strict-markers --tb=short" \
        -p no:cacheprovider -m "not manual" > "$out/$p" 2>&1 &
    pids+=($!)
done

failed=0
for pid in "${pids[@]}"; do
    rc=0; wait "$pid" || rc=$?
    # 5 = every test of the part was deselected; the sum below still covers it
    [ "$rc" -eq 0 ] || [ "$rc" -eq 5 ] || failed=1
done

# passed + skipped + xfailed + xpassed must equal what pytest collects
ran=$(tail -qn 1 "$out"/* | { grep -oE '[0-9]+ (passed|skipped|xfailed|xpassed)' || true; } | awk '{s += $1} END {print s + 0}')
tail -qn 1 "$out"/* | { grep -oE '[0-9]+ (passed|failed|skipped|xfailed|xpassed|errors?)' || true; } | awk '{n[$2] += $1} END {for (k in n) print n[k], k}'
[ "$ran" -eq "$expected" ] || { echo "ran $ran of $expected collected tests" >&2; failed=1; }
if [ "$failed" -eq 0 ]; then
    echo "OK: $ran of $expected tests in ${#pids[@]} parts"
else
    grep -hvE '^[.sxX]+ +\[|^$' "$out"/* || true
fi
exit "$failed"
