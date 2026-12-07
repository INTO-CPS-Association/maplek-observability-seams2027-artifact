#!/usr/bin/env bash
# Run inside the artifact image or on a prepared host. Results are retained.
set -u
cd "$(dirname "$0")" || exit 1
root=$PWD
out=$(mktemp -d "${TMPDIR:-/tmp}/seams-verify.XXXXXXXX") || exit 1
printf 'Verification evidence: %s\n' "$out"
export PYTHONPATH="$root/framework/rpio:$root/case-study:$root/case-study/tests${PYTHONPATH:+:$PYTHONPATH}"
./artifact analyse >"$out/analyse.log" 2>&1; echo "$?" >"$out/analyse.exit"
python3 -m pytest "$root/case-study/tests" -q -p no:cacheprovider >"$out/pytest.log" 2>&1; echo "$?" >"$out/pytest.exit"
./artifact rq1 --out "$out/rq1" >"$out/rq1.log" 2>&1; echo "$?" >"$out/rq1.exit"
./artifact rq2 --quick --out "$out/rq2" >"$out/rq2.log" 2>&1; echo "$?" >"$out/rq2.exit"
./artifact rq3 --quick --out "$out/rq3" >"$out/rq3.log" 2>&1; echo "$?" >"$out/rq3.exit"
python3 "$root/verify-results.py" "$out"
