#!/usr/bin/env bash
# Runs the tests many times under the race detector and counts failures.
# Usage: scripts/stress.sh [runs] [test-pattern]
#   scripts/stress.sh 100            # everything, 100 times
#   scripts/stress.sh 50 Election    # only tests matching "Election"
# JOBS=4 runs four at a time; too many starve each other and time out.
set -u
runs=${1:-100}
pattern=${2:-.}
jobs=${JOBS:-1}
mkdir -p .stress
rm -f .stress/*
for pkg in raft kv; do
  go test -race -c -o ".stress/$pkg.test" "./$pkg" || exit 1
done
one() {
  for pkg in raft kv; do
    log=".stress/run-$1-$pkg.log"
    if ".stress/$pkg.test" -test.run "$2" -test.timeout 10m > "$log" 2>&1; then
      rm "$log"
    else
      printf 'F'
      return
    fi
  done
  printf '.'
}
export -f one
seq 1 "$runs" | xargs -P "$jobs" -I{} bash -c 'one {} "$0"' "$pattern" | tee .stress/summary
passed=$(tr -cd . < .stress/summary | wc -c | tr -d ' ')
echo
echo "$passed/$runs passed"
[ "$passed" -eq "$runs" ] || { echo "failed runs are in .stress/"; exit 1; }
