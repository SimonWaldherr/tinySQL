#!/usr/bin/env bash
set -euo pipefail

binary=${1:?pass the compiled Go test binary}
output=${2:?pass a results directory}
export BENCH_MARIADB_SOCKET=${BENCH_MARIADB_SOCKET:?set the local MariaDB socket}
export GOMAXPROCS=1

mkdir -p "$output"
"$binary" -test.v -test.run '^TestVersions$' > "$output/versions.txt"
engines=(tinySQL SQLite-C SQLite-modernc MariaDB)
for sample in 1 2 3 4 5; do
    for offset in 0 1 2 3; do
        engine=${engines[$(((sample - 1 + offset) % 4))]}
        capture="$output/$sample-$engine.txt"
        if ! "$binary" -test.run '^$' -test.bench "^BenchmarkFourEngines$/^${engine}$/" \
            -test.benchtime=250ms -test.benchmem > "$capture" 2>&1; then
            cat "$capture" >&2
            exit 1
        fi
        if [[ $(awk '/[[:space:]]ns\/op[[:space:]]/ { n++ } END { print n+0 }' "$capture") != 7 ]]; then
            cat "$capture" >&2
            exit 1
        fi
    done
    echo "Sample $sample of 5 complete"
done
