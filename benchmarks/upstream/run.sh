#!/usr/bin/env bash
set -euo pipefail

# Usage: bash benchmarks/upstream/run.sh RESULTS_DIR [UPSTREAM_REV] [HBDB_REV]
# A clean temporary directory holds the pinned trees and Go build cache.
: "${1:?Supply an empty results directory}"
mkdir -p "$1"
results=$(cd "$1" && pwd)
if [[ -n "$(ls -A "$results")" ]]; then
    printf 'Results directory must be empty: %s\n' "$results" >&2
    exit 2
fi
suite=$(cd "$(dirname "$0")" && pwd)
upstream=${2:-fbd8d2eefad8be8757249767255faf989945b599}
hbdb=${3:-7c5822bd6b90cb0b60acd21f5f04e6ee9d676098}
work=$(mktemp -d)
trap 'cd / && rm -r -- "$work"' EXIT
export CGO_ENABLED=0 GOMAXPROCS=4 GOTOOLCHAIN=go1.25.5 GOCACHE="$work/go-cache"
export TMPDIR="$work"
export GOFLAGS=
{
    date -u +%FT%TZ
    uname -smr
    go version
    printf 'GOMAXPROCS=%s CGO_ENABLED=%s\n' "$GOMAXPROCS" "$CGO_ENABLED"
    if command -v lscpu >/dev/null; then lscpu; fi
    if command -v findmnt >/dev/null; then findmnt -T "$work" -no SOURCE,FSTYPE; fi
    if command -v lsblk >/dev/null; then lsblk -d -e 7 -o NAME,ROTA,MODEL; fi
} > "$results/environment.txt"

build() {
    local name=$1 url=$2 revision=$3
    local tree="$work/$name"
    git init -q "$tree"
    git -C "$tree" fetch -q --depth=1 "$url" "$revision"
    git -C "$tree" checkout -q --detach FETCH_HEAD
    git -C "$tree" rev-parse HEAD | tee "$results/$name.sha"
    mkdir -p "$tree/benchmarks/upstream"
    local module
    module=$(cd "$tree" && go list -m)
    sed "s|\"github\.com/orneryd/hbdb|\"$module|g" "$suite/workloads_test.go" \
        > "$tree/benchmarks/upstream/workloads_test.go"
    (cd "$tree" && go test -c -o "$results/$name.test" ./benchmarks/upstream)
}

build badger https://github.com/dgraph-io/badger.git "$upstream"
build hbdb https://github.com/orneryd/hbdb.git "$hbdb"
for sample in 1 2 3 4 5; do
    order=(badger hbdb)
    if (( sample % 2 == 0 )); then order=(hbdb badger); fi
    for engine in "${order[@]}"; do
        binary="$results/$engine.test"
        (
            "$binary" -test.run '^$' -test.bench '^BenchmarkAdoption(Read|Range)$' -test.benchmem -test.benchtime=250ms
            "$binary" -test.run '^$' -test.bench '^BenchmarkAdoptionSyncWrite$' -test.benchmem -test.benchtime=1000x
            "$binary" -test.run '^$' -test.bench '^BenchmarkAdoptionDropPrefix$' -test.benchmem -test.benchtime=5x
        ) | tee "$results/$engine-$sample.txt"
    done
done

for engine in badger hbdb; do
    for workload in Read Range SyncWrite DropPrefix; do
        duration=250ms
        case "$workload" in
            SyncWrite) duration=1000x ;;
            DropPrefix) duration=5x ;;
        esac
        "$results/$engine.test" -test.run '^$' -test.bench "^BenchmarkAdoption${workload}$" \
            -test.benchmem -test.benchtime="$duration" -test.cpuprofile="$results/$engine-$workload.cpu" \
            > "$results/$engine-$workload-profile.txt"
    done
done
