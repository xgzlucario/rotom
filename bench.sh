#!/usr/bin/env bash
# Benchmarks rotom against redis-server with redis-benchmark.
#
#   ./bench.sh
#   REDIS_SERVER=~/redis/src/redis-server ROUNDS=5 PIPELINES="1 16" ./bench.sh
#
# Both servers run with persistence off, redis on port 16380 and rotom on
# 16381, pinned to separate cores from the client (linux). Each round runs
# every test on both servers in turn; the reported rps and p99 are the
# medians over the rounds. Each test sends REQUESTS * min(pipeline, 50)
# requests. Results are written to output/bench.csv, and drawn as the
# README's charts in asserts/ by chart.py (if python3 is installed).
set -euo pipefail

cd "$(dirname "$0")"
COMMANDS=${COMMANDS:-set,get,incr,lpush,rpush,hset,sadd,zadd}
PIPELINES=${PIPELINES:-1 10 50}
REQUESTS=${REQUESTS:-300000}
ROUNDS=${ROUNDS:-3}
CLIENTS=${CLIENTS:-50}
KEYSPACE=${KEYSPACE:-100000}
THREADS=${THREADS:-4}
REDIS_SERVER=${REDIS_SERVER:-redis-server}
REDIS_PORT=16380
ROTOM_PORT=16381
# CPU pinning (taskset): servers and the client never share cores.
REDIS_CPUS=${REDIS_CPUS:-0,1}
ROTOM_CPUS=${ROTOM_CPUS:-2,3}
BENCH_CPUS=${BENCH_CPUS:-4-7}

# Only called in subshells (`&` or a pipeline): exec makes the job pid the
# process itself, so the EXIT trap can kill it.
pin() { # cpus cmd...
    local cpus=$1; shift
    if command -v taskset >/dev/null && [ -n "$cpus" ]; then exec taskset -c "$cpus" "$@"; else exec "$@"; fi
}

command -v redis-benchmark >/dev/null || { echo "redis-benchmark not found (install redis)"; exit 1; }
command -v "$REDIS_SERVER" >/dev/null || { echo "$REDIS_SERVER not found (set REDIS_SERVER)"; exit 1; }

tmp=$(mktemp -d)
trap 'kill $(jobs -p) 2>/dev/null || true; rm -rf "$tmp"' EXIT

cargo build --release -q
pin "$ROTOM_CPUS" ./target/release/rotom --port "$ROTOM_PORT" --save "" >/dev/null 2>&1 &
pin "$REDIS_CPUS" "$REDIS_SERVER" --port "$REDIS_PORT" --save "" --appendonly no \
    --dir "$tmp" >/dev/null 2>&1 &
for port in $REDIS_PORT $ROTOM_PORT; do
    for _ in $(seq 50); do redis-benchmark -p "$port" -n 1 -t ping -q >/dev/null 2>&1 && break; sleep 0.1; done
done
redis_version=$(redis-cli -p $REDIS_PORT info server | tr -d '\r' | awk -F: '$1=="redis_version"{print $2}')
echo "redis $redis_version vs rotom, $ROUNDS rounds"

bench() { # name port pipeline -> lines "name,pipeline,test,rps,p99"
    # Scale requests with the pipeline: redis-benchmark's clock is coarse,
    # so a test must run for seconds to give a meaningful rate.
    local n=$((REQUESTS * ($3 < 50 ? $3 : 50)))
    redis-cli -p "$2" flushdb >/dev/null
    pin "$BENCH_CPUS" redis-benchmark -p "$2" -P "$3" -n "$n" -c "$CLIENTS" -r "$KEYSPACE" \
        --threads "$THREADS" -t "$COMMANDS" --csv \
        | tail -n +2 | tr -d '"' | awk -F, -v s="$1" -v p="$3" '{print s","p","$1","$2","$7}'
}

for round in $(seq "$ROUNDS"); do
    for p in $PIPELINES; do
        echo "round $round, pipeline $p ..."
        bench redis $REDIS_PORT "$p" >> "$tmp/raw.csv"
        bench rotom $ROTOM_PORT "$p" >> "$tmp/raw.csv"
    done
done

mkdir -p output
out=output/bench.csv
cp "$tmp/raw.csv" output/bench-raw.csv
# medians per (server, pipeline, test), then one row per (pipeline, test)
sort -t, -k1,1 -k2,2n -k3,3 "$tmp/raw.csv" | awk -F, '
    function median(a, n,   i, j, t) {
        for (i = 2; i <= n; i++) for (j = i; j > 1 && a[j-1] > a[j]; j--) { t = a[j]; a[j] = a[j-1]; a[j-1] = t }
        return n % 2 ? a[(n+1)/2] : (a[n/2] + a[n/2+1]) / 2
    }
    function flush() { if (key != "") { print key "," median(rps, n) "," median(p99, n) } }
    { k = $1 "," $2 "," $3; if (k != key) { flush(); key = k; n = 0 } n++; rps[n] = $4 + 0; p99[n] = $5 + 0 }
    END { flush() }' > "$tmp/median.csv"
{
    echo "pipeline,command,redis_rps,rotom_rps,rotom/redis,redis_p99_ms,rotom_p99_ms"
    join -t, <(awk -F, '$1=="redis"{print $2":"$3","$4","$5}' "$tmp/median.csv" | sort) \
             <(awk -F, '$1=="rotom"{print $2":"$3","$4","$5}' "$tmp/median.csv" | sort) |
        awk -F, '{split($1, k, ":"); printf "%s,%s,%.0f,%.0f,%.2f,%.3f,%.3f\n", k[1], k[2], $2, $4, $4/$2, $3, $5}' |
        sort -t, -k1,1n -k2,2
} > "$out"

column -t -s, "$out"
echo "saved to $out (raw runs in output/bench-raw.csv)"
if command -v python3 >/dev/null; then REDIS_VERSION=$redis_version python3 chart.py; fi
