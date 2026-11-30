#!/usr/bin/env bash
# Benchmarks rotom with redis-benchmark, side by side with redis-server
# when it is installed.
#
#   ./bench.sh
#   REQUESTS=2000000 PIPELINES="1 16" ./bench.sh
#
# Servers run on ports 16380 (redis) and 16381 (rotom), redis with
# persistence off. Each test runs REQUESTS * min(pipeline, 20) requests.
# Results are written to output/bench.csv.
set -euo pipefail

cd "$(dirname "$0")"
COMMANDS=${COMMANDS:-set,get,incr,lpush,rpush,hset,sadd,zadd}
PIPELINES=${PIPELINES:-1 10 50}
REQUESTS=${REQUESTS:-1000000}
CLIENTS=${CLIENTS:-50}
KEYSPACE=${KEYSPACE:-100000}
THREADS=${THREADS:-4}
REDIS_PORT=16380
ROTOM_PORT=16381
# CPU pinning (linux, taskset): servers and the client never share cores.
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
with_redis=$(command -v redis-server >/dev/null && echo 1 || echo 0)

tmp=$(mktemp -d)
trap 'kill $(jobs -p) 2>/dev/null || true; rm -rf "$tmp"' EXIT

cargo build --release -q
pin "$ROTOM_CPUS" ./target/release/rotom --port "$ROTOM_PORT" >/dev/null 2>&1 &
ports=$ROTOM_PORT
if [ "$with_redis" = 1 ]; then
    pin "$REDIS_CPUS" redis-server --port "$REDIS_PORT" --save "" --appendonly no \
        --dir "$tmp" >/dev/null 2>&1 &
    ports="$REDIS_PORT $ROTOM_PORT"
else
    echo "redis-server not found: benchmarking rotom only"
fi
for port in $ports; do
    for _ in $(seq 50); do redis-benchmark -p "$port" -n 1 -t ping -q >/dev/null 2>&1 && break; sleep 0.1; done
done

bench() { # port pipeline -> lines "test,rps,p99"
    # Scale requests with the pipeline: redis-benchmark's clock is coarse,
    # so a test must run for seconds to give a meaningful rate.
    local n=$((REQUESTS * ($2 < 20 ? $2 : 20)))
    pin "$BENCH_CPUS" redis-benchmark -p "$1" -P "$2" -n "$n" -c "$CLIENTS" -r "$KEYSPACE" \
        --threads "$THREADS" -t "$COMMANDS" --csv \
        | tail -n +2 | tr -d '"' | awk -F, '{print $1","$2","$7}'
}

mkdir -p output
out=output/bench.csv
if [ "$with_redis" = 1 ]; then
    echo "pipeline,command,redis_rps,rotom_rps,rotom/redis,redis_p99_ms,rotom_p99_ms" > "$out"
else
    echo "pipeline,command,rotom_rps,rotom_p99_ms" > "$out"
fi

for p in $PIPELINES; do
    echo "pipeline $p ..."
    for port in $ports; do redis-cli -p "$port" flushdb >/dev/null 2>&1 || true; done
    bench $ROTOM_PORT "$p" > "$tmp/rotom.csv"
    if [ "$with_redis" = 1 ]; then
        bench $REDIS_PORT "$p" > "$tmp/redis.csv"
        join -t, <(sort "$tmp/redis.csv") <(sort "$tmp/rotom.csv") |
            awk -F, -v p="$p" '{printf "%s,%s,%.0f,%.0f,%.2f,%s,%s\n", p, $1, $2, $4, $4/$2, $3, $5}' >> "$out"
    else
        awk -F, -v p="$p" '{printf "%s,%s,%.0f,%s\n", p, $1, $2, $3}' "$tmp/rotom.csv" >> "$out"
    fi
done

column -t -s, "$out"
echo "saved to $out"
