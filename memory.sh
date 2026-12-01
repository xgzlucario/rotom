#!/usr/bin/env bash
# Compares the memory usage of rotom and redis-server.
#
#   ./memory.sh
#   REDIS_SERVER=~/redis/src/redis-server SCALE=2 ./memory.sh
#   TESTS="string hash-small clients" ./memory.sh
#
# Each test starts a fresh server, records its RSS, loads the same data into
# it with `redis-cli --pipe`, and records the RSS again. The reported numbers
# are the RSS growth and the growth per element (a key for strings, a field
# or member for collections). Linux only (reads /proc). Results are written
# to output/memory.csv, and drawn in asserts/memory.svg by chart.py.
set -euo pipefail

cd "$(dirname "$0")"
SCALE=${SCALE:-1} # 1 = 1M elements per test
REDIS_SERVER=${REDIS_SERVER:-redis-server}
CLIENTS=${CLIENTS:-1000}
TESTS=${TESTS:-string string-100 string-int string-ttl hash-small hash-large list-small list-large set-small set-int set-large zset-small zset-large clients}
PORT=16382

[ -r /proc/self/status ] || { echo "needs /proc (linux)"; exit 1; }
command -v redis-cli >/dev/null || { echo "redis-cli not found (install redis)"; exit 1; }
command -v "$REDIS_SERVER" >/dev/null || { echo "$REDIS_SERVER not found (set REDIS_SERVER)"; exit 1; }
command -v python3 >/dev/null || { echo "python3 not found"; exit 1; }

tmp=$(mktemp -d)
pid=
trap '[ -n "$pid" ] && kill $pid 2>/dev/null; kill $(jobs -p) 2>/dev/null || true; rm -rf "$tmp"' EXIT
cargo build --release -q

rss() { awk '/^VmRSS/{print $2 * 1024}' "/proc/$1/status"; }

start() { # server -> sets pid
    if [ "$1" = rotom ]; then
        ./target/release/rotom --port $PORT --save "" >/dev/null 2>&1 &
    else
        "$REDIS_SERVER" --port $PORT --save "" --appendonly no --dir "$tmp" \
            --maxclients $((CLIENTS + 100)) >/dev/null 2>&1 &
    fi
    pid=$!
    for _ in $(seq 50); do redis-cli -p $PORT ping >/dev/null 2>&1 && return; sleep 0.1; done
    echo "$1 did not start"; exit 1
}

stop() { kill "$pid"; wait "$pid" 2>/dev/null || true; pid=; }

# Writes the commands of a test as RESP to stdout, and its element count
# to $tmp/elements.
gen() { # test scale
    python3 - "$1" "$2" "$tmp/elements" <<'EOF'
import sys
test, scale, out = sys.argv[1], float(sys.argv[2]), sys.argv[3]
n = int(1_000_000 * scale)
w = sys.stdout.buffer
def cmd(*args):
    parts = [b"*%d\r\n" % len(args)]
    for a in args:
        a = a if isinstance(a, bytes) else str(a).encode()
        parts.append(b"$%d\r\n%s\r\n" % (len(a), a))
    w.write(b"".join(parts))
def val(i, size):  # deterministic, not compressible to an int
    s = b"v%x-" % i
    return (s * (size // len(s) + 1))[:size]
def coll(kind, keys, per):
    # one command per key, members in batches of 100
    for k in range(keys):
        key = b"%s:%08d" % (kind.encode(), k)
        for b in range(0, per, 100):
            m = range(b, min(b + 100, per))
            if kind == "hash":
                args = [x for j in m for x in (b"field:%d" % j, val(k * per + j, 8))]
                cmd("HSET", key, *args)
            elif kind == "list":
                cmd("RPUSH", key, *[val(k * per + j, 8) for j in m])
            elif kind == "set":
                cmd("SADD", key, *[b"member:%d" % j for j in m])
            elif kind == "setint":
                cmd("SADD", key, *[k * per + j for j in m])
            elif kind == "zset":
                cmd("ZADD", key, *[x for j in m for x in (j * 1.5, b"member:%d" % j)])
    return keys * per
small, large = n // 10, 10
if test == "string":
    for i in range(n): cmd("SET", b"key:%010d" % i, val(i, 16))
elif test == "string-100":
    for i in range(n): cmd("SET", b"key:%010d" % i, val(i, 100))
elif test == "string-int":
    for i in range(n): cmd("SET", b"key:%010d" % i, i)
elif test == "string-ttl":
    for i in range(n): cmd("SET", b"key:%010d" % i, val(i, 16), "EX", 86400)
elif test == "hash-small": n = coll("hash", small, 10)
elif test == "hash-large": n = coll("hash", large, n // large)
elif test == "list-small": n = coll("list", small, 10)
elif test == "list-large": n = coll("list", large, n // large)
elif test == "set-small": n = coll("set", small, 10)
elif test == "set-int": n = coll("setint", small, 10)
elif test == "set-large": n = coll("set", large, n // large)
elif test == "zset-small": n = coll("zset", small, 10)
elif test == "zset-large": n = coll("zset", large, n // large)
else: sys.exit("unknown test " + test)
open(out, "w").write(str(n))
EOF
}

# Holds $CLIENTS idle connections (each sent one PING) until killed.
hold_clients() {
    exec python3 - "$PORT" "$CLIENTS" <<'EOF'
import socket, sys, time
port, n = int(sys.argv[1]), int(sys.argv[2])
socks = []
for _ in range(n):
    s = socket.create_connection(("127.0.0.1", port))
    s.sendall(b"PING\r\n")
    assert s.recv(16) == b"+PONG\r\n"
    socks.append(s)
print("ready", flush=True)
time.sleep(3600)
EOF
}

measure() { # server test -> "rss_before rss_after elements"
    start "$1"
    sleep 0.5
    local before; before=$(rss "$pid")
    if [ "$2" = clients ]; then
        ulimit -n $((CLIENTS + 100)) 2>/dev/null || true
        hold_clients > "$tmp/ready" &
        local holder=$!
        until grep -q ready "$tmp/ready" 2>/dev/null; do sleep 0.1; done
        echo "$CLIENTS" > "$tmp/elements"
        sleep 1
        echo "$before $(rss "$pid") $(cat "$tmp/elements")"
        kill $holder; wait $holder 2>/dev/null || true; rm -f "$tmp/ready"
    else
        gen "$2" "$SCALE" | redis-cli -p $PORT --pipe >"$tmp/pipe.log" 2>&1 ||
            { cat "$tmp/pipe.log"; exit 1; }
        grep -q "errors: 0," "$tmp/pipe.log" || { cat "$tmp/pipe.log"; exit 1; }
        sleep 2 # let redis finish incremental rehashing
        echo "$before $(rss "$pid") $(cat "$tmp/elements")"
    fi
    stop
}

redis_version=$("$REDIS_SERVER" --version | sed -E 's/.*v=([^ ]+).*/\1/')
echo "redis $redis_version vs rotom, RSS growth after loading each test"
mkdir -p output
csv=output/memory.csv
echo "test,elements,redis_bytes,rotom_bytes,redis_per_elem,rotom_per_elem,ratio" > $csv
printf '%-12s %9s %11s %11s %10s %10s %7s\n' test elements redis rotom redis/elem rotom/elem ratio
for t in $TESTS; do
    measure redis "$t" > "$tmp/redis"
    measure rotom "$t" > "$tmp/rotom"
    read -r rb ra n < "$tmp/redis"
    read -r ob oa _ < "$tmp/rotom"
    awk -v t="$t" -v n="$n" -v r=$((ra - rb)) -v o=$((oa - ob)) -v csv=$csv 'BEGIN {
        printf "%s,%d,%d,%d,%.1f,%.1f,%.2f\n", t, n, r, o, r/n, o/n, o/r >> csv
        printf "%-12s %9d %9.1fMB %9.1fMB %10.1f %10.1f %6.2fx\n", t, n, r/1048576, o/1048576, r/n, o/n, o/r
    }'
done
echo "empty server RSS: redis $((rb / 1024))KB, rotom $((ob / 1024))KB; results in $csv"
REDIS_VERSION=$redis_version python3 chart.py
