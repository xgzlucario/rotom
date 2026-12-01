# Rotom

[![tests](https://github.com/xgzlucario/rotom/actions/workflows/rotom.yml/badge.svg)](https://github.com/xgzlucario/rotom/actions/workflows/rotom.yml)

English | [中文](README_CN.md)

Rotom is a tiny Redis server written in Rust: as fast as possible, small enough to read in an afternoon, for Linux and macOS.

## Features

- Redis-style single-threaded event loop on [mio](https://github.com/tokio-rs/mio): epoll on Linux, kqueue on macOS/BSD.
- RESP2 protocol, multibulk and inline: works with any Redis client and with `redis-cli`.
- Zero-copy request parsing; replies are written into reusable per-client buffers.
- Strings, lists, hashes, sets and sorted sets, with key expiration.
- Snapshots: `SAVE`, `BGSAVE`, redis-style `save` rules, and a final save on shutdown.
- Flow control: a client that does not read its replies is paused, not buffered without bound.
- A ~800 KB binary with seven small dependencies (statically linked in the Docker image).

## Quick start

```bash
cargo run --release -- --port 6379
redis-cli -p 6379 ping
```

or with Docker, keeping snapshots in a volume:

```bash
docker build -t rotom . && docker run --rm -p 6379:6379 -v rotom-data:/data rotom
```

Options, named after redis.conf:

| Option | Default | |
|---|---|---|
| `--port` | `6379` | |
| `--bind` | `0.0.0.0` | |
| `--dir` | `.` | directory of the snapshot file |
| `--dbfilename` | `dump.rdb` | |
| `--save "<secs> <changes> ..."` | `"3600 1 300 100 60 10000"` | snapshot after `secs` seconds if at least `changes` writes happened; `""` disables |

## Commands

| Type | Commands |
|---|---|
| keys | `DEL` `UNLINK` `EXISTS` `TYPE` `KEYS` `DBSIZE` `FLUSHDB` `FLUSHALL` |
| expire | `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `[NX\|XX\|GT\|LT]` `TTL` `PTTL` `EXPIRETIME` `PEXPIRETIME` `PERSIST` |
| string | `GET` `SET [NX\|XX] [GET] [EX\|PX\|EXAT\|PXAT\|KEEPTTL]` `SETEX` `PSETEX` `MGET` `MSET` `INCR` `INCRBY` `DECR` `DECRBY` `APPEND` `STRLEN` |
| list | `LPUSH` `RPUSH` `LPOP` `RPOP` `LLEN` `LRANGE` |
| hash | `HSET` `HGET` `HDEL` `HGETALL` |
| set | `SADD` `SREM` `SPOP` `SCARD` `SMEMBERS` |
| zset | `ZADD` `ZREM` `ZSCORE` `ZCARD` `ZRANGE ... [WITHSCORES]` |
| connection | `PING` `ECHO` `HELLO` (RESP2) `CLIENT ID\|GETNAME\|SETNAME\|SETINFO` `SELECT 0` `AUTH` |
| server | `INFO` `CONFIG GET` `SAVE` `BGSAVE` `LASTSAVE` `SHUTDOWN [NOSAVE\|SAVE]` |

Not supported yet: the AOF, RESP3, `SCAN`, and options of the collection commands such as `ZADD NX`.

## How it works

![img](asserts/aeloop.png)

`src/ae.rs` is a port of redis' `ae.c` event library on mio. One thread serves every client:

- **File events**: `create_file_event(socket, mask, handler)` / `delete_file_event` register a handler for the `READABLE` and/or `WRITABLE` events of a socket.
- **Time events**: `create_time_event(delay, handler)`; the handler returns the delay until its next run, or `None` to be removed (redis' `AE_NOMORE`).
- **`process_events`**: call `before_sleep`, poll until the nearest time event, run the fired file events, then the time events that are due.

`src/server.rs` drives it the way redis' `server.c` and `networking.c` do:

1. `accept_handler` accepts connections and registers `read_query_from_client` for their readable events.
2. `read_query_from_client` reads into the client's query buffer and executes every complete command in it. Replies are appended to the client's reply buffer, and the client is queued. Like Redis, clients borrow one shared query buffer and give it back once their input is processed, so an idle client holds no buffer.
3. `before_sleep` writes the queued replies to the sockets directly. Only a reply that does not fit into the socket buffer registers a writable event, handled by `send_reply_to_client` and removed once the reply is sent.
4. `server_cron`, a time event every 100 ms, deletes expired keys, checks the save rules and shutdown signals, and returns freed memory to the OS.

mio is edge triggered, so a socket must be drained. A read shorter than the buffer already means that, saving the extra `read` that would return `WouldBlock`. A client is read at most 16 times per event; one with more input is served again in the next iteration (with `dont_wait`, redis' `AE_DONT_WAIT`), so a deep pipeline cannot starve other clients.

Expire times live inline in each key's entry, so a key without a TTL costs nothing extra to look up. Expired keys are removed when accessed, and by redis' active expire cycle: sample 20 keys with a TTL, delete the expired ones, repeat while more than 25% had expired, for at most 25 ms per cron.

## Persistence

rotom saves the whole keyspace to a snapshot file (`--dir`/`--dbfilename`), and loads it at startup:

- `SAVE` writes it synchronously. `BGSAVE`, and the `save` rules checked every 100 ms by the cron, encode the keyspace on the event loop and write the file on a background thread.
- On `SHUTDOWN`, SIGTERM or SIGINT, the server saves a final snapshot when save rules are configured, then exits. If that save fails it keeps running, like redis. A second signal exits at once.
- The file is written to a temporary file, fsynced and renamed, so a crash leaves either the previous snapshot or the new one. It ends with a CRC32 checksum, and a corrupt file stops the server at startup instead of being loaded partially.

The file format is rotom's own, not redis' RDB. Writes since the last snapshot are lost on a crash: there is no AOF yet.

## Code layout

```
src/
  main.rs     startup (mimalloc as the global allocator)
  config.rs   command line options
  ae.rs       event loop: file events, time events (redis' ae.c)
  server.rs   accept, read/execute/reply, flow control, cron (redis' networking.c)
  resp.rs     RESP parser and reply writer
  cmd/        command table and handlers, one file per type
  db.rs       keyspace and expiration
  value.rs    value types: compact while small, regular structures past that
  pack.rs     the compact encoding of small collections (redis' listpack)
  rdb.rs      snapshots
tests/        end-to-end tests over TCP
bench.sh      redis-benchmark against redis-server
memory.sh     memory usage against redis-server
chart.py      draws the benchmark charts from their results
```

Like Redis, a collection with at most 128 elements of at most 64 bytes each is a *pack* (Redis' listpack): its elements, length-prefixed, in one exactly sized allocation, scanned linearly. Past that, it converts for good to:

| Type | Representation |
|---|---|
| keyspace, hash | [hashbrown](https://github.com/rust-lang/hashbrown) with foldhash |
| set | [indexmap](https://github.com/indexmap-rs/indexmap) `IndexSet`, for O(1) random `SPOP` |
| keys with a TTL | [indexmap](https://github.com/indexmap-rs/indexmap) `IndexSet`, for O(1) random sampling |
| list | `VecDeque` |
| zset | member → score map + `BTreeSet<(score, member)>` |

## Benchmark

rotom vs the official **Redis 8.12.0** (built from source, jemalloc, persistence off) on an 8-core Linux VM: each server pinned to 2 cores, `redis-benchmark` with 4 threads on the other 4 cores, 50 clients, 100k random keys. Throughput and latency are the medians of 2 rounds (with rotom's snapshots off); P is the pipeline depth, and the ratios are rotom / Redis.

### Throughput (requests/s, higher is better)

![throughput: rotom vs Redis](asserts/bench-throughput.svg)

<details><summary>Table</summary>

| Command | P=1 Redis | P=1 rotom | P=10 Redis | P=10 rotom | P=50 Redis | P=50 rotom |
|---|---:|---:|---:|---:|---:|---:|
| SET | 65k | 80k (1.24x) | 615k | 857k (1.39x) | 1.28M | 3.08M (2.40x) |
| GET | 77k | 92k (1.19x) | 576k | 690k (1.20x) | 1.58M | 2.57M (1.63x) |
| INCR | 78k | 100k (1.28x) | 576k | 638k (1.11x) | 1.60M | 2.34M (1.46x) |
| LPUSH | 79k | 105k (1.32x) | 606k | 750k (1.24x) | 1.54M | 3.19M (2.08x) |
| RPUSH | 81k | 100k (1.23x) | 585k | 753k (1.29x) | 1.62M | 3.24M (2.00x) |
| HSET | 76k | 96k (1.26x) | 566k | 653k (1.15x) | 1.41M | 2.93M (2.08x) |
| SADD | 79k | 92k (1.16x) | 576k | 638k (1.11x) | 1.56M | 2.79M (1.79x) |
| ZADD | 65k | 89k (1.37x) | 453k | 525k (1.16x) | 763k | 1.36M (1.79x) |

</details>

### p99 latency (ms, lower is better)

![p99 latency: rotom vs Redis](asserts/bench-latency.svg)

<details><summary>Table</summary>

| Command | P=1 Redis | P=1 rotom | P=10 Redis | P=10 rotom | P=50 Redis | P=50 rotom |
|---|---:|---:|---:|---:|---:|---:|
| SET | 1.46 | 0.73 (0.50x) | 1.48 | 0.76 (0.51x) | 3.46 | 1.08 (0.31x) |
| GET | 1.19 | 0.70 (0.59x) | 1.61 | 0.92 (0.57x) | 2.76 | 1.38 (0.50x) |
| INCR | 1.19 | 0.58 (0.49x) | 1.65 | 0.99 (0.60x) | 2.50 | 1.49 (0.60x) |
| LPUSH | 1.23 | 0.58 (0.47x) | 1.61 | 0.81 (0.50x) | 2.66 | 1.02 (0.38x) |
| RPUSH | 1.15 | 0.66 (0.57x) | 1.72 | 0.79 (0.46x) | 2.50 | 1.06 (0.42x) |
| HSET | 1.24 | 0.62 (0.50x) | 1.71 | 1.01 (0.59x) | 2.90 | 1.19 (0.41x) |
| SADD | 1.22 | 0.67 (0.55x) | 1.59 | 1.02 (0.64x) | 2.61 | 1.17 (0.45x) |
| ZADD | 1.42 | 0.68 (0.48x) | 2.02 | 1.38 (0.68x) | 5.01 | 2.78 (0.56x) |

</details>

### Memory (RSS growth after loading, lower is better)

`memory.sh` loads the same data into a fresh server and measures how much its RSS grew: 1M strings, or 1M fields/members spread over 100k keys ("small", 10 each) or 10 keys ("large", 100k each). Bytes per element:

![memory per element: rotom vs Redis](asserts/memory.svg)

<details><summary>Table</summary>

| Test | Redis | rotom | rotom / Redis |
|---|---:|---:|---:|
| string, 16 B value | 77 | 137 | 1.78x |
| string, 100 B value | 174 | 232 | 1.34x |
| string, integer value | 61 | 128 | 2.10x |
| string with a TTL | 111 | 222 | 2.01x |
| hash, small / large | 28 / 53 | 27 / 68 | 0.99x / 1.27x |
| list, small / large | 16 / 10 | 16 / 29 | 1.01x / 2.77x |
| set, small / large | 17 / 38 | 16 / 57 | 0.97x / 1.51x |
| set of integers, small | 11 | 16 | 1.48x |
| zset, small / large | 21 / 25 | 27 / 122 | 1.29x / 4.80x |
| idle connection | 6.0 KB | 0.5 KB | 0.08x |

</details>

Keep in mind:

- rotom does much less per command than Redis: no latency tracking, command stats, keyspace notifications, ACLs or replication hooks.
- Strings cost more than in Redis mostly because of the keyspace table, whose load is lowest right after it doubles, as at 1M keys: with 850k keys the 16 B strings take 1.22x Redis' memory, not 1.78x. Large lists and sorted sets cost 3-5x: Redis packs lists in chunks and shares the member between the skiplist and the dict.
- Like Redis' listpacks, packed collections trade speed for memory: a lookup scans the elements. On collections of ~30 elements rotom is as fast as with hash tables; near the limit (~100 elements) HGET and ZSCORE are ~40% slower, still 1.1-1.2x Redis.
- Results are noisy on a shared VM: both servers' results differed by up to 40% between the two rounds in some tests (see `output/bench-raw.csv` after a run). At P=50, rotom may be limited by the benchmark client.

Run it yourself:

```bash
./bench.sh                                   # needs redis-benchmark and redis-server
REDIS_SERVER=/path/to/redis-server ROUNDS=5 ./bench.sh
./memory.sh                                  # linux, also needs python3
python3 chart.py                             # redraw the charts from output/*.csv
```
