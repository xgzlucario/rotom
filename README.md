# Rotom

[![tests](https://github.com/xgzlucario/rotom/actions/workflows/rotom.yml/badge.svg)](https://github.com/xgzlucario/rotom/actions/workflows/rotom.yml)

English | [中文](README_CN.md)

Rotom is a tiny Redis server written in Rust: as fast as possible, small enough to read in an afternoon, and running on Linux, macOS and Windows.

## Features

- Redis-style single-threaded event loop on [mio](https://github.com/tokio-rs/mio): epoll on Linux, kqueue on macOS/BSD, IOCP on Windows.
- RESP2 protocol, multibulk and inline: works with any Redis client and with `redis-cli`.
- Zero-copy request parsing; replies are written into reusable per-client buffers.
- Strings, lists, hashes, sets and sorted sets.
- A ~700 KB binary with five dependencies, plus libc on Unix (statically linked in the Docker image).

## Quick start

```bash
cargo run --release -- --port 6379
redis-cli -p 6379 ping
```

or with Docker:

```bash
docker build -t rotom . && docker run --rm -p 6379:6379 rotom
```

## Commands

| Type | Commands |
|---|---|
| keys | `DEL` `EXISTS` `TYPE` `DBSIZE` `FLUSHDB` |
| expire | `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `[NX\|XX\|GT\|LT]` `TTL` `PTTL` `EXPIRETIME` `PEXPIRETIME` `PERSIST` |
| string | `GET` `SET [NX\|XX] [GET] [EX\|PX\|EXAT\|PXAT\|KEEPTTL]` `SETEX` `PSETEX` `INCR` |
| list | `LPUSH` `RPUSH` `LPOP` `RPOP` `LLEN` `LRANGE` |
| hash | `HSET` `HGET` `HDEL` `HGETALL` |
| set | `SADD` `SREM` `SPOP` `SCARD` `SMEMBERS` |
| zset | `ZADD` `ZREM` `ZSCORE` `ZCARD` `ZRANGE ... [WITHSCORES]` |
| server | `PING` `ECHO` `CONFIG GET` |

Not supported yet: persistence, `SCAN`, and options of the collection commands such as `ZADD NX`.

## How it works

![img](asserts/aeloop.png)

`src/ae.rs` is a port of redis' `ae.c` event library on mio. One thread serves every client:

- **File events**: `create_file_event(socket, mask, handler)` / `delete_file_event` register a handler for the `READABLE` and/or `WRITABLE` events of a socket.
- **Time events**: `create_time_event(delay, handler)`; the handler returns the delay until its next run, or `None` to be removed (redis' `AE_NOMORE`).
- **`process_events`**: call `before_sleep`, poll until the nearest time event, run the fired file events, then the time events that are due.

`src/server.rs` drives it the way redis' `server.c` and `networking.c` do:

1. `accept_handler` accepts connections and registers `read_query_from_client` for their readable events.
2. `read_query_from_client` reads into the client's query buffer and executes every complete command in it. Replies are appended to the client's reply buffer, and the client is queued.
3. `before_sleep` writes the queued replies to the sockets directly. Only a reply that does not fit into the socket buffer registers a writable event, handled by `send_reply_to_client` and removed once the reply is sent.
4. `server_cron`, a time event every 100 ms, deletes expired keys.

mio is edge triggered, so a socket must be drained. A read shorter than the buffer already means that, saving the extra `read` that would return `WouldBlock`. A client is read at most 16 times per event; one with more input is served again in the next iteration (with `dont_wait`, redis' `AE_DONT_WAIT`), so a deep pipeline cannot starve other clients.

Expire times live inline in each key's entry, so a key without a TTL costs nothing extra to look up. Expired keys are removed when accessed, and by redis' active expire cycle: sample 20 keys with a TTL, delete the expired ones, repeat while more than 25% had expired, for at most 25 ms per cron.

## Code layout

```
src/
  main.rs     flags and startup (mimalloc as the global allocator)
  ae.rs       event loop: file events, time events (redis' ae.c)
  server.rs   accept, read/execute/reply, cron (redis' networking.c)
  resp.rs     RESP parser and reply writer
  cmd.rs      command table and handlers
  db.rs       keyspace and value types
tests/        end-to-end tests over TCP
bench.sh      redis-benchmark against redis-server
```

| Type | Representation |
|---|---|
| keyspace, hash, set | [hashbrown](https://github.com/rust-lang/hashbrown) with foldhash |
| keys with a TTL | [indexmap](https://github.com/indexmap-rs/indexmap) `IndexSet`, for O(1) random sampling |
| list | `VecDeque` |
| zset | member → score map + `BTreeSet<(score, member)>` |

## Benchmark

rotom vs the official **Redis 8.12.0** (built from source, jemalloc, persistence off) on an 8-core Linux VM: each server pinned to 2 cores, `redis-benchmark` with 4 threads on the other 4 cores, 50 clients, 100k random keys. Throughput is the mean of 2 rounds; P is the pipeline depth.

| Command | P=1 redis | P=1 rotom | P=10 redis | P=10 rotom | P=50 redis | P=50 rotom |
|---|---:|---:|---:|---:|---:|---:|
| SET | 68k | 86k (1.26x) | 533k | 733k (1.37x) | 1.41M | 2.66M (1.88x) |
| GET | 74k | 87k (1.18x) | 563k | 664k (1.18x) | 1.74M | 2.78M (1.60x) |
| INCR | 70k | 85k (1.22x) | 581k | 737k (1.27x) | 1.60M | 2.22M (1.39x) |
| LPUSH | 79k | 85k (1.08x) | 610k | 889k (1.46x) | 1.48M | 3.08M (2.08x) |
| RPUSH | 75k | 89k (1.18x) | 634k | 862k (1.36x) | 1.63M | 3.07M (1.88x) |
| HSET | 80k | 91k (1.14x) | 556k | 641k (1.15x) | 1.36M | 2.37M (1.75x) |
| SADD | 76k | 87k (1.15x) | 586k | 792k (1.35x) | 1.58M | 2.75M (1.74x) |
| ZADD | 76k | 78k (1.02x) | 421k | 459k (1.09x) | 757k | 1.35M (1.79x) |

p99 latency was lower in every test: 0.7–0.9 ms vs 1.2–1.4 ms at P=1, and 1.1–2.9 ms vs 2.4–5.0 ms at P=50.

Keep in mind:

- rotom does much less per command than Redis: no latency tracking, command stats, keyspace notifications, ACLs or replication hooks.
- rotom trades memory for speed: Redis keeps small collections in compact listpacks, rotom uses plain hash tables, deques and B-trees. Memory usage was not compared.
- Results are noisy on a shared VM: rotom's two rounds differed by more than 35% in some tests (see `output/bench-raw.csv` after a run). At P=50, rotom may be limited by the benchmark client.

Run it yourself:

```bash
./bench.sh                                   # needs redis-benchmark and redis-server
REDIS_SERVER=/path/to/redis-server ROUNDS=5 ./bench.sh
```
