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

Like redis' `ae`, one thread serves every client:

1. A readable socket is read into the client's query buffer, and every complete command in it is executed. Replies are appended to the client's reply buffer.
2. Before polling again, queued replies are written to the sockets directly. Only a reply that does not fit into the socket buffer registers a writable event.
3. Every 100 ms a cron deletes expired keys.

Expire times live inline in each key's entry, so a key without a TTL costs nothing extra to look up. Expired keys are removed when accessed, and by redis' active expire cycle: sample 20 keys with a TTL, delete the expired ones, repeat while more than 25% had expired, for at most 25 ms per cron.

mio is edge triggered, so a socket is read until it is drained. A read shorter than the buffer already means that, saving the extra `read` that would return `WouldBlock`. A client is read at most 16 times per round, so a client with a deep pipeline cannot starve the others.

## Code layout

```
src/
  main.rs     flags and startup (mimalloc as the global allocator)
  server.rs   event loop, clients, read/write paths
  resp.rs     RESP parser and reply writer
  cmd.rs      command table and handlers
  db.rs       keyspace and value types
tests/        end-to-end tests over TCP
bench.sh      redis-benchmark, side by side with redis-server
```

| Type | Representation |
|---|---|
| keyspace, hash, set | [hashbrown](https://github.com/rust-lang/hashbrown) with foldhash |
| keys with a TTL | [indexmap](https://github.com/indexmap-rs/indexmap) `IndexSet`, for O(1) random sampling |
| list | `VecDeque` |
| zset | member → score map + `BTreeSet<(score, member)>` |

## Benchmark

```bash
./bench.sh        # needs redis-benchmark; compares with redis-server if installed
```

The earlier Go version of rotom was benchmarked against this one on an 8-core Linux machine (servers and client pinned to different cores, 50 clients). rotom/Go throughput ratio, single run:

| | P=1 | P=10 | P=50 |
|---|---|---|---|
| SET | 1.09 | 1.38 | 1.79 |
| SADD | 1.34 | 1.11 | 2.00 |
| ZADD | 1.18 | 2.14 | 3.11 |
| GET | 1.20 | 1.00 | 0.95 |

p99 latency was lower in every test: 0.6–0.8 ms vs 1.0–1.5 ms at P=1.
