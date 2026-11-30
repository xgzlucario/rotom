# Rotom

[![tests](https://github.com/xgzlucario/rotom/actions/workflows/rotom.yml/badge.svg)](https://github.com/xgzlucario/rotom/actions/workflows/rotom.yml)

中文 | [English](README.md)

rotom 是一个用 Rust 编写的小型 Redis 服务器：追求极致的性能，代码量小到一个下午就能读完，支持 Linux、macOS 和 Windows。

## 特性

- 基于 [mio](https://github.com/tokio-rs/mio) 实现 Redis 风格的单线程事件循环：Linux 上用 epoll，macOS/BSD 上用 kqueue，Windows 上用 IOCP
- 兼容 RESP2 协议（multibulk 和 inline 两种格式），可以用任意 Redis 客户端或 `redis-cli` 连接
- 请求解析零拷贝，回复写入每个客户端可复用的缓冲区
- 支持 String、List、Hash、Set、ZSet
- 二进制约 700KB，只有 5 个依赖，Unix 上另有 libc（Docker 镜像中为静态链接）

## 快速开始

```bash
cargo run --release -- --port 6379
redis-cli -p 6379 ping
```

或者使用 Docker：

```bash
docker build -t rotom . && docker run --rm -p 6379:6379 rotom
```

## 命令

| 类型 | 命令 |
|---|---|
| keys | `DEL` `EXISTS` `TYPE` `DBSIZE` `FLUSHDB` |
| expire | `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `[NX\|XX\|GT\|LT]` `TTL` `PTTL` `EXPIRETIME` `PEXPIRETIME` `PERSIST` |
| string | `GET` `SET [NX\|XX] [GET] [EX\|PX\|EXAT\|PXAT\|KEEPTTL]` `SETEX` `PSETEX` `INCR` |
| list | `LPUSH` `RPUSH` `LPOP` `RPOP` `LLEN` `LRANGE` |
| hash | `HSET` `HGET` `HDEL` `HGETALL` |
| set | `SADD` `SREM` `SPOP` `SCARD` `SMEMBERS` |
| zset | `ZADD` `ZREM` `ZSCORE` `ZCARD` `ZRANGE ... [WITHSCORES]` |
| server | `PING` `ECHO` `CONFIG GET` |

暂不支持：持久化、`SCAN`，以及集合类命令的选项（如 `ZADD NX`）。

## 实现原理

![img](asserts/aeloop.png)

和 Redis 的 `ae` 一样，所有客户端都由一个线程处理：

1. socket 可读时，把数据读进客户端的查询缓冲区，执行其中所有完整的命令，回复追加到客户端的回复缓冲区。
2. 事件循环再次等待前，直接把排队的回复写入 socket。只有 socket 缓冲区写不下时，才注册可写事件。
3. 每 100ms 执行一次定时任务，删除过期的 key。

过期时间直接存在每个 key 的条目里，没有设置 TTL 的 key 查找时没有任何额外开销。过期的 key 在被访问时删除，同时按 Redis 的主动过期策略清理：从带 TTL 的 key 中随机抽取 20 个，删除其中已过期的；如果过期的超过 25% 就继续下一轮，每次定时任务最多占用 25ms。

mio 是边缘触发的，所以每次都要把 socket 读空。如果一次读到的数据比缓冲区小，就说明已经读空，可以省掉一次只会返回 `WouldBlock` 的 `read` 调用。每个客户端一轮最多读 16 次，防止一个 pipeline 很深的客户端拖住其他客户端。

## 代码结构

```
src/
  main.rs     命令行参数和启动（全局分配器使用 mimalloc）
  server.rs   事件循环、客户端、读写路径
  resp.rs     RESP 解析和回复写入
  cmd.rs      命令表和各命令实现
  db.rs       keyspace 和值类型
tests/        基于 TCP 的端到端测试
bench.sh      用 redis-benchmark 压测，并与 redis-server 对比
```

| 类型 | 实现 |
|---|---|
| keyspace、hash、set | [hashbrown](https://github.com/rust-lang/hashbrown)，使用 foldhash |
| 带 TTL 的 key | [indexmap](https://github.com/indexmap-rs/indexmap) 的 `IndexSet`，支持 O(1) 随机抽样 |
| list | `VecDeque` |
| zset | member → score 映射 + `BTreeSet<(score, member)>` |

## 性能

```bash
./bench.sh        # 需要 redis-benchmark；装了 redis-server 时会一起对比
```

在一台 8 核 Linux 机器上，把当前版本与此前的 Go 版 rotom 做了对比（服务端和压测客户端绑在不同的 CPU 核上，50 个连接）。下表是 rotom 与 Go 版的吞吐量之比，只跑了一轮：

| | P=1 | P=10 | P=50 |
|---|---|---|---|
| SET | 1.09 | 1.38 | 1.79 |
| SADD | 1.34 | 1.11 | 2.00 |
| ZADD | 1.18 | 2.14 | 3.11 |
| GET | 1.20 | 1.00 | 0.95 |

所有测试项的 p99 延迟都更低：P=1 时为 0.6~0.8ms，Go 版为 1.0~1.5ms。
