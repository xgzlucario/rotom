# Rotom

[![tests](https://github.com/xgzlucario/rotom/actions/workflows/rotom.yml/badge.svg)](https://github.com/xgzlucario/rotom/actions/workflows/rotom.yml)

中文 | [English](README.md)

rotom 是一个用 Rust 编写的小型 Redis 服务器：追求极致的性能，代码量小到一个下午就能读完，支持 Linux 和 macOS。

## 特性

- 基于 [mio](https://github.com/tokio-rs/mio) 实现 Redis 风格的单线程事件循环：Linux 上用 epoll，macOS/BSD 上用 kqueue
- 兼容 RESP2 协议（multibulk 和 inline 两种格式），可以用任意 Redis 客户端或 `redis-cli` 连接
- 请求解析零拷贝，回复写入每个客户端可复用的缓冲区
- 支持 String、List、Hash、Set、ZSet，以及 key 过期
- 快照持久化：`SAVE`、`BGSAVE`、Redis 风格的 `save` 规则，以及退出时自动保存
- 流控：不读取回复的客户端会被暂停，而不是无限缓冲回复
- 二进制约 800KB，只有 7 个小依赖（Docker 镜像中为静态链接）

## 快速开始

```bash
cargo run --release -- --port 6379
redis-cli -p 6379 ping
```

或者使用 Docker，快照保存在 volume 中：

```bash
docker build -t rotom . && docker run --rm -p 6379:6379 -v rotom-data:/data rotom
```

启动参数，命名沿用 redis.conf：

| 参数 | 默认值 | |
|---|---|---|
| `--port` | `6379` | |
| `--bind` | `0.0.0.0` | |
| `--dir` | `.` | 快照文件所在目录 |
| `--dbfilename` | `dump.rdb` | |
| `--save "<秒> <修改次数> ..."` | `"3600 1 300 100 60 10000"` | 距上次保存超过指定秒数、且至少有指定次数的写入时，自动保存快照；`""` 表示关闭 |

## 命令

| 类型 | 命令 |
|---|---|
| keys | `DEL` `UNLINK` `EXISTS` `TYPE` `KEYS` `DBSIZE` `FLUSHDB` `FLUSHALL` |
| expire | `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `[NX\|XX\|GT\|LT]` `TTL` `PTTL` `EXPIRETIME` `PEXPIRETIME` `PERSIST` |
| string | `GET` `SET [NX\|XX] [GET] [EX\|PX\|EXAT\|PXAT\|KEEPTTL]` `SETEX` `PSETEX` `MGET` `MSET` `INCR` `INCRBY` `DECR` `DECRBY` `APPEND` `STRLEN` |
| list | `LPUSH` `RPUSH` `LPOP` `RPOP` `LLEN` `LRANGE` |
| hash | `HSET` `HGET` `HDEL` `HGETALL` |
| set | `SADD` `SREM` `SPOP` `SCARD` `SMEMBERS` |
| zset | `ZADD` `ZREM` `ZSCORE` `ZCARD` `ZRANGE ... [WITHSCORES]` |
| connection | `PING` `ECHO` `HELLO`（RESP2）`CLIENT ID\|GETNAME\|SETNAME\|SETINFO` `SELECT 0` `AUTH` |
| server | `INFO` `CONFIG GET` `SAVE` `BGSAVE` `LASTSAVE` `SHUTDOWN [NOSAVE\|SAVE]` |

暂不支持：AOF、RESP3、`SCAN`，以及集合类命令的选项（如 `ZADD NX`）。

## 实现原理

![img](asserts/aeloop.png)

`src/ae.rs` 基于 mio 移植了 Redis 的 `ae.c` 事件库，所有客户端都由一个线程处理：

- **文件事件**：`create_file_event(socket, mask, handler)` / `delete_file_event` 为 socket 的 `READABLE` 和/或 `WRITABLE` 事件注册或删除回调。
- **时间事件**：`create_time_event(delay, handler)`；回调返回下一次执行前的等待时间，返回 `None` 则删除该事件（对应 Redis 的 `AE_NOMORE`）。
- **`process_events`**：先调用 `before_sleep`，再 poll 到最近一个时间事件到期为止，然后处理触发的文件事件，最后执行到期的时间事件。

`src/server.rs` 按照 Redis 的 `server.c` 和 `networking.c` 的方式使用它：

1. `accept_handler` 接受新连接，并为其可读事件注册 `read_query_from_client`。
2. `read_query_from_client` 把数据读进客户端的查询缓冲区，执行其中所有完整的命令，回复追加到客户端的回复缓冲区，并把客户端加入待写队列。
3. `before_sleep` 直接把排队的回复写入 socket。只有 socket 缓冲区写不下时，才注册可写事件，由 `send_reply_to_client` 继续发送，发完后取消注册。
4. `server_cron` 是一个每 100ms 执行一次的时间事件，负责删除过期的 key。

mio 是边缘触发的，所以每次都要把 socket 读空。如果一次读到的数据比缓冲区小，就说明已经读空，可以省掉一次只会返回 `WouldBlock` 的 `read` 调用。每个客户端每次事件最多读 16 次，还有数据的话留到下一轮继续处理（通过 `dont_wait`，对应 Redis 的 `AE_DONT_WAIT`），防止一个 pipeline 很深的客户端拖住其他客户端。

过期时间直接存在每个 key 的条目里，没有设置 TTL 的 key 查找时没有任何额外开销。过期的 key 在被访问时删除，同时按 Redis 的主动过期策略清理：从带 TTL 的 key 中随机抽取 20 个，删除其中已过期的；如果过期的超过 25% 就继续下一轮，每次定时任务最多占用 25ms。

## 持久化

rotom 把整个 keyspace 保存为一个快照文件（`--dir`/`--dbfilename`），启动时自动加载：

- `SAVE` 同步写入。`BGSAVE` 以及定时任务每 100ms 检查一次的 `save` 规则，会在事件循环中编码数据，再由后台线程写文件。
- 收到 `SHUTDOWN`、SIGTERM 或 SIGINT 时，如果配置了 save 规则，会先保存最后一次快照再退出；保存失败则继续运行，和 Redis 一致。再收到一次信号会立即退出。
- 文件先写到临时文件，fsync 后再重命名，崩溃时留下的要么是旧快照，要么是新快照。文件末尾带 CRC32 校验，文件损坏时启动直接报错，不会只加载一部分数据。

文件格式是 rotom 自己的，不是 Redis 的 RDB。暂时没有 AOF，崩溃时会丢失上次快照之后的写入。

## 代码结构

```
src/
  main.rs     启动（全局分配器使用 mimalloc）
  config.rs   命令行参数
  ae.rs       事件循环：文件事件、时间事件（对应 Redis 的 ae.c）
  server.rs   接受连接、读取/执行/回复、流控、定时任务（对应 Redis 的 networking.c）
  resp.rs     RESP 解析和回复写入
  cmd/        命令表和各命令实现，每种类型一个文件
  db.rs       keyspace、过期和值类型
  rdb.rs      快照
tests/        基于 TCP 的端到端测试
bench.sh      用 redis-benchmark 与 redis-server 对比压测
```

| 类型 | 实现 |
|---|---|
| keyspace、hash | [hashbrown](https://github.com/rust-lang/hashbrown)，使用 foldhash |
| set | [indexmap](https://github.com/indexmap-rs/indexmap) 的 `IndexSet`，`SPOP` 随机取元素为 O(1) |
| 带 TTL 的 key | [indexmap](https://github.com/indexmap-rs/indexmap) 的 `IndexSet`，支持 O(1) 随机抽样 |
| list | `VecDeque` |
| zset | member → score 映射 + `BTreeSet<(score, member)>` |

## 性能

在一台 8 核 Linux 虚拟机上，与官方 **Redis 8.12.0**（源码编译，jemalloc，关闭持久化）对比。两个服务端各绑定 2 个 CPU 核，`redis-benchmark` 以 4 线程运行在另外 4 个核上，50 个连接，10 万个随机 key。吞吐量和延迟都取 2 轮的平均值，P 为 pipeline 深度，括号内为 rotom 与 Redis 的比值。

### 吞吐量（requests/s，越高越好）

| 命令 | P=1 Redis | P=1 rotom | P=10 Redis | P=10 rotom | P=50 Redis | P=50 rotom |
|---|---:|---:|---:|---:|---:|---:|
| SET | 68k | 86k (1.26x) | 533k | 733k (1.37x) | 1.41M | 2.66M (1.88x) |
| GET | 74k | 87k (1.18x) | 563k | 664k (1.18x) | 1.74M | 2.78M (1.60x) |
| INCR | 70k | 85k (1.22x) | 581k | 737k (1.27x) | 1.60M | 2.22M (1.39x) |
| LPUSH | 79k | 85k (1.08x) | 610k | 889k (1.46x) | 1.48M | 3.08M (2.08x) |
| RPUSH | 75k | 89k (1.18x) | 634k | 862k (1.36x) | 1.63M | 3.07M (1.88x) |
| HSET | 80k | 91k (1.14x) | 556k | 641k (1.15x) | 1.36M | 2.37M (1.75x) |
| SADD | 76k | 87k (1.15x) | 586k | 792k (1.35x) | 1.58M | 2.75M (1.74x) |
| ZADD | 76k | 78k (1.02x) | 421k | 459k (1.09x) | 757k | 1.35M (1.79x) |

### p99 延迟（ms，越低越好）

| 命令 | P=1 Redis | P=1 rotom | P=10 Redis | P=10 rotom | P=50 Redis | P=50 rotom |
|---|---:|---:|---:|---:|---:|---:|
| SET | 1.44 | 0.91 (0.63x) | 1.77 | 0.95 (0.54x) | 2.97 | 1.34 (0.45x) |
| GET | 1.31 | 0.79 (0.60x) | 1.71 | 1.19 (0.70x) | 2.40 | 1.31 (0.55x) |
| INCR | 1.40 | 0.74 (0.53x) | 1.67 | 0.97 (0.58x) | 2.56 | 1.88 (0.73x) |
| LPUSH | 1.23 | 0.75 (0.61x) | 1.56 | 0.69 (0.44x) | 2.77 | 1.10 (0.40x) |
| RPUSH | 1.34 | 0.72 (0.54x) | 1.53 | 0.74 (0.49x) | 2.55 | 1.07 (0.42x) |
| HSET | 1.22 | 0.78 (0.64x) | 1.71 | 1.09 (0.64x) | 3.20 | 1.55 (0.49x) |
| SADD | 1.27 | 0.77 (0.60x) | 1.65 | 0.83 (0.50x) | 2.66 | 1.30 (0.49x) |
| ZADD | 1.25 | 0.84 (0.67x) | 2.29 | 1.58 (0.69x) | 5.03 | 2.92 (0.58x) |

需要注意：

- rotom 处理每条命令时做的事情比 Redis 少得多：没有延迟统计、命令统计、keyspace 通知、ACL，也没有为主从复制做的处理。
- rotom 用内存换速度：Redis 用紧凑的 listpack 存小集合，rotom 直接用哈希表、双端队列和 B 树。本次没有对比内存占用。
- 在共享虚拟机上结果波动较大：部分测试项 rotom 两轮之间相差超过 35%（运行后可查看 `output/bench-raw.csv`）。P=50 时，rotom 可能已经受限于压测客户端本身。

自己运行：

```bash
./bench.sh                                   # 需要 redis-benchmark 和 redis-server
REDIS_SERVER=/path/to/redis-server ROUNDS=5 ./bench.sh
```
