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
2. `read_query_from_client` 把数据读进客户端的查询缓冲区，执行其中所有完整的命令，回复追加到客户端的回复缓冲区，并把客户端加入待写队列。和 Redis 一样，客户端读取时借用一块共享的查询缓冲区，输入处理完就归还，所以空闲连接不占缓冲区。
3. `before_sleep` 直接把排队的回复写入 socket。只有 socket 缓冲区写不下时，才注册可写事件，由 `send_reply_to_client` 继续发送，发完后取消注册。
4. `server_cron` 是一个每 100ms 执行一次的时间事件，负责删除过期的 key、检查 save 规则和关闭信号，并把释放的内存归还给操作系统。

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
  db.rs       keyspace 和过期
  value.rs    值类型：小时紧凑编码，变大后转为常规结构
  pack.rs     小集合的紧凑编码（即 Redis 的 listpack）
  rdb.rs      快照
tests/        基于 TCP 的端到端测试
bench.sh      用 redis-benchmark 与 redis-server 对比压测
memory.sh     与 redis-server 对比内存占用
chart.py      根据压测结果绘制图表
```

和 Redis 一样，元素不超过 128 个、每个不超过 64 字节的集合用 *pack*（Redis 的 listpack）存储：所有元素带长度前缀，依次存在一块按实际大小分配的内存里，线性扫描。超过之后永久转换为：

| 类型 | 实现 |
|---|---|
| keyspace、hash | [hashbrown](https://github.com/rust-lang/hashbrown)，使用 foldhash |
| set | [indexmap](https://github.com/indexmap-rs/indexmap) 的 `IndexSet`，`SPOP` 随机取元素为 O(1) |
| 带 TTL 的 key | [indexmap](https://github.com/indexmap-rs/indexmap) 的 `IndexSet`，支持 O(1) 随机抽样 |
| list | `VecDeque` |
| zset | member → score 映射 + `BTreeSet<(score, member)>` |

## 性能

在一台 8 核 Linux 虚拟机上，与官方 **Redis 8.12.0**（源码编译，jemalloc，关闭持久化）对比。两个服务端各绑定 2 个 CPU 核，`redis-benchmark` 以 4 线程运行在另外 4 个核上，50 个连接，10 万个随机 key。吞吐量和延迟都取 2 轮的中位数（rotom 关闭快照），P 为 pipeline 深度，括号内为 rotom 与 Redis 的比值。

### 吞吐量（requests/s，越高越好）

![throughput: rotom vs Redis](asserts/bench-throughput.svg)

<details><summary>表格</summary>

| 命令 | P=1 Redis | P=1 rotom | P=10 Redis | P=10 rotom | P=50 Redis | P=50 rotom |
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

### p99 延迟（ms，越低越好）

![p99 latency: rotom vs Redis](asserts/bench-latency.svg)

<details><summary>表格</summary>

| 命令 | P=1 Redis | P=1 rotom | P=10 Redis | P=10 rotom | P=50 Redis | P=50 rotom |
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

### 内存（加载数据后的 RSS 增量，越低越好）

`memory.sh` 向刚启动的服务端加载相同的数据，测量 RSS 的增量：100 万个字符串，或者 100 万个字段/成员，分布在 10 万个 key（"小"，每个 10 个）或 10 个 key（"大"，每个 10 万个）上。单位是每个元素的字节数：

![memory per element: rotom vs Redis](asserts/memory.svg)

<details><summary>表格</summary>

| 测试 | Redis | rotom | rotom / Redis |
|---|---:|---:|---:|
| 字符串，16 字节值 | 77 | 137 | 1.78x |
| 字符串，100 字节值 | 174 | 232 | 1.34x |
| 字符串，整数值 | 61 | 128 | 2.10x |
| 带 TTL 的字符串 | 111 | 222 | 2.01x |
| hash，小 / 大 | 28 / 53 | 27 / 68 | 0.99x / 1.27x |
| list，小 / 大 | 16 / 10 | 16 / 29 | 1.01x / 2.77x |
| set，小 / 大 | 17 / 38 | 16 / 57 | 0.97x / 1.51x |
| 整数 set，小 | 11 | 16 | 1.48x |
| zset，小 / 大 | 21 / 25 | 27 / 122 | 1.29x / 4.80x |
| 空闲连接 | 6.0 KB | 0.5 KB | 0.08x |

</details>

需要注意：

- rotom 处理每条命令时做的事情比 Redis 少得多：没有延迟统计、命令统计、keyspace 通知、ACL，也没有为主从复制做的处理。
- 字符串比 Redis 多占的内存主要来自 keyspace 哈希表：表刚扩容一倍时负载率最低，100 万个 key 正好处在这个位置。85 万个 key 时，16 字节的字符串只占 Redis 的 1.22 倍，而不是 1.78 倍。大 list 和大 zset 是 Redis 的 3-5 倍：Redis 把 list 分块打包，zset 的 member 由跳表和字典共享。
- 和 Redis 的 listpack 一样，紧凑编码用速度换内存：查找要扫描所有元素。集合约 30 个元素时，rotom 和用哈希表一样快；接近上限（约 100 个元素）时 HGET 和 ZSCORE 慢约 40%，但仍是 Redis 的 1.1-1.2 倍。
- 在共享虚拟机上结果波动较大：部分测试项两个服务端两轮之间都相差可达 40%（运行后可查看 `output/bench-raw.csv`）。P=50 时，rotom 可能已经受限于压测客户端本身。

自己运行：

```bash
./bench.sh                                   # 需要 redis-benchmark 和 redis-server
REDIS_SERVER=/path/to/redis-server ROUNDS=5 ./bench.sh
./memory.sh                                  # 仅 linux，还需要 python3
python3 chart.py                             # 根据 output/*.csv 重新绘制图表
```
