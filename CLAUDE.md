# CLAUDE.md

rotom is a small Redis server in Rust. Its goals: as fast as possible, small enough to read in an afternoon, Linux and macOS only (Windows is deliberately unsupported). The README covers features, design and benchmarks; this file covers how to work on it.

## Commands

```bash
cargo fmt --check && cargo clippy --all-targets -- -D warnings   # CI fails on any warning
cargo test --release            # what CI runs; release because some tests are timing-bound
cargo +1.88 check --all-targets # MSRV (rust-version in Cargo.toml), also checked by CI
cargo run --release -- --port 6379 --save ""   # --save "" or it writes dump.rdb to the cwd
./bench.sh                      # vs redis-server; needs redis-benchmark, see the header
python3 chart.py                # redraws asserts/*.svg (README charts) from output/*.csv
```

CI runs on ubuntu-latest and macos-latest. Code must build and pass on both.

## Layout

- `src/ae.rs`: port of redis' `ae.c` on mio. File events, time events, `before_sleep`, `dont_wait`. Handlers are `fn` pointers over the state, not closures.
- `src/server.rs`: the redis `networking.c` part. Accept, read, execute, reply, flow control, cron, signals. Function names follow redis (`read_query_from_client`, `before_sleep`, `server_cron`, ...); keep them that way.
- `src/cmd/`: `mod.rs` holds the command table (`commands!` macro), dispatch and shared helpers. Then one file per type (`string`, `list`, `hash`, `set`, `zset`, `keys`) plus `server` for connection/server commands. Tests live in `cmd/tests.rs`.
- `src/db.rs`: keyspace and expiration (inline `expire_at`, `volatile` IndexSet for sampling).
- `src/value.rs`: the value types. Each collection is an enum: a `Pack` while small, the regular structure (hash table, deque, B-tree) past redis' listpack limits (128 elements, 64 bytes each). It converts one way only. `src/pack.rs` is the listpack: u8-length-prefixed entries in one exactly sized buffer, scanned linearly.
- `src/rdb.rs`: snapshot format, encoding and decoding, `Snapshots` bookkeeping. `src/config.rs`: command line options.
- `tests/server.rs`: end-to-end over TCP, including tests that spawn the real binary (`CARGO_BIN_EXE_rotom`).

## Adding a command

1. Write the handler in the right `cmd/*.rs` file. Use `fn(&mut Db, Args, &mut Writer)` when it only needs the keyspace, and `fn(&mut Ctx, ...)` when it needs the client session or server state.
2. Register it in `commands!` with its redis arity (it counts the command name; `-N` means at least N) and `w` if it can modify data. `w` drives the snapshot dirty counter: a command counts as a change only if it did not reply with an error.
3. Match redis exactly: reply types, error strings (copy them from redis), and edge cases such as deleting a container when it becomes empty, or TTL handling. Tests assert raw RESP replies.
4. Add tests in `cmd/tests.rs`, and add the command to the table in both README.md and README_CN.md.

## Invariants and gotchas

- All keyspace access goes through `Db` methods; `map` is private so that lazy expiry cannot be bypassed. A key is in `volatile` if and only if its `expire_at != 0`. The `check()` helper in the db tests verifies this; keep it passing.
- Collection commands use the methods in `value.rs`, never the representation. A new method must handle both the pack and the regular form, and convert on insert when an element is too long or the pack is full. Extend the `model` test, which checks every type against a std collection across the conversion.
- mio is edge triggered. A handler must drain its socket, or re-queue the client (`pending_reads` + `dont_wait`), otherwise the client stalls forever. A short read is treated as drained.
- Flow control: a client with more than `REPLY_PAUSE_LIMIT` of unsent output is paused. It is neither read nor executed until `write_to_client` drains it and re-queues it. Any new read path must respect `paused`.
- Snapshots are on by default (redis' save rules). Tests must build their config with `save: vec![]` or use a temp dir; never write `dump.rdb` into the repo.
- Signal handlers only set `SHUTDOWN_SIGNAL`; the cron does the work. Keep handlers async-signal-safe.
- The snapshot format is rotom's own, not redis RDB. Changing it means bumping `VERSION` in `rdb.rs`.
- On macOS, `accept` failing with EMFILE makes the kernel reset the queued connections, so the fd-exhaustion test is Linux only.

## Performance work

- Measure before and after, A/B on the same machine with pinned cores (see `bench.sh`). Run several rounds: on a shared VM the same binary varies by ±30% between rounds, so a single run proves nothing. For a data structure change, a focused microbenchmark of that structure is more reliable than redis-benchmark.
- The hot path is `read_from_client`, then `resp::read_command`, then `cmd::execute`, then the handler, then `Writer`. Avoid allocating or formatting on it.
- Prefer a well-maintained crate over hand-rolled code unless the crate is measurably slower. Keep the dependency list short; each new one needs a reason.

## Remote testing

- When syncing to a Linux box with `rsync -a`, the files keep their local modification times. If a source file was edited on the remote and then restored, cargo can reuse a stale build. `touch` the sources (or `cargo clean`) before trusting results there.
- Don't use `pkill -f <pattern>` over ssh when the pattern also appears in the remote command line: it kills its own shell. Use `pkill -f '[r]otom ...'`.
