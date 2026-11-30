//! The command table, dispatch, and helpers shared by the handlers.
//!
//! Data commands only see the keyspace (`fn(&mut Db, ...)`); connection and
//! server commands (CLIENT, INFO, SAVE, ...) also see the client session and
//! the server state through `Ctx`.

mod hash;
mod keys;
mod list;
mod server;
mod set;
mod string;
mod zset;

#[cfg(test)]
mod tests;

use crate::db::{Db, Ttl, Value, ZSet, now_ms};
use crate::resp::{Args, Writer};
use crate::server::ServerState;
use hashbrown::HashMap;
use std::collections::VecDeque;

const WRONG_TYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
const NOT_INTEGER: &str = "ERR value is not an integer or out of range";
const NOT_FLOAT: &str = "ERR value is not a valid float";
const OVERFLOW: &str = "ERR increment or decrement would overflow";
const SYNTAX: &str = "ERR syntax error";

/// Per-connection state visible to commands.
#[derive(Debug, Default)]
pub struct Session {
    pub id: u64,
    pub name: Option<Box<[u8]>>,
}

/// Everything a command may touch.
pub struct Ctx<'a> {
    pub db: &'a mut Db,
    pub client: &'a mut Session,
    pub server: &'a mut ServerState,
}

enum Handler {
    Db(fn(&mut Db, Args, &mut Writer)),
    Ctx(fn(&mut Ctx, Args, &mut Writer)),
}

pub struct Command {
    pub name: &'static str,
    handler: Handler,
    /// Counts the command name, like redis; -N means "at least N".
    arity: i32,
    /// May modify the keyspace: counts as a change for the save rules.
    write: bool,
}

/// Looks a command up by case-insensitive name.
pub fn lookup(name: &[u8]) -> Option<&'static Command> {
    let mut buf = [0u8; 16];
    let lower = buf.get_mut(..name.len())?;
    for (d, s) in lower.iter_mut().zip(name) {
        *d = s.to_ascii_lowercase();
    }
    COMMANDS.iter().find(|c| c.name.as_bytes() == lower)
}

/// Runs one command; `args[0]` is the command name. The reply is appended to `w`.
pub fn execute(ctx: &mut Ctx, args: Args, w: &mut Writer) {
    let Some(cmd) = lookup(&args[0]) else {
        let name = String::from_utf8_lossy(&args[0]);
        return w.error(&format!("ERR unknown command '{name}'"));
    };
    let n = args.len() as i32;
    if (cmd.arity >= 0 && n != cmd.arity) || n < -cmd.arity {
        return w.error(&format!(
            "ERR wrong number of arguments for '{}' command",
            cmd.name
        ));
    }
    let mark = w.len();
    match cmd.handler {
        Handler::Db(f) => f(ctx.db, args, w),
        Handler::Ctx(f) => f(ctx, args, w),
    }
    // Counted after running, like redis: INFO does not count itself, and
    // unknown commands or wrong arities are not counted.
    ctx.server.stats.commands += 1;
    // Approximates redis' dirty counter: one per successful write command.
    if cmd.write && !w.is_error_since(mark) {
        ctx.server.snapshots.dirty += 1;
    }
}

macro_rules! commands {
    ($($name:literal => $kind:ident $handler:path, $arity:expr, $flag:ident;)*) => {
        static COMMANDS: &[Command] = &[$(Command {
            name: $name,
            handler: commands!(@handler $kind $handler),
            arity: $arity,
            write: commands!(@write $flag),
        }),*];
    };
    (@handler db $h:path) => { Handler::Db($h) };
    (@handler ctx $h:path) => { Handler::Ctx($h) };
    (@write r) => { false };
    (@write w) => { true };
}

// Most frequently used first: lookup is a linear scan over a short table.
commands! {
    "get" => db string::get, 2, r;
    "set" => db string::set, -3, w;
    "incr" => db string::incr, 2, w;
    "lpush" => db list::lpush, -3, w;
    "rpush" => db list::rpush, -3, w;
    "lpop" => db list::lpop, 2, w;
    "rpop" => db list::rpop, 2, w;
    "hset" => db hash::hset, -4, w;
    "sadd" => db set::sadd, -3, w;
    "zadd" => db zset::zadd, -4, w;
    "spop" => db set::spop, 2, w;
    "mget" => db string::mget, -2, r;
    "mset" => db string::mset, -3, w;
    "ping" => db server::ping, -1, r;
    "del" => db keys::del, -2, w;
    "unlink" => db keys::unlink, -2, w;
    "exists" => db keys::exists, -2, r;
    "type" => db keys::type_, 2, r;
    "keys" => db keys::keys, 2, r;
    "incrby" => db string::incrby, 3, w;
    "decr" => db string::decr, 2, w;
    "decrby" => db string::decrby, 3, w;
    "append" => db string::append, 3, w;
    "strlen" => db string::strlen, 2, r;
    "setex" => db string::setex, 4, w;
    "psetex" => db string::psetex, 4, w;
    "llen" => db list::llen, 2, r;
    "lrange" => db list::lrange, 4, r;
    "hget" => db hash::hget, 3, r;
    "hdel" => db hash::hdel, -3, w;
    "hgetall" => db hash::hgetall, 2, r;
    "srem" => db set::srem, -3, w;
    "scard" => db set::scard, 2, r;
    "smembers" => db set::smembers, 2, r;
    "zrem" => db zset::zrem, -3, w;
    "zscore" => db zset::zscore, 3, r;
    "zcard" => db zset::zcard, 2, r;
    "zrange" => db zset::zrange, -4, r;
    "expire" => db keys::expire, -3, w;
    "pexpire" => db keys::pexpire, -3, w;
    "expireat" => db keys::expireat, -3, w;
    "pexpireat" => db keys::pexpireat, -3, w;
    "ttl" => db keys::ttl, 2, r;
    "pttl" => db keys::pttl, 2, r;
    "expiretime" => db keys::expiretime, 2, r;
    "pexpiretime" => db keys::pexpiretime, 2, r;
    "persist" => db keys::persist, 2, w;
    "echo" => db server::echo, 2, r;
    "dbsize" => db server::dbsize, 1, r;
    "flushdb" => db server::flushdb, -1, w;
    "flushall" => db server::flushdb, -1, w;
    "select" => db server::select, 2, r;
    "hello" => ctx server::hello, -1, r;
    "auth" => ctx server::auth, -2, r;
    "client" => ctx server::client, -2, r;
    "info" => ctx server::info, -1, r;
    "config" => ctx server::config, -2, r;
    "save" => ctx server::save, 1, r;
    "bgsave" => ctx server::bgsave, -1, r;
    "lastsave" => ctx server::lastsave, 1, r;
    "shutdown" => ctx server::shutdown, -1, r;
}

// ---- helpers ----

fn parse_int(b: &[u8]) -> Option<i64> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

fn parse_float(b: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(b).ok()?;
    let f: f64 = match s.to_ascii_lowercase().as_str() {
        "inf" | "+inf" => f64::INFINITY,
        "-inf" => f64::NEG_INFINITY,
        _ => s.parse().ok()?,
    };
    (!f.is_nan()).then_some(f)
}

/// Converts redis-style inclusive [start, stop] indexes (negative counts
/// from the end) into a half-open range, or None if empty.
fn normalize_range(start: i64, stop: i64, len: usize) -> Option<std::ops::Range<usize>> {
    let len = len as i64;
    let start = if start < 0 { start + len } else { start }.max(0);
    let stop = if stop < 0 { stop + len } else { stop }.min(len - 1);
    (start <= stop && start < len).then(|| start as usize..stop as usize + 1)
}

/// Returns the container at `key`, creating it with `new` if missing.
fn get_or_create<'a>(db: &'a mut Db, key: &[u8], new: fn() -> Value) -> &'a mut Value {
    db.get_or_insert_with(key, new)
}

/// Removes `key` if its container became empty, like redis.
fn remove_if_empty(db: &mut Db, key: &[u8], empty: bool) {
    if empty {
        db.remove(key);
    }
}

fn wrong_args(w: &mut Writer, cmd: &str) {
    w.error(&format!(
        "ERR wrong number of arguments for '{cmd}' command"
    ));
}
