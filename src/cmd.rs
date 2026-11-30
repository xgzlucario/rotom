//! The command table and handlers.

use crate::db::{Db, Ttl, Value, ZSet, now_ms};
use crate::resp::{Args, Writer};
use hashbrown::{HashMap, HashSet};
use std::collections::VecDeque;

const WRONG_TYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
const NOT_INTEGER: &str = "ERR value is not an integer or out of range";
const NOT_FLOAT: &str = "ERR value is not a valid float";
const OVERFLOW: &str = "ERR increment or decrement would overflow";
const SYNTAX: &str = "ERR syntax error";

type Handler = fn(&mut Db, Args, &mut Writer);

pub struct Command {
    pub name: &'static str,
    handler: Handler,
    /// Counts the command name, like redis; -N means "at least N".
    arity: i32,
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
pub fn execute(db: &mut Db, args: Args, w: &mut Writer) {
    let Some(cmd) = lookup(&args[0]) else {
        let name = String::from_utf8_lossy(&args[0]);
        w.error(&format!("ERR unknown command '{name}'"));
        return;
    };
    let n = args.len() as i32;
    if (cmd.arity >= 0 && n != cmd.arity) || n < -cmd.arity {
        w.error(&format!(
            "ERR wrong number of arguments for '{}' command",
            cmd.name
        ));
        return;
    }
    (cmd.handler)(db, args, w);
}

macro_rules! commands {
    ($($name:literal => $handler:ident, $arity:expr;)*) => {
        static COMMANDS: &[Command] = &[$(Command { name: $name, handler: $handler, arity: $arity }),*];
    };
}

// Most frequently used first: lookup is a linear scan over a short table.
commands! {
    "get" => get, 2;
    "set" => set, -3;
    "incr" => incr, 2;
    "lpush" => lpush, -3;
    "rpush" => rpush, -3;
    "lpop" => lpop, 2;
    "rpop" => rpop, 2;
    "hset" => hset, -4;
    "sadd" => sadd, -3;
    "zadd" => zadd, -4;
    "ping" => ping, -1;
    "del" => del, -2;
    "exists" => exists, -2;
    "type" => type_, 2;
    "llen" => llen, 2;
    "lrange" => lrange, 4;
    "hget" => hget, 3;
    "hdel" => hdel, -3;
    "hgetall" => hgetall, 2;
    "srem" => srem, -3;
    "spop" => spop, 2;
    "scard" => scard, 2;
    "smembers" => smembers, 2;
    "zrem" => zrem, -3;
    "zscore" => zscore, 3;
    "zcard" => zcard, 2;
    "zrange" => zrange, -4;
    "expire" => expire, -3;
    "pexpire" => pexpire, -3;
    "expireat" => expireat, -3;
    "pexpireat" => pexpireat, -3;
    "ttl" => ttl, 2;
    "pttl" => pttl, 2;
    "expiretime" => expiretime, 2;
    "pexpiretime" => pexpiretime, 2;
    "persist" => persist, 2;
    "setex" => setex, 4;
    "psetex" => psetex, 4;
    "echo" => echo, 2;
    "dbsize" => dbsize, 1;
    "flushdb" => flushdb, -1;
    "config" => config, -2;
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

// ---- keys & server ----

fn ping(_: &mut Db, args: Args, w: &mut Writer) {
    match args.len() {
        1 => w.simple("PONG"),
        2 => w.bulk(&args[1]),
        _ => w.error("ERR wrong number of arguments for 'ping' command"),
    }
}

fn echo(_: &mut Db, args: Args, w: &mut Writer) {
    w.bulk(&args[1]);
}

fn del(db: &mut Db, args: Args, w: &mut Writer) {
    let n = args.iter().skip(1).filter(|k| db.remove(k)).count();
    w.int(n as i64);
}

fn exists(db: &mut Db, args: Args, w: &mut Writer) {
    let n = args.iter().skip(1).filter(|k| db.contains(k)).count();
    w.int(n as i64);
}

fn type_(db: &mut Db, args: Args, w: &mut Writer) {
    w.simple(db.get(&args[1]).map_or("none", |v| v.type_name()));
}

fn dbsize(db: &mut Db, _: Args, w: &mut Writer) {
    w.int(db.len() as i64);
}

fn flushdb(db: &mut Db, _: Args, w: &mut Writer) {
    db.clear();
    w.simple("OK");
}

/// CONFIG GET, answered with defaults so that redis-benchmark is happy.
fn config(_: &mut Db, args: Args, w: &mut Writer) {
    if args.len() == 3 && args[1].eq_ignore_ascii_case(b"get") {
        let name = args[2].to_ascii_lowercase();
        let value: Option<&[u8]> = match &name[..] {
            b"save" => Some(b""),
            b"appendonly" => Some(b"no"),
            _ => None,
        };
        match value {
            Some(v) => {
                w.array(2);
                w.bulk(&name);
                w.bulk(v);
            }
            None => w.array(0),
        }
    } else {
        w.error("ERR only CONFIG GET is supported");
    }
}

// ---- expiration ----

/// Converts an expire argument to an absolute unix ms time. `unit` is one of
/// EX, PX, EXAT, PXAT. None on overflow.
fn expire_time(unit: &[u8], n: i64, now: i64) -> Option<i64> {
    let ms = match unit {
        b"EX" | b"EXAT" => n.checked_mul(1000)?,
        _ => n,
    };
    match unit {
        b"EX" | b"PX" => ms.checked_add(now),
        _ => Some(ms),
    }
}

/// EXPIRE key n [NX | XX | GT | LT], and its PEXPIRE / EXPIREAT / PEXPIREAT forms.
fn expire_generic(db: &mut Db, args: Args, w: &mut Writer, unit: &[u8], cmd: &str) {
    let Some(n) = parse_int(&args[2]) else {
        return w.error(NOT_INTEGER);
    };
    let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
    for opt in args.iter().skip(3) {
        match &opt.to_ascii_uppercase()[..] {
            b"NX" => nx = true,
            b"XX" => xx = true,
            b"GT" => gt = true,
            b"LT" => lt = true,
            _ => {
                return w.error(&format!(
                    "ERR Unsupported option {}",
                    String::from_utf8_lossy(opt)
                ));
            }
        }
    }
    if nx && (xx || gt || lt) {
        return w.error("ERR NX and XX, GT or LT options at the same time are not compatible");
    }
    if gt && lt {
        return w.error("ERR GT and LT options at the same time are not compatible");
    }
    let now = now_ms();
    let Some(at) = expire_time(unit, n, now) else {
        return w.error(&format!("ERR invalid expire time in '{cmd}' command"));
    };
    let Some(cur) = db.expire_at(&args[1]) else {
        return w.int(0);
    };
    // a key without a TTL counts as an infinite TTL for GT and LT
    let ok = (!nx || cur == 0)
        && (!xx || cur != 0)
        && (!gt || (cur != 0 && at > cur))
        && (!lt || cur == 0 || at < cur);
    if !ok {
        return w.int(0);
    }
    if at <= now {
        db.remove(&args[1]);
    } else {
        db.set_expire_at(&args[1], at);
    }
    w.int(1);
}

fn expire(db: &mut Db, args: Args, w: &mut Writer) {
    expire_generic(db, args, w, b"EX", "expire")
}

fn pexpire(db: &mut Db, args: Args, w: &mut Writer) {
    expire_generic(db, args, w, b"PX", "pexpire")
}

fn expireat(db: &mut Db, args: Args, w: &mut Writer) {
    expire_generic(db, args, w, b"EXAT", "expireat")
}

fn pexpireat(db: &mut Db, args: Args, w: &mut Writer) {
    expire_generic(db, args, w, b"PXAT", "pexpireat")
}

/// TTL / PTTL / EXPIRETIME / PEXPIRETIME: -2 if missing, -1 without a TTL.
fn ttl_generic(db: &mut Db, args: Args, w: &mut Writer, f: fn(i64, i64) -> i64) {
    match db.expire_at(&args[1]) {
        None => w.int(-2),
        Some(0) => w.int(-1),
        Some(at) => w.int(f(at, now_ms())),
    }
}

fn ttl(db: &mut Db, args: Args, w: &mut Writer) {
    // rounded to the nearest second, like redis
    ttl_generic(db, args, w, |at, now| ((at - now).max(0) + 500) / 1000)
}

fn pttl(db: &mut Db, args: Args, w: &mut Writer) {
    ttl_generic(db, args, w, |at, now| (at - now).max(0))
}

fn expiretime(db: &mut Db, args: Args, w: &mut Writer) {
    ttl_generic(db, args, w, |at, _| at / 1000)
}

fn pexpiretime(db: &mut Db, args: Args, w: &mut Writer) {
    ttl_generic(db, args, w, |at, _| at)
}

fn persist(db: &mut Db, args: Args, w: &mut Writer) {
    let had_ttl = db.expire_at(&args[1]).is_some_and(|at| at != 0);
    if had_ttl {
        db.set_expire_at(&args[1], 0);
    }
    w.int(had_ttl as i64);
}

// ---- strings ----

fn get(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.null(),
        Some(Value::Str(v)) => w.bulk(v),
        Some(_) => w.error(WRONG_TYPE),
    }
}

/// SET key value [NX | XX] [GET] [EX s | PX ms | EXAT ts | PXAT ms-ts | KEEPTTL]
fn set(db: &mut Db, args: Args, w: &mut Writer) {
    let (key, val) = (&args[1], &args[2]);
    let (mut nx, mut xx, mut get, mut ttl) = (false, false, false, Ttl::Clear);
    let mut i = 3;
    while i < args.len() {
        let opt = args[i].to_ascii_uppercase();
        match &opt[..] {
            b"NX" if !xx => nx = true,
            b"XX" if !nx => xx = true,
            b"GET" => get = true,
            b"KEEPTTL" if ttl == Ttl::Clear => ttl = Ttl::Keep,
            b"EX" | b"PX" | b"EXAT" | b"PXAT" if ttl == Ttl::Clear && i + 1 < args.len() => {
                i += 1;
                let Some(n) = parse_int(&args[i]) else {
                    return w.error(NOT_INTEGER);
                };
                match expire_time(&opt, n, now_ms()) {
                    Some(at) if n > 0 => ttl = Ttl::At(at),
                    _ => return w.error("ERR invalid expire time in 'set' command"),
                }
            }
            _ => return w.error(SYNTAX),
        }
        i += 1;
    }

    let old = match db.get(key) {
        None => None,
        Some(Value::Str(v)) => Some(get.then(|| v.clone())),
        Some(_) if get => return w.error(WRONG_TYPE),
        Some(_) => Some(None),
    };
    let skip = (nx && old.is_some()) || (xx && old.is_none());
    if !skip {
        db.set_string(key, val, ttl);
    }
    match (get, old) {
        (true, Some(Some(v))) => w.bulk(&v),
        (true, _) => w.null(),
        (false, _) if skip => w.null(),
        (false, _) => w.simple("OK"),
    }
}

fn setex_generic(db: &mut Db, args: Args, w: &mut Writer, unit: &[u8], cmd: &str) {
    let Some(n) = parse_int(&args[2]) else {
        return w.error(NOT_INTEGER);
    };
    match expire_time(unit, n, now_ms()) {
        Some(at) if n > 0 => {
            db.set_string(&args[1], &args[3], Ttl::At(at));
            w.simple("OK");
        }
        _ => w.error(&format!("ERR invalid expire time in '{cmd}' command")),
    }
}

fn setex(db: &mut Db, args: Args, w: &mut Writer) {
    setex_generic(db, args, w, b"EX", "setex")
}

fn psetex(db: &mut Db, args: Args, w: &mut Writer) {
    setex_generic(db, args, w, b"PX", "psetex")
}

fn incr(db: &mut Db, args: Args, w: &mut Writer) {
    let Value::Str(v) = get_or_create(db, &args[1], || Value::Str(b"0".to_vec())) else {
        return w.error(WRONG_TYPE);
    };
    let Some(n) = parse_int(v) else {
        return w.error(NOT_INTEGER);
    };
    let Some(n) = n.checked_add(1) else {
        return w.error(OVERFLOW);
    };
    v.clear();
    crate::resp::push_int(v, n);
    w.int(n);
}

// ---- lists ----

fn push(db: &mut Db, args: Args, w: &mut Writer, left: bool) {
    let Value::List(list) = get_or_create(db, &args[1], || Value::List(VecDeque::new())) else {
        return w.error(WRONG_TYPE);
    };
    for item in args.iter().skip(2) {
        if left {
            list.push_front(item.into());
        } else {
            list.push_back(item.into());
        }
    }
    w.int(list.len() as i64);
}

fn lpush(db: &mut Db, args: Args, w: &mut Writer) {
    push(db, args, w, true)
}

fn rpush(db: &mut Db, args: Args, w: &mut Writer) {
    push(db, args, w, false)
}

fn pop(db: &mut Db, args: Args, w: &mut Writer, left: bool) {
    let key = &args[1];
    let empty = match db.get(key) {
        None => return w.null(),
        Some(Value::List(list)) => {
            match if left {
                list.pop_front()
            } else {
                list.pop_back()
            } {
                Some(item) => w.bulk(&item),
                None => w.null(),
            }
            list.is_empty()
        }
        Some(_) => return w.error(WRONG_TYPE),
    };
    remove_if_empty(db, key, empty);
}

fn lpop(db: &mut Db, args: Args, w: &mut Writer) {
    pop(db, args, w, true)
}

fn rpop(db: &mut Db, args: Args, w: &mut Writer) {
    pop(db, args, w, false)
}

fn llen(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.int(0),
        Some(Value::List(list)) => w.int(list.len() as i64),
        Some(_) => w.error(WRONG_TYPE),
    }
}

fn lrange(db: &mut Db, args: Args, w: &mut Writer) {
    let (Some(start), Some(stop)) = (parse_int(&args[2]), parse_int(&args[3])) else {
        return w.error(NOT_INTEGER);
    };
    match db.get(&args[1]) {
        None => w.array(0),
        Some(Value::List(list)) => match normalize_range(start, stop, list.len()) {
            None => w.array(0),
            Some(r) => {
                w.array(r.len());
                for item in list.range(r) {
                    w.bulk(item);
                }
            }
        },
        Some(_) => w.error(WRONG_TYPE),
    }
}

// ---- hashes ----

fn hset(db: &mut Db, args: Args, w: &mut Writer) {
    if !args.len().is_multiple_of(2) {
        return w.error("ERR wrong number of arguments for 'hset' command");
    }
    let Value::Hash(hash) = get_or_create(db, &args[1], || Value::Hash(HashMap::new())) else {
        return w.error(WRONG_TYPE);
    };
    let mut added = 0;
    for i in (2..args.len()).step_by(2) {
        let val: Box<[u8]> = args[i + 1].into();
        match hash.get_mut(&args[i]) {
            Some(old) => *old = val,
            None => {
                hash.insert(args[i].into(), val);
                added += 1;
            }
        }
    }
    w.int(added);
}

fn hget(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        Some(Value::Hash(hash)) => match hash.get(&args[2]) {
            Some(v) => w.bulk(v),
            None => w.null(),
        },
        None => w.null(),
        Some(_) => w.error(WRONG_TYPE),
    }
}

fn hdel(db: &mut Db, args: Args, w: &mut Writer) {
    let key = &args[1];
    let (n, empty) = match db.get(key) {
        None => (0, false),
        Some(Value::Hash(hash)) => {
            let n = args
                .iter()
                .skip(2)
                .filter(|f| hash.remove(*f).is_some())
                .count();
            (n, hash.is_empty())
        }
        Some(_) => return w.error(WRONG_TYPE),
    };
    remove_if_empty(db, key, empty);
    w.int(n as i64);
}

fn hgetall(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.array(0),
        Some(Value::Hash(hash)) => {
            w.array(hash.len() * 2);
            for (k, v) in hash {
                w.bulk(k);
                w.bulk(v);
            }
        }
        Some(_) => w.error(WRONG_TYPE),
    }
}

// ---- sets ----

fn sadd(db: &mut Db, args: Args, w: &mut Writer) {
    let Value::Set(set) = get_or_create(db, &args[1], || Value::Set(HashSet::new())) else {
        return w.error(WRONG_TYPE);
    };
    let mut added = 0;
    for m in args.iter().skip(2) {
        if !set.contains(m) {
            set.insert(m.into());
            added += 1;
        }
    }
    w.int(added);
}

fn srem(db: &mut Db, args: Args, w: &mut Writer) {
    let key = &args[1];
    let (n, empty) = match db.get(key) {
        None => (0, false),
        Some(Value::Set(set)) => {
            let n = args.iter().skip(2).filter(|m| set.remove(*m)).count();
            (n, set.is_empty())
        }
        Some(_) => return w.error(WRONG_TYPE),
    };
    remove_if_empty(db, key, empty);
    w.int(n as i64);
}

fn spop(db: &mut Db, args: Args, w: &mut Writer) {
    let key = &args[1];
    let empty = match db.get(key) {
        None => return w.null(),
        Some(Value::Set(set)) => {
            match set.extract_if(|_| true).next() {
                Some(m) => w.bulk(&m),
                None => w.null(),
            }
            set.is_empty()
        }
        Some(_) => return w.error(WRONG_TYPE),
    };
    remove_if_empty(db, key, empty);
}

fn scard(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.int(0),
        Some(Value::Set(set)) => w.int(set.len() as i64),
        Some(_) => w.error(WRONG_TYPE),
    }
}

fn smembers(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.array(0),
        Some(Value::Set(set)) => {
            w.array(set.len());
            for m in set.iter() {
                w.bulk(m);
            }
        }
        Some(_) => w.error(WRONG_TYPE),
    }
}

// ---- sorted sets ----

/// ZADD key score member [score member ...]. Flags (NX, INCR, ...) are not supported.
fn zadd(db: &mut Db, args: Args, w: &mut Writer) {
    if !args.len().is_multiple_of(2) {
        return w.error(SYNTAX);
    }
    // validate every score first, so that an error changes nothing
    for i in (2..args.len()).step_by(2) {
        if parse_float(&args[i]).is_none() {
            return w.error(NOT_FLOAT);
        }
    }
    let Value::ZSet(z) = get_or_create(db, &args[1], || Value::ZSet(Box::default())) else {
        return w.error(WRONG_TYPE);
    };
    let mut added = 0;
    for i in (2..args.len()).step_by(2) {
        if z.insert(&args[i + 1], parse_float(&args[i]).unwrap()) {
            added += 1;
        }
    }
    w.int(added);
}

fn zrem(db: &mut Db, args: Args, w: &mut Writer) {
    let key = &args[1];
    let (n, empty) = match db.get(key) {
        None => (0, false),
        Some(Value::ZSet(z)) => {
            let n = args.iter().skip(2).filter(|m| z.remove(m)).count();
            (n, z.is_empty())
        }
        Some(_) => return w.error(WRONG_TYPE),
    };
    remove_if_empty(db, key, empty);
    w.int(n as i64);
}

fn zscore(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.null(),
        Some(Value::ZSet(z)) => match z.score(&args[2]) {
            Some(s) => w.float(s),
            None => w.null(),
        },
        Some(_) => w.error(WRONG_TYPE),
    }
}

fn zcard(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.int(0),
        Some(Value::ZSet(z)) => w.int(z.len() as i64),
        Some(_) => w.error(WRONG_TYPE),
    }
}

/// ZRANGE key start stop [WITHSCORES], by rank.
fn zrange(db: &mut Db, args: Args, w: &mut Writer) {
    let with_scores = match args.len() {
        4 => false,
        5 if args[4].eq_ignore_ascii_case(b"withscores") => true,
        _ => return w.error(SYNTAX),
    };
    let (Some(start), Some(stop)) = (parse_int(&args[2]), parse_int(&args[3])) else {
        return w.error(NOT_INTEGER);
    };
    let z: &ZSet = match db.get(&args[1]) {
        None => return w.array(0),
        Some(Value::ZSet(z)) => z,
        Some(_) => return w.error(WRONG_TYPE),
    };
    let Some(r) = normalize_range(start, stop, z.len()) else {
        return w.array(0);
    };
    w.array(r.len() * if with_scores { 2 } else { 1 });
    for (m, s) in z.iter().skip(r.start).take(r.len()) {
        w.bulk(m);
        if with_scores {
            w.float(s);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resp::read_command;

    /// Runs an inline command and returns the raw reply.
    fn run(db: &mut Db, line: &str) -> String {
        let buf = format!("{line}\r\n");
        let mut argv = Vec::new();
        read_command(buf.as_bytes(), &mut argv).unwrap();
        let mut w = Writer::default();
        execute(db, Args::new(buf.as_bytes(), &argv), &mut w);
        String::from_utf8(w.bytes().to_vec()).unwrap()
    }

    fn err(msg: &str) -> String {
        format!("-{msg}\r\n")
    }

    #[test]
    fn set_options() {
        let db = &mut Db::default();
        assert_eq!(run(db, "set k v nx"), "+OK\r\n");
        assert_eq!(run(db, "set k w nx"), "$-1\r\n");
        assert_eq!(run(db, "get k"), "$1\r\nv\r\n");
        assert_eq!(run(db, "set k w xx"), "+OK\r\n");
        assert_eq!(run(db, "set z v xx"), "$-1\r\n");
        assert_eq!(run(db, "exists z"), ":0\r\n");
        // GET returns the old value
        assert_eq!(run(db, "set k a get"), "$1\r\nw\r\n");
        assert_eq!(run(db, "set n a get"), "$-1\r\n");
        assert_eq!(run(db, "get n"), "$1\r\na\r\n");
        assert_eq!(run(db, "set n b nx get"), "$1\r\na\r\n");
        assert_eq!(run(db, "get n"), "$1\r\na\r\n");
        // errors
        assert_eq!(run(db, "set k v nx xx"), err(SYNTAX));
        assert_eq!(run(db, "set k v ex 10 px 10"), err(SYNTAX));
        assert_eq!(run(db, "set k v ex 10 keepttl"), err(SYNTAX));
        assert_eq!(run(db, "set k v ex"), err(SYNTAX));
        assert_eq!(run(db, "set k v foo"), err(SYNTAX));
        assert_eq!(run(db, "set k v ex abc"), err(NOT_INTEGER));
        let invalid = err("ERR invalid expire time in 'set' command");
        assert_eq!(run(db, "set k v ex 0"), invalid);
        assert_eq!(run(db, "set k v px -5"), invalid);
        assert_eq!(run(db, &format!("set k v ex {}", i64::MAX)), invalid);
        // TTLs
        assert_eq!(run(db, "set k v ex 100"), "+OK\r\n");
        assert_eq!(run(db, "ttl k"), ":100\r\n");
        assert_eq!(run(db, "set k v2 keepttl"), "+OK\r\n");
        assert_eq!(run(db, "ttl k"), ":100\r\n");
        assert_eq!(run(db, "set k v3"), "+OK\r\n");
        assert_eq!(run(db, "ttl k"), ":-1\r\n");
        assert_eq!(
            run(db, &format!("set k v pxat {}", now_ms() + 50_000)),
            "+OK\r\n"
        );
        assert_eq!(run(db, "ttl k"), ":50\r\n");
        assert_eq!(
            run(db, &format!("set k v exat {}", now_ms() / 1000 + 50)),
            "+OK\r\n"
        );
        assert!(matches!(&run(db, "ttl k")[..], ":49\r\n" | ":50\r\n"));
        // wrong type
        run(db, "lpush l x");
        assert_eq!(run(db, "set l v get"), err(WRONG_TYPE));
        assert_eq!(run(db, "set l v"), "+OK\r\n");
        assert_eq!(run(db, "type l"), "+string\r\n");
    }

    #[test]
    fn expire_commands() {
        let db = &mut Db::default();
        assert_eq!(run(db, "expire missing 10"), ":0\r\n");
        assert_eq!(run(db, "ttl missing"), ":-2\r\n");
        assert_eq!(run(db, "pttl missing"), ":-2\r\n");
        assert_eq!(run(db, "persist missing"), ":0\r\n");
        run(db, "set k v");
        assert_eq!(run(db, "ttl k"), ":-1\r\n");
        assert_eq!(run(db, "expire k 100"), ":1\r\n");
        assert_eq!(run(db, "ttl k"), ":100\r\n");
        let pttl: i64 = run(db, "pttl k")[1..].trim().parse().unwrap();
        assert!((99_000..=100_000).contains(&pttl), "{pttl}");
        // NX XX GT LT
        assert_eq!(run(db, "expire k 50 gt"), ":0\r\n");
        assert_eq!(run(db, "expire k 200 gt"), ":1\r\n");
        assert_eq!(run(db, "expire k 300 lt"), ":0\r\n");
        assert_eq!(run(db, "expire k 10 lt"), ":1\r\n");
        assert_eq!(run(db, "ttl k"), ":10\r\n");
        assert_eq!(run(db, "expire k 20 nx"), ":0\r\n");
        assert_eq!(run(db, "persist k"), ":1\r\n");
        assert_eq!(run(db, "persist k"), ":0\r\n");
        assert_eq!(run(db, "expire k 10 xx"), ":0\r\n");
        // no TTL counts as infinite: GT never applies, LT always does
        assert_eq!(run(db, "expire k 10 gt"), ":0\r\n");
        assert_eq!(run(db, "expire k 10 lt"), ":1\r\n");
        assert_eq!(run(db, "expire k 20 xx"), ":1\r\n");
        assert_eq!(run(db, "persist k"), ":1\r\n");
        assert_eq!(run(db, "expire k 10 nx"), ":1\r\n");
        assert_eq!(
            run(db, "expire k 10 nx xx"),
            err("ERR NX and XX, GT or LT options at the same time are not compatible")
        );
        assert_eq!(
            run(db, "expire k 10 gt lt"),
            err("ERR GT and LT options at the same time are not compatible")
        );
        assert_eq!(
            run(db, "expire k 10 foo"),
            err("ERR Unsupported option foo")
        );
        assert_eq!(run(db, "expire k x"), err(NOT_INTEGER));
        assert_eq!(
            run(db, &format!("expire k {}", i64::MAX)),
            err("ERR invalid expire time in 'expire' command")
        );
        // absolute times
        let at = now_ms() + 30_000;
        assert_eq!(run(db, &format!("pexpireat k {at}")), ":1\r\n");
        assert_eq!(run(db, "pexpiretime k"), format!(":{at}\r\n"));
        assert_eq!(run(db, "expiretime k"), format!(":{}\r\n", at / 1000));
        assert_eq!(run(db, &format!("expireat k {}", at / 1000 + 10)), ":1\r\n");
        assert_eq!(run(db, "expiretime k"), format!(":{}\r\n", at / 1000 + 10));
        run(db, "set p v");
        assert_eq!(run(db, "expiretime p"), ":-1\r\n");
        // a time in the past deletes the key
        assert_eq!(run(db, "expire k -1"), ":1\r\n");
        assert_eq!(run(db, "exists k"), ":0\r\n");
        assert_eq!(run(db, "pexpireat p 1"), ":1\r\n");
        assert_eq!(run(db, "get p"), "$-1\r\n");
    }

    #[test]
    fn setex_and_ttl_lifecycle() {
        let db = &mut Db::default();
        assert_eq!(run(db, "setex s 100 v"), "+OK\r\n");
        assert_eq!(run(db, "ttl s"), ":100\r\n");
        assert_eq!(run(db, "get s"), "$1\r\nv\r\n");
        assert_eq!(
            run(db, "psetex s 0 v"),
            err("ERR invalid expire time in 'psetex' command")
        );
        assert_eq!(run(db, "setex s x v"), err(NOT_INTEGER));
        // modifying commands keep the TTL
        assert_eq!(run(db, "set c 1 ex 100"), "+OK\r\n");
        assert_eq!(run(db, "incr c"), ":2\r\n");
        assert_eq!(run(db, "ttl c"), ":100\r\n");
        run(db, "rpush l a");
        run(db, "expire l 100");
        run(db, "rpush l b");
        assert_eq!(run(db, "ttl l"), ":100\r\n");
        // DEL removes the TTL with the key
        assert_eq!(run(db, "del l"), ":1\r\n");
        run(db, "rpush l a");
        assert_eq!(run(db, "ttl l"), ":-1\r\n");
        // keys really expire
        assert_eq!(run(db, "psetex e 1 v"), "+OK\r\n");
        run(db, "rpush le x");
        assert_eq!(run(db, "pexpire le 1"), ":1\r\n");
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert_eq!(run(db, "get e"), "$-1\r\n");
        assert_eq!(run(db, "ttl e"), ":-2\r\n");
        assert_eq!(run(db, "exists e le"), ":0\r\n");
        // an expired key is a new key for INCR and pushes
        assert_eq!(run(db, "psetex n 1 41"), "+OK\r\n");
        run(db, "rpush ln a b");
        run(db, "pexpire ln 1");
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert_eq!(run(db, "incr n"), ":1\r\n");
        assert_eq!(run(db, "ttl n"), ":-1\r\n");
        assert_eq!(run(db, "rpush ln c"), ":1\r\n");
        assert_eq!(run(db, "ttl ln"), ":-1\r\n");
    }

    #[test]
    fn lookup_and_arity() {
        assert_eq!(lookup(b"GeT").unwrap().name, "get");
        assert!(lookup(b"nope").is_none());
        assert!(lookup(&[b'a'; 100]).is_none());
        let db = &mut Db::default();
        assert_eq!(run(db, "nope x"), "-ERR unknown command 'nope'\r\n");
        assert_eq!(
            run(db, "get"),
            "-ERR wrong number of arguments for 'get' command\r\n"
        );
        assert_eq!(
            run(db, "del"),
            "-ERR wrong number of arguments for 'del' command\r\n"
        );
    }

    #[test]
    fn strings() {
        let db = &mut Db::default();
        assert_eq!(run(db, "get k"), "$-1\r\n");
        assert_eq!(run(db, "set k hello"), "+OK\r\n");
        assert_eq!(run(db, "get k"), "$5\r\nhello\r\n");
        assert_eq!(run(db, "set k hi"), "+OK\r\n");
        assert_eq!(run(db, "get k"), "$2\r\nhi\r\n");
        assert_eq!(run(db, "incr k"), format!("-{NOT_INTEGER}\r\n"));
        assert_eq!(run(db, "incr n"), ":1\r\n");
        assert_eq!(run(db, "incr n"), ":2\r\n");
        assert_eq!(run(db, "get n"), "$1\r\n2\r\n");
        assert_eq!(run(db, &format!("set n {}", i64::MAX)), "+OK\r\n");
        assert_eq!(run(db, "incr n"), format!("-{OVERFLOW}\r\n"));
        assert_eq!(
            run(db, "set k"),
            "-ERR wrong number of arguments for 'set' command\r\n"
        );
    }

    #[test]
    fn keys() {
        let db = &mut Db::default();
        run(db, "set a 1");
        run(db, "lpush l x");
        assert_eq!(run(db, "exists a l z a"), ":3\r\n");
        assert_eq!(run(db, "type l"), "+list\r\n");
        assert_eq!(run(db, "type z"), "+none\r\n");
        assert_eq!(run(db, "dbsize"), ":2\r\n");
        assert_eq!(run(db, "del a z"), ":1\r\n");
        assert_eq!(run(db, "flushdb"), "+OK\r\n");
        assert_eq!(run(db, "dbsize"), ":0\r\n");
        assert_eq!(run(db, "ping"), "+PONG\r\n");
        assert_eq!(run(db, "ping hi"), "$2\r\nhi\r\n");
        assert_eq!(run(db, "config get save"), "*2\r\n$4\r\nsave\r\n$0\r\n\r\n");
        assert_eq!(run(db, "config get x"), "*0\r\n");
    }

    #[test]
    fn lists() {
        let db = &mut Db::default();
        assert_eq!(run(db, "rpush l b c"), ":2\r\n");
        assert_eq!(run(db, "lpush l a"), ":3\r\n");
        assert_eq!(
            run(db, "lrange l 0 -1"),
            "*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n"
        );
        assert_eq!(run(db, "lrange l -2 100"), "*2\r\n$1\r\nb\r\n$1\r\nc\r\n");
        assert_eq!(run(db, "lrange l 5 6"), "*0\r\n");
        assert_eq!(run(db, "lpop l"), "$1\r\na\r\n");
        assert_eq!(run(db, "rpop l"), "$1\r\nc\r\n");
        assert_eq!(run(db, "llen l"), ":1\r\n");
        assert_eq!(run(db, "rpop l"), "$1\r\nb\r\n");
        assert_eq!(run(db, "exists l"), ":0\r\n");
        assert_eq!(run(db, "lpop l"), "$-1\r\n");
        run(db, "set s x");
        assert_eq!(run(db, "lpush s x"), format!("-{WRONG_TYPE}\r\n"));
    }

    #[test]
    fn hashes() {
        let db = &mut Db::default();
        assert_eq!(run(db, "hset h a 1 b 2"), ":2\r\n");
        assert_eq!(run(db, "hset h a 3"), ":0\r\n");
        assert_eq!(
            run(db, "hset h a"),
            "-ERR wrong number of arguments for 'hset' command\r\n"
        );
        assert_eq!(
            run(db, "hset h a 1 b"),
            "-ERR wrong number of arguments for 'hset' command\r\n"
        );
        assert_eq!(run(db, "hget h a"), "$1\r\n3\r\n");
        assert_eq!(run(db, "hget h z"), "$-1\r\n");
        assert_eq!(run(db, "hdel h a z"), ":1\r\n");
        assert_eq!(run(db, "hgetall h"), "*2\r\n$1\r\nb\r\n$1\r\n2\r\n");
        assert_eq!(run(db, "hdel h b"), ":1\r\n");
        assert_eq!(run(db, "exists h"), ":0\r\n");
    }

    #[test]
    fn sets() {
        let db = &mut Db::default();
        assert_eq!(run(db, "sadd s a b a"), ":2\r\n");
        assert_eq!(run(db, "sadd s b c"), ":1\r\n");
        assert_eq!(run(db, "scard s"), ":3\r\n");
        assert_eq!(run(db, "srem s a z"), ":1\r\n");
        assert!(run(db, "smembers s").starts_with("*2\r\n"));
        assert!(run(db, "spop s").starts_with("$1\r\n"));
        assert!(run(db, "spop s").starts_with("$1\r\n"));
        assert_eq!(run(db, "spop s"), "$-1\r\n");
        assert_eq!(run(db, "exists s"), ":0\r\n");
    }

    #[test]
    fn zsets() {
        let db = &mut Db::default();
        assert_eq!(run(db, "zadd z 2 b 1 a 3 c"), ":3\r\n");
        assert_eq!(run(db, "zadd z 0 b"), ":0\r\n");
        assert_eq!(run(db, "zadd z x d"), format!("-{NOT_FLOAT}\r\n"));
        assert_eq!(run(db, "zadd z nan d"), format!("-{NOT_FLOAT}\r\n"));
        assert_eq!(run(db, "zadd z 1 a 2"), format!("-{SYNTAX}\r\n"));
        assert_eq!(run(db, "zcard z"), ":3\r\n");
        assert_eq!(
            run(db, "zrange z 0 -1"),
            "*3\r\n$1\r\nb\r\n$1\r\na\r\n$1\r\nc\r\n"
        );
        assert_eq!(
            run(db, "zrange z 1 1 WITHSCORES"),
            "*2\r\n$1\r\na\r\n$1\r\n1\r\n"
        );
        assert_eq!(run(db, "zscore z c"), "$1\r\n3\r\n");
        assert_eq!(run(db, "zadd z 1.5 c"), ":0\r\n");
        assert_eq!(run(db, "zscore z c"), "$3\r\n1.5\r\n");
        assert_eq!(run(db, "zrem z a b c x"), ":3\r\n");
        assert_eq!(run(db, "exists z"), ":0\r\n");
        assert_eq!(run(db, "zadd z -inf m"), ":1\r\n");
        assert_eq!(run(db, "zscore z m"), "$4\r\n-inf\r\n");
    }

    #[test]
    fn ranges() {
        assert_eq!(normalize_range(0, -1, 3), Some(0..3));
        assert_eq!(normalize_range(1, 100, 3), Some(1..3));
        assert_eq!(normalize_range(-100, 0, 3), Some(0..1));
        assert_eq!(normalize_range(3, 5, 3), None);
        assert_eq!(normalize_range(2, 1, 3), None);
        assert_eq!(normalize_range(0, -1, 0), None);
    }
}
