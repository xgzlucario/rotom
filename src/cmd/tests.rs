use super::*;
use crate::config::Config;
use crate::resp::read_command;

/// A server state that never touches the disk on its own.
fn state() -> ServerState {
    ServerState::new(Config {
        save: vec![],
        ..Config::default()
    })
}

/// Runs an inline command and returns the raw reply.
fn run(db: &mut Db, line: &str) -> String {
    run_with(db, &mut Session::default(), &mut state(), line)
}

fn run_with(db: &mut Db, client: &mut Session, server: &mut ServerState, line: &str) -> String {
    let buf = format!("{line}\r\n");
    let mut argv = Vec::new();
    read_command(buf.as_bytes(), &mut argv).unwrap();
    let mut w = Writer::default();
    execute(
        &mut Ctx { db, client, server },
        Args::new(buf.as_bytes(), &argv),
        &mut w,
    );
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

#[test]
fn string_commands() {
    let db = &mut Db::default();
    assert_eq!(run(db, "incrby n 10"), ":10\r\n");
    assert_eq!(run(db, "decrby n 3"), ":7\r\n");
    assert_eq!(run(db, "decr n"), ":6\r\n");
    assert_eq!(run(db, "incrby n x"), err(NOT_INTEGER));
    assert_eq!(
        run(db, &format!("decrby n {}", i64::MIN)),
        err("ERR decrement would overflow")
    );
    assert_eq!(run(db, &format!("incrby n {}", i64::MAX)), err(OVERFLOW));
    assert_eq!(run(db, "append s ab"), ":2\r\n");
    assert_eq!(run(db, "append s cd"), ":4\r\n");
    assert_eq!(run(db, "strlen s"), ":4\r\n");
    assert_eq!(run(db, "strlen missing"), ":0\r\n");
    assert_eq!(run(db, "mset a 1 b 2"), "+OK\r\n");
    assert_eq!(
        run(db, "mset a 1 b"),
        "-ERR wrong number of arguments for 'mset' command\r\n"
    );
    run(db, "rpush l x");
    assert_eq!(
        run(db, "mget a l missing b"),
        "*4\r\n$1\r\n1\r\n$-1\r\n$-1\r\n$1\r\n2\r\n"
    );
    assert_eq!(run(db, "append l x"), err(WRONG_TYPE));
    assert_eq!(run(db, "strlen l"), err(WRONG_TYPE));
    // MSET clears TTLs, APPEND and INCRBY keep them
    run(db, "set t 1 ex 100");
    run(db, "append t 0");
    run(db, "incrby t 5");
    assert_eq!(run(db, "get t"), "$2\r\n15\r\n");
    assert_eq!(run(db, "ttl t"), ":100\r\n");
    run(db, "mset t 1");
    assert_eq!(run(db, "ttl t"), ":-1\r\n");
}

#[test]
fn unlink_and_keys() {
    let db = &mut Db::default();
    run(db, "mset a 1 ab 2 b 3");
    for i in 0..200 {
        run(db, &format!("sadd big m{i}"));
    }
    assert_eq!(run(db, "unlink a big missing"), ":2\r\n");
    assert_eq!(run(db, "exists a big"), ":0\r\n");
    run(db, "mset a 1 abc 2 h?llo 3");
    let keys = |db: &mut Db, p: &str| {
        let r = run(db, &format!("keys {p}"));
        let mut k: Vec<String> = r
            .split("\r\n")
            .filter(|l| !l.is_empty() && !l.starts_with(['*', '$']))
            .map(String::from)
            .collect();
        k.sort();
        k
    };
    assert_eq!(keys(db, "*"), ["a", "ab", "abc", "b", "h?llo"]);
    assert_eq!(keys(db, "a*"), ["a", "ab", "abc"]);
    assert_eq!(keys(db, "h\\?llo"), ["h?llo"]);
    assert_eq!(keys(db, "nope*"), Vec::<String>::new());
}

#[test]
fn glob() {
    use super::keys::glob_match;
    let cases: &[(&str, &str, bool)] = &[
        ("*", "", true),
        ("*", "anything", true),
        ("", "", true),
        ("", "a", false),
        ("a*c", "abc", true),
        ("a*c", "ac", true),
        ("a*c", "abd", false),
        ("*a*b*", "xxaxxbxx", true),
        ("*a*b*", "xxbxxaxx", false),
        ("h?llo", "hello", true),
        ("h?llo", "hllo", false),
        ("h[ae]llo", "hallo", true),
        ("h[ae]llo", "hillo", false),
        ("h[^e]llo", "hallo", true),
        ("h[^e]llo", "hello", false),
        ("h[a-c]llo", "hbllo", true),
        ("h[c-a]llo", "hbllo", true),
        ("h[a-c]llo", "hdllo", false),
        ("h\\*llo", "h*llo", true),
        ("h\\*llo", "hello", false),
        ("[\\]]", "]", true),
        ("user:*:name", "user:42:name", true),
        ("user:*:name", "user:42:age", false),
        ("a*", "b", false),
        ("*****b", "aaaab", true),
    ];
    for &(p, s, want) in cases {
        assert_eq!(
            glob_match(p.as_bytes(), s.as_bytes()),
            want,
            "{p:?} ~ {s:?}"
        );
    }
    // many stars do not backtrack exponentially
    let s = "a".repeat(5000);
    assert!(!glob_match(b"*a*a*a*a*a*a*a*a*b", s.as_bytes()));
}

#[test]
fn spop_is_random_and_fast() {
    let db = &mut Db::default();
    let mut req = String::from("sadd s");
    for i in 0..100 {
        req.push_str(&format!(" m{i}"));
    }
    run(db, &req);
    let first: Vec<String> = (0..10).map(|_| run(db, "spop s")).collect();
    assert_eq!(run(db, "scard s"), ":90\r\n");
    // 10 pops in insertion order would be m0..m9
    let ordered: Vec<String> = (0..10)
        .map(|i| format!("${}\r\nm{i}\r\n", format!("m{i}").len()))
        .collect();
    assert_ne!(first, ordered);

    // draining a large set is linear, not quadratic
    let mut set = crate::db::Set::default();
    for i in 0..300_000 {
        set.insert(format!("m{i}").into_bytes().into());
    }
    *db.get_or_insert_with(b"big", || Value::Set(Default::default())) = Value::Set(Box::new(set));
    let start = std::time::Instant::now();
    for _ in 0..300_000 {
        run(db, "spop big");
    }
    assert_eq!(run(db, "exists big"), ":0\r\n");
    assert!(
        start.elapsed() < std::time::Duration::from_secs(10),
        "{:?}",
        start.elapsed()
    );
}

#[test]
fn connection_commands() {
    let (db, client, server) = (
        &mut Db::default(),
        &mut Session { id: 7, name: None },
        &mut state(),
    );
    let mut run = |line: &str| run_with(db, client, server, line);
    assert_eq!(run("client id"), ":7\r\n");
    assert_eq!(run("client getname"), "$-1\r\n");
    assert_eq!(run("client setname app-1"), "+OK\r\n");
    assert_eq!(run("client getname"), "$5\r\napp-1\r\n");
    assert_eq!(
        run("client setname 'a b'"),
        err("ERR Client names cannot contain spaces, newlines or special characters.")
    );
    assert_eq!(run("client setinfo lib-name redis-py"), "+OK\r\n");
    assert_eq!(run("client setinfo lib-ver 5.0"), "+OK\r\n");
    assert_eq!(
        run("client setinfo color red"),
        err("ERR Unrecognized option 'color'")
    );
    assert_eq!(
        run("client setname"),
        err("ERR wrong number of arguments for 'client|setname' command")
    );
    assert_eq!(
        run("client kill x"),
        err("ERR unknown subcommand 'kill'. Try CLIENT HELP.")
    );
    assert_eq!(run("select 0"), "+OK\r\n");
    assert_eq!(run("select 1"), err("ERR DB index is out of range"));
    assert_eq!(run("select x"), err(NOT_INTEGER));
    assert!(run("auth secret").starts_with("-ERR AUTH <password> called without any password"));
    assert_eq!(run("hello 3"), err("NOPROTO unsupported protocol version"));
    assert_eq!(
        run("hello x"),
        err("ERR Protocol version is not an integer or out of range")
    );
    assert_eq!(
        run("hello 2 foo"),
        err("ERR Syntax error in HELLO option 'foo'")
    );
    let hello = run("hello 2 setname app-2");
    assert!(
        hello.starts_with("*14\r\n$6\r\nserver\r\n$5\r\nrotom\r\n"),
        "{hello}"
    );
    assert!(hello.contains("$2\r\nid\r\n:7\r\n"), "{hello}");
    assert_eq!(run("client getname"), "$5\r\napp-2\r\n");
    assert!(run("hello").starts_with("*14\r\n"));
}

#[test]
fn info_config_and_dirty() {
    let (db, client, server) = (&mut Db::default(), &mut Session::default(), &mut state());
    let mut run = |line: &str| run_with(db, client, server, line);
    run("set a 1");
    run("set b 2 ex 100");
    run("get a");
    run("set a"); // arity error: not a change
    run("incr a");
    run("incr b2x");
    run("lpush a x"); // wrong type: not a change
    let info = run("info");
    for field in [
        "# Server",
        "redis_version:",
        "rotom_version:",
        "tcp_port:6379",
        "# Clients",
        "# Persistence",
        "rdb_changes_since_last_save:4",
        "rdb_bgsave_in_progress:0",
        "# Stats",
        "total_commands_processed:6",
        "# Keyspace",
        "db0:keys=3,expires=1",
    ] {
        assert!(info.contains(field), "missing {field} in {info}");
    }
    let only = run("info keyspace");
    assert!(
        only.contains("db0:keys=3") && !only.contains("# Server"),
        "{only}"
    );
    assert!(run("info nope").starts_with("$0\r\n"));

    assert_eq!(run("config get port"), "*2\r\n$4\r\nport\r\n$4\r\n6379\r\n");
    assert_eq!(run("config get save"), "*2\r\n$4\r\nsave\r\n$0\r\n\r\n");
    assert_eq!(
        run("config get APPENDONLY"),
        "*2\r\n$10\r\nappendonly\r\n$2\r\nno\r\n"
    );
    assert!(run("config get *").starts_with("*12\r\n"));
    assert!(run("config get db*").starts_with("*2\r\n$10\r\ndbfilename\r\n"));
    assert_eq!(run("config get nope"), "*0\r\n");
    assert_eq!(
        run("config set port 1"),
        err("ERR CONFIG SET is not supported")
    );
    assert_eq!(run("dbsize"), ":3\r\n");
    assert_eq!(run("flushall"), "+OK\r\n");
    assert_eq!(run("flushdb async"), "+OK\r\n");
    assert_eq!(run("flushdb now"), err(SYNTAX));
    assert_eq!(run("dbsize"), ":0\r\n");
}
