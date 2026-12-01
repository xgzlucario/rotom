//! End-to-end tests over TCP against a server on an ephemeral port.

use rotom::config::{Config, SaveRule, parse_save};
use rotom::server::Server;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

fn config(dir: &Path, save: Vec<SaveRule>) -> Config {
    Config {
        bind: [127, 0, 0, 1].into(),
        port: 0,
        dir: dir.into(),
        save,
        ..Config::default()
    }
}

fn start_with(config: Config) -> (SocketAddr, JoinHandle<io::Result<()>>) {
    let mut srv = Server::new(config).unwrap();
    let addr = srv.local_addr().unwrap();
    (addr, std::thread::spawn(move || srv.run()))
}

/// A server without save rules: it never writes to the disk on its own.
fn start() -> SocketAddr {
    start_with(config(Path::new("."), vec![])).0
}

/// A fresh, empty directory for one test.
fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rotom-it-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A client that reads whole replies.
struct Conn {
    w: TcpStream,
    r: BufReader<TcpStream>,
}

impl Conn {
    fn new(addr: SocketAddr) -> Conn {
        let w = connect(addr);
        Conn {
            r: BufReader::new(w.try_clone().unwrap()),
            w,
        }
    }

    /// Sends a command and returns its raw reply.
    fn call(&mut self, args: &[&str]) -> String {
        let args: Vec<&[u8]> = args.iter().map(|a| a.as_bytes()).collect();
        self.w.write_all(&encode(&args)).unwrap();
        let mut out = String::new();
        self.read_reply(&mut out);
        out
    }

    fn read_reply(&mut self, out: &mut String) {
        let mut line = String::new();
        self.r.read_line(&mut line).unwrap();
        out.push_str(&line);
        let n: i64 = line[1..].trim().parse().unwrap_or(0);
        match line.as_bytes()[0] {
            b'$' if n >= 0 => {
                let mut data = vec![0; n as usize + 2];
                self.r.read_exact(&mut data).unwrap();
                out.push_str(&String::from_utf8_lossy(&data));
            }
            b'*' => (0..n).for_each(|_| self.read_reply(out)),
            _ => {}
        }
    }

    /// Reads until the server closes the connection.
    fn closed(&mut self) -> bool {
        let mut rest = Vec::new();
        self.r.read_to_end(&mut rest).is_ok() && rest.is_empty()
    }
}

/// Polls `f` until it holds, for up to 10 seconds.
fn eventually(what: &str, mut f: impl FnMut() -> bool) {
    let start = Instant::now();
    while !f() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "timed out waiting for {what}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn connect(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s
}

fn encode(args: &[&[u8]]) -> Vec<u8> {
    let mut b = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        b.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        b.extend_from_slice(a);
        b.extend_from_slice(b"\r\n");
    }
    b
}

/// Reads until exactly `want` bytes arrived.
fn read_exact(s: &mut TcpStream, want: usize) -> Vec<u8> {
    let mut buf = vec![0; want];
    s.read_exact(&mut buf).unwrap();
    buf
}

#[test]
fn request_reply() {
    let mut s = connect(start());
    s.write_all(&encode(&[b"SET", b"k", b"v"])).unwrap();
    assert_eq!(read_exact(&mut s, 5), b"+OK\r\n");
    s.write_all(b"get k\r\n").unwrap(); // inline
    assert_eq!(read_exact(&mut s, 7), b"$1\r\nv\r\n");
}

#[test]
fn pipelined_and_split() {
    let mut s = connect(start());
    let mut req = Vec::new();
    for _ in 0..10_000 {
        req.extend_from_slice(&encode(&[b"INCR", b"n"]));
    }
    // send in odd-sized pieces, so commands are split across reads
    for chunk in req.chunks(777) {
        s.write_all(chunk).unwrap();
    }
    let want: Vec<u8> = (1..=10_000)
        .flat_map(|i| format!(":{i}\r\n").into_bytes())
        .collect();
    assert_eq!(read_exact(&mut s, want.len()), want);
}

#[test]
fn large_reply_uses_writable_event() {
    let mut s = connect(start());
    let big = vec![b'x'; 8 << 20];
    s.write_all(&encode(&[b"SET", b"big", &big])).unwrap();
    assert_eq!(read_exact(&mut s, 5), b"+OK\r\n");
    // ask for it several times before reading: replies exceed the socket buffer
    let get = encode(&[b"GET", b"big"]);
    for _ in 0..4 {
        s.write_all(&get).unwrap();
    }
    let header = format!("${}\r\n", big.len()).into_bytes();
    for _ in 0..4 {
        let got = read_exact(&mut s, header.len() + big.len() + 2);
        assert_eq!(&got[..header.len()], &header[..]);
        assert!(got[header.len()..header.len() + big.len()] == big[..]);
    }
}

#[test]
fn protocol_error_closes() {
    let mut s = connect(start());
    s.write_all(b"*1\r\n:x\r\n").unwrap();
    let mut out = Vec::new();
    s.read_to_end(&mut out).unwrap(); // returns at EOF
    assert_eq!(out, b"-ERR Protocol error: expected '$'\r\n");
}

#[test]
fn many_clients() {
    let addr = start();
    let handles: Vec<_> = (0..20)
        .map(|i| {
            std::thread::spawn(move || {
                let mut s = connect(addr);
                for j in 0..200 {
                    let v = format!("{i}-{j}");
                    s.write_all(&encode(&[
                        b"rpush",
                        format!("l{i}").as_bytes(),
                        v.as_bytes(),
                    ]))
                    .unwrap();
                    let want = format!(":{}\r\n", j + 1);
                    assert_eq!(read_exact(&mut s, want.len()), want.as_bytes());
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
}

#[test]
fn active_expire_removes_untouched_keys() {
    let mut s = connect(start());
    let mut req = Vec::new();
    for i in 0..500 {
        req.extend_from_slice(&encode(&[
            b"SET",
            format!("t{i}").as_bytes(),
            b"v",
            b"PX",
            b"50",
        ]));
    }
    for i in 0..10 {
        req.extend_from_slice(&encode(&[b"SET", format!("p{i}").as_bytes(), b"v"]));
    }
    s.write_all(&req).unwrap();
    assert_eq!(read_exact(&mut s, 510 * 5), b"+OK\r\n".repeat(510));

    // DBSIZE does not touch keys: only the cron can remove them
    let dbsize = encode(&[b"DBSIZE"]);
    let mut last = Vec::new();
    for _ in 0..50 {
        std::thread::sleep(Duration::from_millis(50));
        s.write_all(&dbsize).unwrap();
        let mut buf = [0u8; 16];
        let n = s.read(&mut buf).unwrap();
        last = buf[..n].to_vec();
        if last == b":10\r\n" {
            return;
        }
    }
    panic!("dbsize still {:?}", String::from_utf8_lossy(&last));
}

#[test]
fn snapshot_save_and_reload() {
    let dir = temp_dir("snapshot");
    let (addr, _) = start_with(config(&dir, vec![]));
    let mut c = Conn::new(addr);
    assert_eq!(c.call(&["SET", "a", "1"]), "+OK\r\n");
    assert_eq!(c.call(&["SET", "t", "v", "EX", "100"]), "+OK\r\n");
    assert_eq!(c.call(&["RPUSH", "l", "x", "y"]), ":2\r\n");
    assert_eq!(c.call(&["ZADD", "z", "1.5", "m"]), ":1\r\n");
    assert!(
        c.call(&["INFO", "persistence"])
            .contains("rdb_changes_since_last_save:4")
    );
    assert_eq!(c.call(&["SAVE"]), "+OK\r\n");
    assert!(
        c.call(&["INFO", "persistence"])
            .contains("rdb_changes_since_last_save:0")
    );
    assert!(dir.join("dump.rdb").exists());

    assert_eq!(c.call(&["SADD", "s", "m"]), ":1\r\n");
    assert_eq!(c.call(&["BGSAVE"]), "+Background saving started\r\n");
    eventually("the background save", || {
        c.call(&["INFO", "persistence"])
            .contains("rdb_bgsave_in_progress:0")
    });
    let info = c.call(&["INFO", "persistence"]);
    assert!(
        info.contains("rdb_last_bgsave_status:ok")
            && info.contains("rdb_changes_since_last_save:0"),
        "{info}"
    );
    assert!(c.call(&["LASTSAVE"]).starts_with(':'));

    // a second server loads the snapshot
    let (addr2, _) = start_with(config(&dir, vec![]));
    let mut c2 = Conn::new(addr2);
    assert_eq!(c2.call(&["DBSIZE"]), ":5\r\n");
    assert_eq!(c2.call(&["GET", "a"]), "$1\r\n1\r\n");
    assert!(matches!(
        &c2.call(&["TTL", "t"])[..],
        ":99\r\n" | ":100\r\n"
    ));
    assert_eq!(
        c2.call(&["LRANGE", "l", "0", "-1"]),
        "*2\r\n$1\r\nx\r\n$1\r\ny\r\n"
    );
    assert_eq!(c2.call(&["ZSCORE", "z", "m"]), "$3\r\n1.5\r\n");
    assert_eq!(c2.call(&["SMEMBERS", "s"]), "*1\r\n$1\r\nm\r\n");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn shutdown_saves_with_save_rules() {
    let dir = temp_dir("shutdown");
    let (addr, handle) = start_with(config(&dir, parse_save("3600 1").unwrap()));
    let mut c = Conn::new(addr);
    assert_eq!(c.call(&["SET", "k", "v"]), "+OK\r\n");
    assert_eq!(c.call(&["SHUTDOWN", "bogus"]), "-ERR syntax error\r\n");
    c.w.write_all(&encode(&[b"SHUTDOWN"])).unwrap();
    assert!(c.closed(), "no reply expected");
    handle.join().unwrap().unwrap();

    let (addr, handle) = start_with(config(&dir, vec![]));
    let mut c = Conn::new(addr);
    assert_eq!(c.call(&["GET", "k"]), "$1\r\nv\r\n");
    // without save rules, SHUTDOWN does not save unless asked to
    assert_eq!(c.call(&["SET", "k", "w"]), "+OK\r\n");
    c.w.write_all(&encode(&[b"SHUTDOWN"])).unwrap();
    assert!(c.closed());
    handle.join().unwrap().unwrap();
    let (addr, _) = start_with(config(&dir, vec![]));
    assert_eq!(Conn::new(addr).call(&["GET", "k"]), "$1\r\nv\r\n");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn client_handshakes() {
    let mut c = Conn::new(start());
    // what redis-py, go-redis and others send on connect
    assert_eq!(
        c.call(&["HELLO", "3"]),
        "-NOPROTO unsupported protocol version\r\n"
    );
    assert!(c.call(&["HELLO", "2"]).starts_with("*14\r\n"));
    assert_eq!(
        c.call(&["CLIENT", "SETINFO", "LIB-NAME", "redis-py"]),
        "+OK\r\n"
    );
    assert_eq!(
        c.call(&["CLIENT", "SETINFO", "LIB-VER", "5.0.0"]),
        "+OK\r\n"
    );
    assert_eq!(c.call(&["CLIENT", "SETNAME", "worker"]), "+OK\r\n");
    assert_eq!(c.call(&["SELECT", "0"]), "+OK\r\n");
    assert_eq!(c.call(&["PING"]), "+PONG\r\n");
    let id = c.call(&["CLIENT", "ID"]);
    let mut c2 = Conn::new_from(&c);
    assert_ne!(c2.call(&["CLIENT", "ID"]), id);
    assert_eq!(c2.call(&["CLIENT", "GETNAME"]), "$-1\r\n");
    assert!(
        c2.call(&["INFO", "clients"])
            .contains("connected_clients:2")
    );
}

impl Conn {
    fn new_from(other: &Conn) -> Conn {
        Conn::new(other.w.peer_addr().unwrap())
    }
}

// ---- tests of the binary ----

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Runs the rotom binary through `sh`, so that `prefix` can set limits.
/// A spawned server, killed when dropped: a failing test does not leave
/// it running.
struct Rotom(Child);

impl std::ops::Deref for Rotom {
    type Target = Child;
    fn deref(&self) -> &Child {
        &self.0
    }
}

impl std::ops::DerefMut for Rotom {
    fn deref_mut(&mut self) -> &mut Child {
        &mut self.0
    }
}

impl Drop for Rotom {
    fn drop(&mut self) {
        if let Ok(None) = self.0.try_wait() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn spawn_rotom(prefix: &str, args: &str) -> Rotom {
    let bin = env!("CARGO_BIN_EXE_rotom");
    Command::new("sh")
        .arg("-c")
        .arg(format!("{prefix} exec '{bin}' --bind 127.0.0.1 {args}"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map(Rotom)
        .unwrap()
}

fn wait_ready(port: u16) -> SocketAddr {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    eventually("the server to listen", || TcpStream::connect(addr).is_ok());
    addr
}

fn wait_exit(child: &mut Child) -> std::process::ExitStatus {
    let start = Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "server did not exit"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn sigterm_saves_and_exits() {
    let dir = temp_dir("sigterm");
    let port = free_port();
    let args = format!("--port {port} --dir '{}' --save '3600 1'", dir.display());
    let mut child = spawn_rotom("", &args);
    let mut c = Conn::new(wait_ready(port));
    assert_eq!(c.call(&["SET", "k", "v"]), "+OK\r\n");
    // SAFETY: plain kill(2) on our own child
    unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
    assert!(wait_exit(&mut child).success());
    assert!(dir.join("dump.rdb").exists());

    let mut child = spawn_rotom("", &args);
    let mut c = Conn::new(wait_ready(port));
    assert_eq!(c.call(&["GET", "k"]), "$1\r\nv\r\n");
    unsafe { libc::kill(child.id() as i32, libc::SIGINT) };
    assert!(wait_exit(&mut child).success());
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Linux only: macOS resets the queued connections when accept fails with
/// EMFILE, so there is nothing left to recover.
#[cfg(target_os = "linux")]
#[test]
fn accept_recovers_from_fd_exhaustion() {
    let port = free_port();
    // killed when dropped, at the end of the test
    let _server = spawn_rotom("ulimit -n 24 &&", &format!("--port {port} --save ''"));
    let addr = wait_ready(port);

    // More connections than descriptors: the extra ones wait in the backlog.
    let mut conns: Vec<TcpStream> = (0..40).map(|_| TcpStream::connect(addr).unwrap()).collect();
    let answers = |c: &mut TcpStream| {
        c.set_read_timeout(Some(Duration::from_millis(300)))
            .unwrap();
        let _ = c.write_all(b"PING\r\n");
        let mut buf = [0u8; 7];
        c.read_exact(&mut buf).is_ok() && &buf == b"+PONG\r\n"
    };
    let (mut served, mut waiting) = (Vec::new(), Vec::new());
    for mut c in conns.drain(..) {
        if answers(&mut c) {
            served.push(c)
        } else {
            waiting.push(c)
        }
    }
    assert!(!waiting.is_empty(), "the limit did not apply");
    assert!(!served.is_empty());

    // Free descriptors: the server must pick up the waiting connections
    // although no new connection arrives to wake the listener.
    // Each closed connection frees one descriptor for a waiting one, whose
    // PING (sent above) is answered once it is accepted.
    let expected = served.len().min(waiting.len());
    drop(served);
    // Connections are accepted in order: the first `expected` are served.
    for (i, c) in waiting.iter_mut().take(expected).enumerate() {
        c.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut buf = [0u8; 7];
        let ok = c.read_exact(&mut buf).is_ok() && &buf == b"+PONG\r\n";
        assert!(ok, "waiting connection {i} not served");
    }
}
