//! End-to-end tests over TCP against a server on an ephemeral port.

use rotom::server::Server;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

fn start() -> SocketAddr {
    let mut srv = Server::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = srv.local_addr().unwrap();
    std::thread::spawn(move || srv.run());
    addr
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
