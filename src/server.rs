//! The server: a single-threaded event loop in the style of redis' ae,
//! on top of mio (epoll on Linux, kqueue on macOS/BSD).
//!
//! 1. A readable client socket is read into its query buffer, and every
//!    complete command in it is executed; replies are appended to the
//!    client's reply buffer and the client is queued.
//! 2. Before polling again, queued replies are written to the sockets
//!    directly. Only a reply that does not fit into the socket buffer
//!    registers a writable event.
//!
//! 3. Every CRON_PERIOD, `cron` deletes expired keys.
//!
//! mio is edge triggered: a readiness event is reported once, so sockets
//! must be drained (see `read_from_client`).

use crate::cmd;
use crate::db::Db;
use crate::resp::{self, Args, Writer};
use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Registry, Token};
use slab::Slab;
use std::io::{self, ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::ops::Range;
use std::time::{Duration, Instant};

const LISTENER: Token = Token(usize::MAX - 1);
/// Minimal free space in the query buffer before each read.
const READ_CHUNK: usize = 16 * 1024;
/// Bounds the unprocessed input of a client.
const MAX_QUERY_LEN: usize = 128 << 20;
/// Initial and idle size of a reply buffer.
const REPLY_BUF_SIZE: usize = 16 * 1024;
/// Reads per readable event before yielding to other clients.
const MAX_READS_PER_EVENT: usize = 16;
/// Period of the cron (active expire), like redis' default `hz 10`.
const CRON_PERIOD: Duration = Duration::from_millis(100);
/// redis spends at most 25% of each cron period on active expire.
const ACTIVE_EXPIRE_BUDGET: Duration = Duration::from_millis(25);

struct Client {
    stream: TcpStream,
    /// `query[qpos..qlen]` is received but not yet processed input. The
    /// buffer is zero-filled to its full length, so reads need no unsafe.
    query: Vec<u8>,
    qpos: usize,
    qlen: usize,
    argv: Vec<Range<usize>>,
    /// `reply.bytes()[sentlen..]` is pending output.
    reply: Writer,
    sentlen: usize,
    /// Close once pending output is flushed, e.g. after a protocol error.
    close_after_reply: bool,
    /// A writable event is registered.
    writable: bool,
    queued_write: bool,
    queued_read: bool,
}

impl Client {
    fn new(stream: TcpStream) -> Self {
        Client {
            stream,
            query: vec![0; READ_CHUNK],
            qpos: 0,
            qlen: 0,
            argv: Vec::with_capacity(8),
            reply: Writer::with_capacity(REPLY_BUF_SIZE),
            sentlen: 0,
            close_after_reply: false,
            writable: false,
            queued_write: false,
            queued_read: false,
        }
    }

    fn has_pending_reply(&self) -> bool {
        self.sentlen < self.reply.len()
    }

    /// Ensures at least READ_CHUNK bytes of free space after `qlen`.
    fn make_room(&mut self) {
        if self.query.len() - self.qlen >= READ_CHUNK {
            return;
        }
        if self.qpos > 0 {
            self.query.copy_within(self.qpos..self.qlen, 0);
            self.qlen -= self.qpos;
            self.qpos = 0;
        }
        if self.query.len() - self.qlen < READ_CHUNK {
            let size = (2 * self.query.len()).max(self.qlen + READ_CHUNK);
            self.query.resize(size, 0);
        }
    }

    /// Executes every complete command in the query buffer.
    fn process_input(&mut self, db: &mut Db) {
        while self.qpos < self.qlen && !self.close_after_reply {
            let buf = &self.query[self.qpos..self.qlen];
            match resp::read_command(buf, &mut self.argv) {
                Ok(n) => {
                    if !self.argv.is_empty() {
                        cmd::execute(db, Args::new(buf, &self.argv), &mut self.reply);
                    }
                    self.qpos += n;
                }
                Err(resp::ParseError::Incomplete) => break,
                Err(e) => {
                    self.reply.error(&format!("ERR Protocol error: {e}"));
                    self.close_after_reply = true;
                }
            }
        }
        if self.qpos == self.qlen {
            self.qpos = 0;
            self.qlen = 0;
        }
    }
}

pub struct Server {
    poll: Poll,
    listener: TcpListener,
    clients: Slab<Client>,
    db: Db,
    /// Clients with replies to write before the next poll.
    pending_writes: Vec<usize>,
    /// Clients that may have more input than one event's worth of reads.
    pending_reads: Vec<usize>,
}

impl Server {
    pub fn bind(addr: SocketAddr) -> io::Result<Server> {
        let poll = Poll::new()?;
        let mut listener = TcpListener::bind(addr)?;
        poll.registry()
            .register(&mut listener, LISTENER, Interest::READABLE)?;
        Ok(Server {
            poll,
            listener,
            clients: Slab::new(),
            db: Db::default(),
            pending_writes: Vec::new(),
            pending_reads: Vec::new(),
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serves forever.
    pub fn run(&mut self) -> io::Result<()> {
        let mut events = Events::with_capacity(1024);
        let mut next_cron = Instant::now() + CRON_PERIOD;
        loop {
            self.before_sleep();
            // Clients with unread input are served again without blocking.
            let timeout = if self.pending_reads.is_empty() {
                next_cron.saturating_duration_since(Instant::now())
            } else {
                Duration::ZERO
            };
            let timeout = Some(timeout);
            if let Err(e) = self.poll.poll(&mut events, timeout) {
                if e.kind() == ErrorKind::Interrupted {
                    continue;
                }
                return Err(e);
            }
            for ev in events.iter() {
                match ev.token() {
                    LISTENER => self.accept(),
                    Token(id) => {
                        if ev.is_readable() || ev.is_read_closed() || ev.is_error() {
                            self.read_from_client(id);
                        }
                        if ev.is_writable() {
                            self.send_reply(id);
                        }
                    }
                }
            }
            let now = Instant::now();
            if now >= next_cron {
                self.cron();
                // skip missed periods instead of running them back to back
                next_cron += CRON_PERIOD;
                if next_cron <= now {
                    next_cron = now + CRON_PERIOD;
                }
            }
        }
    }

    fn cron(&mut self) {
        self.db.active_expire(ACTIVE_EXPIRE_BUDGET);
    }

    fn before_sleep(&mut self) {
        for id in std::mem::take(&mut self.pending_reads) {
            if let Some(c) = self.clients.get_mut(id) {
                c.queued_read = false;
                self.read_from_client(id);
            }
        }
        let mut pending = std::mem::take(&mut self.pending_writes);
        for &id in &pending {
            if let Some(c) = self.clients.get_mut(id) {
                c.queued_write = false;
                self.write_to_client(id);
            }
        }
        pending.clear();
        self.pending_writes = pending; // keep the allocation
    }

    fn accept(&mut self) {
        // edge triggered: accept until the backlog is empty
        loop {
            match self.listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nodelay(true);
                    let entry = self.clients.vacant_entry();
                    let token = Token(entry.key());
                    match self
                        .poll
                        .registry()
                        .register(&mut stream, token, Interest::READABLE)
                    {
                        Ok(()) => {
                            entry.insert(Client::new(stream));
                        }
                        Err(e) => eprintln!("register client: {e}"),
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => {
                    eprintln!("accept: {e}");
                    return;
                }
            }
        }
    }

    fn free_client(&mut self, id: usize) {
        if let Some(mut c) = self.clients.try_remove(id) {
            let _ = self.poll.registry().deregister(&mut c.stream);
        }
    }

    fn read_from_client(&mut self, id: usize) {
        for _ in 0..MAX_READS_PER_EVENT {
            let Some(c) = self.clients.get_mut(id) else {
                return;
            };
            c.make_room();
            let space = c.query.len() - c.qlen;
            match c.stream.read(&mut c.query[c.qlen..]) {
                Ok(0) => return self.free_client(id), // closed by peer
                Ok(n) => {
                    c.qlen += n;
                    if c.qlen - c.qpos > MAX_QUERY_LEN {
                        eprintln!(
                            "client {id}: query buffer exceeds {MAX_QUERY_LEN} bytes, closing"
                        );
                        return self.free_client(id);
                    }
                    c.process_input(&mut self.db);
                    if c.has_pending_reply() && !c.queued_write && !c.writable {
                        c.queued_write = true;
                        self.pending_writes.push(id);
                    }
                    // A short read drained the socket: new data will raise a
                    // new event, so the WouldBlock read can be skipped.
                    if n < space || c.close_after_reply {
                        return;
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return self.free_client(id),
            }
        }
        // Still more input: continue in the next iteration, after other clients.
        if let Some(c) = self.clients.get_mut(id)
            && !c.queued_read
        {
            c.queued_read = true;
            self.pending_reads.push(id);
        }
    }

    /// Writes as much pending output as the socket accepts, registering a
    /// writable event for the rest.
    fn write_to_client(&mut self, id: usize) {
        let Some(c) = self.clients.get_mut(id) else {
            return;
        };
        let registry = self.poll.registry();
        while c.has_pending_reply() {
            match c.stream.write(&c.reply.bytes()[c.sentlen..]) {
                Ok(0) => return self.free_client(id),
                Ok(n) => c.sentlen += n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    if !c.writable && set_interest(registry, c, id, true).is_err() {
                        self.free_client(id);
                    }
                    return;
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return self.free_client(id),
            }
        }
        c.reply.reset();
        c.reply.shrink(REPLY_BUF_SIZE);
        c.sentlen = 0;
        if c.close_after_reply || (c.writable && set_interest(registry, c, id, false).is_err()) {
            self.free_client(id);
        }
    }

    fn send_reply(&mut self, id: usize) {
        if self.clients.get(id).is_some_and(|c| c.writable) {
            self.write_to_client(id);
        }
    }
}

fn set_interest(registry: &Registry, c: &mut Client, id: usize, writable: bool) -> io::Result<()> {
    let interest = if writable {
        Interest::READABLE | Interest::WRITABLE
    } else {
        Interest::READABLE
    };
    registry.reregister(&mut c.stream, Token(id), interest)?;
    c.writable = writable;
    Ok(())
}
