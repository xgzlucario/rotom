//! The server: clients, query processing and replies, driven by the `ae`
//! event loop like redis' `server.c` / `networking.c`.
//!
//! 1. `accept_handler` accepts connections and registers a readable event
//!    handled by `read_query_from_client`.
//! 2. `read_query_from_client` reads into the query buffer and executes
//!    every complete command in it; replies are appended to the client's
//!    reply buffer and the client is queued in `pending_writes`.
//! 3. `before_sleep` writes the queued replies to the sockets directly
//!    (`handle_clients_with_pending_writes`). Only a reply that does not fit
//!    into the socket buffer registers a writable event, handled by
//!    `send_reply_to_client`.
//! 4. `server_cron` runs every 100 ms and deletes expired keys.

use crate::ae::{EventLoop, READABLE, WRITABLE};
use crate::cmd;
use crate::db::Db;
use crate::resp::{self, Args, Writer};
use mio::Token;
use mio::net::{TcpListener, TcpStream};
use slab::Slab;
use std::io::{self, ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::ops::Range;
use std::time::Duration;

/// Minimal free space in the query buffer before each read.
const READ_CHUNK: usize = 16 * 1024;
/// Bounds the unprocessed input of a client.
const MAX_QUERY_LEN: usize = 128 << 20;
/// Initial and idle size of a reply buffer.
const REPLY_BUF_SIZE: usize = 16 * 1024;
/// Reads per readable event before yielding to other clients.
const MAX_READS_PER_EVENT: usize = 16;
/// Period of the cron, like redis' default `hz 10`.
const CRON_PERIOD: Duration = Duration::from_millis(100);
/// redis spends at most 25% of each cron period on active expire.
const ACTIVE_EXPIRE_BUDGET: Duration = Duration::from_millis(25);

type Loop = EventLoop<Server>;

/// Token 0 is the listener; client `id` (its slab key) is token `id + 1`.
const LISTENER: Token = Token(0);

fn client_token(id: usize) -> Token {
    Token(id + 1)
}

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
    /// Queued in `pending_writes` / `pending_reads`.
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
    fn process_input_buffer(&mut self, db: &mut Db) {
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
    listener: TcpListener,
    clients: Slab<Client>,
    db: Db,
    /// Clients with replies to write in `before_sleep`.
    pending_writes: Vec<usize>,
    /// Clients that may have more input than one event's worth of reads.
    pending_reads: Vec<usize>,
}

impl Server {
    pub fn bind(addr: SocketAddr) -> io::Result<Server> {
        Ok(Server {
            listener: TcpListener::bind(addr)?,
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
        let mut el = Loop::new()?;
        el.create_file_event(&mut self.listener, LISTENER, READABLE, Self::accept_handler)?;
        el.create_time_event(CRON_PERIOD, Self::server_cron);
        el.set_before_sleep(Self::before_sleep);
        el.main(self)
    }

    fn server_cron(&mut self, _: &mut Loop, _: u64) -> Option<Duration> {
        self.db.active_expire(ACTIVE_EXPIRE_BUDGET);
        Some(CRON_PERIOD)
    }

    fn before_sleep(&mut self, el: &mut Loop) {
        for id in std::mem::take(&mut self.pending_reads) {
            if let Some(c) = self.clients.get_mut(id) {
                c.queued_read = false;
                self.read_from_client(el, id);
            }
        }
        self.handle_clients_with_pending_writes(el);
        if !self.pending_reads.is_empty() {
            el.dont_wait();
        }
    }

    fn accept_handler(&mut self, el: &mut Loop, _: Token) {
        // edge triggered: accept until the backlog is empty
        loop {
            match self.listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nodelay(true);
                    let entry = self.clients.vacant_entry();
                    let token = client_token(entry.key());
                    match el.create_file_event(
                        &mut stream,
                        token,
                        READABLE,
                        Self::read_query_from_client,
                    ) {
                        Ok(()) => {
                            entry.insert(Client::new(stream));
                        }
                        Err(e) => eprintln!("register client: {e}"),
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => {
                    eprintln!("accept: {e}");
                    return;
                }
            }
        }
    }

    fn free_client(&mut self, el: &mut Loop, id: usize) {
        if let Some(mut c) = self.clients.try_remove(id) {
            let _ = el.delete_file_event(&mut c.stream, client_token(id), READABLE | WRITABLE);
        }
    }

    fn read_query_from_client(&mut self, el: &mut Loop, token: Token) {
        self.read_from_client(el, token.0 - 1);
    }

    fn read_from_client(&mut self, el: &mut Loop, id: usize) {
        let token = client_token(id);
        for _ in 0..MAX_READS_PER_EVENT {
            let Some(c) = self.clients.get_mut(id) else {
                return;
            };
            c.make_room();
            let space = c.query.len() - c.qlen;
            match c.stream.read(&mut c.query[c.qlen..]) {
                Ok(0) => return self.free_client(el, id), // closed by peer
                Ok(n) => {
                    c.qlen += n;
                    if c.qlen - c.qpos > MAX_QUERY_LEN {
                        eprintln!(
                            "client {id}: query buffer exceeds {MAX_QUERY_LEN} bytes, closing"
                        );
                        return self.free_client(el, id);
                    }
                    c.process_input_buffer(&mut self.db);
                    // Queue the reply for before_sleep, unless a writable
                    // event already takes care of it.
                    if c.has_pending_reply()
                        && !c.queued_write
                        && el.file_events(token) & WRITABLE == 0
                    {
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
                Err(_) => return self.free_client(el, id),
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

    fn handle_clients_with_pending_writes(&mut self, el: &mut Loop) {
        let mut pending = std::mem::take(&mut self.pending_writes);
        for &id in &pending {
            if let Some(c) = self.clients.get_mut(id) {
                c.queued_write = false;
                self.write_to_client(el, id);
            }
        }
        pending.clear();
        self.pending_writes = pending; // keep the allocation
    }

    /// The writable handler, registered while a reply is left over.
    fn send_reply_to_client(&mut self, el: &mut Loop, token: Token) {
        self.write_to_client(el, token.0 - 1);
    }

    /// Writes as much pending output as the socket accepts. The rest is
    /// left to a writable event, removed again once everything is sent.
    fn write_to_client(&mut self, el: &mut Loop, id: usize) {
        let token = client_token(id);
        let Some(c) = self.clients.get_mut(id) else {
            return;
        };
        while c.has_pending_reply() {
            match c.stream.write(&c.reply.bytes()[c.sentlen..]) {
                Ok(0) => return self.free_client(el, id),
                Ok(n) => c.sentlen += n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    if el.file_events(token) & WRITABLE == 0
                        && el
                            .create_file_event(
                                &mut c.stream,
                                token,
                                WRITABLE,
                                Self::send_reply_to_client,
                            )
                            .is_err()
                    {
                        self.free_client(el, id);
                    }
                    return;
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return self.free_client(el, id),
            }
        }
        c.reply.reset();
        c.reply.shrink(REPLY_BUF_SIZE);
        c.sentlen = 0;
        let unregister_failed = el.file_events(token) & WRITABLE != 0
            && el
                .delete_file_event(&mut c.stream, token, WRITABLE)
                .is_err();
        if c.close_after_reply || unregister_failed {
            self.free_client(el, id);
        }
    }
}
