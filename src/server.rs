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
//! 4. `server_cron` runs every 100 ms: active expire, snapshots, signals.
//!
//! A client whose pending output exceeds `REPLY_PAUSE_LIMIT` is paused: its
//! commands are not executed and its socket is not read until the output
//! drains, so a client that does not read its replies cannot exhaust memory.

use crate::ae::{EventLoop, READABLE, WRITABLE};
use crate::cmd::{self, Ctx, Session};
use crate::config::Config;
use crate::db::Db;
use crate::rdb::{self, Snapshots};
use crate::resp::{self, Args, Writer};
use mio::Token;
use mio::net::{TcpListener, TcpStream};
use slab::Slab;
use std::io::{self, ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Minimal free space in the query buffer before each read, and the size of
/// the shared query buffer.
const READ_CHUNK: usize = 16 * 1024;
/// Bounds the unprocessed input of a client.
const MAX_QUERY_LEN: usize = 128 << 20;
/// A reply buffer grows as needed, and is released when sent past this size.
const REPLY_BUF_SIZE: usize = 16 * 1024;
/// A client with more pending output than this is paused.
const REPLY_PAUSE_LIMIT: usize = 64 << 20;
/// Sent output is dropped from the front of the reply buffer past this size.
const REPLY_COMPACT_MIN: usize = 1 << 20;
/// Reads per readable event before yielding to other clients.
const MAX_READS_PER_EVENT: usize = 16;
/// Period of the cron, like redis' default `hz 10`.
const CRON_PERIOD: Duration = Duration::from_millis(100);
/// redis spends at most 25% of each cron period on active expire.
const ACTIVE_EXPIRE_BUDGET: Duration = Duration::from_millis(25);
/// Delay before accepting again after an error such as EMFILE.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

type Loop = EventLoop<Server>;

// mimalloc is the binary's allocator (main.rs); this links it in tests too.
use libmimalloc_sys as _;
unsafe extern "C" {
    /// Frees unused memory, and returns pages free for long enough to the OS.
    fn mi_collect(force: bool);
}

/// Token 0 is the listener; client `id` (its slab key) is token `id + 1`.
const LISTENER: Token = Token(0);

fn client_token(id: usize) -> Token {
    Token(id + 1)
}

/// Set by SIGTERM / SIGINT; the cron shuts the server down.
static SHUTDOWN_SIGNAL: AtomicBool = AtomicBool::new(false);

/// Installs SIGTERM / SIGINT handlers: the first signal shuts down
/// gracefully (saving a snapshot when save rules are configured), a second
/// one exits immediately. Also needed as PID 1 in a container, where the
/// kernel ignores signals without a handler.
pub fn install_signal_handlers() {
    extern "C" fn on_signal(_: libc::c_int) {
        if SHUTDOWN_SIGNAL.swap(true, Ordering::SeqCst) {
            // SAFETY: _exit is async-signal-safe.
            unsafe { libc::_exit(1) }
        }
    }
    for sig in [libc::SIGTERM, libc::SIGINT] {
        // SAFETY: the handler only touches an atomic and calls _exit.
        unsafe { libc::signal(sig, on_signal as *const () as libc::sighandler_t) };
    }
}

#[derive(Debug, Default)]
pub struct Stats {
    pub clients: usize,
    pub connections: u64,
    pub commands: u64,
}

/// Server-wide state visible to commands.
pub struct ServerState {
    pub config: Config,
    pub snapshots: Snapshots,
    pub stats: Stats,
    pub started: Instant,
    /// Set once the server should stop.
    pub shutdown: bool,
}

impl ServerState {
    pub fn new(config: Config) -> Self {
        let snapshots = Snapshots::new(config.rdb_path(), config.save.clone());
        ServerState {
            config,
            snapshots,
            stats: Stats::default(),
            started: Instant::now(),
            shutdown: false,
        }
    }

    /// Prepares to stop: waits for a background save, then saves if `save`
    /// is set or, by default, if save rules are configured. On error the
    /// server keeps running.
    pub fn prepare_shutdown(&mut self, db: &Db, save: Option<bool>) -> io::Result<()> {
        self.snapshots.finish_background(true);
        if save.unwrap_or(!self.config.save.is_empty()) {
            println!(
                "saving the final snapshot to {}",
                self.snapshots.path().display()
            );
            self.snapshots.save(db)?;
        }
        self.shutdown = true;
        Ok(())
    }
}

struct Client {
    stream: TcpStream,
    session: Session,
    /// `query[qpos..qlen]` is received but not yet processed input. The
    /// buffer is zero-filled to its full length, so reads need no unsafe.
    /// Empty while there is no input: like redis, clients borrow the shared
    /// query buffer for a read and give it back once it is all processed,
    /// so that idle clients cost no buffer.
    query: Vec<u8>,
    qpos: usize,
    qlen: usize,
    argv: Vec<Range<usize>>,
    /// `reply.bytes()[sentlen..]` is pending output.
    reply: Writer,
    sentlen: usize,
    /// Close once pending output is flushed, e.g. after a protocol error.
    close_after_reply: bool,
    /// Too much pending output: neither read nor executed until it drains.
    paused: bool,
    /// Queued in `pending_writes` / `pending_reads`.
    queued_write: bool,
    queued_read: bool,
}

impl Client {
    fn new(stream: TcpStream, id: u64) -> Self {
        Client {
            stream,
            session: Session { id, name: None },
            query: Vec::new(),
            qpos: 0,
            qlen: 0,
            argv: Vec::with_capacity(8),
            reply: Writer::default(),
            sentlen: 0,
            close_after_reply: false,
            paused: false,
            queued_write: false,
            queued_read: false,
        }
    }

    fn pending_output(&self) -> usize {
        self.reply.len() - self.sentlen
    }

    fn has_pending_reply(&self) -> bool {
        self.pending_output() > 0
    }

    fn output_full(&self) -> bool {
        self.pending_output() > REPLY_PAUSE_LIMIT
    }

    /// Ensures at least READ_CHUNK bytes of free space after `qlen`, taking
    /// the shared buffer if the client has none.
    fn make_room(&mut self, shared: &mut Vec<u8>) {
        if self.query.is_empty() {
            self.query = std::mem::take(shared);
        }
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

    /// Executes the complete commands in the query buffer, until the output
    /// is full.
    fn process_input_buffer(&mut self, db: &mut Db, state: &mut ServerState) {
        while self.qpos < self.qlen && !self.close_after_reply && !self.output_full() {
            let buf = &self.query[self.qpos..self.qlen];
            match resp::read_command(buf, &mut self.argv) {
                Ok(n) => {
                    if !self.argv.is_empty() {
                        let mut ctx = Ctx {
                            db: &mut *db,
                            client: &mut self.session,
                            server: &mut *state,
                        };
                        cmd::execute(&mut ctx, Args::new(buf, &self.argv), &mut self.reply);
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

    /// Once all input is processed, gives the query buffer back as the
    /// shared one, or frees it if the shared one is in place or it grew.
    fn release_query(&mut self, shared: &mut Vec<u8>) {
        if self.qlen == 0 && !self.query.is_empty() {
            let query = std::mem::take(&mut self.query);
            if shared.is_empty() && query.len() == READ_CHUNK {
                *shared = query;
            }
        }
    }
}

pub struct Server {
    listener: TcpListener,
    clients: Slab<Client>,
    db: Db,
    state: ServerState,
    /// Clients with replies to write in `before_sleep`.
    pending_writes: Vec<usize>,
    /// Clients with input left: unread after MAX_READS_PER_EVENT reads, or
    /// unprocessed while paused.
    pending_reads: Vec<usize>,
    /// The query buffer lent to clients for reading (see `Client::query`).
    shared_query: Vec<u8>,
    /// A time event will retry accepting after an error.
    accept_retry: bool,
    /// Accepting fails (e.g. EMFILE): logged once, not on every retry.
    accept_failing: bool,
}

impl Server {
    /// Loads the snapshot, if any, and binds the listening socket.
    pub fn new(config: Config) -> io::Result<Server> {
        let path = config.rdb_path();
        let start = Instant::now();
        let db = match rdb::load_file(&path)? {
            Some(db) => {
                println!(
                    "loaded {} keys from {} in {:?}",
                    db.len(),
                    path.display(),
                    start.elapsed()
                );
                db
            }
            None => Db::default(),
        };
        Ok(Server {
            listener: TcpListener::bind(config.addr())?,
            clients: Slab::new(),
            db,
            state: ServerState::new(config),
            pending_writes: Vec::new(),
            pending_reads: Vec::new(),
            shared_query: Vec::new(),
            accept_retry: false,
            accept_failing: false,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serves until SHUTDOWN or a signal.
    pub fn run(&mut self) -> io::Result<()> {
        self.setup()?.main(self)
    }

    /// Creates the event loop and registers the server's handlers.
    fn setup(&mut self) -> io::Result<Loop> {
        let mut el = Loop::new()?;
        el.create_file_event(&mut self.listener, LISTENER, READABLE, Self::accept_handler)?;
        el.create_time_event(CRON_PERIOD, Self::server_cron);
        el.set_before_sleep(Self::before_sleep);
        Ok(el)
    }

    fn server_cron(&mut self, el: &mut Loop, _: u64) -> Option<Duration> {
        self.db.active_expire(ACTIVE_EXPIRE_BUDGET);
        self.state.snapshots.cron(&self.db);
        // mimalloc only returns freed pages to the OS when it is called, so
        // an idle server would keep e.g. the old table of a resized keyspace.
        unsafe { mi_collect(false) };
        if SHUTDOWN_SIGNAL.load(Ordering::SeqCst) && !self.state.shutdown {
            println!("received a shutdown signal");
            match self.state.prepare_shutdown(&self.db, None) {
                Ok(()) => el.stop(),
                Err(e) => {
                    eprintln!(
                        "cannot save the snapshot, not exiting: {e} (send the signal again to exit without saving)"
                    );
                }
            }
        }
        Some(CRON_PERIOD)
    }

    fn before_sleep(&mut self, el: &mut Loop) {
        for id in std::mem::take(&mut self.pending_reads) {
            if let Some(c) = self.clients.get_mut(id) {
                c.queued_read = false;
                self.resume_client(el, id);
            }
        }
        self.handle_clients_with_pending_writes(el);
        if self.state.shutdown {
            el.stop();
        } else if !self.pending_reads.is_empty() {
            el.dont_wait();
        }
    }

    fn accept_handler(&mut self, el: &mut Loop, _: Token) {
        // edge triggered: accept until the backlog is empty
        loop {
            match self.listener.accept() {
                Ok((mut stream, _)) => {
                    if self.accept_failing {
                        self.accept_failing = false;
                        println!("accepting connections again");
                    }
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
                            self.state.stats.connections += 1;
                            self.state.stats.clients += 1;
                            entry.insert(Client::new(stream, self.state.stats.connections));
                        }
                        Err(e) => eprintln!("register client: {e}"),
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::Interrupted | ErrorKind::ConnectionAborted
                    ) => {}
                Err(e) => {
                    // e.g. EMFILE. On Linux the pending connections stay in
                    // the backlog, and no new event would report them; macOS
                    // resets them instead.
                    if !self.accept_failing {
                        self.accept_failing = true;
                        eprintln!("accept: {e}, retrying every {ACCEPT_RETRY_DELAY:?}");
                    }
                    if !self.accept_retry {
                        self.accept_retry = true;
                        el.create_time_event(ACCEPT_RETRY_DELAY, Self::retry_accept);
                    }
                    return;
                }
            }
        }
    }

    fn retry_accept(&mut self, el: &mut Loop, _: u64) -> Option<Duration> {
        self.accept_retry = false;
        self.accept_handler(el, LISTENER);
        None
    }

    fn free_client(&mut self, el: &mut Loop, id: usize) {
        if let Some(mut c) = self.clients.try_remove(id) {
            let _ = el.delete_file_event(&mut c.stream, client_token(id), READABLE | WRITABLE);
            self.state.stats.clients -= 1;
        }
    }

    fn read_query_from_client(&mut self, el: &mut Loop, token: Token) {
        self.read_from_client(el, token.0 - 1);
    }

    /// Queues the reply of client `id` for `before_sleep`, unless a writable
    /// event already takes care of it.
    fn queue_reply(&mut self, el: &Loop, id: usize) {
        let c = &mut self.clients[id];
        if c.has_pending_reply()
            && !c.queued_write
            && el.file_events(client_token(id)) & WRITABLE == 0
        {
            c.queued_write = true;
            self.pending_writes.push(id);
        }
    }

    fn queue_read(&mut self, id: usize) {
        let c = &mut self.clients[id];
        if !c.queued_read {
            c.queued_read = true;
            self.pending_reads.push(id);
        }
    }

    /// Continues a client with input left: buffered commands first, then
    /// the socket.
    fn resume_client(&mut self, el: &mut Loop, id: usize) {
        let c = &mut self.clients[id];
        if c.qpos < c.qlen {
            c.process_input_buffer(&mut self.db, &mut self.state);
            c.release_query(&mut self.shared_query);
            c.paused = c.output_full();
            self.queue_reply(el, id);
            if self.clients[id].paused {
                return;
            }
        }
        self.read_from_client(el, id);
    }

    fn read_from_client(&mut self, el: &mut Loop, id: usize) {
        for _ in 0..MAX_READS_PER_EVENT {
            let Some(c) = self.clients.get_mut(id) else {
                return;
            };
            if c.output_full() {
                // resumed by write_to_client once the output drains
                c.paused = true;
                return;
            }
            c.make_room(&mut self.shared_query);
            let space = c.query.len() - c.qlen;
            let read = c.stream.read(&mut c.query[c.qlen..]);
            if !matches!(read, Ok(n) if n > 0) {
                c.release_query(&mut self.shared_query);
            }
            match read {
                Ok(0) => return self.free_client(el, id), // closed by peer
                Ok(n) => {
                    c.qlen += n;
                    if c.qlen - c.qpos > MAX_QUERY_LEN {
                        eprintln!(
                            "client {id}: query buffer exceeds {MAX_QUERY_LEN} bytes, closing"
                        );
                        return self.free_client(el, id);
                    }
                    c.process_input_buffer(&mut self.db, &mut self.state);
                    c.release_query(&mut self.shared_query);
                    let full = c.output_full();
                    let stop = n < space || c.close_after_reply;
                    if full {
                        // resumed by write_to_client once the output drains
                        c.paused = true;
                    }
                    self.queue_reply(el, id);
                    // A short read drained the socket: new data will raise a
                    // new event, so the WouldBlock read can be skipped.
                    if stop || full {
                        return;
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return self.free_client(el, id),
            }
        }
        // Still more input: continue in the next iteration, after other clients.
        if self.clients.contains(id) {
            self.queue_read(id);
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
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return self.free_client(el, id),
            }
        }
        let writable = el.file_events(token) & WRITABLE != 0;
        if c.has_pending_reply() {
            // Drop sent output, so that a paused client resumed many times
            // does not grow its buffer without bound.
            if c.sentlen >= REPLY_COMPACT_MIN && c.sentlen * 2 >= c.reply.len() {
                c.reply.consume(c.sentlen);
                c.sentlen = 0;
            }
            if !writable
                && el
                    .create_file_event(&mut c.stream, token, WRITABLE, Self::send_reply_to_client)
                    .is_err()
            {
                return self.free_client(el, id);
            }
        } else {
            c.reply.reset();
            c.reply.shrink(REPLY_BUF_SIZE);
            c.sentlen = 0;
            let unregister_failed = writable
                && el
                    .delete_file_event(&mut c.stream, token, WRITABLE)
                    .is_err();
            if c.close_after_reply || unregister_failed {
                return self.free_client(el, id);
            }
        }
        if c.paused && !c.output_full() {
            c.paused = false;
            self.queue_read(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    #[test]
    fn slow_reader_is_paused() {
        let config = Config {
            bind: [127, 0, 0, 1].into(),
            port: 0,
            save: vec![],
            ..Config::default()
        };
        let mut server = Server::new(config).unwrap();
        let mut el = server.setup().unwrap();
        let mut client = std::net::TcpStream::connect(server.local_addr().unwrap()).unwrap();

        let big = vec![b'x'; 2 << 20];
        let mut req = format!("*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n${}\r\n", big.len()).into_bytes();
        req.extend_from_slice(&big);
        req.extend_from_slice(b"\r\n");
        const GETS: usize = 100; // 200 MB of replies, well over REPLY_PAUSE_LIMIT
        for _ in 0..GETS {
            req.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n");
        }
        // The server runs on this thread: write from another one, or
        // write_all would block before the server gets to read anything.
        let mut writer = client.try_clone().unwrap();
        let sender = std::thread::spawn(move || writer.write_all(&req).unwrap());

        // Never read: the server must stop executing instead of buffering.
        let start = Instant::now();
        while !sender.is_finished() || start.elapsed() < Duration::from_secs(1) {
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "request not consumed"
            );
            el.process_events(&mut server).unwrap();
        }
        for _ in 0..10 {
            el.process_events(&mut server).unwrap();
        }
        sender.join().unwrap();
        // shared with the writer's clone: only once it is done
        client.set_nonblocking(true).unwrap();
        let c = server.clients.iter().next().unwrap().1;
        assert!(c.paused, "client not paused");
        assert!(
            c.pending_output() <= REPLY_PAUSE_LIMIT + big.len() + 64,
            "{} bytes buffered",
            c.pending_output()
        );
        assert!(
            c.reply.len() <= 2 * REPLY_PAUSE_LIMIT,
            "{} bytes in the reply buffer",
            c.reply.len()
        );

        // Read everything: every reply arrives, intact.
        let header = format!("${}\r\n", big.len());
        let want = 5 + GETS * (header.len() + big.len() + 2);
        let mut got = 0;
        let mut buf = vec![0; 1 << 20];
        let mut tail = Vec::new();
        let start = Instant::now();
        while got < want {
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "stuck at {got} of {want} bytes"
            );
            match client.read(&mut buf) {
                Ok(0) => panic!("connection closed"),
                Ok(n) => {
                    got += n;
                    tail.extend_from_slice(&buf[..n]);
                    let keep = tail.len().saturating_sub(64);
                    tail.drain(..keep);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    el.process_events(&mut server).unwrap()
                }
                Err(e) => panic!("{e}"),
            }
        }
        assert_eq!(got, want);
        assert!(tail.ends_with(b"xxx\r\n"));
        let c = server.clients.iter().next().unwrap().1;
        assert!(!c.paused);
        assert_eq!(c.qpos, c.qlen, "unprocessed input left");
        assert!(c.query.is_empty(), "an idle client keeps its query buffer");
        assert_eq!(server.shared_query.len(), READ_CHUNK);
    }
}
