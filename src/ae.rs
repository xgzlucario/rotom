//! ae: a small event library modeled after redis' `ae.c`, on top of mio
//! (epoll on Linux, kqueue on macOS/BSD).
//!
//! - File events: `create_file_event` registers a handler for the readable
//!   and/or writable events of a socket, `delete_file_event` removes them.
//! - Time events: `create_time_event` runs a handler after a delay; the
//!   handler returns the delay until its next run, or `None` to be removed
//!   (redis' `AE_NOMORE`).
//! - `process_events` runs one iteration: the before-sleep hook, one poll
//!   bounded by the nearest time event, the fired file events, then the
//!   time events that are due.
//!
//! Handlers are plain function pointers over the loop's state `S`, so the
//! dispatch is a direct call: no boxing, no dynamic allocation.
//!
//! mio is edge triggered: a readiness event is reported once per change,
//! so handlers must drain a socket (read or write until `WouldBlock`), or
//! remember to come back to it, e.g. with `dont_wait`.

use mio::event::Source;
use mio::{Events, Interest, Poll, Token};
use std::io::{self, ErrorKind};
use std::time::{Duration, Instant};

/// A set of `READABLE` / `WRITABLE` bits.
pub type Mask = u8;
pub const NONE: Mask = 0;
pub const READABLE: Mask = 1;
pub const WRITABLE: Mask = 2;

pub type FileProc<S> = fn(&mut S, &mut EventLoop<S>, Token);
/// Returns the delay until the next run, or `None` to be removed.
pub type TimeProc<S> = fn(&mut S, &mut EventLoop<S>, u64) -> Option<Duration>;
pub type BeforeSleepProc<S> = fn(&mut S, &mut EventLoop<S>);

struct FileEvent<S> {
    mask: Mask,
    rproc: FileProc<S>,
    wproc: FileProc<S>,
}

// derive would require S: Copy
impl<S> Clone for FileEvent<S> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<S> Copy for FileEvent<S> {}

struct TimeEvent<S> {
    id: u64,
    when: Instant,
    proc: TimeProc<S>,
    deleted: bool,
}

pub struct EventLoop<S> {
    poll: Poll,
    events: Events,
    /// Indexed by token: tokens should be small and dense.
    file_events: Vec<Option<FileEvent<S>>>,
    time_events: Vec<TimeEvent<S>>,
    next_time_id: u64,
    /// The events of the last poll, reused across iterations.
    fired: Vec<(Token, Mask)>,
    before_sleep: Option<BeforeSleepProc<S>>,
    dont_wait: bool,
    stopped: bool,
}

fn interest(mask: Mask) -> Interest {
    match mask {
        READABLE => Interest::READABLE,
        WRITABLE => Interest::WRITABLE,
        _ => Interest::READABLE | Interest::WRITABLE,
    }
}

impl<S> EventLoop<S> {
    pub fn new() -> io::Result<Self> {
        Ok(EventLoop {
            poll: Poll::new()?,
            events: Events::with_capacity(1024),
            file_events: Vec::new(),
            time_events: Vec::new(),
            next_time_id: 1,
            fired: Vec::with_capacity(1024),
            before_sleep: None,
            dont_wait: false,
            stopped: false,
        })
    }

    /// Adds `mask` to the events monitored on `src`, handled by `proc`.
    pub fn create_file_event(
        &mut self,
        src: &mut impl Source,
        token: Token,
        mask: Mask,
        proc: FileProc<S>,
    ) -> io::Result<()> {
        let i = token.0;
        if i >= self.file_events.len() {
            self.file_events.resize(i + 1, None);
        }
        let old = self.file_events[i].map_or(NONE, |fe| fe.mask);
        let new = old | mask;
        if new != old {
            let registry = self.poll.registry();
            if old == NONE {
                registry.register(src, token, interest(new))?;
            } else {
                registry.reregister(src, token, interest(new))?;
            }
        }
        let fe = self.file_events[i].get_or_insert(FileEvent {
            mask: NONE,
            rproc: proc,
            wproc: proc,
        });
        fe.mask = new;
        if mask & READABLE != 0 {
            fe.rproc = proc;
        }
        if mask & WRITABLE != 0 {
            fe.wproc = proc;
        }
        Ok(())
    }

    /// Removes `mask` from the events monitored on `src`.
    pub fn delete_file_event(
        &mut self,
        src: &mut impl Source,
        token: Token,
        mask: Mask,
    ) -> io::Result<()> {
        let Some(Some(fe)) = self.file_events.get_mut(token.0) else {
            return Ok(());
        };
        let new = fe.mask & !mask;
        if new == fe.mask {
            return Ok(());
        }
        fe.mask = new;
        let registry = self.poll.registry();
        if new == NONE {
            self.file_events[token.0] = None;
            registry.deregister(src)
        } else {
            registry.reregister(src, token, interest(new))
        }
    }

    /// The events currently monitored for `token`.
    pub fn file_events(&self, token: Token) -> Mask {
        match self.file_events.get(token.0) {
            Some(Some(fe)) => fe.mask,
            _ => NONE,
        }
    }

    /// Runs `proc` after `delay`; returns the id of the time event.
    pub fn create_time_event(&mut self, delay: Duration, proc: TimeProc<S>) -> u64 {
        let id = self.next_time_id;
        self.next_time_id += 1;
        self.time_events.push(TimeEvent {
            id,
            when: Instant::now() + delay,
            proc,
            deleted: false,
        });
        id
    }

    pub fn delete_time_event(&mut self, id: u64) {
        for te in &mut self.time_events {
            if te.id == id {
                te.deleted = true;
            }
        }
    }

    /// Sets the hook called before every poll.
    pub fn set_before_sleep(&mut self, proc: BeforeSleepProc<S>) {
        self.before_sleep = Some(proc);
    }

    /// Makes the next poll return immediately (redis' `AE_DONT_WAIT`), for
    /// handlers that left work behind.
    pub fn dont_wait(&mut self) {
        self.dont_wait = true;
    }

    /// Makes `main` return after the current iteration.
    pub fn stop(&mut self) {
        self.stopped = true;
    }

    /// Runs iterations until `stop` is called.
    pub fn main(&mut self, state: &mut S) -> io::Result<()> {
        self.stopped = false;
        while !self.stopped {
            self.process_events(state)?;
        }
        Ok(())
    }

    /// How long the next poll may block: until the nearest time event, or
    /// forever without time events.
    fn poll_timeout(&self) -> Option<Duration> {
        if self.dont_wait {
            return Some(Duration::ZERO);
        }
        let now = Instant::now();
        self.time_events
            .iter()
            .filter(|te| !te.deleted)
            .map(|te| te.when.saturating_duration_since(now))
            .min()
    }

    /// Runs one iteration of the loop.
    pub fn process_events(&mut self, state: &mut S) -> io::Result<()> {
        if let Some(before_sleep) = self.before_sleep {
            before_sleep(state, self);
            if self.stopped {
                return Ok(());
            }
        }
        let timeout = self.poll_timeout();
        self.dont_wait = false;
        match self.poll.poll(&mut self.events, timeout) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }

        let mut fired = std::mem::take(&mut self.fired);
        fired.clear();
        for ev in self.events.iter() {
            let mut mask = NONE;
            // errors and hangups are reported to the read handler, whose
            // read then returns the error or EOF
            if ev.is_readable() || ev.is_read_closed() || ev.is_error() {
                mask |= READABLE;
            }
            if ev.is_writable() || ev.is_write_closed() {
                mask |= WRITABLE;
            }
            fired.push((ev.token(), mask));
        }
        for &(token, mask) in &fired {
            // Look the event up again before each call: an earlier handler
            // may have removed or replaced it.
            if let Some(Some(fe)) = self.file_events.get(token.0)
                && fe.mask & mask & READABLE != 0
            {
                (fe.rproc)(state, self, token);
            }
            if let Some(Some(fe)) = self.file_events.get(token.0)
                && fe.mask & mask & WRITABLE != 0
            {
                (fe.wproc)(state, self, token);
            }
        }
        self.fired = fired;

        self.process_time_events(state);
        Ok(())
    }

    fn process_time_events(&mut self, state: &mut S) {
        let now = Instant::now();
        // index loop: handlers may create time events (appended, so the
        // indexes of existing ones stay valid) or delete them (flagged)
        for i in 0..self.time_events.len() {
            let te = &self.time_events[i];
            if te.deleted || te.when > now {
                continue;
            }
            let (id, proc) = (te.id, te.proc);
            let next = proc(state, self, id);
            let te = &mut self.time_events[i];
            match next {
                // scheduled from now: missed periods are skipped, not replayed
                Some(delay) if !te.deleted => te.when = Instant::now() + delay,
                _ => te.deleted = true,
            }
        }
        self.time_events.retain(|te| !te.deleted);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mio::net::TcpListener;
    use std::io::Write;

    #[derive(Default)]
    struct State {
        ticks: Vec<u64>,
        before_sleeps: usize,
        reads: usize,
        listener: Option<TcpListener>,
    }

    #[test]
    fn time_events() {
        fn three_times(s: &mut State, _: &mut EventLoop<State>, id: u64) -> Option<Duration> {
            s.ticks.push(id);
            if s.ticks.iter().filter(|&&t| t == id).count() == 3 {
                return None;
            }
            Some(Duration::from_millis(1))
        }
        fn stopper(_: &mut State, el: &mut EventLoop<State>, _: u64) -> Option<Duration> {
            if el.time_events.len() == 1 {
                el.stop(); // the others are gone
            }
            Some(Duration::from_millis(5))
        }
        fn never(_: &mut State, _: &mut EventLoop<State>, _: u64) -> Option<Duration> {
            panic!("deleted time event ran");
        }
        fn before_sleep(s: &mut State, _: &mut EventLoop<State>) {
            s.before_sleeps += 1;
        }
        let mut el = EventLoop::new().unwrap();
        let a = el.create_time_event(Duration::ZERO, three_times);
        let b = el.create_time_event(Duration::from_millis(2), three_times);
        let c = el.create_time_event(Duration::from_millis(1), never);
        el.delete_time_event(c);
        el.create_time_event(Duration::from_millis(5), stopper);
        el.set_before_sleep(before_sleep);
        let mut s = State::default();
        el.main(&mut s).unwrap();
        assert_eq!(s.ticks.iter().filter(|&&t| t == a).count(), 3);
        assert_eq!(s.ticks.iter().filter(|&&t| t == b).count(), 3);
        assert!(s.before_sleeps >= 3);
    }

    #[test]
    fn file_events() {
        fn on_readable(s: &mut State, el: &mut EventLoop<State>, token: Token) {
            s.reads += 1;
            let mut listener = s.listener.take().unwrap();
            assert!(listener.accept().is_ok());
            el.delete_file_event(&mut listener, token, READABLE)
                .unwrap();
            assert_eq!(el.file_events(token), NONE);
            el.stop();
        }
        fn never(_: &mut State, _: &mut EventLoop<State>, _: Token) {
            panic!("unregistered handler ran");
        }
        let mut el = EventLoop::new().unwrap();
        let mut listener = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = listener.local_addr().unwrap();
        let token = Token(3);
        el.create_file_event(&mut listener, token, READABLE, on_readable)
            .unwrap();
        // adding and removing the writable bit keeps the readable handler
        el.create_file_event(&mut listener, token, WRITABLE, never)
            .unwrap();
        assert_eq!(el.file_events(token), READABLE | WRITABLE);
        el.delete_file_event(&mut listener, token, WRITABLE)
            .unwrap();
        assert_eq!(el.file_events(token), READABLE);
        assert_eq!(el.file_events(Token(100)), NONE);

        let mut s = State {
            listener: Some(listener),
            ..State::default()
        };
        let mut client = std::net::TcpStream::connect(addr).unwrap();
        client.write_all(b"x").unwrap();
        el.main(&mut s).unwrap();
        assert_eq!(s.reads, 1);
    }

    #[test]
    fn dont_wait_skips_blocking() {
        fn before_sleep(s: &mut State, el: &mut EventLoop<State>) {
            s.before_sleeps += 1;
            if s.before_sleeps == 100 {
                el.stop();
            }
            el.dont_wait();
        }
        let mut el = EventLoop::new().unwrap();
        // without dont_wait, every iteration would block for a second
        el.create_time_event(Duration::from_secs(1), |_, _, _| None);
        el.set_before_sleep(before_sleep);
        let start = Instant::now();
        el.main(&mut State::default()).unwrap();
        assert!(start.elapsed() < Duration::from_millis(500));
    }
}
