use mimalloc::MiMalloc;
use rotom::server::Server;
use std::net::SocketAddr;
use std::process::exit;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

fn usage() -> ! {
    eprintln!("usage: rotom [--port PORT]");
    exit(2);
}

/// Exits on SIGTERM / SIGINT. Needed as PID 1 in a container, where the
/// kernel ignores signals without a handler. There is no state to flush yet;
/// with persistence this must wake the event loop for a clean shutdown.
#[cfg(unix)]
fn exit_on_signals() {
    extern "C" fn on_signal(_: libc::c_int) {
        // SAFETY: _exit is async-signal-safe.
        unsafe { libc::_exit(0) }
    }
    for sig in [libc::SIGTERM, libc::SIGINT] {
        // SAFETY: installs a handler that only calls an async-signal-safe function.
        unsafe { libc::signal(sig, on_signal as *const () as libc::sighandler_t) };
    }
}

fn main() {
    let mut port: u16 = 6379;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-p" | "--port" => {
                port = args
                    .next()
                    .and_then(|p| p.parse().ok())
                    .unwrap_or_else(|| usage());
            }
            _ => usage(),
        }
    }

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let mut server = Server::bind(addr).unwrap_or_else(|e| {
        eprintln!("listen on {addr}: {e}");
        exit(1);
    });
    #[cfg(unix)]
    exit_on_signals();
    println!("rotom pid {} listening on {addr}", std::process::id());
    if let Err(e) = server.run() {
        eprintln!("event loop: {e}");
        exit(1);
    }
}
