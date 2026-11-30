use mimalloc::MiMalloc;
use rotom::config::{Config, USAGE};
use rotom::server::{Server, install_signal_handlers};
use std::process::exit;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

fn main() {
    let config = match Config::from_args(std::env::args().skip(1)) {
        Ok(c) => c,
        Err(e) if e.is_empty() => {
            println!("{USAGE}");
            return;
        }
        Err(e) => {
            eprintln!("{e}\n{USAGE}");
            exit(2);
        }
    };
    install_signal_handlers();
    let addr = config.addr();
    let mut server = Server::new(config).unwrap_or_else(|e| {
        eprintln!("cannot start: {e}");
        exit(1);
    });
    println!(
        "rotom {} pid {} listening on {addr}",
        env!("CARGO_PKG_VERSION"),
        std::process::id()
    );
    if let Err(e) = server.run() {
        eprintln!("event loop: {e}");
        exit(1);
    }
    println!("bye");
}
