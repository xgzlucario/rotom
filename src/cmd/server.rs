//! Connection and server commands.

use super::*;
use std::fmt::Write as _;

pub(super) fn ping(_: &mut Db, args: Args, w: &mut Writer) {
    match args.len() {
        1 => w.simple("PONG"),
        2 => w.bulk(&args[1]),
        _ => wrong_args(w, "ping"),
    }
}

pub(super) fn echo(_: &mut Db, args: Args, w: &mut Writer) {
    w.bulk(&args[1]);
}

pub(super) fn dbsize(db: &mut Db, _: Args, w: &mut Writer) {
    w.int(db.len() as i64);
}

/// FLUSHDB / FLUSHALL [ASYNC | SYNC]. Large keyspaces are always freed in
/// the background.
pub(super) fn flushdb(db: &mut Db, args: Args, w: &mut Writer) {
    match args.len() {
        1 => {}
        2 if args[1].eq_ignore_ascii_case(b"async") || args[1].eq_ignore_ascii_case(b"sync") => {}
        _ => return w.error(SYNTAX),
    }
    db.clear();
    w.simple("OK");
}

/// SELECT index: rotom has a single database, 0.
pub(super) fn select(_: &mut Db, args: Args, w: &mut Writer) {
    match parse_int(&args[1]) {
        Some(0) => w.simple("OK"),
        Some(_) => w.error("ERR DB index is out of range"),
        None => w.error(NOT_INTEGER),
    }
}

const NO_PASSWORD: &str = "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?";

/// AUTH [username] password: no authentication is configured.
pub(super) fn auth(_: &mut Ctx, args: Args, w: &mut Writer) {
    if args.len() > 3 {
        return w.error(SYNTAX);
    }
    w.error(NO_PASSWORD);
}

/// Client names follow redis: printable, no spaces.
fn valid_name(name: &[u8]) -> bool {
    name.iter().all(|&c| (b'!'..=b'~').contains(&c))
}

/// HELLO [protover [AUTH username password] [SETNAME name]]. Only RESP2 is
/// spoken: HELLO 3 fails, and clients fall back to RESP2.
pub(super) fn hello(ctx: &mut Ctx, args: Args, w: &mut Writer) {
    let mut i = 1;
    if args.len() > 1 {
        match parse_int(&args[1]) {
            Some(2) => {}
            Some(_) => return w.error("NOPROTO unsupported protocol version"),
            None => return w.error("ERR Protocol version is not an integer or out of range"),
        }
        i = 2;
    }
    let mut name = None;
    while i < args.len() {
        let opt = args[i].to_ascii_uppercase();
        match &opt[..] {
            b"AUTH" if i + 2 < args.len() => return w.error(NO_PASSWORD),
            b"SETNAME" if i + 1 < args.len() => {
                if !valid_name(&args[i + 1]) {
                    return w.error(
                        "ERR Client names cannot contain spaces, newlines or special characters.",
                    );
                }
                name = Some(&args[i + 1]);
                i += 2;
            }
            _ => {
                let opt = String::from_utf8_lossy(&args[i]);
                return w.error(&format!("ERR Syntax error in HELLO option '{opt}'"));
            }
        }
    }
    if let Some(name) = name {
        ctx.client.name = (!name.is_empty()).then(|| name.into());
    }
    // RESP2 encodes maps as flat arrays
    w.array(14);
    w.bulk(b"server");
    w.bulk(b"rotom");
    w.bulk(b"version");
    w.bulk(env!("CARGO_PKG_VERSION").as_bytes());
    w.bulk(b"proto");
    w.int(2);
    w.bulk(b"id");
    w.int(ctx.client.id as i64);
    w.bulk(b"mode");
    w.bulk(b"standalone");
    w.bulk(b"role");
    w.bulk(b"master");
    w.bulk(b"modules");
    w.array(0);
}

/// CLIENT ID | GETNAME | SETNAME name | SETINFO <LIB-NAME | LIB-VER> value
pub(super) fn client(ctx: &mut Ctx, args: Args, w: &mut Writer) {
    let sub = args[1].to_ascii_lowercase();
    let argc = args.len();
    match (&sub[..], argc) {
        (b"id", 2) => w.int(ctx.client.id as i64),
        (b"getname", 2) => match &ctx.client.name {
            Some(name) => w.bulk(name),
            None => w.null(),
        },
        (b"setname", 3) => {
            if !valid_name(&args[2]) {
                return w.error(
                    "ERR Client names cannot contain spaces, newlines or special characters.",
                );
            }
            ctx.client.name = (!args[2].is_empty()).then(|| args[2].into());
            w.simple("OK");
        }
        (b"setinfo", 4) => {
            let attr = args[2].to_ascii_lowercase();
            if attr != b"lib-name" && attr != b"lib-ver" {
                let attr = String::from_utf8_lossy(&args[2]);
                return w.error(&format!("ERR Unrecognized option '{attr}'"));
            }
            w.simple("OK"); // accepted, not stored
        }
        (b"id" | b"getname" | b"setname" | b"setinfo", _) => {
            let sub = String::from_utf8_lossy(&sub);
            w.error(&format!(
                "ERR wrong number of arguments for 'client|{sub}' command"
            ));
        }
        _ => {
            let sub = String::from_utf8_lossy(&args[1]);
            w.error(&format!("ERR unknown subcommand '{sub}'. Try CLIENT HELP."));
        }
    }
}

/// INFO [section ...]: server, clients, persistence, stats, keyspace.
pub(super) fn info(ctx: &mut Ctx, args: Args, w: &mut Writer) {
    let all = args.len() == 1
        || args.iter().skip(1).any(|s| {
            s.eq_ignore_ascii_case(b"all")
                || s.eq_ignore_ascii_case(b"default")
                || s.eq_ignore_ascii_case(b"everything")
        });
    let wants = |name: &str| {
        all || args
            .iter()
            .skip(1)
            .any(|s| s.eq_ignore_ascii_case(name.as_bytes()))
    };
    let s = &*ctx.server;
    let mut out = String::new();
    if wants("server") {
        let uptime = s.started.elapsed().as_secs();
        let _ = write!(
            out,
            "# Server\r\n\
             redis_version:7.0.0\r\n\
             rotom_version:{}\r\n\
             redis_mode:standalone\r\n\
             os:{} {}\r\n\
             arch_bits:{}\r\n\
             process_id:{}\r\n\
             tcp_port:{}\r\n\
             uptime_in_seconds:{uptime}\r\n\
             uptime_in_days:{}\r\n\r\n",
            env!("CARGO_PKG_VERSION"),
            std::env::consts::OS,
            std::env::consts::ARCH,
            usize::BITS,
            std::process::id(),
            s.config.port,
            uptime / 86400,
        );
    }
    if wants("clients") {
        let _ = write!(
            out,
            "# Clients\r\nconnected_clients:{}\r\n\r\n",
            s.stats.clients
        );
    }
    if wants("persistence") {
        let snaps = &s.snapshots;
        let _ = write!(
            out,
            "# Persistence\r\n\
             loading:0\r\n\
             rdb_changes_since_last_save:{}\r\n\
             rdb_bgsave_in_progress:{}\r\n\
             rdb_last_save_time:{}\r\n\
             rdb_last_bgsave_status:{}\r\n\r\n",
            snaps.dirty,
            snaps.in_progress() as u8,
            snaps.last_save,
            if snaps.last_ok { "ok" } else { "err" },
        );
    }
    if wants("stats") {
        let _ = write!(
            out,
            "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\n\r\n",
            s.stats.connections, s.stats.commands,
        );
    }
    if wants("keyspace") {
        out.push_str("# Keyspace\r\n");
        if !ctx.db.is_empty() {
            let _ = write!(
                out,
                "db0:keys={},expires={},avg_ttl=0\r\n",
                ctx.db.len(),
                ctx.db.volatile_len()
            );
        }
        out.push_str("\r\n");
    }
    w.bulk(out.trim_end().as_bytes());
}

/// CONFIG GET pattern [pattern ...]. The configuration is read-only.
pub(super) fn config(ctx: &mut Ctx, args: Args, w: &mut Writer) {
    let sub = args[1].to_ascii_lowercase();
    if sub == b"set" {
        return w.error("ERR CONFIG SET is not supported");
    }
    if sub != b"get" || args.len() < 3 {
        let sub = String::from_utf8_lossy(&args[1]);
        return w.error(&format!(
            "ERR unknown subcommand or wrong number of arguments for '{sub}'"
        ));
    }
    let c = &ctx.server.config;
    let params = [
        ("port", c.port.to_string()),
        ("bind", c.bind.to_string()),
        ("dir", c.dir.display().to_string()),
        ("dbfilename", c.dbfilename.clone()),
        ("save", c.save_string()),
        ("appendonly", "no".to_string()),
    ];
    let matched: Vec<_> = params
        .iter()
        .filter(|(name, _)| {
            args.iter()
                .skip(2)
                .any(|p| keys::glob_match(&p.to_ascii_lowercase(), name.as_bytes()))
        })
        .collect();
    w.array(matched.len() * 2);
    for (name, value) in matched {
        w.bulk(name.as_bytes());
        w.bulk(value.as_bytes());
    }
}

pub(super) fn save(ctx: &mut Ctx, _: Args, w: &mut Writer) {
    match ctx.server.snapshots.save(ctx.db) {
        Ok(()) => w.simple("OK"),
        Err(e) => w.error(&format!("ERR {e}")),
    }
}

/// BGSAVE [SCHEDULE]
pub(super) fn bgsave(ctx: &mut Ctx, args: Args, w: &mut Writer) {
    match args.len() {
        1 => {}
        2 if args[1].eq_ignore_ascii_case(b"schedule") => {}
        _ => return w.error(SYNTAX),
    }
    match ctx.server.snapshots.bgsave(ctx.db) {
        Ok(()) => w.simple("Background saving started"),
        Err(e) => w.error(&format!("ERR {e}")),
    }
}

pub(super) fn lastsave(ctx: &mut Ctx, _: Args, w: &mut Writer) {
    w.int(ctx.server.snapshots.last_save);
}

/// SHUTDOWN [NOSAVE | SAVE]: like redis, saves first when save rules are
/// configured (or with SAVE). On success there is no reply: the server
/// stops after this event loop iteration.
pub(super) fn shutdown(ctx: &mut Ctx, args: Args, w: &mut Writer) {
    let mut save = None;
    for opt in args.iter().skip(1) {
        match &opt.to_ascii_lowercase()[..] {
            b"nosave" if save.is_none() => save = Some(false),
            b"save" if save.is_none() => save = Some(true),
            _ => return w.error(SYNTAX),
        }
    }
    if let Err(e) = ctx.server.prepare_shutdown(ctx.db, save) {
        eprintln!("shutdown aborted, cannot save: {e}");
        w.error("ERR Errors trying to SHUTDOWN. Check logs.");
    }
}
