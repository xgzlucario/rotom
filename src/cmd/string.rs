//! String commands.

use super::keys::expire_time;
use super::*;

pub(super) fn get(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.null(),
        Some(Value::Str(v)) => w.bulk(v),
        Some(_) => w.error(WRONG_TYPE),
    }
}

/// SET key value [NX | XX] [GET] [EX s | PX ms | EXAT ts | PXAT ms-ts | KEEPTTL]
pub(super) fn set(db: &mut Db, args: Args, w: &mut Writer) {
    let (key, val) = (&args[1], &args[2]);
    let (mut nx, mut xx, mut get, mut ttl) = (false, false, false, Ttl::Clear);
    let mut i = 3;
    while i < args.len() {
        let opt = args[i].to_ascii_uppercase();
        match &opt[..] {
            b"NX" if !xx => nx = true,
            b"XX" if !nx => xx = true,
            b"GET" => get = true,
            b"KEEPTTL" if ttl == Ttl::Clear => ttl = Ttl::Keep,
            b"EX" | b"PX" | b"EXAT" | b"PXAT" if ttl == Ttl::Clear && i + 1 < args.len() => {
                i += 1;
                let Some(n) = parse_int(&args[i]) else {
                    return w.error(NOT_INTEGER);
                };
                match expire_time(&opt, n, now_ms()) {
                    Some(at) if n > 0 => ttl = Ttl::At(at),
                    _ => return w.error("ERR invalid expire time in 'set' command"),
                }
            }
            _ => return w.error(SYNTAX),
        }
        i += 1;
    }

    let old = match db.get(key) {
        None => None,
        Some(Value::Str(v)) => Some(get.then(|| v.clone())),
        Some(_) if get => return w.error(WRONG_TYPE),
        Some(_) => Some(None),
    };
    let skip = (nx && old.is_some()) || (xx && old.is_none());
    if !skip {
        db.set_string(key, val, ttl);
    }
    match (get, old) {
        (true, Some(Some(v))) => w.bulk(&v),
        (true, _) => w.null(),
        (false, _) if skip => w.null(),
        (false, _) => w.simple("OK"),
    }
}

pub(super) fn setex_generic(db: &mut Db, args: Args, w: &mut Writer, unit: &[u8], cmd: &str) {
    let Some(n) = parse_int(&args[2]) else {
        return w.error(NOT_INTEGER);
    };
    match expire_time(unit, n, now_ms()) {
        Some(at) if n > 0 => {
            db.set_string(&args[1], &args[3], Ttl::At(at));
            w.simple("OK");
        }
        _ => w.error(&format!("ERR invalid expire time in '{cmd}' command")),
    }
}

pub(super) fn setex(db: &mut Db, args: Args, w: &mut Writer) {
    setex_generic(db, args, w, b"EX", "setex")
}

pub(super) fn psetex(db: &mut Db, args: Args, w: &mut Writer) {
    setex_generic(db, args, w, b"PX", "psetex")
}

/// Adds `delta` to the integer at `key` (0 if missing), keeping its TTL.
fn incr_by(db: &mut Db, key: &[u8], delta: i64, w: &mut Writer) {
    let Value::Str(v) = get_or_create(db, key, || Value::Str(b"0".to_vec())) else {
        return w.error(WRONG_TYPE);
    };
    let Some(n) = parse_int(v) else {
        return w.error(NOT_INTEGER);
    };
    let Some(n) = n.checked_add(delta) else {
        return w.error(OVERFLOW);
    };
    v.clear();
    crate::resp::push_int(v, n);
    w.int(n);
}

pub(super) fn incr(db: &mut Db, args: Args, w: &mut Writer) {
    incr_by(db, &args[1], 1, w)
}

pub(super) fn decr(db: &mut Db, args: Args, w: &mut Writer) {
    incr_by(db, &args[1], -1, w)
}

pub(super) fn incrby(db: &mut Db, args: Args, w: &mut Writer) {
    match parse_int(&args[2]) {
        Some(delta) => incr_by(db, &args[1], delta, w),
        None => w.error(NOT_INTEGER),
    }
}

pub(super) fn decrby(db: &mut Db, args: Args, w: &mut Writer) {
    match parse_int(&args[2]) {
        Some(i64::MIN) => w.error("ERR decrement would overflow"),
        Some(delta) => incr_by(db, &args[1], -delta, w),
        None => w.error(NOT_INTEGER),
    }
}

/// MGET key [key ...]: a missing key or a non-string is nil.
pub(super) fn mget(db: &mut Db, args: Args, w: &mut Writer) {
    w.array(args.len() - 1);
    for key in args.iter().skip(1) {
        match db.get(key) {
            Some(Value::Str(v)) => w.bulk(v),
            _ => w.null(),
        }
    }
}

/// MSET key value [key value ...]
pub(super) fn mset(db: &mut Db, args: Args, w: &mut Writer) {
    if args.len().is_multiple_of(2) {
        return wrong_args(w, "mset");
    }
    for i in (1..args.len()).step_by(2) {
        db.set_string(&args[i], &args[i + 1], Ttl::Clear);
    }
    w.simple("OK");
}

pub(super) fn append(db: &mut Db, args: Args, w: &mut Writer) {
    let Value::Str(v) = get_or_create(db, &args[1], || Value::Str(Vec::new())) else {
        return w.error(WRONG_TYPE);
    };
    v.extend_from_slice(&args[2]);
    w.int(v.len() as i64);
}

pub(super) fn strlen(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.int(0),
        Some(Value::Str(v)) => w.int(v.len() as i64),
        Some(_) => w.error(WRONG_TYPE),
    }
}
