//! Keyspace and expiration commands.

use super::*;

pub(super) fn del(db: &mut Db, args: Args, w: &mut Writer) {
    let n = args.iter().skip(1).filter(|k| db.remove(k)).count();
    w.int(n as i64);
}

/// Values with more elements than this are freed on a background thread
/// by UNLINK, like redis' lazyfree.
const LAZYFREE_THRESHOLD: usize = 64;

/// UNLINK: DEL that frees large values off the event loop.
pub(super) fn unlink(db: &mut Db, args: Args, w: &mut Writer) {
    let mut n = 0;
    let mut garbage = Vec::new();
    for key in args.iter().skip(1) {
        if let Some(v) = db.take(key) {
            n += 1;
            if v.elements() > LAZYFREE_THRESHOLD {
                garbage.push(v);
            }
        }
    }
    if !garbage.is_empty() {
        std::thread::spawn(move || drop(garbage));
    }
    w.int(n);
}

/// KEYS pattern. Like redis, O(n): meant for debugging, not production.
pub(super) fn keys(db: &mut Db, args: Args, w: &mut Writer) {
    let pattern = &args[1];
    let matched: Vec<&[u8]> = db
        .iter()
        .map(|(k, _, _)| k)
        .filter(|k| glob_match(pattern, k))
        .collect();
    w.array(matched.len());
    for k in matched {
        w.bulk(k);
    }
}

/// Matches `s` against a glob pattern, like redis' stringmatchlen:
/// `*`, `?`, `[abc]`, `[^a-z]`, and `\x` to escape.
pub(super) fn glob_match(pattern: &[u8], s: &[u8]) -> bool {
    let (mut p, mut i) = (0, 0);
    // where to resume after the last `*`: (pattern index, string index)
    let mut star: Option<(usize, usize)> = None;
    while i < s.len() {
        if p < pattern.len() {
            if pattern[p] == b'*' {
                while p < pattern.len() && pattern[p] == b'*' {
                    p += 1;
                }
                if p == pattern.len() {
                    return true;
                }
                star = Some((p, i));
                continue;
            }
            if let Some((ok, len)) = match_one(pattern, p, s[i])
                && ok
            {
                p += len;
                i += 1;
                continue;
            }
        }
        // mismatch: let the last `*` absorb one more byte
        match star {
            Some((sp, si)) => {
                p = sp;
                i = si + 1;
                star = Some((sp, si + 1));
            }
            None => return false,
        }
    }
    pattern[p..].iter().all(|&c| c == b'*')
}

/// Matches byte `c` against the single-byte token at `pattern[p]`, which is
/// not `*`. Returns whether it matched and the token length.
fn match_one(pattern: &[u8], p: usize, c: u8) -> Option<(bool, usize)> {
    match pattern[p] {
        b'?' => Some((true, 1)),
        b'\\' if p + 1 < pattern.len() => Some((pattern[p + 1] == c, 2)),
        b'[' => {
            let mut j = p + 1;
            let negate = pattern.get(j) == Some(&b'^');
            if negate {
                j += 1;
            }
            let mut matched = false;
            while j < pattern.len() && pattern[j] != b']' {
                if pattern[j] == b'\\' && j + 1 < pattern.len() {
                    matched |= pattern[j + 1] == c;
                    j += 2;
                } else if j + 2 < pattern.len() && pattern[j + 1] == b'-' && pattern[j + 2] != b']'
                {
                    let (lo, hi) = (
                        pattern[j].min(pattern[j + 2]),
                        pattern[j].max(pattern[j + 2]),
                    );
                    matched |= (lo..=hi).contains(&c);
                    j += 3;
                } else {
                    matched |= pattern[j] == c;
                    j += 1;
                }
            }
            // an unterminated class extends to the end of the pattern, like redis
            let len = (j + 1).min(pattern.len()) - p;
            Some((matched != negate, len))
        }
        lit => Some((lit == c, 1)),
    }
}

pub(super) fn exists(db: &mut Db, args: Args, w: &mut Writer) {
    let n = args.iter().skip(1).filter(|k| db.contains(k)).count();
    w.int(n as i64);
}

pub(super) fn type_(db: &mut Db, args: Args, w: &mut Writer) {
    w.simple(db.get(&args[1]).map_or("none", |v| v.type_name()));
}

/// Converts an expire argument to an absolute unix ms time. `unit` is one of
/// EX, PX, EXAT, PXAT. None on overflow.
pub(super) fn expire_time(unit: &[u8], n: i64, now: i64) -> Option<i64> {
    let ms = match unit {
        b"EX" | b"EXAT" => n.checked_mul(1000)?,
        _ => n,
    };
    match unit {
        b"EX" | b"PX" => ms.checked_add(now),
        _ => Some(ms),
    }
}

/// EXPIRE key n [NX | XX | GT | LT], and its PEXPIRE / EXPIREAT / PEXPIREAT forms.
pub(super) fn expire_generic(db: &mut Db, args: Args, w: &mut Writer, unit: &[u8], cmd: &str) {
    let Some(n) = parse_int(&args[2]) else {
        return w.error(NOT_INTEGER);
    };
    let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
    for opt in args.iter().skip(3) {
        match &opt.to_ascii_uppercase()[..] {
            b"NX" => nx = true,
            b"XX" => xx = true,
            b"GT" => gt = true,
            b"LT" => lt = true,
            _ => {
                return w.error(&format!(
                    "ERR Unsupported option {}",
                    String::from_utf8_lossy(opt)
                ));
            }
        }
    }
    if nx && (xx || gt || lt) {
        return w.error("ERR NX and XX, GT or LT options at the same time are not compatible");
    }
    if gt && lt {
        return w.error("ERR GT and LT options at the same time are not compatible");
    }
    let now = now_ms();
    let Some(at) = expire_time(unit, n, now) else {
        return w.error(&format!("ERR invalid expire time in '{cmd}' command"));
    };
    let Some(cur) = db.expire_at(&args[1]) else {
        return w.int(0);
    };
    // a key without a TTL counts as an infinite TTL for GT and LT
    let ok = (!nx || cur == 0)
        && (!xx || cur != 0)
        && (!gt || (cur != 0 && at > cur))
        && (!lt || cur == 0 || at < cur);
    if !ok {
        return w.int(0);
    }
    if at <= now {
        db.remove(&args[1]);
    } else {
        db.set_expire_at(&args[1], at);
    }
    w.int(1);
}

pub(super) fn expire(db: &mut Db, args: Args, w: &mut Writer) {
    expire_generic(db, args, w, b"EX", "expire")
}

pub(super) fn pexpire(db: &mut Db, args: Args, w: &mut Writer) {
    expire_generic(db, args, w, b"PX", "pexpire")
}

pub(super) fn expireat(db: &mut Db, args: Args, w: &mut Writer) {
    expire_generic(db, args, w, b"EXAT", "expireat")
}

pub(super) fn pexpireat(db: &mut Db, args: Args, w: &mut Writer) {
    expire_generic(db, args, w, b"PXAT", "pexpireat")
}

/// TTL / PTTL / EXPIRETIME / PEXPIRETIME: -2 if missing, -1 without a TTL.
pub(super) fn ttl_generic(db: &mut Db, args: Args, w: &mut Writer, f: fn(i64, i64) -> i64) {
    match db.expire_at(&args[1]) {
        None => w.int(-2),
        Some(0) => w.int(-1),
        Some(at) => w.int(f(at, now_ms())),
    }
}

pub(super) fn ttl(db: &mut Db, args: Args, w: &mut Writer) {
    // rounded to the nearest second, like redis
    ttl_generic(db, args, w, |at, now| ((at - now).max(0) + 500) / 1000)
}

pub(super) fn pttl(db: &mut Db, args: Args, w: &mut Writer) {
    ttl_generic(db, args, w, |at, now| (at - now).max(0))
}

pub(super) fn expiretime(db: &mut Db, args: Args, w: &mut Writer) {
    ttl_generic(db, args, w, |at, _| at / 1000)
}

pub(super) fn pexpiretime(db: &mut Db, args: Args, w: &mut Writer) {
    ttl_generic(db, args, w, |at, _| at)
}

pub(super) fn persist(db: &mut Db, args: Args, w: &mut Writer) {
    let had_ttl = db.expire_at(&args[1]).is_some_and(|at| at != 0);
    if had_ttl {
        db.set_expire_at(&args[1], 0);
    }
    w.int(had_ttl as i64);
}
