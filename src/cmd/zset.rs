//! Sorted set commands.

use super::*;

/// ZADD key score member [score member ...]. Flags (NX, INCR, ...) are not supported.
pub(super) fn zadd(db: &mut Db, args: Args, w: &mut Writer) {
    if !args.len().is_multiple_of(2) {
        return w.error(SYNTAX);
    }
    // validate every score first, so that an error changes nothing
    for i in (2..args.len()).step_by(2) {
        if parse_float(&args[i]).is_none() {
            return w.error(NOT_FLOAT);
        }
    }
    let Value::ZSet(z) = db.get_or_insert_with(&args[1], || Value::ZSet(ZSet::default())) else {
        return w.error(WRONG_TYPE);
    };
    let mut added = 0;
    for i in (2..args.len()).step_by(2) {
        if z.insert(&args[i + 1], parse_float(&args[i]).unwrap()) {
            added += 1;
        }
    }
    w.int(added);
}

pub(super) fn zrem(db: &mut Db, args: Args, w: &mut Writer) {
    let key = &args[1];
    let (n, empty) = match db.get(key) {
        None => (0, false),
        Some(Value::ZSet(z)) => {
            let n = args.iter().skip(2).filter(|m| z.remove(m)).count();
            (n, z.is_empty())
        }
        Some(_) => return w.error(WRONG_TYPE),
    };
    remove_if_empty(db, key, empty);
    w.int(n as i64);
}

pub(super) fn zscore(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.null(),
        Some(Value::ZSet(z)) => match z.score(&args[2]) {
            Some(s) => w.float(s),
            None => w.null(),
        },
        Some(_) => w.error(WRONG_TYPE),
    }
}

pub(super) fn zcard(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.int(0),
        Some(Value::ZSet(z)) => w.int(z.len() as i64),
        Some(_) => w.error(WRONG_TYPE),
    }
}

/// ZRANGE key start stop [WITHSCORES], by rank.
pub(super) fn zrange(db: &mut Db, args: Args, w: &mut Writer) {
    let with_scores = match args.len() {
        4 => false,
        5 if args[4].eq_ignore_ascii_case(b"withscores") => true,
        _ => return w.error(SYNTAX),
    };
    let (Some(start), Some(stop)) = (parse_int(&args[2]), parse_int(&args[3])) else {
        return w.error(NOT_INTEGER);
    };
    let z: &ZSet = match db.get(&args[1]) {
        None => return w.array(0),
        Some(Value::ZSet(z)) => z,
        Some(_) => return w.error(WRONG_TYPE),
    };
    let Some(r) = normalize_range(start, stop, z.len()) else {
        return w.array(0);
    };
    w.array(r.len() * if with_scores { 2 } else { 1 });
    for (m, s) in z.iter().skip(r.start).take(r.len()) {
        w.bulk(m);
        if with_scores {
            w.float(s);
        }
    }
}
