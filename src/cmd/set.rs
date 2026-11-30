//! Set commands.

use super::*;

pub(super) fn sadd(db: &mut Db, args: Args, w: &mut Writer) {
    let Value::Set(set) = get_or_create(db, &args[1], || Value::Set(crate::db::Set::default()))
    else {
        return w.error(WRONG_TYPE);
    };
    let mut added = 0;
    for m in args.iter().skip(2) {
        if !set.contains(m) {
            set.insert(m.into());
            added += 1;
        }
    }
    w.int(added);
}

pub(super) fn srem(db: &mut Db, args: Args, w: &mut Writer) {
    let key = &args[1];
    let (n, empty) = match db.get(key) {
        None => (0, false),
        Some(Value::Set(set)) => {
            let n = args.iter().skip(2).filter(|m| set.swap_remove(*m)).count();
            (n, set.is_empty())
        }
        Some(_) => return w.error(WRONG_TYPE),
    };
    remove_if_empty(db, key, empty);
    w.int(n as i64);
}

/// SPOP key: removes and returns a random member, in O(1).
pub(super) fn spop(db: &mut Db, args: Args, w: &mut Writer) {
    let key = &args[1];
    let r = db.rand();
    let empty = match db.get(key) {
        None => return w.null(),
        Some(Value::Set(set)) => {
            match set.swap_remove_index((r % set.len().max(1) as u64) as usize) {
                Some(m) => w.bulk(&m),
                None => w.null(),
            }
            set.is_empty()
        }
        Some(_) => return w.error(WRONG_TYPE),
    };
    remove_if_empty(db, key, empty);
}

pub(super) fn scard(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.int(0),
        Some(Value::Set(set)) => w.int(set.len() as i64),
        Some(_) => w.error(WRONG_TYPE),
    }
}

pub(super) fn smembers(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.array(0),
        Some(Value::Set(set)) => {
            w.array(set.len());
            for m in set.iter() {
                w.bulk(m);
            }
        }
        Some(_) => w.error(WRONG_TYPE),
    }
}
