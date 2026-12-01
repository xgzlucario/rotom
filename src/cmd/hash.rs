//! Hash commands.

use super::*;

pub(super) fn hset(db: &mut Db, args: Args, w: &mut Writer) {
    if !args.len().is_multiple_of(2) {
        return w.error("ERR wrong number of arguments for 'hset' command");
    }
    let Value::Hash(hash) = get_or_create(db, &args[1], || Value::Hash(Box::default())) else {
        return w.error(WRONG_TYPE);
    };
    let mut added = 0;
    for i in (2..args.len()).step_by(2) {
        let val: Box<[u8]> = args[i + 1].into();
        match hash.get_mut(&args[i]) {
            Some(old) => *old = val,
            None => {
                hash.insert(args[i].into(), val);
                added += 1;
            }
        }
    }
    w.int(added);
}

pub(super) fn hget(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        Some(Value::Hash(hash)) => match hash.get(&args[2]) {
            Some(v) => w.bulk(v),
            None => w.null(),
        },
        None => w.null(),
        Some(_) => w.error(WRONG_TYPE),
    }
}

pub(super) fn hdel(db: &mut Db, args: Args, w: &mut Writer) {
    let key = &args[1];
    let (n, empty) = match db.get(key) {
        None => (0, false),
        Some(Value::Hash(hash)) => {
            let n = args
                .iter()
                .skip(2)
                .filter(|f| hash.remove(*f).is_some())
                .count();
            (n, hash.is_empty())
        }
        Some(_) => return w.error(WRONG_TYPE),
    };
    remove_if_empty(db, key, empty);
    w.int(n as i64);
}

pub(super) fn hgetall(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.array(0),
        Some(Value::Hash(hash)) => {
            w.array(hash.len() * 2);
            for (k, v) in hash.iter() {
                w.bulk(k);
                w.bulk(v);
            }
        }
        Some(_) => w.error(WRONG_TYPE),
    }
}
