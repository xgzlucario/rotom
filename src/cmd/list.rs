//! List commands.

use super::*;

pub(super) fn push(db: &mut Db, args: Args, w: &mut Writer, left: bool) {
    let Value::List(list) = get_or_create(db, &args[1], || Value::List(VecDeque::new())) else {
        return w.error(WRONG_TYPE);
    };
    for item in args.iter().skip(2) {
        if left {
            list.push_front(item.into());
        } else {
            list.push_back(item.into());
        }
    }
    w.int(list.len() as i64);
}

pub(super) fn lpush(db: &mut Db, args: Args, w: &mut Writer) {
    push(db, args, w, true)
}

pub(super) fn rpush(db: &mut Db, args: Args, w: &mut Writer) {
    push(db, args, w, false)
}

pub(super) fn pop(db: &mut Db, args: Args, w: &mut Writer, left: bool) {
    let key = &args[1];
    let empty = match db.get(key) {
        None => return w.null(),
        Some(Value::List(list)) => {
            match if left {
                list.pop_front()
            } else {
                list.pop_back()
            } {
                Some(item) => w.bulk(&item),
                None => w.null(),
            }
            list.is_empty()
        }
        Some(_) => return w.error(WRONG_TYPE),
    };
    remove_if_empty(db, key, empty);
}

pub(super) fn lpop(db: &mut Db, args: Args, w: &mut Writer) {
    pop(db, args, w, true)
}

pub(super) fn rpop(db: &mut Db, args: Args, w: &mut Writer) {
    pop(db, args, w, false)
}

pub(super) fn llen(db: &mut Db, args: Args, w: &mut Writer) {
    match db.get(&args[1]) {
        None => w.int(0),
        Some(Value::List(list)) => w.int(list.len() as i64),
        Some(_) => w.error(WRONG_TYPE),
    }
}

pub(super) fn lrange(db: &mut Db, args: Args, w: &mut Writer) {
    let (Some(start), Some(stop)) = (parse_int(&args[2]), parse_int(&args[3])) else {
        return w.error(NOT_INTEGER);
    };
    match db.get(&args[1]) {
        None => w.array(0),
        Some(Value::List(list)) => match normalize_range(start, stop, list.len()) {
            None => w.array(0),
            Some(r) => {
                w.array(r.len());
                for item in list.range(r) {
                    w.bulk(item);
                }
            }
        },
        Some(_) => w.error(WRONG_TYPE),
    }
}
