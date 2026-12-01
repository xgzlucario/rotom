//! The keyspace and its value types, built on hashbrown and std collections.
//!
//! Expire times live inline in each entry, so a key without a TTL pays one
//! comparison per access and never reads the clock. Expired keys are
//! removed lazily on access, and actively by `active_expire`, which samples
//! the keys with a TTL like redis does.

use hashbrown::hash_map::EntryRef;
use hashbrown::{DefaultHashBuilder, HashMap};
use indexmap::IndexSet;
use std::cmp::Ordering;
use std::collections::{BTreeSet, VecDeque};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub type Key = Box<[u8]>;

/// A set supporting O(1) random access, for SPOP.
pub type Set = IndexSet<Key, DefaultHashBuilder>;

/// The current unix time in milliseconds.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// `at` is a unix ms time, 0 meaning no expire.
fn expired(at: i64) -> bool {
    at != 0 && at <= now_ms()
}

pub struct Entry {
    pub value: Value,
    /// Unix ms; 0 means no expire.
    expire_at: i64,
}

/// What `Db::set_string` does with the expire time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ttl {
    /// Remove it (plain SET).
    Clear,
    /// Keep the current one (KEEPTTL).
    Keep,
    /// Expire at this unix ms time.
    At(i64),
}

pub struct Db {
    map: HashMap<Key, Entry>,
    /// The keys with an expire time, for `active_expire` to sample.
    /// Invariant: a key is here iff its entry has `expire_at != 0`.
    volatile: IndexSet<Key, DefaultHashBuilder>,
    rng: u64,
}

impl Default for Db {
    fn default() -> Self {
        Db {
            map: HashMap::new(),
            volatile: IndexSet::default(),
            rng: (now_ms() as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1,
        }
    }
}

/// Keeps `volatile` in sync when the expire time of `key` changes.
fn track(volatile: &mut IndexSet<Key, DefaultHashBuilder>, key: &[u8], old: i64, new: i64) {
    match (old != 0, new != 0) {
        (false, true) => {
            volatile.insert(key.into());
        }
        (true, false) => {
            volatile.swap_remove(key);
        }
        _ => {}
    }
}

/// Returns the entry of `key`, removing it first if it has expired.
/// A free function over the fields, so that callers can still use
/// `volatile` while holding the entry.
fn live_entry<'a>(
    map: &'a mut HashMap<Key, Entry>,
    volatile: &mut IndexSet<Key, DefaultHashBuilder>,
    key: &[u8],
) -> Option<&'a mut Entry> {
    match map.entry_ref(key) {
        EntryRef::Vacant(_) => None,
        EntryRef::Occupied(o) => {
            if expired(o.get().expire_at) {
                o.remove();
                volatile.swap_remove(key);
                None
            } else {
                Some(o.into_mut())
            }
        }
    }
}

impl Db {
    /// The number of keys, including expired keys not yet removed (like redis).
    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// The number of keys with an expire time.
    pub fn volatile_len(&self) -> usize {
        self.volatile.len()
    }

    /// Returns the value of a live key.
    pub fn get(&mut self, key: &[u8]) -> Option<&mut Value> {
        live_entry(&mut self.map, &mut self.volatile, key).map(|e| &mut e.value)
    }

    pub fn contains(&mut self, key: &[u8]) -> bool {
        self.get(key).is_some()
    }

    /// Returns the value of `key`, creating it with `new` if missing. The
    /// expire time of an existing key is kept.
    pub fn get_or_insert_with(&mut self, key: &[u8], new: impl FnOnce() -> Value) -> &mut Value {
        let entry = match self.map.entry_ref(key) {
            EntryRef::Occupied(o) => {
                let e = o.into_mut();
                if expired(e.expire_at) {
                    // an expired key is a missing key
                    self.volatile.swap_remove(key);
                    *e = Entry {
                        value: new(),
                        expire_at: 0,
                    };
                }
                e
            }
            EntryRef::Vacant(v) => v.insert_with_key(
                key.into(),
                Entry {
                    value: new(),
                    expire_at: 0,
                },
            ),
        };
        &mut entry.value
    }

    /// Sets `key` to the string `val`. Overwriting a string reuses its buffer.
    pub fn set_string(&mut self, key: &[u8], val: &[u8], ttl: Ttl) {
        match self.map.entry_ref(key) {
            EntryRef::Occupied(mut o) => {
                let e = o.get_mut();
                let old = e.expire_at;
                match &mut e.value {
                    Value::Str(v) => {
                        v.clear();
                        v.extend_from_slice(val);
                    }
                    other => *other = Value::Str(val.to_vec()),
                }
                e.expire_at = match ttl {
                    Ttl::Keep if !expired(old) => old,
                    Ttl::Keep | Ttl::Clear => 0,
                    Ttl::At(at) => at,
                };
                track(&mut self.volatile, key, old, e.expire_at);
            }
            EntryRef::Vacant(v) => {
                let expire_at = if let Ttl::At(at) = ttl { at } else { 0 };
                v.insert_with_key(
                    key.into(),
                    Entry {
                        value: Value::Str(val.to_vec()),
                        expire_at,
                    },
                );
                track(&mut self.volatile, key, 0, expire_at);
            }
        }
    }

    /// Removes `key` and returns its value if it was live.
    pub fn take(&mut self, key: &[u8]) -> Option<Value> {
        let e = self.map.remove(key)?;
        track(&mut self.volatile, key, e.expire_at, 0);
        (!expired(e.expire_at)).then_some(e.value)
    }

    /// Iterates live keys with their value and expire time (0 if none).
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &Value, i64)> {
        let now = now_ms();
        self.map
            .iter()
            .filter(move |(_, e)| e.expire_at == 0 || e.expire_at > now)
            .map(|(k, e)| (&**k, &e.value, e.expire_at))
    }

    /// Inserts or replaces `key`, e.g. when loading a snapshot.
    pub fn restore(&mut self, key: Key, value: Value, expire_at: i64) {
        let old = self.map.get(&key).map_or(0, |e| e.expire_at);
        track(&mut self.volatile, &key, old, expire_at);
        self.map.insert(key, Entry { value, expire_at });
    }

    /// Removes `key`, reporting whether a live key was removed.
    pub fn remove(&mut self, key: &[u8]) -> bool {
        match self.map.remove(key) {
            Some(e) => {
                track(&mut self.volatile, key, e.expire_at, 0);
                !expired(e.expire_at)
            }
            None => false,
        }
    }

    /// The expire time of a live key (0 if it has none), or None if missing.
    pub fn expire_at(&mut self, key: &[u8]) -> Option<i64> {
        live_entry(&mut self.map, &mut self.volatile, key).map(|e| e.expire_at)
    }

    /// Sets the expire time of a live key (0 removes it), reporting whether
    /// the key exists. A time in the past is the caller's job: delete instead.
    pub fn set_expire_at(&mut self, key: &[u8], at: i64) -> bool {
        let Some(e) = live_entry(&mut self.map, &mut self.volatile, key) else {
            return false;
        };
        let old = std::mem::replace(&mut e.expire_at, at);
        track(&mut self.volatile, key, old, at);
        true
    }

    /// Removes every key. A large keyspace is freed on another thread.
    pub fn clear(&mut self) {
        let map = std::mem::take(&mut self.map);
        let volatile = std::mem::take(&mut self.volatile);
        if map.len() > 64 * 1024 {
            std::thread::spawn(move || drop((map, volatile)));
        }
    }

    /// A pseudo-random number (xorshift64*), for sampling.
    pub fn rand(&mut self) -> u64 {
        self.rng ^= self.rng >> 12;
        self.rng ^= self.rng << 25;
        self.rng ^= self.rng >> 27;
        self.rng.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Redis' active expire cycle: sample keys with a TTL, delete the
    /// expired ones, and repeat while more than 25% of a sample had expired
    /// and the time budget allows. Returns the number of deleted keys.
    pub fn active_expire(&mut self, budget: Duration) -> usize {
        const SAMPLES: usize = 20;
        const ACCEPTABLE: usize = SAMPLES / 4;
        let deadline = Instant::now() + budget;
        let mut total = 0;
        loop {
            let mut deleted = 0;
            for _ in 0..SAMPLES {
                if self.volatile.is_empty() {
                    return total + deleted;
                }
                let i = (self.rand() % self.volatile.len() as u64) as usize;
                let key = &self.volatile[i];
                if self.map.get(key).is_some_and(|e| expired(e.expire_at)) {
                    self.map.remove(key);
                    self.volatile.swap_remove_index(i);
                    deleted += 1;
                }
            }
            total += deleted;
            if deleted <= ACCEPTABLE || Instant::now() >= deadline {
                return total;
            }
        }
    }
}

/// Containers are boxed so that a `Value` is 24 bytes (the size of the
/// `Str` Vec): it is inline in every slot of the keyspace table.
pub enum Value {
    /// A Vec, not a Box, so that overwriting a string can reuse its buffer.
    Str(Vec<u8>),
    List(Box<VecDeque<Key>>),
    Hash(Box<HashMap<Key, Key>>),
    Set(Box<Set>),
    ZSet(Box<ZSet>),
}

impl Value {
    /// The number of elements (1 for a string): what freeing it costs.
    pub fn elements(&self) -> usize {
        match self {
            Value::Str(_) => 1,
            Value::List(l) => l.len(),
            Value::Hash(h) => h.len(),
            Value::Set(s) => s.len(),
            Value::ZSet(z) => z.len(),
        }
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Str(_) => "string",
            Value::List(_) => "list",
            Value::Hash(_) => "hash",
            Value::Set(_) => "set",
            Value::ZSet(_) => "zset",
        }
    }
}

/// A score ordered with `f64::total_cmp`, so it can key a BTreeSet.
#[derive(Clone, Copy, Debug)]
pub struct Score(pub f64);

impl PartialEq for Score {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Score {}
impl PartialOrd for Score {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Score {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

/// A sorted set: member -> score for lookups, (score, member) for order.
#[derive(Default)]
pub struct ZSet {
    scores: HashMap<Key, f64>,
    order: BTreeSet<(Score, Key)>,
}

impl ZSet {
    pub fn len(&self) -> usize {
        self.scores.len()
    }

    pub fn is_empty(&self) -> bool {
        self.scores.is_empty()
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.scores.get(member).copied()
    }

    /// Sets the score of member, returning true if it was added.
    pub fn insert(&mut self, member: &[u8], score: f64) -> bool {
        // NaN is rejected by the parser; normalize -0.0 so ordering matches equality.
        let score = if score == 0.0 { 0.0 } else { score };
        match self.scores.get_mut(member) {
            Some(old) if *old == score => false,
            Some(old) => {
                let (_, key) = self.order.take(&(Score(*old), member.into())).unwrap();
                *old = score;
                self.order.insert((Score(score), key));
                false
            }
            None => {
                self.scores.insert(member.into(), score);
                self.order.insert((Score(score), member.into()));
                true
            }
        }
    }

    pub fn remove(&mut self, member: &[u8]) -> bool {
        match self.scores.remove(member) {
            Some(score) => {
                self.order.remove(&(Score(score), member.into()));
                true
            }
            None => false,
        }
    }

    /// Members in score order (ties by member), with their scores.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&[u8], f64)> {
        self.order.iter().map(|(s, m)| (&**m, s.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Checks the invariant: a key is in `volatile` iff it has an expire time.
    fn check(db: &Db) {
        let with_ttl = db.map.iter().filter(|(_, e)| e.expire_at != 0).count();
        assert_eq!(with_ttl, db.volatile.len());
        for k in &db.volatile {
            assert_ne!(db.map[k].expire_at, 0);
        }
    }

    fn s(db: &mut Db, key: &[u8]) -> Option<Vec<u8>> {
        match db.get(key)? {
            Value::Str(v) => Some(v.clone()),
            _ => panic!("not a string"),
        }
    }

    #[test]
    fn expire_lazily() {
        let db = &mut Db::default();
        let past = now_ms() - 1;
        let future = now_ms() + 60_000;
        db.set_string(b"a", b"1", Ttl::At(past));
        db.set_string(b"b", b"2", Ttl::At(future));
        db.set_string(b"c", b"3", Ttl::Clear);
        check(db);
        assert_eq!(db.len(), 3); // expired keys count until removed
        assert_eq!(s(db, b"a"), None);
        assert_eq!(db.len(), 2);
        assert_eq!(db.expire_at(b"b"), Some(future));
        assert_eq!(db.expire_at(b"c"), Some(0));
        assert_eq!(db.expire_at(b"a"), None);
        check(db);
    }

    #[test]
    fn set_string_ttl() {
        let db = &mut Db::default();
        let t = now_ms() + 60_000;
        db.set_string(b"k", b"v", Ttl::At(t));
        db.set_string(b"k", b"w", Ttl::Keep);
        assert_eq!(db.expire_at(b"k"), Some(t));
        db.set_string(b"k", b"x", Ttl::Clear);
        assert_eq!(db.expire_at(b"k"), Some(0));
        check(db);
        // KEEPTTL on an expired key: the key did not exist, so no TTL
        db.set_string(b"e", b"v", Ttl::At(now_ms() - 1));
        db.set_string(b"e", b"w", Ttl::Keep);
        assert_eq!(db.expire_at(b"e"), Some(0));
        assert_eq!(s(db, b"e").as_deref(), Some(&b"w"[..]));
        check(db);
    }

    #[test]
    fn containers_keep_ttl_and_expired_reset() {
        let db = &mut Db::default();
        let t = now_ms() + 60_000;
        db.get_or_insert_with(b"l", || Value::List(Box::default()));
        assert!(db.set_expire_at(b"l", t));
        db.get_or_insert_with(b"l", || unreachable!());
        assert_eq!(db.expire_at(b"l"), Some(t));
        // an expired container is replaced, without its TTL
        assert!(db.set_expire_at(b"l", now_ms() - 1));
        let v = db.get_or_insert_with(b"l", || Value::Set(Box::default()));
        assert_eq!(v.type_name(), "set");
        assert_eq!(db.expire_at(b"l"), Some(0));
        check(db);
        assert!(!db.set_expire_at(b"missing", t));
    }

    #[test]
    fn remove_and_persist() {
        let db = &mut Db::default();
        db.set_string(b"a", b"1", Ttl::At(now_ms() + 60_000));
        assert!(db.set_expire_at(b"a", 0));
        check(db);
        db.set_string(b"b", b"1", Ttl::At(now_ms() + 60_000));
        assert!(db.remove(b"b"));
        assert!(!db.remove(b"b"));
        db.set_string(b"c", b"1", Ttl::At(now_ms() - 1));
        assert!(!db.remove(b"c")); // already expired
        check(db);
        assert!(db.is_empty() || db.len() == 1);
    }

    #[test]
    fn active_expire() {
        let db = &mut Db::default();
        let past = now_ms() - 1;
        let future = now_ms() + 60_000;
        for i in 0..1000 {
            let at = if i % 4 == 0 { future } else { past };
            db.set_string(format!("k{i}").as_bytes(), b"v", Ttl::At(at));
        }
        for i in 0..100 {
            db.set_string(format!("p{i}").as_bytes(), b"v", Ttl::Clear);
        }
        let mut deleted = 0;
        // each cycle stops once a sample is mostly live; keep cycling
        for _ in 0..100 {
            deleted += db.active_expire(Duration::from_secs(1));
        }
        check(db);
        assert!(deleted >= 700, "deleted {deleted}");
        assert_eq!(db.len(), 1100 - deleted);
        // live keys are never removed
        for i in (0..1000).step_by(4) {
            assert!(db.contains(format!("k{i}").as_bytes()));
        }
        db.clear();
        assert_eq!(db.len(), 0);
        assert_eq!(db.volatile_len(), 0);
        assert_eq!(db.active_expire(Duration::from_secs(1)), 0);
    }

    #[test]
    fn zset() {
        let mut z = ZSet::default();
        assert!(z.insert(b"b", 2.0));
        assert!(z.insert(b"a", 2.0));
        assert!(z.insert(b"c", -1.0));
        assert!(!z.insert(b"c", 5.0));
        assert!(!z.insert(b"c", 5.0));
        let got: Vec<_> = z.iter().map(|(m, s)| (m.to_vec(), s)).collect();
        assert_eq!(
            got,
            vec![
                (b"a".to_vec(), 2.0),
                (b"b".to_vec(), 2.0),
                (b"c".to_vec(), 5.0)
            ]
        );
        assert_eq!(z.score(b"c"), Some(5.0));
        assert!(z.remove(b"a"));
        assert!(!z.remove(b"a"));
        assert_eq!(z.len(), 2);
        assert_eq!(z.order.len(), 2);
        // -0.0 and 0.0 are the same score
        assert!(z.insert(b"z", -0.0));
        assert!(!z.insert(b"z", 0.0));
    }
}
