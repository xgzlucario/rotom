//! The value types. Like in redis, a small collection is encoded compactly
//! in a `Pack` (redis' listpack), and converts to a hash table, deque or
//! tree once it holds more than `MAX_ENTRIES` elements or an element longer
//! than `MAX_VALUE` bytes. It never converts back, like redis' hashes, sets
//! and sorted sets.

use crate::db::Key;
use crate::pack::{MAX_ENTRIES, MAX_VALUE, Pack};
use hashbrown::hash_map::EntryRef;
use hashbrown::{DefaultHashBuilder, HashMap};
use indexmap::IndexSet;
use std::cmp::Ordering;
use std::collections::{BTreeSet, VecDeque};
use std::ops::Range;

/// Every variant fits in 24 bytes (the `Str` Vec), so a `Value` is 24
/// bytes: it is inline in every slot of the keyspace table.
pub enum Value {
    /// A Vec, not a Box, so that overwriting a string can reuse its buffer.
    Str(Vec<u8>),
    List(List),
    Hash(Hash),
    Set(Set),
    ZSet(ZSet),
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

/// Whether `e` may be stored in a pack.
fn fits(e: &[u8]) -> bool {
    e.len() <= MAX_VALUE
}

/// Iterates whichever of the two is present, without boxing.
fn either<T>(
    a: Option<impl Iterator<Item = T>>,
    b: Option<impl Iterator<Item = T>>,
) -> impl Iterator<Item = T> {
    a.into_iter().flatten().chain(b.into_iter().flatten())
}

/// The entries of a pack, two at a time.
fn pairs(p: &Pack) -> impl Iterator<Item = (&[u8], &[u8])> {
    let mut it = p.iter();
    std::iter::from_fn(move || Some((it.next()?, it.next()?)))
}

pub enum List {
    Pack(Pack),
    Deque(Box<VecDeque<Key>>),
}

impl Default for List {
    fn default() -> Self {
        List::Pack(Pack::default())
    }
}

impl List {
    pub fn len(&self) -> usize {
        match self {
            List::Pack(p) => p.len(),
            List::Deque(d) => d.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn push(&mut self, item: &[u8], front: bool) {
        if let List::Pack(p) = self {
            if p.len() < MAX_ENTRIES && fits(item) {
                p.insert(if front { p.start() } else { p.end() }, &[item]);
                return;
            }
            *self = List::Deque(Box::new(p.iter().map(Key::from).collect()));
        }
        let List::Deque(d) = self else { unreachable!() };
        if front {
            d.push_front(item.into());
        } else {
            d.push_back(item.into());
        }
    }

    pub fn pop(&mut self, front: bool) -> Option<Key> {
        match self {
            List::Pack(p) if p.is_empty() => None,
            List::Pack(p) => {
                let off = if front {
                    p.start()
                } else {
                    p.offset(p.len() - 1)
                };
                let item = p.at(off).0.into();
                p.remove(off, 1);
                Some(item)
            }
            List::Deque(d) if front => d.pop_front(),
            List::Deque(d) => d.pop_back(),
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.range(0..self.len())
    }

    pub fn range(&self, r: Range<usize>) -> impl Iterator<Item = &[u8]> {
        let (a, b) = match self {
            List::Pack(p) => (Some(p.iter().skip(r.start).take(r.len())), None),
            List::Deque(d) => (None, Some(d.range(r).map(|k| &**k))),
        };
        either(a, b)
    }
}

pub enum Hash {
    /// field, value, field, value, ...
    Pack(Pack),
    Map(Box<HashMap<Key, Key>>),
}

impl Default for Hash {
    fn default() -> Self {
        Hash::Pack(Pack::default())
    }
}

impl Hash {
    pub fn len(&self) -> usize {
        match self {
            Hash::Pack(p) => p.len() / 2,
            Hash::Map(m) => m.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get(&self, field: &[u8]) -> Option<&[u8]> {
        match self {
            Hash::Pack(p) => p.find(field, 2).map(|off| p.at(p.at(off).1).0),
            Hash::Map(m) => m.get(field).map(|v| &**v),
        }
    }

    /// Sets `field` to `val`, returning true if the field is new.
    pub fn insert(&mut self, field: &[u8], val: &[u8]) -> bool {
        if let Hash::Pack(p) = self {
            if fits(field) && fits(val) {
                if let Some(off) = p.find(field, 2) {
                    p.replace(p.at(off).1, val);
                    return false;
                }
                if p.len() / 2 < MAX_ENTRIES {
                    p.push(&[field, val]);
                    return true;
                }
            }
            *self = Hash::Map(Box::new(
                pairs(p).map(|(f, v)| (f.into(), v.into())).collect(),
            ));
        }
        let Hash::Map(m) = self else { unreachable!() };
        match m.entry_ref(field) {
            EntryRef::Occupied(mut o) => {
                *o.get_mut() = val.into();
                false
            }
            EntryRef::Vacant(v) => {
                v.insert_with_key(field.into(), val.into());
                true
            }
        }
    }

    pub fn remove(&mut self, field: &[u8]) -> bool {
        match self {
            Hash::Pack(p) => p.find(field, 2).map(|off| p.remove(off, 2)).is_some(),
            Hash::Map(m) => m.remove(field).is_some(),
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        let (a, b) = match self {
            Hash::Pack(p) => (Some(pairs(p)), None),
            Hash::Map(m) => (None, Some(m.iter().map(|(f, v)| (&**f, &**v)))),
        };
        either(a, b)
    }
}

pub enum Set {
    Pack(Pack),
    /// An IndexSet for O(1) random access, for SPOP.
    Map(Box<IndexSet<Key, DefaultHashBuilder>>),
}

impl Default for Set {
    fn default() -> Self {
        Set::Pack(Pack::default())
    }
}

impl Set {
    pub fn len(&self) -> usize {
        match self {
            Set::Pack(p) => p.len(),
            Set::Map(m) => m.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Adds `member`, returning true if it is new.
    pub fn insert(&mut self, member: &[u8]) -> bool {
        if let Set::Pack(p) = self {
            if p.find(member, 1).is_some() {
                return false;
            }
            if p.len() < MAX_ENTRIES && fits(member) {
                p.push(&[member]);
                return true;
            }
            *self = Set::Map(Box::new(p.iter().map(Key::from).collect()));
        }
        let Set::Map(m) = self else { unreachable!() };
        !m.contains(member) && m.insert(member.into())
    }

    pub fn remove(&mut self, member: &[u8]) -> bool {
        match self {
            Set::Pack(p) => p.find(member, 1).map(|off| p.remove(off, 1)).is_some(),
            Set::Map(m) => m.swap_remove(member),
        }
    }

    /// Removes and returns the member at `r` modulo the length, in O(1)
    /// for a large set.
    pub fn pop(&mut self, r: u64) -> Option<Key> {
        let i = (r % self.len().max(1) as u64) as usize;
        match self {
            Set::Pack(p) if p.is_empty() => None,
            Set::Pack(p) => {
                let off = p.offset(i);
                let m = p.at(off).0.into();
                p.remove(off, 1);
                Some(m)
            }
            Set::Map(m) => m.swap_remove_index(i),
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &[u8]> {
        let (a, b) = match self {
            Set::Pack(p) => (Some(p.iter()), None),
            Set::Map(m) => (None, Some(m.iter().map(|k| &**k))),
        };
        either(a, b)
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

pub enum ZSet {
    /// member, score, member, score, ... in (score, member) order; a score
    /// is an 8 byte little endian f64.
    Pack(Pack),
    Tree(Box<ZTree>),
}

impl Default for ZSet {
    fn default() -> Self {
        ZSet::Pack(Pack::default())
    }
}

fn decode_score(b: &[u8]) -> f64 {
    f64::from_le_bytes(b.try_into().unwrap())
}

impl ZSet {
    pub fn len(&self) -> usize {
        match self {
            ZSet::Pack(p) => p.len() / 2,
            ZSet::Tree(t) => t.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        match self {
            ZSet::Pack(p) => p
                .find(member, 2)
                .map(|off| decode_score(p.at(p.at(off).1).0)),
            ZSet::Tree(t) => t.score(member),
        }
    }

    /// Sets the score of member, returning true if it was added.
    pub fn insert(&mut self, member: &[u8], score: f64) -> bool {
        // NaN is rejected by the parser; normalize -0.0 so ordering matches equality.
        let score = if score == 0.0 { 0.0 } else { score };
        if let ZSet::Pack(p) = self {
            let old = p.find(member, 2);
            if fits(member) && (old.is_some() || p.len() / 2 < MAX_ENTRIES) {
                if let Some(off) = old {
                    if decode_score(p.at(p.at(off).1).0) == score {
                        return false;
                    }
                    p.remove(off, 2);
                }
                // before the first pair ordered after (score, member)
                let key = (Score(score), member);
                let mut off = p.start();
                while off < p.end() {
                    let (m, next) = p.at(off);
                    let (s, next) = p.at(next);
                    if (Score(decode_score(s)), m) > key {
                        break;
                    }
                    off = next;
                }
                p.insert(off, &[member, &score.to_le_bytes()]);
                return old.is_none();
            }
            let mut t = ZTree::default();
            for (m, s) in pairs(p) {
                t.insert(m, decode_score(s));
            }
            *self = ZSet::Tree(Box::new(t));
        }
        let ZSet::Tree(t) = self else { unreachable!() };
        t.insert(member, score)
    }

    pub fn remove(&mut self, member: &[u8]) -> bool {
        match self {
            ZSet::Pack(p) => p.find(member, 2).map(|off| p.remove(off, 2)).is_some(),
            ZSet::Tree(t) => t.remove(member),
        }
    }

    /// Members in score order (ties by member), with their scores.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], f64)> {
        let (a, b) = match self {
            ZSet::Pack(p) => (Some(pairs(p).map(|(m, s)| (m, decode_score(s)))), None),
            ZSet::Tree(t) => (None, Some(t.iter())),
        };
        either(a, b)
    }
}

/// A large sorted set: member -> score for lookups, (score, member) for order.
#[derive(Default)]
pub struct ZTree {
    scores: HashMap<Key, f64>,
    order: BTreeSet<(Score, Key)>,
}

impl ZTree {
    pub fn len(&self) -> usize {
        self.scores.len()
    }

    pub fn is_empty(&self) -> bool {
        self.scores.is_empty()
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.scores.get(member).copied()
    }

    /// Sets the score of member, returning true if it was added. The score
    /// is normalized by `ZSet::insert`.
    pub fn insert(&mut self, member: &[u8], score: f64) -> bool {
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
        match self.scores.remove_entry(member) {
            Some((key, score)) => {
                self.order.remove(&(Score(score), key));
                true
            }
            None => false,
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&[u8], f64)> {
        self.order.iter().map(|(s, m)| (&**m, s.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// A long element: forces the regular representation.
    const LONG: &[u8] = &[b'x'; MAX_VALUE + 1];

    fn packed(v: &Value) -> bool {
        match v {
            Value::Str(_) => unreachable!(),
            Value::List(l) => matches!(l, List::Pack(_)),
            Value::Hash(h) => matches!(h, Hash::Pack(_)),
            Value::Set(s) => matches!(s, Set::Pack(_)),
            Value::ZSet(z) => matches!(z, ZSet::Pack(_)),
        }
    }

    #[test]
    fn zset() {
        // packed, and converted by a long member
        for convert in [false, true] {
            let mut z = ZSet::default();
            if convert {
                z.insert(LONG, 0.0);
                z.remove(LONG);
                assert!(matches!(z, ZSet::Tree(_)));
            }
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
            // -0.0 and 0.0 are the same score
            assert!(z.insert(b"z", -0.0));
            assert!(!z.insert(b"z", 0.0));
            assert_eq!(z.iter().count(), z.len());
        }
    }

    /// Random operations on every type, checked against a std model. The
    /// elements are drawn from 200 names, so a collection may cross
    /// MAX_ENTRIES and convert; in half the rounds a rare long element
    /// converts it early.
    #[test]
    fn model() {
        let mut state = 0x2545_F491_4F6C_DD1Du64;
        let mut rand = move |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % n
        };
        for round in 0..40 {
            let ops = if round % 2 == 0 { 3000 } else { 200 };
            let longs = round % 4 < 2;
            let (mut h, mut hm) = (Hash::default(), BTreeMap::new());
            let (mut s, mut sm) = (Set::default(), std::collections::BTreeSet::new());
            let (mut z, mut zm) = (ZSet::default(), BTreeMap::new());
            let (mut l, mut lm) = (List::default(), VecDeque::new());
            // the most elements each had, and whether one got a long element
            let mut most = [0; 4];
            let mut long = false;
            for _ in 0..ops {
                let mut elem = || {
                    if longs && rand(500) == 0 {
                        long = true;
                        LONG.to_vec()
                    } else {
                        format!("m{}", rand(200)).into_bytes()
                    }
                };
                let (a, b) = (elem(), elem());
                let score = rand(10) as f64 - 5.0;
                let front = rand(2) == 0;
                match rand(3) {
                    0 => {
                        assert_eq!(h.insert(&a, &b), hm.insert(a.clone(), b.clone()).is_none());
                        assert_eq!(s.insert(&a), sm.insert(a.clone()));
                        assert_eq!(z.insert(&a, score), zm.insert(a.clone(), score).is_none());
                        l.push(&a, front);
                        if front {
                            lm.push_front(a);
                        } else {
                            lm.push_back(a);
                        }
                    }
                    1 => {
                        assert_eq!(h.remove(&a), hm.remove(&a).is_some());
                        assert_eq!(s.remove(&a), sm.remove(&a));
                        assert_eq!(z.remove(&a), zm.remove(&a).is_some());
                        let want = if front { lm.pop_front() } else { lm.pop_back() };
                        assert_eq!(l.pop(front).map(|k| k.to_vec()), want);
                    }
                    _ => {
                        assert_eq!(h.get(&a), hm.get(&a).map(|v| &v[..]));
                        assert_eq!(z.score(&a), zm.get(&a).copied());
                        match s.pop(rand(1000)) {
                            Some(m) => assert!(sm.remove(&*m)),
                            None => assert!(sm.is_empty()),
                        }
                    }
                }
                assert_eq!(h.len(), hm.len());
                assert_eq!(s.len(), sm.len());
                assert_eq!(z.len(), zm.len());
                assert_eq!(l.len(), lm.len());
                for (m, n) in most
                    .iter_mut()
                    .zip([hm.len(), sm.len(), zm.len(), lm.len()])
                {
                    *m = n.max(*m);
                }
            }

            let mut got: Vec<_> = h.iter().map(|(f, v)| (f.to_vec(), v.to_vec())).collect();
            got.sort();
            assert_eq!(got, hm.into_iter().collect::<Vec<_>>());
            let mut got: Vec<_> = s.iter().map(<[u8]>::to_vec).collect();
            got.sort();
            assert_eq!(got, sm.into_iter().collect::<Vec<_>>());
            let mut want: Vec<_> = zm.into_iter().collect();
            want.sort_by(|(m1, s1), (m2, s2)| (Score(*s1), m1).cmp(&(Score(*s2), m2)));
            let got: Vec<_> = z.iter().map(|(m, s)| (m.to_vec(), s)).collect();
            assert_eq!(got, want);
            let got: Vec<_> = l.iter().map(<[u8]>::to_vec).collect();
            assert_eq!(got, Vec::from(lm));
            if got.len() >= 3 {
                assert!(l.range(1..3).eq(got[1..3].iter().map(|v| &v[..])));
            }

            let values = [
                Value::Hash(h),
                Value::Set(s),
                Value::ZSet(z),
                Value::List(l),
            ];
            for (v, most) in values.iter().zip(most) {
                if most > MAX_ENTRIES {
                    assert!(!packed(v), "{} not converted", v.type_name());
                } else if !long {
                    assert!(packed(v), "{} converted", v.type_name());
                }
            }
        }
    }
}
