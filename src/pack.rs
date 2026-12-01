//! A compact list of short byte strings in one allocation, like redis'
//! listpack. Small collections live in a pack instead of a hash table, deque
//! or tree, which cost a few pointers and an allocation per element.
//!
//! Layout: the number of entries as a u16, then each entry as a u8 length
//! and its bytes. An empty pack allocates nothing. Every operation scans
//! from the front, which is fast because a pack is small: collections
//! convert to their regular representation past `MAX_ENTRIES` elements or
//! an element longer than `MAX_VALUE` bytes (see `value.rs`).
//!
//! The buffer is a boxed slice sized exactly, so a pack wastes no capacity;
//! mimalloc resizes most reallocations in place.

/// redis' default `*-max-listpack-entries`.
pub const MAX_ENTRIES: usize = 128;
/// redis' default `*-max-listpack-value`.
pub const MAX_VALUE: usize = 64;

const HEADER: usize = 2;

#[derive(Default)]
pub struct Pack {
    buf: Box<[u8]>,
}

impl Pack {
    pub fn len(&self) -> usize {
        match *self.buf {
            [a, b, ..] => u16::from_le_bytes([a, b]) as usize,
            _ => 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The offset of the first entry. Offsets point at an entry's length
    /// byte; `end()` is past the last entry.
    pub fn start(&self) -> usize {
        HEADER
    }

    pub fn end(&self) -> usize {
        self.buf.len().max(HEADER)
    }

    /// The entry at `off` and the offset of the next one.
    pub fn at(&self, off: usize) -> (&[u8], usize) {
        let next = off + 1 + self.buf[off] as usize;
        (&self.buf[off + 1..next], next)
    }

    /// The offset of entry `i`, or `end()` if there are not that many.
    pub fn offset(&self, i: usize) -> usize {
        let mut off = self.start();
        for _ in 0..i.min(self.len()) {
            off = self.at(off).1;
        }
        off
    }

    pub fn iter(&self) -> Iter<'_> {
        Iter {
            pack: self,
            off: self.start(),
        }
    }

    /// The offset of the first entry equal to `e`, looking at every
    /// `step`-th entry: 2 searches the fields of a pack of pairs.
    ///
    /// This is the hot loop of every lookup, so it works on raw offsets. The
    /// last byte is compared first: elements often share a prefix and differ
    /// at the end (`user:1`, `user:2`), which this rejects without a memcmp.
    #[inline]
    pub fn find(&self, e: &[u8], step: usize) -> Option<usize> {
        let buf = &*self.buf;
        let mut off = HEADER;
        while off < buf.len() {
            let len = buf[off] as usize;
            if len == e.len()
                && (len == 0 || buf[off + len] == e[len - 1])
                && buf[off + 1..off + 1 + len] == *e
            {
                return Some(off);
            }
            off += 1 + len;
            for _ in 1..step {
                off += 1 + buf[off] as usize;
            }
        }
        None
    }

    /// Inserts `entries` at offset `off`.
    pub fn insert(&mut self, off: usize, entries: &[&[u8]]) {
        let size: usize = entries.iter().map(|e| 1 + e.len()).sum();
        let mut buf = std::mem::take(&mut self.buf).into_vec();
        if buf.is_empty() {
            buf.extend_from_slice(&[0; HEADER]);
        }
        buf.reserve_exact(size);
        for e in entries {
            let len = u8::try_from(e.len()).expect("pack entries are short");
            buf.push(len);
            buf.extend_from_slice(e);
        }
        buf[off..].rotate_right(size);
        self.buf = buf.into_boxed_slice();
        self.set_len(self.len() + entries.len());
    }

    pub fn push(&mut self, entries: &[&[u8]]) {
        self.insert(self.end(), entries);
    }

    /// Removes `n` entries starting at offset `off`.
    pub fn remove(&mut self, off: usize, n: usize) {
        let mut end = off;
        for _ in 0..n {
            end = self.at(end).1;
        }
        let len = self.len() - n;
        if len == 0 {
            self.buf = Box::default();
            return;
        }
        let mut buf = std::mem::take(&mut self.buf).into_vec();
        buf.drain(off..end);
        self.buf = buf.into_boxed_slice();
        self.set_len(len);
    }

    /// Replaces the entry at offset `off` with `e`.
    pub fn replace(&mut self, off: usize, e: &[u8]) {
        if self.at(off).0.len() == e.len() {
            self.buf[off + 1..off + 1 + e.len()].copy_from_slice(e);
        } else {
            self.remove(off, 1);
            self.insert(off, &[e]);
        }
    }

    fn set_len(&mut self, n: usize) {
        let n = u16::try_from(n).expect("packs are small");
        self.buf[..HEADER].copy_from_slice(&n.to_le_bytes());
    }
}

pub struct Iter<'a> {
    pack: &'a Pack,
    off: usize,
}

impl<'a> Iterator for Iter<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<&'a [u8]> {
        if self.off >= self.pack.end() {
            return None;
        }
        let (e, next) = self.pack.at(self.off);
        self.off = next;
        Some(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries(p: &Pack) -> Vec<&[u8]> {
        let v: Vec<_> = p.iter().collect();
        assert_eq!(v.len(), p.len());
        v
    }

    #[test]
    fn edit() {
        let mut p = Pack::default();
        assert!(p.is_empty());
        assert_eq!(entries(&p), Vec::<&[u8]>::new());
        assert_eq!(p.find(b"a", 1), None);
        p.push(&[b"b", b"", b"d"]);
        p.insert(p.start(), &[b"a"]);
        assert_eq!(entries(&p), [&b"a"[..], b"b", b"", b"d"]);
        assert_eq!(p.find(b"", 1), Some(p.offset(2)));
        assert_eq!(p.find(b"b", 2), None, "b is at an odd index");
        assert_eq!(p.find(b"", 2), Some(p.offset(2)));
        assert_eq!(p.offset(9), p.end());

        p.replace(p.offset(1), b"B"); // same length, in place
        p.replace(p.offset(2), b"ccc");
        p.replace(p.offset(0), b"");
        assert_eq!(entries(&p), [&b""[..], b"B", b"ccc", b"d"]);

        p.remove(p.offset(1), 2);
        assert_eq!(entries(&p), [&b""[..], b"d"]);
        p.remove(p.start(), 2);
        assert!(p.is_empty());
        assert_eq!(p.buf.len(), 0, "an empty pack frees its buffer");
    }

    #[test]
    fn full() {
        let mut p = Pack::default();
        let big = [b'x'; MAX_VALUE];
        for _ in 0..2 * MAX_ENTRIES {
            p.push(&[&big]);
        }
        assert_eq!(p.len(), 2 * MAX_ENTRIES);
        assert!(p.iter().all(|e| e == big));
        assert_eq!(p.buf.len(), HEADER + 2 * MAX_ENTRIES * (1 + MAX_VALUE));
    }
}
