//! Snapshots: the keyspace in a binary file, saved with SAVE / BGSAVE or
//! automatically by the `save` rules, and loaded at startup.
//!
//! Format (lengths are LEB128 varints, integers little endian):
//!
//! ```text
//! "ROTOM" version:u8
//! per key: [0xFC expire_at:i64 (unix ms)] type:u8 key value
//!   string  bytes                  list  n bytes*n
//!   hash    n (field value)*n      set   n member*n
//!   zset    n (member score:f64)*n
//! 0xFF crc32:u32 (of everything before it)
//! ```
//!
//! BGSAVE encodes the keyspace on the event loop thread (there is no fork
//! to snapshot it for free), then writes and fsyncs the file on a
//! background thread. The file is replaced atomically: a crash leaves
//! either the old snapshot or the new one.

use crate::config::SaveRule;
use crate::db::{Db, Key};
use crate::value::{Hash, List, Set, Value, ZSet};
use std::fs::{self, File};
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::thread::JoinHandle;
use std::time::{SystemTime, UNIX_EPOCH};

const MAGIC: &[u8] = b"ROTOM";
const VERSION: u8 = 1;
const OP_EXPIRE: u8 = 0xFC;
const OP_EOF: u8 = 0xFF;
const TYPE_STR: u8 = 0;
const TYPE_LIST: u8 = 1;
const TYPE_HASH: u8 = 2;
const TYPE_SET: u8 = 3;
const TYPE_ZSET: u8 = 4;

fn put_len(b: &mut Vec<u8>, mut n: usize) {
    while n >= 0x80 {
        b.push(n as u8 | 0x80);
        n >>= 7;
    }
    b.push(n as u8);
}

fn put_bytes(b: &mut Vec<u8>, s: &[u8]) {
    put_len(b, s.len());
    b.extend_from_slice(s);
}

/// Encodes the live keys of `db`.
pub fn encode(db: &Db) -> Vec<u8> {
    let mut b = Vec::with_capacity(64 + db.len() * 32);
    b.extend_from_slice(MAGIC);
    b.push(VERSION);
    for (key, value, expire_at) in db.iter() {
        if expire_at != 0 {
            b.push(OP_EXPIRE);
            b.extend_from_slice(&expire_at.to_le_bytes());
        }
        let ty = match value {
            Value::Str(_) => TYPE_STR,
            Value::List(_) => TYPE_LIST,
            Value::Hash(_) => TYPE_HASH,
            Value::Set(_) => TYPE_SET,
            Value::ZSet(_) => TYPE_ZSET,
        };
        b.push(ty);
        put_bytes(&mut b, key);
        match value {
            Value::Str(s) => put_bytes(&mut b, s),
            Value::List(l) => {
                put_len(&mut b, l.len());
                l.iter().for_each(|it| put_bytes(&mut b, it));
            }
            Value::Hash(h) => {
                put_len(&mut b, h.len());
                for (f, v) in h.iter() {
                    put_bytes(&mut b, f);
                    put_bytes(&mut b, v);
                }
            }
            Value::Set(s) => {
                put_len(&mut b, s.len());
                s.iter().for_each(|m| put_bytes(&mut b, m));
            }
            Value::ZSet(z) => {
                put_len(&mut b, z.len());
                for (m, score) in z.iter() {
                    put_bytes(&mut b, m);
                    b.extend_from_slice(&score.to_le_bytes());
                }
            }
        }
    }
    b.push(OP_EOF);
    let crc = crc32fast::hash(&b);
    b.extend_from_slice(&crc.to_le_bytes());
    b
}

struct Reader<'a> {
    b: &'a [u8],
    pos: usize,
}

type Result<T> = std::result::Result<T, String>;

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|&e| e <= self.b.len())
            .ok_or("unexpected end of file")?;
        let s = &self.b[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn len(&mut self) -> Result<usize> {
        let mut n: usize = 0;
        for shift in (0..64).step_by(7) {
            let c = self.byte()?;
            n |= ((c & 0x7F) as usize)
                .checked_shl(shift)
                .ok_or("invalid length")?;
            if c & 0x80 == 0 {
                return Ok(n);
            }
        }
        Err("invalid length".into())
    }

    /// An element count, bounded so that a corrupt count cannot make us
    /// allocate more than the file could hold.
    fn count(&mut self) -> Result<usize> {
        let n = self.len()?;
        if n > self.b.len() - self.pos {
            return Err("invalid element count".into());
        }
        Ok(n)
    }

    fn bytes(&mut self) -> Result<Key> {
        let n = self.len()?;
        Ok(self.take(n)?.into())
    }

    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn f64(&mut self) -> Result<f64> {
        Ok(f64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
}

/// Decodes a snapshot. Keys that expired meanwhile are dropped.
pub fn decode(data: &[u8]) -> Result<Db> {
    let body_len = data
        .len()
        .checked_sub(4)
        .filter(|&n| n > MAGIC.len())
        .ok_or("file too short")?;
    let (body, crc) = data.split_at(body_len);
    if crc32fast::hash(body) != u32::from_le_bytes(crc.try_into().unwrap()) {
        return Err("checksum mismatch".into());
    }
    let mut r = Reader { b: body, pos: 0 };
    if r.take(MAGIC.len())? != MAGIC {
        return Err("not a rotom snapshot".into());
    }
    let version = r.byte()?;
    if version != VERSION {
        return Err(format!("unsupported snapshot version {version}"));
    }
    let now = crate::db::now_ms();
    let mut db = Db::default();
    loop {
        let mut op = r.byte()?;
        let mut expire_at = 0;
        if op == OP_EXPIRE {
            expire_at = r.i64()?;
            op = r.byte()?;
        }
        if op == OP_EOF {
            if r.pos != body.len() {
                return Err("data after end marker".into());
            }
            return Ok(db);
        }
        let key = r.bytes()?;
        let value = match op {
            TYPE_STR => Value::Str(r.bytes()?.into_vec()),
            TYPE_LIST => {
                let n = r.count()?;
                let mut l = List::default();
                for _ in 0..n {
                    l.push(&r.bytes()?, false);
                }
                Value::List(l)
            }
            TYPE_HASH => {
                let n = r.count()?;
                let mut h = Hash::default();
                for _ in 0..n {
                    h.insert(&r.bytes()?, &r.bytes()?);
                }
                Value::Hash(h)
            }
            TYPE_SET => {
                let n = r.count()?;
                let mut s = Set::default();
                for _ in 0..n {
                    s.insert(&r.bytes()?);
                }
                Value::Set(s)
            }
            TYPE_ZSET => {
                let n = r.count()?;
                let mut z = ZSet::default();
                for _ in 0..n {
                    let m = r.bytes()?;
                    let score = r.f64()?;
                    if score.is_nan() {
                        return Err("invalid score".into());
                    }
                    z.insert(&m, score);
                }
                Value::ZSet(z)
            }
            t => return Err(format!("unknown value type {t}")),
        };
        if expire_at == 0 || expire_at > now {
            db.restore(key, value, expire_at);
        }
    }
}

/// Writes `data` to `path` atomically and durably: a temporary file in the
/// same directory is fsynced, renamed over `path`, and the directory is
/// fsynced so that the rename survives a crash.
pub fn write_file(path: &Path, data: &[u8]) -> io::Result<()> {
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    let tmp = dir.join(format!("temp-{}.rdb", std::process::id()));
    let result = (|| {
        let mut f = File::create(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
        fs::rename(&tmp, path)?;
        File::open(dir)?.sync_all()
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

/// Loads the snapshot at `path`; `None` if there is none.
pub fn load_file(path: &Path) -> io::Result<Option<Db>> {
    match fs::read(path) {
        Ok(data) => decode(&data).map(Some).map_err(|e| {
            io::Error::new(ErrorKind::InvalidData, format!("{}: {e}", path.display()))
        }),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

/// A background save in progress.
struct Background {
    handle: JoinHandle<io::Result<()>>,
    /// `dirty` when the snapshot was taken: what a successful save clears.
    dirty: u64,
    started: i64,
}

/// Snapshot bookkeeping: what changed since the last save, and the
/// background save in progress, if any.
pub struct Snapshots {
    path: PathBuf,
    rules: Vec<SaveRule>,
    /// Write commands since the last successful save.
    pub dirty: u64,
    /// Unix time of the last successful save (or of startup).
    pub last_save: i64,
    /// Whether the last save succeeded.
    pub last_ok: bool,
    last_try: i64,
    bg: Option<Background>,
}

/// After a failed background save, automatic saves wait this long (like redis).
const RETRY_DELAY_SECS: i64 = 5;

impl Snapshots {
    pub fn new(path: PathBuf, rules: Vec<SaveRule>) -> Self {
        Snapshots {
            path,
            rules,
            dirty: 0,
            last_save: now_secs(),
            last_ok: true,
            last_try: 0,
            bg: None,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn in_progress(&self) -> bool {
        self.bg.is_some()
    }

    /// Saves synchronously (SAVE, shutdown).
    pub fn save(&mut self, db: &Db) -> io::Result<()> {
        if self.in_progress() {
            return Err(io::Error::other("Background save already in progress"));
        }
        let result = write_file(&self.path, &encode(db));
        self.last_ok = result.is_ok();
        if result.is_ok() {
            self.dirty = 0;
            self.last_save = now_secs();
        }
        result
    }

    /// Takes a snapshot and writes it on a background thread (BGSAVE).
    pub fn bgsave(&mut self, db: &Db) -> io::Result<()> {
        if self.in_progress() {
            return Err(io::Error::other("Background save already in progress"));
        }
        let data = encode(db);
        let path = self.path.clone();
        let handle = std::thread::Builder::new()
            .name("rotom-bgsave".into())
            .spawn(move || write_file(&path, &data))?;
        let now = now_secs();
        self.last_try = now;
        self.bg = Some(Background {
            handle,
            dirty: self.dirty,
            started: now,
        });
        Ok(())
    }

    /// Reaps a finished background save; with `block`, waits for it.
    pub fn finish_background(&mut self, block: bool) {
        let Some(bg) = self.bg.take_if(|bg| block || bg.handle.is_finished()) else {
            return;
        };
        let result = bg
            .handle
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("save thread panicked")));
        match result {
            Ok(()) => {
                self.dirty = self.dirty.saturating_sub(bg.dirty);
                self.last_save = bg.started;
                self.last_ok = true;
                println!("background save to {} done", self.path.display());
            }
            Err(e) => {
                self.last_ok = false;
                eprintln!("background save to {} failed: {e}", self.path.display());
            }
        }
    }

    /// Called by the server cron: reaps a finished background save, and
    /// starts one when a save rule matches.
    pub fn cron(&mut self, db: &Db) {
        self.finish_background(false);
        if self.in_progress() || self.dirty == 0 {
            return;
        }
        let now = now_secs();
        if !self.last_ok && now - self.last_try < RETRY_DELAY_SECS {
            return;
        }
        let due = self
            .rules
            .iter()
            .find(|r| self.dirty >= r.changes && now - self.last_save >= r.secs as i64);
        if let Some(rule) = due {
            println!(
                "{} changes in {} seconds, saving...",
                rule.changes, rule.secs
            );
            if let Err(e) = self.bgsave(db) {
                self.last_ok = false;
                self.last_try = now;
                eprintln!("background save failed to start: {e}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Ttl, now_ms};

    fn sample() -> Db {
        let mut db = Db::default();
        db.set_string(b"s", b"hello", Ttl::Clear);
        db.set_string(b"empty", b"", Ttl::Clear);
        db.set_string(b"ttl", &[0xFF; 300], Ttl::At(now_ms() + 60_000));
        db.set_string(b"gone", b"x", Ttl::At(now_ms() - 1));
        let Value::List(l) = db.get_or_insert_with(b"l", || Value::List(List::default())) else {
            unreachable!()
        };
        l.push(b"a", false);
        l.push(b"b", false);
        let Value::Hash(h) = db.get_or_insert_with(b"h", || Value::Hash(Hash::default())) else {
            unreachable!()
        };
        h.insert(b"f", b"v");
        // small (packed) and large of every collection type
        let Value::Set(s) = db.get_or_insert_with(b"set", || Value::Set(Set::default())) else {
            unreachable!()
        };
        for i in 0..200 {
            s.insert(format!("m{i}").as_bytes());
        }
        let Value::ZSet(z) = db.get_or_insert_with(b"z", || Value::ZSet(ZSet::default())) else {
            unreachable!()
        };
        z.insert(b"x", 1.5);
        z.insert(b"y", f64::NEG_INFINITY);
        let Value::List(l) = db.get_or_insert_with(b"biglist", || Value::List(List::default()))
        else {
            unreachable!()
        };
        for i in 0..200 {
            l.push(format!("i{i}").as_bytes(), i % 2 == 0);
        }
        let Value::Hash(h) = db.get_or_insert_with(b"bighash", || Value::Hash(Hash::default()))
        else {
            unreachable!()
        };
        h.insert(b"f", &[b'v'; 100]);
        let Value::Set(s) = db.get_or_insert_with(b"smallset", || Value::Set(Set::default()))
        else {
            unreachable!()
        };
        s.insert(b"a");
        s.insert(b"b");
        let Value::ZSet(z) = db.get_or_insert_with(b"bigz", || Value::ZSet(ZSet::default())) else {
            unreachable!()
        };
        for i in 0..200 {
            z.insert(format!("m{i}").as_bytes(), (i % 7) as f64);
        }
        db
    }

    /// A canonical, comparable dump of a keyspace.
    fn dump(db: &Db) -> Vec<String> {
        let mut out: Vec<String> = db
            .iter()
            .map(|(k, v, at)| {
                let v = match v {
                    Value::Str(s) => format!("{s:?}"),
                    Value::List(l) => format!("{:?}", l.iter().collect::<Vec<_>>()),
                    Value::Hash(h) => {
                        let mut f: Vec<_> = h.iter().collect();
                        f.sort();
                        format!("{f:?}")
                    }
                    Value::Set(s) => {
                        let mut m: Vec<_> = s.iter().collect();
                        m.sort();
                        format!("{m:?}")
                    }
                    Value::ZSet(z) => format!("{:?}", z.iter().collect::<Vec<_>>()),
                };
                format!("{k:?} {at} {v}")
            })
            .collect();
        out.sort();
        out
    }

    #[test]
    fn roundtrip() {
        let db = sample();
        let data = encode(&db);
        let loaded = decode(&data).unwrap();
        assert_eq!(dump(&loaded), dump(&db));
        assert_eq!(loaded.len(), 11); // "gone" had expired
        assert_eq!(loaded.volatile_len(), 1);
        assert_eq!(decode(&encode(&Db::default())).unwrap().len(), 0);
    }

    #[test]
    fn corruption_is_detected() {
        let data = encode(&sample());
        for cut in [0, 3, 6, data.len() / 2, data.len() - 1] {
            assert!(decode(&data[..cut]).is_err(), "truncated at {cut}");
        }
        for i in [0, 5, 10, data.len() / 2, data.len() - 5] {
            let mut bad = data.clone();
            bad[i] ^= 0x40;
            assert!(decode(&bad).is_err(), "flipped byte {i}");
        }
        // a valid checksum over garbage must not panic or over-allocate
        let mut forged = MAGIC.to_vec();
        forged.extend([VERSION, TYPE_LIST, 1, b'k', 0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        let crc = crc32fast::hash(&forged);
        forged.extend(crc.to_le_bytes());
        assert!(decode(&forged).is_err());
    }

    #[test]
    fn files() {
        let dir = std::env::temp_dir().join(format!("rotom-rdb-test-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("dump.rdb");
        assert!(load_file(&path).unwrap().is_none());

        let mut snaps = Snapshots::new(path.clone(), vec![]);
        let db = sample();
        snaps.dirty = 3;
        snaps.save(&db).unwrap();
        assert_eq!(snaps.dirty, 0);
        assert_eq!(dump(&load_file(&path).unwrap().unwrap()), dump(&db));

        // a background save clears only the writes it saw
        snaps.dirty = 5;
        snaps.bgsave(&Db::default()).unwrap();
        assert!(snaps.bgsave(&db).is_err());
        assert!(snaps.save(&db).is_err());
        snaps.dirty += 2;
        snaps.finish_background(true);
        assert_eq!(snaps.dirty, 2);
        assert!(snaps.last_ok);
        assert_eq!(load_file(&path).unwrap().unwrap().len(), 0);

        // no temporary file is left behind
        let names: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![std::ffi::OsString::from("dump.rdb")]);

        fs::write(&path, b"garbage").unwrap();
        assert_eq!(
            load_file(&path).err().map(|e| e.kind()),
            Some(ErrorKind::InvalidData)
        );
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn save_rules() {
        let dir = std::env::temp_dir().join(format!("rotom-rdb-rules-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let rule = SaveRule {
            secs: 0,
            changes: 2,
        };
        let mut snaps = Snapshots::new(dir.join("dump.rdb"), vec![rule]);
        let db = sample();
        snaps.dirty = 1;
        snaps.cron(&db);
        assert!(!snaps.in_progress());
        snaps.dirty = 2;
        snaps.cron(&db);
        assert!(snaps.in_progress());
        snaps.finish_background(true);
        assert_eq!(snaps.dirty, 0);
        assert!(dir.join("dump.rdb").exists());
        fs::remove_dir_all(&dir).unwrap();
    }
}
