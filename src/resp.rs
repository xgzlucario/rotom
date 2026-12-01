//! RESP2: the request parser and the reply writer.
//!
//! Neither allocates per command: the parser returns argument ranges into
//! the client's query buffer, and the writer appends to a reusable buffer.

use std::fmt;
use std::io::Write;
use std::ops::{Index, Range};

/// Limits mirror redis' defaults (proto-max-bulk-len, max multibulk length).
pub const MAX_BULK_LEN: usize = 512 << 20;
pub const MAX_MULTI_BULK_LEN: usize = 1 << 20;
const MAX_INLINE_LEN: usize = 64 << 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseError {
    /// The buffer does not hold a whole command yet.
    Incomplete,
    InvalidMultiBulkLen,
    InvalidBulkLen,
    ExpectedBulk,
    InlineTooLong,
    UnbalancedQuotes,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            ParseError::Incomplete => "incomplete command",
            ParseError::InvalidMultiBulkLen => "invalid multibulk length",
            ParseError::InvalidBulkLen => "invalid bulk length",
            ParseError::ExpectedBulk => "expected '$'",
            ParseError::InlineTooLong => "too big inline request",
            ParseError::UnbalancedQuotes => "unbalanced quotes in request",
        })
    }
}

/// Parses one command from the front of `buf`, storing the byte range of
/// each argument in `argv` (cleared first).
///
/// It accepts both the multibulk form (`*2\r\n$3\r\nGET\r\n$1\r\nk\r\n`),
/// sent by every client library, and the inline form (`GET k\r\n`) typed in
/// telnet. It returns the number of bytes consumed.
pub fn read_command(buf: &[u8], argv: &mut Vec<Range<usize>>) -> Result<usize, ParseError> {
    argv.clear();
    match buf.first() {
        None => Err(ParseError::Incomplete),
        Some(b'*') => read_multibulk(buf, argv),
        Some(_) => read_inline(buf, argv),
    }
}

fn read_multibulk(buf: &[u8], argv: &mut Vec<Range<usize>>) -> Result<usize, ParseError> {
    let (n, mut pos) = read_length(buf, 1, MAX_MULTI_BULK_LEN, ParseError::InvalidMultiBulkLen)?;
    for _ in 0..n {
        match buf.get(pos) {
            None => return Err(ParseError::Incomplete),
            Some(b'$') => {}
            Some(_) => return Err(ParseError::ExpectedBulk),
        }
        let (size, start) = read_length(buf, pos + 1, MAX_BULK_LEN, ParseError::InvalidBulkLen)?;
        let end = start + size;
        if end + 2 > buf.len() {
            return Err(ParseError::Incomplete);
        }
        if &buf[end..end + 2] != b"\r\n" {
            return Err(ParseError::InvalidBulkLen);
        }
        argv.push(start..end);
        pos = end + 2;
    }
    Ok(pos)
}

/// Parses the decimal number in `buf[pos..]` up to `\r\n`, returning it and
/// the position after the line.
fn read_length(
    buf: &[u8],
    pos: usize,
    limit: usize,
    invalid: ParseError,
) -> Result<(usize, usize), ParseError> {
    let rest = &buf[pos.min(buf.len())..];
    let Some(nl) = memchr(b'\n', rest) else {
        // no sane length line is this long
        return Err(if rest.len() > 32 {
            invalid
        } else {
            ParseError::Incomplete
        });
    };
    if nl == 0 || rest[nl - 1] != b'\r' {
        return Err(invalid);
    }
    let digits = &rest[..nl - 1];
    if digits.is_empty() || digits.len() > 19 {
        return Err(invalid);
    }
    let mut n: usize = 0;
    for &c in digits {
        if !c.is_ascii_digit() {
            return Err(invalid);
        }
        n = n * 10 + (c - b'0') as usize;
    }
    if n > limit {
        return Err(invalid);
    }
    Ok((n, pos + nl + 1))
}

/// Splits a line on whitespace, honouring "double" and 'single' quotes.
fn read_inline(buf: &[u8], argv: &mut Vec<Range<usize>>) -> Result<usize, ParseError> {
    let Some(end) = memchr(b'\n', buf) else {
        return Err(if buf.len() > MAX_INLINE_LEN {
            ParseError::InlineTooLong
        } else {
            ParseError::Incomplete
        });
    };
    let mut line_end = end;
    if line_end > 0 && buf[line_end - 1] == b'\r' {
        line_end -= 1;
    }
    let mut i = 0;
    while i < line_end {
        match buf[i] {
            b' ' | b'\t' => i += 1,
            q @ (b'"' | b'\'') => {
                let Some(close) = memchr(q, &buf[i + 1..line_end]) else {
                    return Err(ParseError::UnbalancedQuotes);
                };
                argv.push(i + 1..i + 1 + close);
                i += close + 2;
            }
            _ => {
                let start = i;
                while i < line_end && buf[i] != b' ' && buf[i] != b'\t' {
                    i += 1;
                }
                argv.push(start..i);
            }
        }
    }
    Ok(end + 1)
}

#[inline]
fn memchr(needle: u8, haystack: &[u8]) -> Option<usize> {
    haystack.iter().position(|&c| c == needle)
}

/// The arguments of a command: ranges into the buffer they were parsed from.
#[derive(Clone, Copy)]
pub struct Args<'a> {
    buf: &'a [u8],
    ranges: &'a [Range<usize>],
}

impl<'a> Args<'a> {
    pub fn new(buf: &'a [u8], ranges: &'a [Range<usize>]) -> Self {
        Args { buf, ranges }
    }

    pub fn len(&self) -> usize {
        self.ranges.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &'a [u8]> + '_ {
        self.ranges.iter().map(|r| &self.buf[r.clone()])
    }
}

impl Index<usize> for Args<'_> {
    type Output = [u8];
    fn index(&self, i: usize) -> &[u8] {
        &self.buf[self.ranges[i].clone()]
    }
}

/// A RESP2 reply writer backed by a reusable buffer.
#[derive(Default)]
pub struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    pub fn bytes(&self) -> &[u8] {
        &self.buf
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// Clears the buffer but keeps its capacity.
    pub fn reset(&mut self) {
        self.buf.clear();
    }

    /// Discards the first `n` bytes, e.g. output already sent.
    pub fn consume(&mut self, n: usize) {
        self.buf.drain(..n);
    }

    /// Releases the buffer if it grew beyond `max`, so that a single huge
    /// reply does not pin memory.
    pub fn shrink(&mut self, max: usize) {
        if self.buf.is_empty() && self.buf.capacity() > max {
            self.buf = Vec::with_capacity(max);
        }
    }

    /// Whether everything written since `mark` is an error reply.
    pub fn is_error_since(&self, mark: usize) -> bool {
        self.buf.get(mark) == Some(&b'-')
    }

    fn crlf(&mut self) {
        self.buf.extend_from_slice(b"\r\n");
    }

    /// Appends `s` with \r and \n replaced, so it is safe as a simple string.
    fn line(&mut self, s: &[u8]) {
        if s.iter().any(|&c| c == b'\r' || c == b'\n') {
            self.buf.extend(
                s.iter()
                    .map(|&c| if c == b'\r' || c == b'\n' { b' ' } else { c }),
            );
        } else {
            self.buf.extend_from_slice(s);
        }
    }

    /// `+s\r\n`
    pub fn simple(&mut self, s: &str) {
        self.buf.push(b'+');
        self.line(s.as_bytes());
        self.crlf();
    }

    /// `-s\r\n`
    pub fn error(&mut self, s: &str) {
        self.buf.push(b'-');
        self.line(s.as_bytes());
        self.crlf();
    }

    /// `:n\r\n`
    pub fn int(&mut self, n: i64) {
        self.buf.push(b':');
        push_int(&mut self.buf, n);
        self.crlf();
    }

    /// `$len\r\nb\r\n`
    pub fn bulk(&mut self, b: &[u8]) {
        self.buf.push(b'$');
        push_int(&mut self.buf, b.len() as i64);
        self.crlf();
        self.buf.extend_from_slice(b);
        self.crlf();
    }

    /// A null bulk string: `$-1\r\n`
    pub fn null(&mut self) {
        self.buf.extend_from_slice(b"$-1\r\n");
    }

    /// An array header; the caller must write exactly `n` elements.
    pub fn array(&mut self, n: usize) {
        self.buf.push(b'*');
        push_int(&mut self.buf, n as i64);
        self.crlf();
    }

    /// A float as a bulk string, formatted like redis.
    pub fn float(&mut self, f: f64) {
        // formatted on the stack: the longest form, like
        // "-1.2345678901234567e-300", is 24 bytes
        let mut tmp = [0u8; 32];
        let mut cur = &mut tmp[..];
        push_float(&mut cur, f);
        let n = 32 - cur.len();
        self.bulk(&tmp[..n]);
    }
}

/// Appends the decimal representation of `n`.
pub fn push_int(buf: &mut Vec<u8>, n: i64) {
    let mut tmp = [0u8; 20];
    let mut i = tmp.len();
    let mut u = n.unsigned_abs();
    loop {
        i -= 1;
        tmp[i] = b'0' + (u % 10) as u8;
        u /= 10;
        if u == 0 {
            break;
        }
    }
    if n < 0 {
        buf.push(b'-');
    }
    buf.extend_from_slice(&tmp[i..]);
}

/// Appends `f` in its shortest round-trip form: plain notation for normal
/// magnitudes (`1000000`, not `1e6`), exponent notation like `1e+20`
/// otherwise, and `inf` / `-inf`, like redis 7.
fn push_float(buf: &mut impl Write, f: f64) {
    if f.is_infinite() {
        let _ = buf.write_all(if f > 0.0 { b"inf" } else { b"-inf" });
        return;
    }
    let abs = f.abs();
    if abs == 0.0 || (1e-4..1e17).contains(&abs) {
        // Display never uses an exponent and prints integers without ".0"
        let _ = write!(buf, "{f}");
        return;
    }
    // LowerExp writes "1e20" / "1.5e-7"; redis writes "1e+20" / "1.5e-07".
    let s = format!("{f:e}");
    let (mantissa, exp) = s.split_once('e').unwrap();
    let (sign, digits) = match exp.strip_prefix('-') {
        Some(d) => ('-', d),
        None => ('+', exp),
    };
    let _ = write!(buf, "{mantissa}e{sign}{digits:0>2}");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(input: &str) -> Result<(Vec<String>, usize), ParseError> {
        let mut argv = Vec::new();
        let n = read_command(input.as_bytes(), &mut argv)?;
        let args = argv
            .iter()
            .map(|r| String::from_utf8_lossy(&input.as_bytes()[r.clone()]).into_owned())
            .collect();
        Ok((args, n))
    }

    #[test]
    fn multibulk() {
        let s = "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";
        assert_eq!(parse(s), Ok((vec!["GET".into(), "k".into()], s.len())));
        assert_eq!(parse("*0\r\n"), Ok((vec![], 4)));
        // binary safe
        assert_eq!(parse("*1\r\n$4\r\na\r\nb\r\n").unwrap().0, vec!["a\r\nb"]);
    }

    #[test]
    fn multibulk_incomplete() {
        let s = "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";
        for i in 0..s.len() {
            assert_eq!(parse(&s[..i]), Err(ParseError::Incomplete), "prefix {i}");
        }
    }

    #[test]
    fn multibulk_errors() {
        assert_eq!(parse("*x\r\n"), Err(ParseError::InvalidMultiBulkLen));
        assert_eq!(parse("*-1\r\n"), Err(ParseError::InvalidMultiBulkLen));
        assert_eq!(parse("*99999999\r\n"), Err(ParseError::InvalidMultiBulkLen));
        assert_eq!(parse("*1\n"), Err(ParseError::InvalidMultiBulkLen));
        assert_eq!(parse("*1\r\n:3\r\n"), Err(ParseError::ExpectedBulk));
        assert_eq!(
            parse("*1\r\n$3\r\nabcd\r\n"),
            Err(ParseError::InvalidBulkLen)
        );
        assert_eq!(parse("*1\r\n$\r\n"), Err(ParseError::InvalidBulkLen));
        assert_eq!(
            parse(&format!("*{}", "1".repeat(40))),
            Err(ParseError::InvalidMultiBulkLen)
        );
    }

    #[test]
    fn inline() {
        assert_eq!(
            parse("set k v\r\n"),
            Ok((vec!["set".into(), "k".into(), "v".into()], 9))
        );
        assert_eq!(parse("  ping \n").unwrap().0, vec!["ping"]);
        assert_eq!(
            parse("set \"a b\" 'c d'\r\n").unwrap().0,
            vec!["set", "a b", "c d"]
        );
        assert_eq!(parse("\r\n"), Ok((vec![], 2)));
        assert_eq!(parse("ping"), Err(ParseError::Incomplete));
        assert_eq!(parse("set \"a\r\n"), Err(ParseError::UnbalancedQuotes));
        assert_eq!(
            parse(&"a".repeat(MAX_INLINE_LEN + 1)),
            Err(ParseError::InlineTooLong)
        );
    }

    #[test]
    fn writer() {
        let mut w = Writer::default();
        w.simple("OK");
        w.error("ERR a\r\nb");
        w.int(-42);
        w.bulk(b"hi");
        w.null();
        w.array(2);
        assert_eq!(
            w.bytes(),
            b"+OK\r\n-ERR a  b\r\n:-42\r\n$2\r\nhi\r\n$-1\r\n*2\r\n"
        );
        let mark = w.len();
        assert!(!w.is_error_since(mark));
        w.error("ERR x");
        assert!(w.is_error_since(mark));
    }

    #[test]
    fn ints() {
        for n in [0, 1, -1, 9, 10, i64::MAX, i64::MIN] {
            let mut b = Vec::new();
            push_int(&mut b, n);
            assert_eq!(String::from_utf8(b).unwrap(), n.to_string());
        }
    }

    #[test]
    fn floats() {
        let cases: &[(f64, &str)] = &[
            (0.0, "0"),
            (1.0, "1"),
            (-2.5, "-2.5"),
            (1e6, "1000000"),
            (0.0001, "0.0001"),
            (1e-5, "1e-05"),
            (1e20, "1e+20"),
            (1.5e-7, "1.5e-07"),
            (1.2345e100, "1.2345e+100"),
            (f64::INFINITY, "inf"),
            (f64::NEG_INFINITY, "-inf"),
            (0.1 + 0.2, "0.30000000000000004"),
        ];
        for &(f, want) in cases {
            let mut w = Writer::default();
            w.float(f);
            assert_eq!(
                w.bytes(),
                format!("${}\r\n{want}\r\n", want.len()).as_bytes(),
                "{f}"
            );
        }
        // the longest forms fit the stack buffer, and round-trip
        for f in [
            -1.2345678901234567e-300,
            -0.00012345678901234567,
            f64::MIN,
            -5e-324,
        ] {
            let mut w = Writer::default();
            w.float(f);
            let s = std::str::from_utf8(w.bytes()).unwrap();
            let body = s.split("\r\n").nth(1).unwrap();
            assert_eq!(body.parse::<f64>().unwrap(), f, "{s}");
        }
    }
}
