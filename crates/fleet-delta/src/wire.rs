//! Block ranges, the server's answer to an offered index, and the framed
//! body of a delta upload. Little endian, versioned where it may change.

use crate::assemble::{AsmError, Assembler};
use crate::{blocks, BLOCK, MAX_LEN};
use std::io::{Read, Write};
use std::os::unix::fs::FileExt;

/// Ranges one request may name.
pub const MAX_REQUEST_RANGES: usize = 16 * 1024;
/// Bytes one request may ask for.
pub const MAX_REQUEST_BYTES: u64 = 256 << 20;

/// `count` blocks from block `start` on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Range {
    pub start: u32,
    pub count: u32,
}

/// The bytes of `r` in a file of `len` bytes, whose last block may be short.
pub fn range_bytes(r: &Range, len: u64) -> u64 {
    let start = r.start as u64 * BLOCK;
    (start + r.count as u64 * BLOCK)
        .min(len)
        .saturating_sub(start)
}

pub fn total_bytes(ranges: &[Range], len: u64) -> u64 {
    ranges.iter().map(|r| range_bytes(r, len)).sum()
}

/// Ranges must be in order, apart, not empty and inside the file.
pub fn check_ranges(ranges: &[Range], len: u64) -> Result<(), String> {
    let mut at = 0u64;
    for r in ranges {
        let end = r.start as u64 + r.count as u64;
        if r.count == 0 || (r.start as u64) < at || end > blocks(len) {
            return Err(format!("bad block range {}+{}", r.start, r.count));
        }
        at = end;
    }
    Ok(())
}

pub fn encode_ranges(ranges: &[Range]) -> Vec<u8> {
    let mut v = Vec::with_capacity(4 + ranges.len() * 8);
    v.extend_from_slice(&(ranges.len() as u32).to_le_bytes());
    for r in ranges {
        v.extend_from_slice(&r.start.to_le_bytes());
        v.extend_from_slice(&r.count.to_le_bytes());
    }
    v
}

pub fn decode_ranges(b: &[u8]) -> Result<Vec<Range>, String> {
    let n = b
        .get(..4)
        .map(|n| u32::from_le_bytes(n.try_into().expect("4 bytes")) as u64)
        .ok_or("a range list is too short")?;
    if 4 + n * 8 != b.len() as u64 {
        return Err("a range list does not have its length".into());
    }
    Ok(b[4..].chunks_exact(8).map(range_of).collect())
}

fn range_of(b: &[u8]) -> Range {
    Range {
        start: u32::from_le_bytes(b[..4].try_into().expect("4 bytes")),
        count: u32::from_le_bytes(b[4..8].try_into().expect("4 bytes")),
    }
}

/// Cuts a list into requests within the limits.
pub fn batches(ranges: &[Range]) -> Vec<Vec<Range>> {
    let cap = (MAX_REQUEST_BYTES / BLOCK) as u32;
    let mut out = Vec::new();
    let (mut cur, mut left) = (Vec::new(), cap);
    for r in ranges {
        let mut r = *r;
        while r.count > 0 {
            if left == 0 || cur.len() == MAX_REQUEST_RANGES {
                out.push(std::mem::take(&mut cur));
                left = cap;
            }
            let n = r.count.min(left);
            cur.push(Range { count: n, ..r });
            r.start += n;
            r.count -= n;
            left -= n;
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// The server's answer to an offered index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Offer {
    /// Whether the server has a base at all.
    pub base: bool,
    /// The bytes it already holds of the file, in whole blocks.
    pub from: u64,
    /// What it lacks after that.
    pub missing: Vec<Range>,
}

impl Offer {
    pub fn encode(&self) -> Vec<u8> {
        let mut v = b"FLOF\x01".to_vec();
        v.push(self.base as u8);
        v.extend_from_slice(&self.from.to_le_bytes());
        v.extend_from_slice(&encode_ranges(&self.missing));
        v
    }

    pub fn decode(b: &[u8]) -> Result<Self, String> {
        if b.len() < 14 || &b[..5] != b"FLOF\x01" || b[5] > 1 {
            return Err("not an answer to an offer".into());
        }
        let from = u64::from_le_bytes(b[6..14].try_into().expect("8 bytes"));
        if from > MAX_LEN {
            return Err("the answer to an offer starts beyond any file".into());
        }
        Ok(Self {
            base: b[5] == 1,
            from,
            missing: decode_ranges(&b[14..])?,
        })
    }
}

/// The body of a delta upload: each range as `u32 start, u32 count`, then
/// its bytes, read from the file while it is sent.
pub struct FrameReader<'a> {
    file: &'a std::fs::File,
    len: u64,
    ranges: std::slice::Iter<'a, Range>,
    head: Vec<u8>,
    at: u64,
    left: u64,
}

impl<'a> FrameReader<'a> {
    pub fn new(file: &'a std::fs::File, len: u64, ranges: &'a [Range]) -> Self {
        Self {
            file,
            len,
            ranges: ranges.iter(),
            head: Vec::new(),
            at: 0,
            left: 0,
        }
    }

    /// The length of the whole body.
    pub fn body_len(len: u64, ranges: &[Range]) -> u64 {
        ranges.len() as u64 * 8 + total_bytes(ranges, len)
    }
}

impl Read for FrameReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.head.is_empty() && self.left == 0 {
            let Some(r) = self.ranges.next() else {
                return Ok(0);
            };
            self.head.extend_from_slice(&r.start.to_le_bytes());
            self.head.extend_from_slice(&r.count.to_le_bytes());
            self.at = r.start as u64 * BLOCK;
            self.left = range_bytes(r, self.len);
        }
        if !self.head.is_empty() {
            let n = self.head.len().min(buf.len());
            buf[..n].copy_from_slice(&self.head[..n]);
            self.head.drain(..n);
            return Ok(n);
        }
        let want = buf.len().min(self.left as usize);
        let n = self.file.read_at(&mut buf[..want], self.at)?;
        self.at += n as u64;
        self.left -= n as u64;
        Ok(n)
    }
}

enum Expect {
    /// Frame headers are in the stream.
    Frames(Vec<u8>),
    /// The reader asked for these ranges and gets their bytes only.
    Ranges(std::vec::IntoIter<Range>),
}

/// Feeds a transfer body into an [`Assembler`].
pub struct FrameSink<'a> {
    asm: &'a mut Assembler,
    expect: Expect,
    /// Why a write failed, with its kind.
    pub error: Option<AsmError>,
}

impl<'a> FrameSink<'a> {
    pub fn frames(asm: &'a mut Assembler) -> Self {
        Self {
            asm,
            expect: Expect::Frames(Vec::with_capacity(8)),
            error: None,
        }
    }

    pub fn ranges(asm: &'a mut Assembler, ranges: Vec<Range>) -> Self {
        Self {
            asm,
            expect: Expect::Ranges(ranges.into_iter()),
            error: None,
        }
    }

    fn take(&mut self, mut buf: &[u8]) -> Result<(), AsmError> {
        while !buf.is_empty() {
            if self.asm.expects() == 0 {
                let r = match &mut self.expect {
                    Expect::Ranges(i) => i
                        .next()
                        .ok_or_else(|| AsmError::Bad("more bytes than asked for".into()))?,
                    Expect::Frames(head) => {
                        let n = (8 - head.len()).min(buf.len());
                        head.extend_from_slice(&buf[..n]);
                        buf = &buf[n..];
                        if head.len() < 8 {
                            return Ok(());
                        }
                        let r = range_of(head);
                        head.clear();
                        r
                    }
                };
                self.asm.begin(r)?;
                continue;
            }
            let n = (self.asm.expects().min(buf.len() as u64)) as usize;
            self.asm.push(&buf[..n])?;
            buf = &buf[n..];
        }
        Ok(())
    }
}

impl Write for FrameSink<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.take(buf).map_err(|e| {
            let io = std::io::Error::other(e.to_string());
            self.error = Some(e);
            io
        })?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
