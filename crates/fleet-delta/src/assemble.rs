//! Writes a wanted file from front to back out of holes, blocks of base
//! files and received blocks.

use crate::plan::{Plan, Src};
use crate::wire::{check_ranges, range_bytes, Range};
use crate::{blocks, BLOCK};
use std::fs::File;
use std::os::unix::fs::FileExt;

/// Files from this length on are flushed when they are complete.
const SYNC_FROM: u64 = 16 << 20;

/// Bytes by origin.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub received: u64,
    /// Taken from a base by sharing its extents: nothing was written.
    pub shared: u64,
    /// Taken from a base by copying.
    pub copied: u64,
}

impl std::ops::AddAssign for Stats {
    fn add_assign(&mut self, o: Self) {
        self.received += o.received;
        self.shared += o.shared;
        self.copied += o.copied;
    }
}

#[derive(Debug)]
pub enum AsmError {
    /// This block is needed now and neither a base nor the sender has it.
    Need(u32),
    /// A base file could not be read.
    Base(std::io::Error),
    /// The new file could not be written.
    Out(std::io::Error),
    /// The sender does not keep to the format.
    Bad(String),
}

impl std::fmt::Display for AsmError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AsmError::Need(b) => write!(f, "block {b} is missing"),
            AsmError::Base(e) => write!(f, "reading a base file: {e}"),
            AsmError::Out(e) => write!(f, "writing: {e}"),
            AsmError::Bad(s) => f.write_str(s),
        }
    }
}

struct Base {
    file: File,
    /// Cleared when the filesystem refuses to share extents with it.
    share: bool,
}

pub struct Assembler {
    out: File,
    plan: Plan,
    bases: Vec<Base>,
    seg: usize,
    /// Every block before this one is in place.
    pos: u32,
    /// The range being received, and how much of it arrived.
    current: Option<(Range, u64)>,
    pub stats: Stats,
}

#[cfg(target_os = "linux")]
fn share_range(from: &File, src: u64, to: &File, dst: u64, len: u64) -> bool {
    use std::os::fd::AsRawFd;
    #[repr(C)]
    struct CloneRange {
        fd: i64,
        src: u64,
        len: u64,
        dst: u64,
    }
    const FICLONERANGE: nix::libc::c_ulong = 0x4020_940D;
    let arg = CloneRange {
        fd: from.as_raw_fd() as i64,
        src,
        len,
        dst,
    };
    // SAFETY: both descriptors are open files, and `arg` has the layout of
    // struct file_clone_range and outlives the call.
    unsafe { nix::libc::ioctl(to.as_raw_fd(), FICLONERANGE as _, &arg) == 0 }
}

#[cfg(not(target_os = "linux"))]
fn share_range(_: &File, _: u64, _: &File, _: u64, _: u64) -> bool {
    false
}

impl Assembler {
    /// Continues `out` (open for writing) after its last whole block.
    /// `bases` are the files of the plan's bases, in their order.
    pub fn new(out: File, plan: Plan, bases: Vec<File>) -> Result<Self, AsmError> {
        let have = out.metadata().map_err(AsmError::Out)?.len().min(plan.len);
        let pos = have / BLOCK;
        out.set_len(pos * BLOCK).map_err(AsmError::Out)?;
        Ok(Self {
            out,
            plan,
            bases: bases
                .into_iter()
                .map(|file| Base { file, share: true })
                .collect(),
            seg: 0,
            pos: pos as u32,
            current: None,
            stats: Stats::default(),
        })
    }

    /// The first block that is not in place.
    pub fn position(&self) -> u32 {
        self.pos
    }

    /// Bytes still to come of the range being received.
    pub fn expects(&self) -> u64 {
        self.current
            .as_ref()
            .map_or(0, |(r, got)| range_bytes(r, self.plan.len) - got)
    }

    fn fill_to(&mut self, target: u32) -> Result<(), AsmError> {
        while self.pos < target {
            let Some(seg) = self.plan.segs.get(self.seg).copied() else {
                return Err(AsmError::Bad("the plan ends before the file".into()));
            };
            if seg.end <= self.pos {
                self.seg += 1;
                continue;
            }
            let n = seg.end.min(target) - self.pos;
            match seg.src {
                Src::Hole => {}
                Src::Missing => return Err(AsmError::Need(self.pos)),
                Src::Base(b, block) => {
                    let from = (block + (self.pos - seg.start)) as u64 * BLOCK;
                    self.take_from_base(b as usize, from, n as u64 * BLOCK)?;
                }
            }
            self.pos += n;
        }
        Ok(())
    }

    fn take_from_base(&mut self, base: usize, mut from: u64, mut len: u64) -> Result<(), AsmError> {
        let Some(b) = self.bases.get_mut(base) else {
            return Err(AsmError::Bad("the plan names an unknown base".into()));
        };
        let mut to = self.pos as u64 * BLOCK;
        if b.share {
            if share_range(&b.file, from, &self.out, to, len) {
                self.stats.shared += len;
                return Ok(());
            }
            b.share = false;
        }
        let mut buf = vec![0u8; (1 << 20).min(len as usize)];
        while len > 0 {
            let n = buf.len().min(len as usize);
            b.file
                .read_exact_at(&mut buf[..n], from)
                .map_err(AsmError::Base)?;
            self.out
                .write_all_at(&buf[..n], to)
                .map_err(AsmError::Out)?;
            from += n as u64;
            to += n as u64;
            len -= n as u64;
            self.stats.copied += n as u64;
        }
        Ok(())
    }

    /// The next bytes given to [`Assembler::push`] are those of `r`.
    pub fn begin(&mut self, r: Range) -> Result<(), AsmError> {
        check_ranges(&[r], self.plan.len).map_err(AsmError::Bad)?;
        if self.expects() > 0 || r.start < self.pos {
            return Err(AsmError::Bad(format!(
                "a range starts at block {}, the file is at {}",
                r.start, self.pos
            )));
        }
        self.fill_to(r.start)?;
        self.current = Some((r, 0));
        Ok(())
    }

    /// Writes received bytes, at most [`Assembler::expects`] of them.
    pub fn push(&mut self, data: &[u8]) -> Result<(), AsmError> {
        if data.len() as u64 > self.expects() {
            return Err(AsmError::Bad("more bytes than the range has".into()));
        }
        let Some((r, got)) = &mut self.current else {
            return Ok(());
        };
        self.out
            .write_all_at(data, r.start as u64 * BLOCK + *got)
            .map_err(AsmError::Out)?;
        *got += data.len() as u64;
        self.stats.received += data.len() as u64;
        if *got == range_bytes(r, self.plan.len) {
            self.pos = r.start + r.count;
            self.current = None;
        }
        Ok(())
    }

    /// Gives an unfinished file the length of what is in place, which is
    /// where the next attempt goes on.
    pub fn park(self) -> std::io::Result<u64> {
        let part = self.current.as_ref().map_or(0, |(_, got)| *got);
        let len = (self.pos as u64 * BLOCK + part).min(self.plan.len);
        self.out.set_len(len)?;
        self.out.sync_data()?;
        Ok(len)
    }

    /// Fills the rest from the bases, gives the file its length and waits
    /// until a large one is on the disk.
    pub fn finish(&mut self) -> Result<(), AsmError> {
        if self.expects() > 0 {
            return Err(AsmError::Need(self.pos));
        }
        self.fill_to(blocks(self.plan.len) as u32)?;
        self.out.set_len(self.plan.len).map_err(AsmError::Out)?;
        if self.plan.len >= SYNC_FROM {
            self.out.sync_data().map_err(AsmError::Out)?;
        }
        Ok(())
    }
}
