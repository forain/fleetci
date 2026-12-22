//! Where each block of a wanted file comes from.

use crate::index::{Index, Run};
use crate::wire::Range;
use crate::{blocks, BLOCK};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Src {
    Hole,
    /// The base with this number holds it from this block on.
    Base(u16, u32),
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Seg {
    pub start: u32,
    pub end: u32,
    pub src: Src,
}

/// Covers every block of the wanted file, in order.
#[derive(Clone, Debug)]
pub struct Plan {
    pub(crate) len: u64,
    pub(crate) segs: Vec<Seg>,
}

/// Looks the blocks of `want` up in one base index after the other, so only
/// one of them has to be in memory at a time.
pub struct PlanBuilder<'a> {
    want: &'a Index,
    /// Per hash of `want`: 0, or `(base + 1) << 32 | block`.
    from: Vec<u64>,
    missing: u64,
    bases: u16,
}

/// The number of hashes of whole blocks: a short last block is never shared
/// (a filesystem clones whole blocks only).
fn whole(i: &Index) -> usize {
    let short_tail = i.file_len() < blocks(i.file_len()) * BLOCK
        && i.runs
            .last()
            .is_some_and(|r| (r.start + r.count) as u64 == blocks(i.file_len()));
    i.hashes.len() - short_tail as usize
}

impl<'a> PlanBuilder<'a> {
    pub fn new(want: &'a Index) -> Self {
        Self {
            want,
            from: vec![0; want.hashes.len()],
            missing: whole(want) as u64,
            bases: 0,
        }
    }

    /// Whether another base could still help.
    pub fn is_open(&self) -> bool {
        self.missing > 0 && self.bases < u16::MAX
    }

    /// Takes from `base` what is still missing. Returns how many blocks
    /// that were. Bases are numbered in the order of these calls.
    pub fn add_base(&mut self, base: &Index) -> u64 {
        let id = (self.bases as u64 + 1) << 32;
        self.bases += 1;
        let n = whole(base);
        let mut order: Vec<u32> = (0..n as u32).collect();
        order.sort_unstable_by_key(|i| base.hashes[*i as usize]);
        let run_of = |p: usize| -> &Run {
            &base.runs[base.runs.partition_point(|r| r.first as usize <= p) - 1]
        };
        let end = whole(self.want);
        let mut found = 0;
        for r in &self.want.runs {
            // Hash position after the last match and the end of its run:
            // following the base keeps the runs long.
            let mut next: Option<(usize, usize, u32)> = None;
            for w in r.first as usize..((r.first + r.count) as usize).min(end) {
                let h = &self.want.hashes[w];
                if self.from[w] != 0 {
                    next = None;
                    continue;
                }
                let hit = match next {
                    Some((p, stop, block)) if p < stop && base.hashes[p] == *h => {
                        Some((p, stop, block))
                    }
                    _ => {
                        let i = order.partition_point(|i| base.hashes[*i as usize] < *h);
                        order
                            .get(i)
                            .map(|i| *i as usize)
                            .filter(|p| base.hashes[*p] == *h)
                            .map(|p| {
                                let run = run_of(p);
                                let stop = (run.first + run.count) as usize;
                                (p, stop.min(n), run.start + (p as u32 - run.first))
                            })
                    }
                };
                next = hit.map(|(p, stop, block)| (p + 1, stop, block + 1));
                if let Some((_, _, block)) = hit {
                    self.from[w] = id | block as u64;
                    found += 1;
                }
            }
        }
        self.missing -= found;
        found
    }

    pub fn finish(self) -> Plan {
        let mut segs: Vec<Seg> = Vec::new();
        let mut put = |start: u32, end: u32, src: Src| {
            if start == end {
                return;
            }
            if let Some(l) = segs.last_mut() {
                let joins = match (l.src, src) {
                    (Src::Base(a, at), Src::Base(b, block)) => {
                        a == b && at + (l.end - l.start) == block
                    }
                    (a, b) => a == b,
                };
                if joins {
                    l.end = end;
                    return;
                }
            }
            segs.push(Seg { start, end, src });
        };
        let mut at = 0;
        for r in &self.want.runs {
            put(at, r.start, Src::Hole);
            for i in 0..r.count {
                let src = match self.from[(r.first + i) as usize] {
                    0 => Src::Missing,
                    f => Src::Base(((f >> 32) - 1) as u16, f as u32),
                };
                put(r.start + i, r.start + i + 1, src);
            }
            at = r.start + r.count;
        }
        put(at, blocks(self.want.file_len()) as u32, Src::Hole);
        Plan {
            len: self.want.file_len(),
            segs,
        }
    }
}

impl Plan {
    /// The blocks from `from` on that no base holds.
    pub fn missing(&self, from: u32) -> Vec<Range> {
        self.segs
            .iter()
            .filter(|s| s.src == Src::Missing && s.end > from)
            .map(|s| Range {
                start: s.start.max(from),
                count: s.end - s.start.max(from),
            })
            .collect()
    }
}
