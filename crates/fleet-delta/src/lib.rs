//! Block deltas between image files, shared by the worker and the server.
//!
//! Two images of consecutive commits hold mostly the same 4 KiB blocks, at
//! other offsets. An [`Index`] names the content of every block of a file;
//! a [`Plan`] says for every block of a wanted file whether it is a hole,
//! where a base file at hand holds it, or that it is missing. The
//! [`Assembler`] writes the wanted file strictly from front to back, so the
//! file's length is always its progress: a broken transfer, delta or whole,
//! resumes at the last full block.
//!
//! Nothing here is a proof of content. The caller compares the sha256 of
//! the finished file with the artifact record.

mod assemble;
mod index;
mod plan;
mod wire;

pub use assemble::{AsmError, Assembler, Stats};
pub use index::{hash_file, load_index, save_index, Hashed, Index, MAX_INDEX_BYTES, MAX_LEN};
pub use plan::{Plan, PlanBuilder};
pub use wire::{
    batches, check_ranges, decode_ranges, encode_ranges, range_bytes, total_bytes, FrameReader,
    FrameSink, Offer, Range, MAX_REQUEST_BYTES, MAX_REQUEST_RANGES,
};

/// The block size of indexes and ranges.
pub const BLOCK: u64 = 4096;

/// Smaller files are always sent whole.
pub const MIN_LEN: u64 = 1 << 20;

/// Blocks of a file of `len` bytes; the last one may be short.
pub fn blocks(len: u64) -> u64 {
    len.div_ceil(BLOCK)
}

/// Whether a delta that sends `cost` bytes is worth it where a whole
/// transfer sends `rest`: it must save at least a fifth.
pub fn worthwhile(rest: u64, cost: u64) -> bool {
    cost.saturating_mul(5) <= rest.saturating_mul(4)
}

/// The numbers of one file's transfer, for the log.
pub fn summary(len: u64, used: u64, s: &Stats, took: std::time::Duration) -> String {
    let mb = |n: u64| n.div_ceil(1_000_000);
    format!(
        "{} MB image, {} MB used; received {} MB, shared {} MB, copied {} MB, {} s",
        mb(len),
        mb(used),
        mb(s.received),
        mb(s.shared),
        mb(s.copied),
        took.as_secs()
    )
}

#[cfg(test)]
mod tests;
