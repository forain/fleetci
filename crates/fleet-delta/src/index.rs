//! The block index of a file and its encoding.
//!
//! ```text
//! "FLDX"  u8 version (1)  3 zero bytes  u32 block size  u64 file length
//! [32] sha256 of the file   u32 runs   u32 hashes
//! runs   x (u32 zero blocks, u32 data blocks)
//! hashes x [16]   sha256 of a data block, truncated
//! [16]   sha256 of everything before, truncated
//! ```
//!
//! Numbers are little endian. Zero blocks have no hash. An index comes from
//! the network or an old disk: every count is checked before it is used.

use crate::{blocks, BLOCK, MIN_LEN};
use sha2::{Digest, Sha256};
use std::io::Read;
use std::path::Path;

pub(crate) type BlockHash = [u8; 16];

const MAGIC: &[u8; 4] = b"FLDX";
const VERSION: u8 = 1;
const HEAD: usize = 4 + 4 + 4 + 8 + 32 + 4 + 4;

/// No image is longer; bounds what an index may claim.
pub const MAX_LEN: u64 = 256 << 30;
/// No encoded index is longer: 16 GiB of data blocks.
pub const MAX_INDEX_BYTES: u64 = 64 << 20;

/// `count` data blocks from block `start` on; their hashes start at `first`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Run {
    pub start: u32,
    pub count: u32,
    pub first: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Index {
    len: u64,
    sha256: [u8; 32],
    pub(crate) runs: Vec<Run>,
    pub(crate) hashes: Vec<BlockHash>,
}

fn block_hash(b: &[u8]) -> BlockHash {
    let d = Sha256::digest(b);
    let mut h = [0; 16];
    h.copy_from_slice(&d[..16]);
    h
}

fn is_zero(b: &[u8]) -> bool {
    static ZERO: [u8; BLOCK as usize] = [0; BLOCK as usize];
    b == &ZERO[..b.len()]
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

impl Index {
    /// The length of the indexed file.
    pub fn file_len(&self) -> u64 {
        self.len
    }

    /// The sha256 of the indexed file, lowercase hex.
    pub fn sha256_hex(&self) -> String {
        hex(&self.sha256)
    }

    /// Whether this is the index of a file with this length and sha256.
    pub fn is_of(&self, len: u64, sha256: &str) -> bool {
        self.len == len && self.sha256_hex().eq_ignore_ascii_case(sha256)
    }

    /// Bytes in blocks that are not holes.
    pub fn used_bytes(&self) -> u64 {
        (self.hashes.len() as u64 * BLOCK).min(self.len)
    }

    /// The length of [`Index::encode`]'s result.
    pub fn encoded_len(&self) -> u64 {
        (HEAD + self.runs.len() * 8 + self.hashes.len() * 16 + 16) as u64
    }

    fn push(&mut self, block: u32, data: &[u8]) {
        if is_zero(data) {
            return;
        }
        self.push_hash(block, block_hash(data));
    }

    fn push_hash(&mut self, block: u32, h: BlockHash) {
        match self.runs.last_mut() {
            Some(r) if r.start + r.count == block => r.count += 1,
            _ => self.runs.push(Run {
                start: block,
                count: 1,
                first: self.hashes.len() as u32,
            }),
        }
        self.hashes.push(h);
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(self.encoded_len() as usize);
        v.extend_from_slice(MAGIC);
        v.extend_from_slice(&[VERSION, 0, 0, 0]);
        v.extend_from_slice(&(BLOCK as u32).to_le_bytes());
        v.extend_from_slice(&self.len.to_le_bytes());
        v.extend_from_slice(&self.sha256);
        v.extend_from_slice(&(self.runs.len() as u32).to_le_bytes());
        v.extend_from_slice(&(self.hashes.len() as u32).to_le_bytes());
        let mut at = 0;
        for r in &self.runs {
            v.extend_from_slice(&(r.start - at).to_le_bytes());
            v.extend_from_slice(&r.count.to_le_bytes());
            at = r.start + r.count;
        }
        for h in &self.hashes {
            v.extend_from_slice(h);
        }
        let sum = block_hash(&v);
        v.extend_from_slice(&sum);
        v
    }

    pub fn decode(b: &[u8]) -> Result<Self, String> {
        let bad = |s: &str| Err(format!("block index: {s}"));
        if b.len() < HEAD + 16 || b.len() as u64 > MAX_INDEX_BYTES {
            return bad("impossible size");
        }
        if &b[..4] != MAGIC {
            return bad("not an index");
        }
        if b[4..8] != [VERSION, 0, 0, 0] {
            return bad("unknown version");
        }
        let u32_at = |i: usize| u32::from_le_bytes(b[i..i + 4].try_into().expect("4 bytes"));
        if u32_at(8) as u64 != BLOCK {
            return bad("another block size");
        }
        let len = u64::from_le_bytes(b[12..20].try_into().expect("8 bytes"));
        if len > MAX_LEN {
            return bad("the file is too long");
        }
        let mut sha256 = [0; 32];
        sha256.copy_from_slice(&b[20..52]);
        let (nruns, nhashes) = (u32_at(52) as u64, u32_at(56) as u64);
        if HEAD as u64 + nruns * 8 + nhashes * 16 + 16 != b.len() as u64 {
            return bad("the counts do not fit the size");
        }
        let (body, sum) = b.split_at(b.len() - 16);
        if block_hash(body) != sum {
            return bad("damaged");
        }
        let total = blocks(len);
        let mut runs = Vec::with_capacity(nruns as usize);
        let (mut at, mut first) = (0u64, 0u64);
        for i in 0..nruns as usize {
            let start = at + u32_at(HEAD + i * 8) as u64;
            let count = u32_at(HEAD + i * 8 + 4) as u64;
            at = start + count;
            if count == 0 || at > total || first + count > nhashes {
                return bad("a run lies outside the file");
            }
            runs.push(Run {
                start: start as u32,
                count: count as u32,
                first: first as u32,
            });
            first += count;
        }
        if first != nhashes {
            return bad("hashes without blocks");
        }
        let hashes = body[HEAD + nruns as usize * 8..]
            .chunks_exact(16)
            .map(|c| c.try_into().expect("16 bytes"))
            .collect();
        Ok(Self {
            len,
            sha256,
            runs,
            hashes,
        })
    }
}

/// What one pass over a file yields.
pub struct Hashed {
    pub sha256: String,
    pub len: u64,
    pub index: Index,
}

/// Reads a file once for its sha256 and its block index. The two hashes run
/// side by side, so this takes hardly longer than the sha256 alone.
pub fn hash_file(path: &Path) -> std::io::Result<Hashed> {
    const CHUNK: usize = 4 << 20;
    let mut f = std::fs::File::open(path)?;
    let mut whole = Sha256::new();
    let mut index = Index {
        len: 0,
        sha256: [0; 32],
        runs: Vec::new(),
        hashes: Vec::new(),
    };
    let size = f.metadata()?.len();
    if size > MAX_LEN {
        return Err(std::io::Error::other("the file is too long to index"));
    }
    let mut buf = vec![
        0u8;
        CHUNK
            .min(size as usize + 1)
            .next_multiple_of(BLOCK as usize)
    ];
    loop {
        let mut n = 0;
        while n < buf.len() {
            match f.read(&mut buf[n..]) {
                Ok(0) => break,
                Ok(k) => n += k,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        if index.len + n as u64 > MAX_LEN {
            return Err(std::io::Error::other("the file is too long to index"));
        }
        let data = &buf[..n];
        let first = (index.len / BLOCK) as u32;
        let idx = &mut index;
        let mut blockwise = move || {
            for (i, b) in data.chunks(BLOCK as usize).enumerate() {
                idx.push(first + i as u32, b);
            }
        };
        if n > 256 << 10 {
            std::thread::scope(|s| {
                s.spawn(blockwise);
                whole.update(data);
            });
        } else {
            blockwise();
            whole.update(data);
        }
        index.len += n as u64;
        if n < buf.len() {
            break;
        }
    }
    index.sha256 = whole.finalize().into();
    Ok(Hashed {
        sha256: index.sha256_hex(),
        len: index.len,
        index,
    })
}

/// A stored index, if it is the one of a file with this length and sha256.
pub fn load_index(file: &Path, len: u64, sha256: &str) -> Option<Index> {
    if std::fs::metadata(file).ok()?.len() > MAX_INDEX_BYTES {
        return None;
    }
    let i = Index::decode(&std::fs::read(file).ok()?).ok()?;
    i.is_of(len, sha256).then_some(i)
}

/// Stores the index of a file worth one; it gets its name when it is whole.
pub fn save_index(file: &Path, index: &Index) -> std::io::Result<()> {
    use std::sync::atomic::{AtomicU32, Ordering};
    static N: AtomicU32 = AtomicU32::new(0);
    if index.file_len() < MIN_LEN {
        return Ok(());
    }
    if let Some(p) = file.parent() {
        std::fs::create_dir_all(p)?;
    }
    let mut tmp = file.as_os_str().to_owned();
    tmp.push(format!(
        ".tmp-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let done = std::fs::write(&tmp, index.encode()).and_then(|()| std::fs::rename(&tmp, file));
    if done.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    done
}
