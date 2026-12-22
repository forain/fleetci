//! Transfers that send only the blocks the other side lacks (see the
//! `fleet-delta` crate and the endpoints in [`crate::store`]).
//!
//! A download looks the blocks of the wanted file up in the complete image
//! sets of the same arch and board in the cache; an upload offers the
//! file's block index and sends what the server asks for. Both leave the
//! rest to the whole transfer: when there is no base, when the server does
//! not know the endpoints, or when too little would be saved.

use crate::cache::{ArtifactId, BaseFile, BaseSets};
use crate::store::{ArtifactStore, StoreError, TRIES};
use fleet_delta::{
    batches, check_ranges, hash_file, load_index, save_index, summary, worthwhile, AsmError,
    Assembler, FrameReader, FrameSink, Index, Plan, PlanBuilder, Stats, MIN_LEN,
};
use fleet_proto::ArtifactFile;
use std::fs::File;
use std::path::Path;

/// No more bases than this are looked at for one file.
const MAX_BASES: usize = 8;

/// What a file takes on the disk.
pub(crate) fn disk_used(file: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(file)
        .map(|m| m.len().min(m.blocks() * 512))
        .unwrap_or(0)
}

fn local_err(path: &str, e: impl std::fmt::Display) -> StoreError {
    StoreError::Local(format!("{path}: {e}"))
}

enum Broke {
    Store(StoreError),
    Asm(AsmError),
}

/// Fills `local`, from its last whole block on, out of the bases and what
/// the store sends. Returns without an error when this is not the way: the
/// caller then continues with a whole transfer from the file's length.
/// `used` gets the bases that may have given blocks.
#[allow(clippy::too_many_arguments)]
pub(crate) fn fetch(
    store: &dyn ArtifactStore,
    id: &ArtifactId,
    f: &ArtifactFile,
    local: &Path,
    index_file: &Path,
    bases: &BaseSets,
    used: &mut Vec<BaseFile>,
    stats: &mut Stats,
    log: &mut dyn FnMut(String),
) -> Result<(), StoreError> {
    let have = std::fs::metadata(local).map(|m| m.len()).unwrap_or(0);
    let candidates = bases.candidates(&f.path);
    if f.size < MIN_LEN || have >= f.size || candidates.is_empty() {
        return Ok(());
    }
    let want = match load_index(index_file, f.size, &f.sha256) {
        Some(i) => i,
        None => {
            let got = match store.get_index(id, &f.path) {
                Ok(b) => Index::decode(&b),
                Err(e @ (StoreError::Transport(_) | StoreError::Local(_))) => return Err(e),
                Err(e) => Err(e.to_string()),
            };
            match got {
                Ok(i) if i.is_of(f.size, &f.sha256) => {
                    // Kept for an attempt after a restart.
                    save_index(index_file, &i).map_err(|e| local_err(&f.path, e))?;
                    i
                }
                Ok(_) => {
                    log(format!(
                        "fetch {}: whole, the server's block index is not the one of this file",
                        f.path
                    ));
                    return Ok(());
                }
                Err(e) => {
                    log(format!("fetch {}: whole, no block index: {e}", f.path));
                    return Ok(());
                }
            }
        }
    };
    let mut builder = PlanBuilder::new(&want);
    let mut files = Vec::new();
    let mut taken = Vec::new();
    for (n, c) in candidates.into_iter().take(MAX_BASES).enumerate() {
        if !builder.is_open() {
            break;
        }
        // An entry from before the indexes costs a full read: only the
        // first choice is worth that.
        let Some(index) = bases.index(&c, n == 0) else {
            continue;
        };
        let Ok(file) = File::open(&c.path) else {
            continue;
        };
        let found = builder.add_base(&index);
        files.push(file);
        if found > 0 {
            taken.push(c);
        }
    }
    let plan: Plan = builder.finish();
    let from = have / fleet_delta::BLOCK;
    let lacks = plan.missing(from as u32);
    let cost = want.encoded_len() + fleet_delta::total_bytes(&lacks, f.size);
    if files.is_empty() || !worthwhile(f.size - have, cost) {
        log(format!(
            "fetch {}: whole, the cache holds too few of its blocks",
            f.path
        ));
        return Ok(());
    }
    if have > 0 {
        log(format!(
            "fetch {}: resuming at byte {} of {}",
            f.path,
            from * fleet_delta::BLOCK,
            f.size
        ));
    }
    used.append(&mut taken);
    let mut tries = 0;
    loop {
        let out = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(local)
            .map_err(|e| local_err(&f.path, e))?;
        let files = files
            .iter()
            .map(File::try_clone)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| local_err(&f.path, e))?;
        let mut asm =
            Assembler::new(out, plan.clone(), files).map_err(|e| local_err(&f.path, e))?;
        let end = run_fetch(store, id, f, &plan, &mut asm);
        *stats += asm.stats;
        let Err(broke) = end else {
            return Ok(());
        };
        asm.park().map_err(|e| local_err(&f.path, e))?;
        match broke {
            Broke::Store(StoreError::Transport(e)) if tries + 1 < TRIES => {
                tries += 1;
                log(format!("fetch {}: {e}; trying again", f.path));
            }
            // The store refused, or a base cannot be read: the rest whole.
            Broke::Store(e @ (StoreError::Status(..) | StoreError::Bad(_))) => {
                log(format!("fetch {}: {e}; the rest whole", f.path));
                return Ok(());
            }
            Broke::Asm(e @ (AsmError::Base(_) | AsmError::Need(_) | AsmError::Bad(_))) => {
                log(format!("fetch {}: {e}; the rest whole", f.path));
                return Ok(());
            }
            Broke::Store(e) => return Err(e),
            Broke::Asm(e) => return Err(local_err(&f.path, e)),
        }
    }
}

fn run_fetch(
    store: &dyn ArtifactStore,
    id: &ArtifactId,
    f: &ArtifactFile,
    plan: &Plan,
    asm: &mut Assembler,
) -> Result<(), Broke> {
    for batch in batches(&plan.missing(asm.position())) {
        let end = batch.last().map_or(0, |r| r.start + r.count);
        let mut sink = FrameSink::ranges(asm, batch.clone());
        let r = store.get_blocks(id, &f.path, &batch, f.size, &mut sink);
        if let Some(e) = sink.error.take() {
            return Err(Broke::Asm(e));
        }
        r.map_err(Broke::Store)?;
        if asm.position() != end {
            return Err(Broke::Store(StoreError::Transport(
                "fewer blocks than asked for".into(),
            )));
        }
    }
    asm.finish().map_err(Broke::Asm)
}

/// Offers the file's index and sends the blocks the store asks for. Returns
/// whether the store may have built (part of) the file from its bases; what
/// is still missing then is left to the whole transfer.
pub(crate) fn push(
    store: &dyn ArtifactStore,
    id: &ArtifactId,
    f: &ArtifactFile,
    local: &Path,
    index_file: Option<&Path>,
    log: &mut dyn FnMut(String),
) -> Result<bool, StoreError> {
    if f.size < MIN_LEN {
        return Ok(false);
    }
    let started = std::time::Instant::now();
    let index = match index_file.and_then(|i| load_index(i, f.size, &f.sha256)) {
        Some(i) => i,
        None => hash_file(local).map_err(|e| local_err(&f.path, e))?.index,
    };
    if !index.is_of(f.size, &f.sha256) {
        // Let the record check say what is wrong.
        return Ok(false);
    }
    let body = index.encode();
    let mut touched = false;
    let mut tries = 0;
    loop {
        let offer = match store.offer(id, &f.path, &body) {
            Ok(o) => o,
            Err(e @ (StoreError::Transport(_) | StoreError::Local(_))) => return Err(e),
            Err(e) => {
                log(format!("upload {}: whole, no delta: {e}", f.path));
                return Ok(touched);
            }
        };
        let send = FrameReader::body_len(f.size, &offer.missing);
        let rest = f.size.saturating_sub(offer.from);
        if !offer.base
            || check_ranges(&offer.missing, f.size).is_err()
            || !worthwhile(rest, body.len() as u64 + send)
        {
            log(format!(
                "upload {}: whole, the server holds too few of its blocks",
                f.path
            ));
            return Ok(touched);
        }
        if offer.from > 0 {
            log(format!(
                "upload {}: resuming at byte {} of {}",
                f.path, offer.from, f.size
            ));
        }
        touched = true;
        let file = File::open(local).map_err(|e| local_err(&f.path, e))?;
        let mut frames = FrameReader::new(&file, f.size, &offer.missing);
        match store.put_delta(id, &f.path, &mut frames, send) {
            Ok(s) => {
                log(format!(
                    "upload {}: {}",
                    f.path,
                    summary(f.size, index.used_bytes(), &s, started.elapsed())
                ));
                return Ok(true);
            }
            // 409: the server's file or bases changed since the offer.
            Err(e @ (StoreError::Transport(_) | StoreError::Status(409, _)))
                if tries + 1 < TRIES =>
            {
                tries += 1;
                log(format!("upload {}: {e}; trying again", f.path));
            }
            Err(e @ StoreError::Status(..)) => {
                log(format!("upload {}: {e}; sending it whole", f.path));
                return Ok(true);
            }
            Err(e) => return Err(e),
        }
    }
}
