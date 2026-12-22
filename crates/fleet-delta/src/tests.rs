use super::*;
use std::fs::File;
use std::io::{Read, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

const B: usize = BLOCK as usize;

/// `n` blocks of reproducible noise.
fn noise(seed: u64, n: usize) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut v = Vec::with_capacity(n * B);
    while v.len() < n * B {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        v.extend_from_slice(&x.to_le_bytes());
    }
    v
}

fn write(dir: &Path, name: &str, data: &[u8]) -> PathBuf {
    let p = dir.join(name);
    std::fs::write(&p, data).unwrap();
    p
}

fn rw(p: &Path) -> File {
    File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(p)
        .unwrap()
}

/// Rebuilds `new` at `out` from `old`, cut into two sessions after `cut`
/// received bytes. Returns the stats and the bytes sent.
fn rebuild(old: &Path, new: &Path, out: &Path, cut: Option<usize>) -> (Stats, u64) {
    let want = hash_file(new).unwrap().index;
    let base = hash_file(old).unwrap().index;
    let mut b = PlanBuilder::new(&want);
    b.add_base(&base);
    let plan = b.finish();
    let src = File::open(new).unwrap();
    let mut total = Stats::default();
    let mut sent = 0;
    let sessions = if cut.is_some() {
        vec![cut, None]
    } else {
        vec![None]
    };
    for limit in sessions {
        let bases = vec![File::open(old).unwrap()];
        let mut asm = Assembler::new(rw(out), plan.clone(), bases).unwrap();
        let ranges = plan.missing(asm.position());
        let mut body = Vec::new();
        FrameReader::new(&src, want.file_len(), &ranges)
            .read_to_end(&mut body)
            .unwrap();
        assert_eq!(
            body.len() as u64,
            FrameReader::body_len(want.file_len(), &ranges)
        );
        let body = &body[..limit.unwrap_or(body.len()).min(body.len())];
        sent += body.len() as u64;
        let mut sink = FrameSink::frames(&mut asm);
        // Odd pieces: headers and blocks are split anywhere.
        for c in body.chunks(1777) {
            sink.write_all(c).unwrap();
        }
        if limit.is_some() {
            total += asm.stats;
            asm.park().unwrap();
        } else {
            asm.finish().unwrap();
            total += asm.stats;
        }
    }
    (total, sent)
}

/// An image with a hole, and its successor: two blocks inserted near the
/// start, one changed block, and a tail that is no whole block.
fn pair() -> (Vec<u8>, Vec<u8>) {
    let mut old = noise(1, 300);
    old.resize(old.len() + 200 * B, 0);
    old.extend(noise(2, 300));
    let mut new = old[..10 * B].to_vec();
    new.extend(noise(3, 2));
    new.extend_from_slice(&old[10 * B..]);
    new[700 * B..701 * B].copy_from_slice(&noise(4, 1));
    new.extend_from_slice(&noise(5, 1)[..1234]);
    (old, new)
}

#[test]
fn moved_blocks_are_not_sent_again() {
    let t = tempfile::tempdir().unwrap();
    let (old, new) = pair();
    let (o, n) = (write(t.path(), "old", &old), write(t.path(), "new", &new));
    let out = t.path().join("out");
    let (s, sent) = rebuild(&o, &n, &out, None);
    assert_eq!(std::fs::read(&out).unwrap(), new);
    assert_eq!(s.received, 3 * BLOCK + 1234);
    assert_eq!(s.shared + s.copied, 599 * BLOCK);
    assert_eq!(sent, s.received + 3 * 8);
    // The hole is still one.
    let m = std::fs::metadata(&out).unwrap();
    assert!(m.blocks() * 512 <= 620 * BLOCK, "{}", m.blocks());
}

#[test]
fn a_broken_assembly_goes_on_where_it_stopped() {
    let t = tempfile::tempdir().unwrap();
    let (old, new) = pair();
    let (o, n) = (write(t.path(), "old", &old), write(t.path(), "new", &new));
    for cut in [
        0,
        5,
        8,
        8 + B,
        8 + B + 100,
        8 + 2 * B,
        8 + 2 * B + 12,
        25_000,
    ] {
        let out = t.path().join(format!("out{cut}"));
        let (s, _) = rebuild(&o, &n, &out, Some(cut));
        assert_eq!(std::fs::read(&out).unwrap(), new, "cut {cut}");
        // At most the block that was cut arrives twice.
        assert!(s.received < 4 * BLOCK + 1234 + BLOCK, "cut {cut}: {s:?}");
        assert!(s.shared + s.copied <= 599 * BLOCK, "cut {cut}: {s:?}");
    }
}

#[test]
fn the_index_survives_its_encoding_and_a_tampered_one_does_not() {
    let t = tempfile::tempdir().unwrap();
    for data in [
        Vec::new(),
        b"short".to_vec(),
        vec![0; 3 * B],
        vec![0; 100],
        pair().1,
    ] {
        let h = hash_file(&write(t.path(), "f", &data)).unwrap();
        assert_eq!(h.len, data.len() as u64);
        let e = h.index.encode();
        assert_eq!(e.len() as u64, h.index.encoded_len());
        assert_eq!(Index::decode(&e).unwrap(), h.index);
        assert!(h.index.is_of(h.len, &h.sha256));
        for i in (0..e.len()).step_by(e.len() / 97 + 1) {
            let mut bad = e.clone();
            bad[i] ^= 0x41;
            assert!(Index::decode(&bad).is_err(), "byte {i}");
            assert!(Index::decode(&e[..i]).is_err(), "cut at {i}");
        }
    }
    // Zero blocks cost next to nothing.
    let f = File::create(t.path().join("hole")).unwrap();
    f.set_len(64 << 20).unwrap();
    let h = hash_file(&t.path().join("hole")).unwrap();
    assert!(h.index.encoded_len() < 100);
    assert_eq!(h.index.used_bytes(), 0);
}

/// Well-formed in size and checksum, impossible in content.
#[test]
fn an_index_with_impossible_counts_is_refused() {
    use sha2::{Digest, Sha256};
    let t = tempfile::tempdir().unwrap();
    let good = hash_file(&write(t.path(), "f", &noise(9, 4)))
        .unwrap()
        .index
        .encode();
    let forge = |at: usize, v: &[u8]| {
        let mut b = good.clone();
        b.truncate(good.len() - 16);
        b[at..at + v.len()].copy_from_slice(v);
        let sum = Sha256::digest(&b);
        b.extend_from_slice(&sum[..16]);
        Index::decode(&b)
    };
    assert!(forge(12, &(4 * BLOCK).to_le_bytes()).is_ok());
    assert!(forge(12, &(3 * BLOCK).to_le_bytes()).is_err());
    assert!(forge(12, &u64::MAX.to_le_bytes()).is_err());
    assert!(forge(52, &u32::MAX.to_le_bytes()).is_err());
    assert!(forge(56, &u32::MAX.to_le_bytes()).is_err());
    assert!(forge(60, &u32::MAX.to_le_bytes()).is_err());
    assert!(forge(64, &3u32.to_le_bytes()).is_err());
    assert!(forge(64, &0u32.to_le_bytes()).is_err());
    assert!(forge(8, &512u32.to_le_bytes()).is_err());
}

#[test]
fn ranges_are_checked_and_cut_into_requests() {
    let r = |start, count| Range { start, count };
    let len = 10 * BLOCK + 5;
    assert!(check_ranges(&[r(0, 2), r(2, 1), r(10, 1)], len).is_ok());
    for bad in [
        vec![r(0, 0)],
        vec![r(3, 1), r(2, 1)],
        vec![r(0, 2), r(1, 1)],
        vec![r(10, 2)],
        vec![r(u32::MAX, u32::MAX)],
    ] {
        assert!(check_ranges(&bad, len).is_err(), "{bad:?}");
    }
    assert_eq!(total_bytes(&[r(0, 1), r(10, 1)], len), BLOCK + 5);
    let list = vec![r(1, 2), r(7, 1)];
    let enc = encode_ranges(&list);
    assert_eq!(decode_ranges(&enc).unwrap(), list);
    assert!(decode_ranges(&enc[..enc.len() - 1]).is_err());
    assert!(decode_ranges(&u32::MAX.to_le_bytes()).is_err());

    let cap = (MAX_REQUEST_BYTES / BLOCK) as u32;
    let b = batches(&[r(5, cap - 1), r(cap + 10, 2 * cap)]);
    assert_eq!(b.len(), 3);
    assert_eq!(b[0], vec![r(5, cap - 1), r(cap + 10, 1)]);
    let many: Vec<Range> = (0..MAX_REQUEST_RANGES as u32 + 1)
        .map(|i| r(i * 2, 1))
        .collect();
    let b = batches(&many);
    assert_eq!((b.len(), b[1].len()), (2, 1));

    let o = Offer {
        base: true,
        from: 8192,
        missing: list,
    };
    let e = o.encode();
    assert_eq!(Offer::decode(&e).unwrap(), o);
    assert!(Offer::decode(&e[..e.len() - 3]).is_err());
    assert!(Offer::decode(b"{}").is_err());
}

#[test]
fn a_sender_that_breaks_the_format_is_refused() {
    let t = tempfile::tempdir().unwrap();
    let (old, new) = pair();
    let (o, n) = (write(t.path(), "old", &old), write(t.path(), "new", &new));
    let want = hash_file(&n).unwrap().index;
    let base = hash_file(&o).unwrap().index;
    let mut b = PlanBuilder::new(&want);
    b.add_base(&base);
    let plan = b.finish();
    let asm = |name: &str, base: &Path| {
        Assembler::new(
            rw(&t.path().join(name)),
            plan.clone(),
            vec![File::open(base).unwrap()],
        )
        .unwrap()
    };
    // It skips a block nobody has.
    let mut a = asm("a", &o);
    assert!(matches!(
        a.begin(Range {
            start: 11,
            count: 1
        }),
        Err(AsmError::Need(10))
    ));
    assert!(matches!(a.finish(), Err(AsmError::Need(10))));
    // It goes back.
    let mut a = asm("b", &o);
    a.begin(Range { start: 0, count: 1 }).unwrap();
    a.push(&[1; B]).unwrap();
    assert!(matches!(
        a.begin(Range { start: 0, count: 1 }),
        Err(AsmError::Bad(_))
    ));
    // It names blocks outside the file.
    assert!(a
        .begin(Range {
            start: 900,
            count: 1
        })
        .is_err());
    // The base is shorter than its index says.
    let cut = write(t.path(), "cut", &old[..5 * B]);
    let mut a = asm("c", &cut);
    assert!(matches!(
        a.begin(Range {
            start: 10,
            count: 2
        }),
        Err(AsmError::Base(_))
    ));
}

#[test]
fn a_delta_must_save_a_fifth() {
    assert!(worthwhile(100, 80));
    assert!(!worthwhile(100, 81));
    assert!(!worthwhile(0, 1));
}

/// Needs a filesystem that shares extents. Set FLEET_REFLINK_DIR to a
/// directory on one; the temporary directory rarely is.
#[test]
fn a_reflink_filesystem_shares_the_known_blocks() {
    let t = match std::env::var_os("FLEET_REFLINK_DIR") {
        Some(d) => tempfile::tempdir_in(d).unwrap(),
        None => tempfile::tempdir().unwrap(),
    };
    let (old, new) = pair();
    let (o, n) = (write(t.path(), "old", &old), write(t.path(), "new", &new));
    let out = t.path().join("out");
    let (s, _) = rebuild(&o, &n, &out, Some(8 + B + 10));
    assert_eq!(std::fs::read(&out).unwrap(), new);
    if s.shared == 0 {
        eprintln!("skipped: this filesystem does not share extents");
        return;
    }
    assert_eq!((s.shared, s.copied), (599 * BLOCK, 0));
    // Writing to the new file leaves the base alone.
    std::os::unix::fs::FileExt::write_all_at(&rw(&out), &[7; B], 0).unwrap();
    assert_eq!(std::fs::read(&o).unwrap(), old);
}
