//! Disk images are mostly holes. Copies and downloads keep them that way:
//! a block of zeros is never written, so an image costs the disk what its
//! data costs, on any filesystem.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

const BLOCK: usize = 1 << 20;

fn all_zero(b: &[u8]) -> bool {
    b.iter().all(|x| *x == 0)
}

/// A writer that turns runs of zeros into holes. The file gets its full
/// length when the writer is finished or dropped, so a length-based resume
/// sees every byte that arrived.
pub struct SparseWriter {
    f: File,
    /// Where the next byte belongs.
    pos: u64,
    /// Where the file cursor is.
    at: u64,
}

/// Files from this length on are flushed when they are complete.
const SYNC_FROM: u64 = 16 << 20;

impl SparseWriter {
    /// Continues `f` at its current length.
    pub fn append(mut f: File) -> std::io::Result<Self> {
        let pos = f.seek(SeekFrom::End(0))?;
        Ok(Self { f, pos, at: pos })
    }

    pub fn len(&self) -> u64 {
        self.pos
    }

    pub fn is_empty(&self) -> bool {
        self.pos == 0
    }

    /// Gives the file its length and waits until a large one is on the disk.
    /// Also done on drop, without the error.
    ///
    /// Without the wait, a slow disk still has gigabytes to write when the
    /// guest starts, and QEMU misses the harness's start deadline.
    pub fn finish(&mut self) -> std::io::Result<()> {
        if self.f.metadata()?.len() < self.pos {
            self.f.set_len(self.pos)?;
        }
        if self.pos >= SYNC_FROM {
            self.f.sync_data()?;
        }
        Ok(())
    }
}

impl Write for SparseWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = buf.len().min(64 * 1024);
        let buf = &buf[..n];
        if !all_zero(buf) {
            if self.at != self.pos {
                self.f.seek(SeekFrom::Start(self.pos))?;
            }
            self.f.write_all(buf)?;
            self.at = self.pos + n as u64;
        }
        self.pos += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.finish()?;
        self.f.flush()
    }
}

impl Drop for SparseWriter {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

#[cfg(target_os = "linux")]
fn reflink(from: &File, to: &File) -> bool {
    use std::os::fd::AsRawFd;
    // FICLONE: shares the extents on filesystems that can (XFS, btrfs).
    const FICLONE: nix::libc::c_ulong = 0x4004_9409;
    // SAFETY: both descriptors are open files owned by the caller.
    unsafe { nix::libc::ioctl(to.as_raw_fd(), FICLONE as _, from.as_raw_fd()) == 0 }
}

/// Copies `from` to `to`: a clone where the filesystem shares extents,
/// otherwise a copy that writes no block of zeros. Returns the length.
pub fn copy(from: &Path, to: &Path) -> std::io::Result<u64> {
    if let Some(p) = to.parent() {
        std::fs::create_dir_all(p)?;
    }
    #[cfg(not(target_os = "linux"))]
    {
        // macOS: the standard copy clones on APFS.
        std::fs::copy(from, to)
    }
    #[cfg(target_os = "linux")]
    {
        let mut src = File::open(from)?;
        let meta = src.metadata()?;
        let dst = File::create(to)?;
        if reflink(&src, &dst) {
            dst.set_permissions(meta.permissions())?;
            return Ok(meta.len());
        }
        let mut w = SparseWriter::append(dst)?;
        let mut buf = vec![0u8; BLOCK];
        loop {
            let k = src.read(&mut buf)?;
            if k == 0 {
                break;
            }
            w.write_all(&buf[..k])?;
        }
        w.finish()?;
        w.f.set_permissions(meta.permissions())?;
        Ok(w.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs its real check where FLEET_REFLINK_DIR names a directory on a
    /// filesystem that shares extents.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_copy_on_a_reflink_filesystem_is_a_clone() {
        let t = match std::env::var_os("FLEET_REFLINK_DIR") {
            Some(d) => tempfile::tempdir_in(d).unwrap(),
            None => tempfile::tempdir().unwrap(),
        };
        let (a, b) = (t.path().join("a.img"), t.path().join("b.img"));
        std::fs::write(&a, vec![5u8; 20 << 20]).unwrap();
        if !reflink(&File::open(&a).unwrap(), &File::create(&b).unwrap()) {
            eprintln!("skipped: this filesystem does not share extents");
            return;
        }
        assert_eq!(copy(&a, &b).unwrap(), 20 << 20);
        assert_eq!(std::fs::read(&b).unwrap(), vec![5u8; 20 << 20]);
    }

    #[test]
    fn zeros_become_holes_and_the_bytes_survive() {
        let t = tempfile::tempdir().unwrap();
        let a = t.path().join("a.img");
        let mut data = vec![0u8; 8 << 20];
        data[0] = 1;
        data[(3 << 20) + 5] = 7;
        let last = data.len() - 1;
        data[last] = 9;
        std::fs::write(&a, &data).unwrap();
        let b = t.path().join("sub/b.img");
        assert_eq!(copy(&a, &b).unwrap(), data.len() as u64);
        assert_eq!(std::fs::read(&b).unwrap(), data);

        // The writer alone (a reflink would hide it): holes, full length.
        let c = t.path().join("c.img");
        let mut w = SparseWriter::append(File::create(&c).unwrap()).unwrap();
        w.write_all(&data[..5 << 20]).unwrap();
        drop(w);
        assert_eq!(
            std::fs::metadata(&c).unwrap().len(),
            5 << 20,
            "resume point"
        );
        let f = std::fs::OpenOptions::new().write(true).open(&c).unwrap();
        let mut w = SparseWriter::append(f).unwrap();
        w.write_all(&data[5 << 20..]).unwrap();
        w.finish().unwrap();
        drop(w);
        assert_eq!(std::fs::read(&c).unwrap(), data);
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            let m = std::fs::metadata(&c).unwrap();
            assert!(m.blocks() * 512 < 2 << 20, "{} blocks", m.blocks());
        }

        // A file that ends in zeros keeps its length.
        let d = t.path().join("d.img");
        let mut w = SparseWriter::append(File::create(&d).unwrap()).unwrap();
        w.write_all(&vec![0u8; 300_000]).unwrap();
        drop(w);
        assert_eq!(std::fs::metadata(&d).unwrap().len(), 300_000);
    }
}
