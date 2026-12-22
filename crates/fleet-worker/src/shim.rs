//! The exec shim: `fleet-worker exec-shim <rc-file> -- <argv...>`.
//!
//! A task started through the shim leaves its exit status in a file, so a
//! worker that was restarted while the task ran (an upgrade, a crash) can
//! still report the real status instead of losing the task. The shim stays
//! in the task's process group and is signalled together with it.

use std::path::Path;
use std::process::Command;

/// Exit status when the program could not be started (as a shell would).
pub const RC_SPAWN_FAILED: i32 = 127;

/// Runs `argv`, waits for it, records its status in `rc_file` and returns it.
pub fn run(rc_file: &Path, argv: &[String]) -> i32 {
    if argv.is_empty() {
        return 2;
    }
    let rc = run_plain(argv);
    let tmp = rc_file.with_extension("tmp");
    if std::fs::write(&tmp, format!("{rc}\n"))
        .and_then(|_| std::fs::rename(&tmp, rc_file))
        .is_err()
    {
        eprintln!("exec-shim: cannot record the exit status");
    }
    rc
}

/// Runs `argv` and waits for it.
pub fn run_plain(argv: &[String]) -> i32 {
    let Some((prog, args)) = argv.split_first() else {
        return 2;
    };
    match Command::new(prog).args(args).status() {
        Ok(st) => exit_code(&st),
        Err(e) => {
            eprintln!("exec-shim: cannot start {prog}: {e}");
            RC_SPAWN_FAILED
        }
    }
}

/// The exit code, or 128 + signal number for a signalled process.
pub fn exit_code(st: &std::process::ExitStatus) -> i32 {
    use std::os::unix::process::ExitStatusExt;
    st.code()
        .or_else(|| st.signal().map(|s| 128 + s))
        .unwrap_or(-1)
}

/// Reads a status recorded by [`run`].
pub fn read_rc(rc_file: &Path) -> Option<i32> {
    std::fs::read_to_string(rc_file).ok()?.trim().parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_the_exit_status() {
        let t = tempfile::tempdir().unwrap();
        let rc = t.path().join("rc");
        assert_eq!(run(&rc, &["true".to_string()]), 0);
        assert_eq!(read_rc(&rc), Some(0));
        assert_eq!(run(&rc, &["false".to_string()]), 1);
        assert_eq!(read_rc(&rc), Some(1));
        assert_eq!(
            run(&rc, &["fleet-no-such-program-xyz".to_string()]),
            RC_SPAWN_FAILED
        );
        assert_eq!(read_rc(&rc), Some(RC_SPAWN_FAILED));
        assert_eq!(read_rc(&t.path().join("missing")), None);
    }
}
