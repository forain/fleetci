//! The content-addressed build key (design 8.1).
//!
//! The key is a sha256 over a list of named inputs, and the list is kept
//! with the key: two keys of one sha must match, and when they do not, the
//! difference of their lists names the input that moved.
//!
//! Inputs:
//!
//! * `tree:<entry>` for every top-level entry of the commit, and
//!   `srchash:ports/<port>` for every port: a digest over the git blobs
//!   below it. Documentation (`*.md`) and the test-time-only top-level
//!   entries are left out, so a docs-only commit keeps its key;
//! * `toolchain.lock`: the toolchain lock at the sha (policy 4.4);
//! * `env-file` and `base-image`: the host's build environment file and
//!   the base image archive, by content;
//! * `sibling:<name>`: HEAD and the tracked-file status of every sibling
//!   checkout the build of this sha reads. The names come from the commit
//!   itself (a literal `../<name>` in its build scripts, ports, `Cargo.toml`
//!   and `build.rs` files, every `sibling_dir NAME` call of the build
//!   script, an optional list file in the repo) plus a floor list.
//!
//! Nothing that is copied from whichever worktree happens to be around is
//! an input. The scan reads git objects only and runs before a build
//! mutates anything. It fails closed: any error means there is no key.

use fleet_proto::{Arch, BuildKey, KeyInput};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;

/// Top-level entries that never reach an image, unless the host config
/// names its own list.
pub const DEFAULT_NEVER_INPUT_TOP: &[&str] = &["docs", "artifacts", "LICENSE"];

/// Sibling checkouts that are keyed whatever the scan finds.
pub const DEFAULT_SIBLING_FLOOR: &[&str] = &[
    "relibc",
    "brush",
    "crossterm",
    "coreutils",
    "bottom-leandros",
    "disks-rs",
    "mame",
    "doomgeneric",
];

/// The scan failed: there is no key (design 8.1, fail closed).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyError(pub String);

impl std::fmt::Display for KeyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "build key scan failed: {}", self.0)
    }
}

/// Everything the key of one (sha, arch, board) is computed from.
#[derive(Clone, Debug)]
pub struct KeyRequest<'a> {
    /// A repository that holds the sha: the mirror or a worktree.
    pub repo: &'a Path,
    pub sha: &'a str,
    pub arch: Arch,
    pub board: Option<&'a str>,
    /// Kernel config fragments of the build, if any.
    pub kconfig: Option<&'a str>,
    /// Repo-relative paths.
    pub toolchain_lock: &'a str,
    pub build_script: &'a str,
    /// Optional repo-relative file naming more siblings, one per line.
    pub sibling_list: Option<&'a str>,
    pub sibling_floor: &'a [String],
    /// Top-level entries of the commit that are never inputs.
    pub never_inputs: &'a [String],
    /// Where the sibling checkouts live on this host.
    pub siblings_dir: &'a Path,
    pub env_file: Option<&'a Path>,
    pub base_image: Option<&'a Path>,
}

pub fn hex(bytes: &[u8]) -> String {
    const H: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(H[(b >> 4) as usize] as char);
        s.push(H[(b & 15) as usize] as char);
    }
    s
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex(&Sha256::digest(data))
}

/// sha256 and size of a file, streamed.
pub fn sha256_file(path: &Path) -> std::io::Result<(String, u64)> {
    use std::io::Read;
    let mut f = std::fs::File::open(path)?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    let mut n = 0u64;
    loop {
        let k = f.read(&mut buf)?;
        if k == 0 {
            break;
        }
        h.update(&buf[..k]);
        n += k as u64;
    }
    Ok((hex(&h.finalize()), n))
}

/// Runs git read-only: no optional locks, so not even an index refresh is
/// written into a checkout that is only being looked at.
pub fn git(dir: &Path, args: &[&str]) -> Result<Vec<u8>, String> {
    git_rc(dir, args, &[0]).map(|(_, out)| out)
}

fn git_rc(dir: &Path, args: &[&str], ok: &[i32]) -> Result<(i32, Vec<u8>), String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("LC_ALL", "C")
        .stdin(std::process::Stdio::null())
        .output()
        .map_err(|e| format!("cannot run git: {}", e.kind()))?;
    let rc = out.status.code().unwrap_or(-1);
    let what = args.first().copied().unwrap_or("");
    if !ok.contains(&rc) {
        let err = String::from_utf8_lossy(&out.stderr);
        return Err(format!(
            "git {what} failed (rc={rc}): {}",
            err.trim().chars().take(300).collect::<String>()
        ));
    }
    if !out.stderr.is_empty() {
        let err = String::from_utf8_lossy(&out.stderr);
        return Err(format!(
            "git {what} complained: {}",
            err.trim().chars().take(300).collect::<String>()
        ));
    }
    Ok((rc, out.stdout))
}

fn plain_name(s: &str) -> bool {
    !s.is_empty()
        && !s.starts_with('.')
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'@'))
}

fn is_doc(path: &str) -> bool {
    path.len() >= 3 && path[path.len() - 3..].eq_ignore_ascii_case(".md")
}

/// The name of the input a tracked path belongs to; `None` when the path
/// is never an input.
pub fn input_of(path: &str, never_top: &[String]) -> Option<String> {
    if is_doc(path) {
        return None;
    }
    let mut parts = path.splitn(3, '/');
    let top = parts.next()?;
    if never_top.iter().any(|n| n == top) {
        return None;
    }
    match (top, parts.next(), parts.next()) {
        ("ports", Some(port), Some(_)) => Some(format!("srchash:ports/{port}")),
        _ => Some(format!("tree:{top}")),
    }
}

/// File in a sibling directory that is not a checkout: its text is the
/// digest the directory stands for (what a checkout in that state gives).
pub const SIBLING_MARKER: &str = ".fleet-sibling";

/// The names of the sibling checkouts the build of `sha` reads.
fn used_siblings(req: &KeyRequest<'_>) -> Result<BTreeSet<String>, KeyError> {
    let mut names: BTreeSet<String> = req.sibling_floor.iter().cloned().collect();
    // rc 1 = no match, which is a result, not an error.
    let (_, out) = git_rc(
        req.repo,
        &[
            "grep",
            "-h",
            "-o",
            "-E",
            r"\.\./[A-Za-z0-9_.@-]+",
            req.sha,
            "--",
            "scripts",
            "ports",
            ":(glob)**/Cargo.toml",
            ":(glob)**/build.rs",
            ":(exclude)*.md",
            ":(exclude,glob)ports/**/patches/**",
        ],
        &[0, 1],
    )
    .map_err(KeyError)?;
    for l in String::from_utf8_lossy(&out).lines() {
        if let Some(n) = l.trim().strip_prefix("../") {
            names.insert(n.to_string());
        }
    }
    let script = git(
        req.repo,
        &["show", &format!("{}:{}", req.sha, req.build_script)],
    )
    .map_err(|e| KeyError(format!("{}: {e}", req.build_script)))?;
    let script = String::from_utf8_lossy(&script);
    let mut words = script.split_whitespace().peekable();
    while let Some(w) = words.next() {
        if w == "sibling_dir" || w.ends_with("(sibling_dir") {
            if let Some(n) = words.peek() {
                let n = n.trim_matches(|c| matches!(c, '"' | '\'' | ')' | ';'));
                names.insert(n.to_string());
            }
        }
    }
    if let Some(list) = req.sibling_list {
        let text = git(req.repo, &["show", &format!("{}:{list}", req.sha)])
            .map_err(|e| KeyError(format!("{list}: {e}")))?;
        for l in String::from_utf8_lossy(&text).lines() {
            let l = l.split('#').next().unwrap_or("").trim();
            if !l.is_empty() {
                names.insert(l.to_string());
            }
        }
    }
    names.retain(|n| plain_name(n));
    Ok(names)
}

/// Computes the build key and its input list. Any failure is a
/// [`KeyError`]: a guessed key is never returned.
pub fn compute(req: &KeyRequest<'_>) -> Result<(BuildKey, Vec<KeyInput>), KeyError> {
    let e = |s: String| KeyError(s);
    if req.sha.len() != 40 || !req.sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(e(format!("{:?} is not a full sha", req.sha)));
    }
    let mut inputs: BTreeMap<String, String> = BTreeMap::new();
    inputs.insert("schema".into(), "fleet-key-v1".into());
    inputs.insert("arch".into(), req.arch.as_str().into());
    inputs.insert("board".into(), req.board.unwrap_or("-").into());
    inputs.insert("kconfig".into(), req.kconfig.unwrap_or("-").into());

    // The tree at the sha, without documentation.
    let listing = git(req.repo, &["ls-tree", "-r", "-z", req.sha]).map_err(e)?;
    let mut groups: BTreeMap<String, Sha256> = BTreeMap::new();
    let mut lock: Option<String> = None;
    let mut has_script = false;
    for entry in listing.split(|b| *b == 0) {
        if entry.is_empty() {
            continue;
        }
        let entry =
            std::str::from_utf8(entry).map_err(|_| e("a tracked path is not UTF-8".into()))?;
        let (meta, path) = entry
            .split_once('\t')
            .ok_or_else(|| e("unexpected git ls-tree output".into()))?;
        let blob = meta.split(' ').nth(2).unwrap_or("");
        if path == req.toolchain_lock {
            lock = Some(blob.to_string());
        }
        if path == req.build_script {
            has_script = true;
        }
        if let Some(name) = input_of(path, req.never_inputs) {
            let h = groups.entry(name).or_default();
            h.update(meta.as_bytes());
            h.update(b"\t");
            h.update(path.as_bytes());
            h.update(b"\n");
        }
    }
    if groups.is_empty() {
        return Err(e("the commit has no keyed content".into()));
    }
    if !has_script {
        return Err(e(format!(
            "{} does not exist at this sha",
            req.build_script
        )));
    }
    let lock =
        lock.ok_or_else(|| e(format!("{} does not exist at this sha", req.toolchain_lock)))?;
    inputs.insert("toolchain.lock".into(), lock);
    for (name, h) in groups {
        inputs.insert(name, hex(&h.finalize()));
    }

    if let Some(f) = req.env_file {
        let data = std::fs::read(f).map_err(|err| e(format!("build env file: {}", err.kind())))?;
        inputs.insert("env-file".into(), sha256_hex(&data));
    }
    if let Some(f) = req.base_image {
        let (d, _) = sha256_file(f).map_err(|err| e(format!("base image: {}", err.kind())))?;
        inputs.insert("base-image".into(), d);
    }

    std::fs::read_dir(req.siblings_dir)
        .map_err(|err| e(format!("siblings directory: {}", err.kind())))?;
    for name in used_siblings(req)? {
        let dir = req.siblings_dir.join(&name);
        if !dir.join(".git").exists() {
            // A host may hold a sibling as a staged copy (a prebuilt tree,
            // an export) instead of a checkout. The copy says which state
            // of the sibling it stands for; it moves the key like a HEAD.
            if let Ok(text) = std::fs::read_to_string(dir.join(SIBLING_MARKER)) {
                let digest = text.trim();
                if !digest.is_empty() {
                    inputs.insert(format!("sibling:{name}"), digest.to_string());
                }
            }
            // Otherwise it is no checkout here: the build cannot read it either.
            continue;
        }
        let head =
            git(&dir, &["rev-parse", "HEAD"]).map_err(|x| e(format!("sibling {name}: {x}")))?;
        let head = String::from_utf8_lossy(&head).trim().to_string();
        let status = git(&dir, &["status", "--porcelain", "-uno"])
            .map_err(|x| e(format!("sibling {name}: {x}")))?;
        let digest = if status.is_empty() {
            head
        } else {
            format!("{head}+dirty:{}", &sha256_hex(&status)[..16])
        };
        inputs.insert(format!("sibling:{name}"), digest);
    }

    let mut h = Sha256::new();
    for (name, digest) in &inputs {
        h.update(name.as_bytes());
        h.update(b"\t");
        h.update(digest.as_bytes());
        h.update(b"\n");
    }
    let list = inputs
        .into_iter()
        .map(|(name, digest)| KeyInput { name, digest })
        .collect();
    Ok((BuildKey::new(hex(&h.finalize())), list))
}

/// The inputs that differ between two lists of one sha, as
/// `name: ours != theirs` lines (`-` for a missing input).
pub fn diff_inputs(ours: &[KeyInput], theirs: &[KeyInput]) -> Vec<String> {
    let short = |d: Option<&String>| {
        d.map(|s| s.chars().take(16).collect::<String>())
            .unwrap_or_else(|| "-".into())
    };
    let a: BTreeMap<&str, &String> = ours.iter().map(|i| (i.name.as_str(), &i.digest)).collect();
    let b: BTreeMap<&str, &String> = theirs
        .iter()
        .map(|i| (i.name.as_str(), &i.digest))
        .collect();
    let names: BTreeSet<&str> = a.keys().chain(b.keys()).copied().collect();
    names
        .into_iter()
        .filter(|n| a.get(n) != b.get(n))
        .map(|n| {
            format!(
                "{n}: {} != {}",
                short(a.get(n).copied()),
                short(b.get(n).copied())
            )
        })
        .collect()
}

/// Where a host keeps the input list of a key it computed.
pub fn inputs_file(cache_root: &Path, key: &BuildKey) -> PathBuf {
    cache_root
        .join(".inputs")
        .join(format!("{}.json", key.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn docs_and_test_only_paths_are_never_inputs() {
        let never: Vec<String> = ["docs", "LICENSE", ".tools"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let input_of = |p: &str| input_of(p, &never);
        assert_eq!(
            input_of("kernel/src/main.rs").as_deref(),
            Some("tree:kernel")
        );
        assert_eq!(input_of("Cargo.toml").as_deref(), Some("tree:Cargo.toml"));
        assert_eq!(
            input_of("ports/foo/build.sh").as_deref(),
            Some("srchash:ports/foo")
        );
        assert_eq!(
            input_of("ports/foo/patches/a.patch").as_deref(),
            Some("srchash:ports/foo")
        );
        assert_eq!(input_of("ports/common.sh").as_deref(), Some("tree:ports"));
        for p in [
            "README.md",
            "kernel/README.MD",
            "docs/x.txt",
            ".tools/skills/a.py",
            "ports/foo/NOTES.md",
            "LICENSE",
        ] {
            assert_eq!(input_of(p), None, "{p}");
        }
    }

    #[test]
    fn diff_names_the_moved_input() {
        let k = |n: &str, d: &str| KeyInput {
            name: n.into(),
            digest: d.into(),
        };
        let a = vec![
            k("arch", "x86_64"),
            k("toolchain.lock", "aaaa"),
            k("tree:kernel", "1"),
        ];
        let b = vec![
            k("arch", "x86_64"),
            k("toolchain.lock", "bbbb"),
            k("sibling:brush", "9"),
        ];
        assert_eq!(
            diff_inputs(&a, &b),
            vec![
                "sibling:brush: - != 9",
                "toolchain.lock: aaaa != bbbb",
                "tree:kernel: 1 != -"
            ]
        );
        assert!(diff_inputs(&a, &a).is_empty());
    }

    #[test]
    fn hex_and_sha256() {
        assert_eq!(hex(&[0, 255, 16]), "00ff10");
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
