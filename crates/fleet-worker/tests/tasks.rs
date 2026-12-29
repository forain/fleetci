//! The real task kinds, end to end over the in-memory transport: a test
//! plays the server, a tiny git repository plays the source tree, a shell
//! script plays the build and another one the test harness (same output
//! format, with faults on request). No QEMU, no real tree.
//!
//! Children are the worker binary in its task-runner mode, `git` and `sh`,
//! all short-lived and inside the test's temporary directory.

use fleet_proto::*;
use fleet_worker::cache::{ArtifactId, Cache};
use fleet_worker::exec::{signal_group, ProcRecord};
use fleet_worker::guard::FsGuard;
use fleet_worker::outbox::seq_of;
use fleet_worker::store::{ArtifactStore, HttpStoreCfg, MemoryStore, StoreError};
use fleet_worker::tasks::{CheckCfg, RunnerConfig, RunnerHooks};
use fleet_worker::workspace::{CacheNeed, TaskHooks};
use fleet_worker::{
    memory_transport, shutdown_pair, MemoryPeer, ShutdownTrigger, Worker, WorkerOptions,
};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;

const WAIT: Duration = Duration::from_secs(60);
const EXE: &str = env!("CARGO_BIN_EXE_fleet-worker");

const BUILD_SH: &str = r#"#!/bin/sh
# Fake build script: release only, like the real one.
arch=; pi=
while [ $# -gt 0 ]; do case $1 in
  --arch) arch=$2; shift 2;;
  --rpi5) pi=1; shift;;
  *) echo "unknown option $1"; exit 1;;
esac; done
[ "$LEANDROS_IMAGE_STRICT" = 1 ] || { echo "strict image mode is off"; exit 9; }
[ -n "$FAKE_COUNT" ] && echo build >> "$FAKE_COUNT"
[ -n "$FLEET_BUILD_PLACE" ] && echo "place $FLEET_BUILD_PLACE"
case "$FAKE_BUILD_FAULT" in
  fail) echo "error: could not compile kernel"; exit 101;;
  enospc) echo "write error: No space left on device"; exit 1;;
esac
[ -d ../brush ] || { echo "sibling ../brush missing"; exit 8; }
sha=$(git rev-parse HEAD)
mkdir -p target/final-$arch
printf 'KERNEL tag=%s\n' "$(echo $sha | cut -c1-10)" > target/final-$arch/kernel
[ -e target/stale ] && echo stale >> target/final-$arch/kernel
if [ -n "$FAKE_LISTED" ]; then
  t=2222; [ -e target/tag ] && t=$(cat target/tag)
  printf 'TIME=%s\0' "$t" >> target/final-$arch/kernel
fi
[ "$FAKE_BUILD_FAULT" = stalekernel ] && echo "KERNEL tag=old" > target/final-$arch/kernel
sleep 0.03
echo "image $arch $(cat kernel/main.rs)" > disk-$arch.img
# the built tree: userland outputs that are no image (tests that build a variant of the tree read them)
mkdir -p userland/target/$arch-unknown-none/release
[ "$FAKE_BUILD_FAULT" = noinit ] || echo "init $arch" > userland/target/$arch-unknown-none/release/init
[ "$FAKE_BUILD_FAULT" = nolist ] || echo "sha256 mode uid gid size path" > disk-$arch.img.files
if [ -n "$FAKE_LISTED" ]; then
  k=target/final-$arch/kernel; [ -e target/oldimage ] && k=target/oldimage
  printf '%s\t100644\t0\t0\t1\t/boot/kernel\n' "$(sha256sum < $k | cut -c1-64)" > disk-$arch.img.files
fi
if [ -n "$pi" ]; then
  [ "$LEANDROS_BOARD $LEANDROS_SKIP_PORTAL" = "rpi5 1" ] || { echo "board environment missing"; exit 7; }
  mkdir -p target/kconfig-$arch
  [ "$FAKE_BUILD_FAULT" = noboard ] || echo CONFIG_BOARD_RPI5=y > target/kconfig-$arch/.config
  echo CONFIG_X=y >> target/kconfig-$arch/.config
  for f in kernel-direct kernel-direct.bin; do echo "PI KERNEL $LEANDROS_KERNEL_TAG" > target/final-$arch/$f; done
  [ "$FAKE_BUILD_FAULT" = stalepi ] && echo "PI KERNEL fleet-rpi5-old" > target/final-$arch/kernel-direct.bin
  echo initrd > initrd-$arch.cpio
  # the fake image is the list of its paths; the fake reader below knows that
  { echo /bin/sh
    [ "$FAKE_BUILD_FAULT" = nodrirc ] || echo /usr/share/drirc.d/00-mesa-defaults.conf
    [ "$FAKE_BUILD_FAULT" = nov3dv ] || { echo /usr/lib/libvulkan_broadcom.so; echo /usr/share/vulkan/icd.d/broadcom_icd.aarch64.json; }
  } > f2fs-data0-$arch.img
  echo list > f2fs-data0-$arch.img.files
fi
echo "built $arch"
"#;

/// The reader interface the image check uses, over a list of paths.
const FSCK_PY: &str = r#"
class Vol:
    def __init__(self, path):
        self.paths = open(path).read().split()
class Fsck:
    def __init__(self, vol):
        self.vol, self.lx_ftypes = vol, []
    def run(self):
        print("noise")
        ids = {"": 3}
        for p in self.vol.paths:
            at = ""
            for name in p.strip("/").split("/"):
                full = at + "/" + name
                if full not in ids:
                    ids[full] = len(ids) + 3
                    self.lx_ftypes.append((ids[at], name.encode(), ids[full], 1))
                at = full
"#;

/// A check script: counts its runs, keeps something warm, and compiles
/// "badly" when the commit says so.
const CHECK_SH: &str = r#"#!/bin/sh
echo run >> target-runs.log; mkdir -p target; echo x >> target/warm
echo "check in $(pwd) step=$FLEET_STEP warm=$(wc -l < target/warm | tr -d ' ')"
grep -q broken kernel/main.rs && { echo "warning: w"; echo "error[E0425]: cannot find value"; echo "  --> kernel/main.rs:1:1"; exit 101; }
exit 0
"#;

const HARNESS_SH: &str = r#"#!/bin/sh
# Fake test harness: the argument and output format of the real one.
arch=$1; tag=$2; shift 2
suites=; only=; list=; raw=
while [ $# -gt 0 ]; do case $1 in
  --suite) suites="$suites $2"; shift 2;;
  --only) only=$2; shift 2;;
  --list) list=1; shift;;
  --cmdline) cmd=$2; shift 2;;
  --timeout) shift 2;;
  --*) echo "bad argument $1"; exit 2;;
  *) raw=$1; shift;;
esac; done
if [ -n "$raw" ]; then
  # a guest command: its output is in results.txt, as fast as the commit says
  [ -s disk-$arch.img ] || exit 1
  echo "$tag ${cmd:--}" >> "$FAKE_BOOTLOG.cmd"
  echo "$tag $(cat disk-$arch.img | tr '\n' ' ')" >> "$FAKE_BOOTLOG"; echo used >> disk-$arch.img
  case "$tag" in *"$FAKE_BAD_TAG") [ -n "$FAKE_BAD_TAG" ] && [ ! -e "$FAKE_BOOTLOG.bad" ] && { touch "$FAKE_BOOTLOG.bad"; echo "boot failed"; exit 1; };; esac
  [ "$FAKE_FAULT" = hangperf ] && sleep 60
  n=$(sed -n 's/.*speed \([0-9]*\).*/\1/p' kernel/main.rs); k=$(wc -l < "$FAKE_BOOTLOG")
  mkdir -p "$FFSESSION_OUT/tests-$tag"
  { echo "=== $raw: RC=0 [ok, 0.1s]"; echo "login ok"; [ -n "$n" ] && echo "BENCH op_ns=$n noise_ns=$((k * k * 100))"; } > "$FFSESSION_OUT/tests-$tag/results.txt"
  exit 0
fi
[ -n "$suites" ] || suites=regress
cmds=$(mktemp)
for s in $suites; do case $s in
  regress) printf '%s\n' "/bin/vfstest" "/bin/nettest --quick" "host:own.sh" "host:shared.sh" >> $cmds;;
  rep) printf '%s\n' "/bin/memtest big" "/bin/memtest big" "/bin/memtest big" "/bin/vfstest" >> $cmds;;
  net) printf '%s\n' "/bin/udptest" >> $cmds;;
  empty) ;;
  *) echo "unknown suite '$s'; known: regress, net, empty"; rm -f $cmds; exit 2;;
esac; done
if [ -n "$only" ]; then f=$(mktemp); grep -xF -f "$only" $cmds > $f; mv $f $cmds; fi
if [ -n "$list" ]; then cat $cmds; rm -f $cmds; exit 0; fi
case "$FAKE_FAULT" in
  crash) echo "Traceback (most recent call last):"; echo '  File "runtests.py", line 1, in <module>'; exit 1;;
  enospc) echo "OSError: [Errno 28] No space left on device"; exit 1;;
  noqemu) echo "FileNotFoundError: [Errno 2] No such file or directory: 'qemu-system-$arch'"; exit 1;;
  hostkey) echo "@    WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED!     @"; exit 255;;
  noboot) echo "run 0: boot failed (attempt 1): timeout waiting for login"; echo "boots failed: 1/1; overall: FAIL"; exit 1;;
  qemucrash) echo "run 0: boot failed (attempt 1): qemu exited"; echo "[qemu-stderr] qemu-system: cannot set up guest memory"; echo "boots failed: 1/1; overall: FAIL"; exit 1;;
esac
[ -s disk-$arch.img ] || { echo "run 0: boot failed (attempt 1): no image"; echo "boots failed: 1/1; overall: FAIL"; exit 1; }
echo "runtests: arch=$arch accel=kvm gpu=none scale=1 timeout=300s repeat=1 out=$FFSESSION_OUT/tests-$tag"
[ -n "$FAKE_BOOTLOG" ] && echo boot >> "$FAKE_BOOTLOG"
[ -n "$FAKE_TIMES" ] && ls -1tr kernel/main.rs disk-$arch.img target/final-$arch/kernel > "$FAKE_TIMES"
bad=0; nth=0
while IFS= read -r c; do
  [ "$FAKE_DROP" = "$c" ] && continue
  [ "$FAKE_HANG" = "$c" ] && sleep 60
  init=userland/target/$arch-unknown-none/release/init
  if [ "$c" = host:own.sh ] && [ ! -s $init ]; then
    # the real variant tests: a copy of the tree, rebuilt with KMOD_ONLY=1, needs the built tree's init
    echo "=== $c: RC=1 [ok, 0.3s] fails=1 variant"; echo "    | cp: cannot stat '$init': No such file or directory"; echo "    | BUILD FAILED: create_initrd (exit 1)"; bad=1; continue
  fi
  # a test may scribble on its tree; the cached artifact must not see it
  [ "$c" = host:own.sh ] && echo "variant" >> $init
  # like the real one: the line first, the script's whole output to a log right after it
  case "$c" in host:*)
    logs=$FFSESSION_OUT/tests-$tag/logs; mkdir -p "$logs"
    log="$logs/$(printf %s "${c#host:}" | tr -c 'A-Za-z0-9_.-' '_').log"
    says=$(eval "printf '%s' \"\$FAKE_SAYS_$(printf %s "${c#host:}" | tr -c 'A-Za-z0-9' '_')\"")
    if [ -n "$says" ]; then
      echo "=== $c: RC=0 [ok, ${FAKE_SECS:-0.1}s] fails=0"; sleep 0.2
      [ "$says" = nolog ] || printf '%s\n' "$says" > "$log"
      continue
    fi;;
  esac
  # one run of several fails: FAKE_FAIL_RUN is its number
  [ "$c" = "/bin/memtest big" ] && nth=$((nth+1))
  if [ "$c" = "/bin/memtest big" ] && [ "$FAKE_FAIL_RUN" = $nth ]; then echo "=== $c: RC=1 [ok, 0.2s] fails=1 boom"; bad=1; continue; fi
  case "$c" in host:*) echo "${c#host:}: PASS" > "$log";; esac
  if [ "$FAKE_FAIL" = "$c" ] && [ "${RUNTESTS_RETRY_FAILED:-1}" != 0 ]; then
    # its own retry, on by default, passes: only `flake=` tells
    echo "--- retry $c: attempt 1/2 failed (rc=1 ok fails=['boom']), retrying"; echo "=== $c: RC=0 [ok, 0.2s] fails=0 flake=1/2"; continue
  fi
  if [ "$FAKE_FAIL" = "$c" ]; then echo "=== $c: RC=1 [ok, 0.2s] fails=1 boom"; echo "    | FAIL boom"; bad=1
  else echo "=== $c: RC=0 [ok, 0.1s] fails=0"; fi
done < $cmds
rm -f $cmds
[ "$FAKE_FAULT" = guard ] && { echo "=== sig_kick guard: FAIL miss=1 (after x): # sigfast miss 1"; bad=1; }
[ "$FAKE_FAULT" = overallfail ] && bad=1
[ "$FAKE_FAULT" = nofinal ] && exit 0
echo "--- summary"
b=1; [ "$FAKE_FAULT" = boots2 ] && b=2
if [ $bad = 0 ]; then echo "boots failed: 0/$b; overall: PASS"; exit 0; fi
echo "boots failed: 0/$b; overall: FAIL"; exit 1
"#;

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args([
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn write(path: &Path, text: &str, exec: bool) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
    if exec {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
}

fn commit(repo: &Path, msg: &str) -> String {
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", msg]);
    git(repo, &["rev-parse", "HEAD"])
}

/// `<base>/siblings/{leandros (the mirror), brush}`. Returns the first sha.
fn fake_repo(base: &Path) -> String {
    let m = base.join("siblings/leandros");
    std::fs::create_dir_all(&m).unwrap();
    git(&m, &["init", "-q", "-b", "main"]);
    write(&m.join("scripts/build-all.sh"), BUILD_SH, true);
    write(
        &m.join("scripts/imgmanifest.py"),
        "# strict packer mode\n",
        false,
    );
    write(
        &m.join("ports/alpine/toolchain.lock"),
        "clang 19.1.0 sha256:aaaa\n",
        false,
    );
    write(&m.join("ports/foo/build.sh"), "cp -r ../brush out\n", true);
    write(&m.join("harness/runtests.sh"), HARNESS_SH, true);
    write(
        &m.join("harness/own.sh"),
        "#!/bin/sh\n# boots its own VM: cmd_start(arch)\n",
        true,
    );
    write(&m.join("harness/shared.sh"), "#!/bin/sh\n", true);
    write(&m.join("scripts/fsck-f2fs.py"), FSCK_PY, false);
    write(
        &m.join("servers/sysfs/src/tree.rs"),
        "// 2000000.v3d\n",
        false,
    );
    write(&m.join("scripts/check-rpi5.sh"), CHECK_SH, true);
    write(
        &m.join("scripts/kconfig/to-cargo.py"),
        "import shutil, sys\na = sys.argv\nif a[1] == 'features':\n    print('drv-x')\nelse:\n    shutil.copy(a[5], a[7])\n",
        false,
    );
    write(&m.join("configs/x86_64_defconfig"), "CONFIG_A=y\n", false);
    write(&m.join("configs/aarch64_defconfig"), "CONFIG_B=y\n", false);
    write(&m.join("kernel/main.rs"), "fn main() {}\n", false);
    write(&m.join("README.md"), "# fake\n", false);
    // Build outputs are ignored files, as in the real repository.
    write(
        &m.join(".gitignore"),
        "/target/\n/userland/target/\n/disk-*\n/f2fs-*\n/initrd-*\n/target-runs.log\n",
        false,
    );
    let sha = commit(&m, "first");
    let b = base.join("siblings/brush");
    std::fs::create_dir_all(&b).unwrap();
    git(&b, &["init", "-q", "-b", "main"]);
    write(&b.join("src/lib.rs"), "// brush\n", false);
    commit(&b, "brush");
    sha
}

fn runner_cfg(base: &Path, farm: &Path) -> RunnerConfig {
    let mut c = RunnerConfig::new(
        base.join("siblings/leandros").to_str().unwrap(),
        farm.join("cache").to_str().unwrap(),
        "harness/runtests.sh",
    );
    c.harness_interpreter = "sh".into();
    c.key_never_inputs = vec!["docs".into(), "harness".into()];
    c.artifact_files = vec![
        "disk-{arch}.img".into(),
        "disk-{arch}.img.files".into(),
        "target/final-{arch}/kernel".into(),
        "?target/kconfig-{arch}/.config".into(),
    ];
    c.strict_files = vec!["disk-{arch}.img.files".into()];
    c.built_tree_files = vec!["userland/target/{arch}-unknown-none/release/init".into()];
    c.cargo_commands = vec!["host:own.sh".into()];
    c.sibling_floor = vec!["brush".into()];
    c.boot_timeout_s = 0;
    c.env.insert(
        "FAKE_COUNT".into(),
        base.join("builds.log").to_str().unwrap().into(),
    );
    c.env.insert(
        "FAKE_BOOTLOG".into(),
        base.join("boots.log").to_str().unwrap().into(),
    );
    c
}

// ---- a loopback HTTP front for the in-memory artifact store

struct TestStore {
    mem: Arc<MemoryStore>,
    base: String,
}

fn unpct(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 3 <= b.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn serve_one(mem: &MemoryStore, stream: std::net::TcpStream) -> std::io::Result<()> {
    let mut r = BufReader::new(stream.try_clone()?);
    let mut w = stream;
    let mut line = String::new();
    r.read_line(&mut line)?;
    let mut parts = line.split_whitespace();
    let (method, path) = (
        parts.next().unwrap_or("").to_string(),
        parts.next().unwrap_or("").to_string(),
    );
    let mut headers = BTreeMap::new();
    loop {
        line.clear();
        r.read_line(&mut line)?;
        let l = line.trim_end();
        if l.is_empty() {
            break;
        }
        if let Some((k, v)) = l.split_once(':') {
            headers.insert(k.to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let mut body = vec![
        0u8;
        headers
            .get("content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    ];
    r.read_exact(&mut body)?;
    let mut answer = |status: &str, len: u64, data: &[u8]| -> std::io::Result<()> {
        write!(
            w,
            "HTTP/1.1 {status}\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
        )?;
        w.write_all(data)?;
        w.flush()
    };
    let segs: Vec<String> = path.trim_start_matches('/').split('/').map(unpct).collect();
    if segs.len() < 7 || segs[..3] != ["worker", "v1", "artifacts"] {
        return answer("404 Not Found", 0, b"");
    }
    let board = (segs[5] != "-").then(|| segs[5].clone());
    let Ok(arch) = segs[4].parse::<Arch>() else {
        return answer("400 Bad Request", 0, b"");
    };
    let Ok(id) = ArtifactId::new(&BuildKey::new(segs[3].clone()), arch, board.as_deref()) else {
        return answer("400 Bad Request", 0, b"");
    };
    if segs[6] == "record" {
        return match method.as_str() {
            "PUT" => match serde_json::from_slice::<ArtifactRecord>(&body) {
                Ok(rec) => {
                    mem.put_record(&id, &rec).unwrap();
                    answer("204 No Content", 0, b"")
                }
                Err(_) => answer("400 Bad Request", 0, b""),
            },
            _ => match mem.get_record(&id).unwrap() {
                Some(rec) => {
                    let j = serde_json::to_vec(&rec).unwrap();
                    answer("200 OK", j.len() as u64, &j)
                }
                None => answer("404 Not Found", 0, b""),
            },
        };
    }
    let file = segs[7..].join("/");
    match method.as_str() {
        "HEAD" => match mem.stored_len(&id, &file).unwrap() {
            Some(n) => answer("200 OK", n, b""),
            None => answer("404 Not Found", 0, b""),
        },
        "PUT" => {
            let (offset, total) = match headers.get("content-range") {
                Some(cr) => {
                    let cr = cr.trim_start_matches("bytes ");
                    let (range, total) = cr.split_once('/').unwrap();
                    (
                        range.split('-').next().unwrap().parse().unwrap(),
                        total.parse().unwrap(),
                    )
                }
                None => (0u64, body.len() as u64),
            };
            match mem.put_range(&id, &file, offset, total, &mut &body[..]) {
                Ok(()) => answer("204 No Content", 0, b""),
                Err(StoreError::Status(..)) => answer("409 Conflict", 0, b""),
                // An injected cut: the connection just dies.
                Err(_) => Ok(()),
            }
        }
        _ => {
            let Some(have) = mem.stored_len(&id, &file).unwrap() else {
                return answer("404 Not Found", 0, b"");
            };
            let offset: u64 = headers
                .get("range")
                .and_then(|v| {
                    v.trim_start_matches("bytes=")
                        .trim_end_matches('-')
                        .parse()
                        .ok()
                })
                .unwrap_or(0);
            let mut data = Vec::new();
            // On an injected cut only part of the promised body is sent.
            let _ = mem.get_range(&id, &file, offset, &mut data);
            let status = if offset > 0 {
                "206 Partial Content"
            } else {
                "200 OK"
            };
            answer(status, have - offset, &data)
        }
    }
}

fn test_store() -> TestStore {
    let mem = Arc::new(MemoryStore::default());
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let m = mem.clone();
    std::thread::spawn(move || {
        for s in listener.incoming().flatten() {
            let _ = serve_one(&m, s);
        }
    });
    TestStore { mem, base }
}

// ---- the worker under test

struct Host {
    _tmp: tempfile::TempDir,
    base: PathBuf,
    farm: PathBuf,
    state: PathBuf,
    sha: String,
    cfg: RunnerConfig,
    receives_images: bool,
    peer: MemoryPeer,
    _trigger: ShutdownTrigger,
    run: JoinHandle<anyhow::Result<()>>,
    next_id: u32,
}

struct Done {
    result: TaskResult,
    rows: Vec<CommandResult>,
    log: String,
}

impl Done {
    fn infra(&self) -> (InfraCause, &str) {
        match &self.result.outcome {
            TaskOutcome::Infra { cause, detail } => (*cause, detail.as_str()),
            o => panic!("expected an infra outcome, got {o:?}\n{}", self.log),
        }
    }
    fn completed(&self) {
        assert_eq!(self.result.outcome, TaskOutcome::Completed, "{}", self.log);
    }
    fn status(&self, name: &str) -> Option<CommandStatus> {
        self.rows.iter().find(|r| r.name == name).map(|r| r.status)
    }
}

impl Host {
    async fn new(
        name: &str,
        receives_images: bool,
        store: Option<&TestStore>,
        tweak: impl FnOnce(&mut RunnerConfig, &Path),
    ) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let farm = base.join("farm");
        let state = base.join("state");
        std::fs::create_dir_all(&farm).unwrap();
        let sha = fake_repo(&base);
        let mut cfg = runner_cfg(&base, &farm);
        tweak(&mut cfg, &base);
        let hooks = RunnerHooks::new(
            cfg.clone(),
            PathBuf::from(EXE),
            name,
            state.clone(),
            store.map(|s| HttpStoreCfg {
                base: s.base.clone(),
                ca: None,
                cert: None,
                key: None,
            }),
        );
        let mut o = WorkerOptions::new(
            name,
            state.clone(),
            vec![farm.to_str().unwrap().to_string()],
        );
        o.heartbeat = Duration::from_millis(100);
        o.kill_grace = Duration::from_millis(500);
        o.log_poll = Duration::from_millis(20);
        o.backoff_min = Duration::from_millis(20);
        o.backoff_max = Duration::from_millis(100);
        o.disk_floor_gb = 0;
        o.hooks = Arc::new(hooks);
        let (connector, mut listener) = memory_transport();
        let (trigger, shutdown) = shutdown_pair();
        let worker = Worker::new(o).await.unwrap();
        let run = tokio::spawn(worker.run(connector, shutdown));
        let mut peer = tokio::time::timeout(WAIT, listener.accept())
            .await
            .unwrap()
            .unwrap();
        let last_seq = match tokio::time::timeout(WAIT, peer.rx.recv())
            .await
            .unwrap()
            .unwrap()
        {
            WorkerMsg::Hello { last_seq, .. } => last_seq,
            other => panic!("first frame must be Hello, got {other:?}"),
        };
        peer.tx
            .send(ServerMsg::Welcome {
                proto: PROTO_VERSION,
                policy: MachinePolicy {
                    receives_images,
                    max_guests: 4,
                    max_parallel_builds: 2,
                    reserved_cpus: 0,
                    disk_floor_gb: 0,
                    disk_headroom_mb: 0,
                    farm_roots: vec![farm.to_str().unwrap().to_string()],
                    protected_paths: vec![],
                    never_reboot: false,
                    speed_first: false,
                },
                scrub: ScrubConfig::default(),
                acked_seq: last_seq,
                stop: vec![],
            })
            .await
            .unwrap();
        Self {
            _tmp: tmp,
            base,
            farm,
            state,
            sha,
            cfg,
            receives_images,
            peer,
            _trigger: trigger,
            run,
            next_id: 0,
        }
    }

    async fn run_shard(
        &mut self,
        key: &BuildKey,
        cmds: &[PlannedCommand],
        bad_run: Option<&str>,
    ) -> Done {
        let mut s = self.shard(key, cmds);
        if let Some(n) = bad_run {
            s.env.insert("FAKE_FAIL_RUN".into(), n.into());
        }
        self.run(s).await
    }

    async fn desk() -> Self {
        Self::new("desk", false, None, |_, _| {}).await
    }

    fn mirror(&self) -> PathBuf {
        self.base.join("siblings/leandros")
    }

    fn spec(&mut self, kind: TaskKind) -> TaskSpec {
        self.next_id += 1;
        TaskSpec {
            id: TaskId::new(format!("j-1.t{}", self.next_id)),
            job: JobId::new("j-1"),
            kind,
            sha: Sha::new(self.sha.clone()),
            requirements: Requirements {
                arch: Arch::X86_64,
                accel: vec![],
                cpus: 1,
                mem_mb: 16,
                disk_mb: 1,
                guests: 0,
                exclusive: Exclusive::None,
                image_policy: if self.receives_images {
                    ImagePolicy::MayReceive
                } else {
                    ImagePolicy::BuildHere
                },
                needs_cargo: false,
                pin: None,
            },
            depends_on: vec![],
            commands: vec![],
            argv: vec![],
            env: Default::default(),
            key: None,
            board: None,
            timeout_s: 120,
            command_timeouts: Default::default(),
            keep: false,
            keep_output: false,
            attempt: 1,
            upload: false,
            perf: None,
        }
    }

    async fn offer(&mut self, spec: TaskSpec) {
        self.peer
            .tx
            .send(ServerMsg::Offer {
                keep_images: vec![],
                task: Box::new(spec),
                lease_expires: fleet_worker::now_ts() + 600,
            })
            .await
            .unwrap();
    }

    /// Reads and acknowledges until the task is done.
    async fn finish(&mut self, task: &TaskId) -> Done {
        let mut rows = Vec::new();
        let mut log = String::new();
        loop {
            let m = tokio::time::timeout(WAIT, self.peer.rx.recv())
                .await
                .unwrap_or_else(|_| panic!("no message in time; log so far:\n{log}"))
                .expect("worker hung up");
            if let Some(seq) = seq_of(&m) {
                self.peer.tx.send(ServerMsg::Ack { seq }).await.unwrap();
            }
            match m {
                WorkerMsg::Log { data, .. } => log.push_str(&data),
                WorkerMsg::Command { result, .. } => rows.push(result),
                WorkerMsg::TaskRefused { reason, .. } => panic!("offer refused: {reason}"),
                WorkerMsg::TaskDone { result, .. } if &result.task == task => {
                    return Done { result, rows, log };
                }
                _ => {}
            }
        }
    }

    async fn run(&mut self, spec: TaskSpec) -> Done {
        let id = spec.id.clone();
        self.offer(spec).await;
        self.finish(&id).await
    }

    async fn plan(&mut self) -> Done {
        let s = self.spec(TaskKind::Plan);
        let d = self.run(s).await;
        d.completed();
        assert_eq!(d.result.rc, Some(0), "{}", d.log);
        d
    }

    /// Builds the current sha; returns the key.
    async fn build(&mut self) -> BuildKey {
        let s = self.spec(TaskKind::Build);
        let d = self.run(s).await;
        d.completed();
        assert_eq!(d.result.rc, Some(0), "{}", d.log);
        d.result.key.clone().unwrap()
    }

    fn shard(&mut self, key: &BuildKey, planned: &[PlannedCommand]) -> TaskSpec {
        let mut s = self.spec(TaskKind::TestShard);
        s.key = Some(key.clone());
        s.commands = planned.to_vec();
        s
    }

    fn builds(&self) -> usize {
        std::fs::read_to_string(self.base.join("builds.log"))
            .map(|s| s.lines().count())
            .unwrap_or(0)
    }

    fn boots(&self) -> usize {
        std::fs::read_to_string(self.base.join("boots.log"))
            .map(|s| s.lines().count())
            .unwrap_or(0)
    }

    fn cache(&self) -> Cache {
        self.cfg.cache()
    }

    fn id(&self, key: &BuildKey, board: Option<&str>) -> ArtifactId {
        ArtifactId::new(key, Arch::X86_64, board).unwrap()
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.run.abort();
        // Whatever a failed test left running: stop it, by its record only.
        if let Ok(rd) = std::fs::read_dir(self.state.join("tasks")) {
            for e in rd.flatten() {
                if let Some(rec) = ProcRecord::load(&e.path()) {
                    let _ = signal_group(&rec, nix::sys::signal::Signal::SIGKILL);
                }
            }
        }
    }
}

async fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
    let end = tokio::time::Instant::now() + WAIT;
    while !cond() {
        assert!(
            tokio::time::Instant::now() < end,
            "timed out waiting for: {what}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn names(p: &[PlannedCommand]) -> Vec<&str> {
    p.iter().map(|c| c.name.as_str()).collect()
}

// ---- plan and the build key

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plan_lists_the_commands_and_keys_the_commit() {
    let mut h = Host::desk().await;
    let d = h.plan().await;
    assert_eq!(
        names(&d.result.planned),
        vec![
            "/bin/vfstest",
            "/bin/nettest --quick",
            "host:own.sh",
            "host:shared.sh"
        ]
    );
    for c in &d.result.planned {
        assert_eq!(
            (c.suite.as_str(), c.boot_group.as_str()),
            ("regress", "regress")
        );
        // Declared by the script at this sha, as the harness itself reads it.
        assert_eq!(c.self_boots, c.name == "host:own.sh", "{}", c.name);
    }
    let key = d.result.key.clone().expect("a plan reports the key");
    assert_eq!(key.as_str().len(), 64);
    let inputs: Vec<&str> = d
        .result
        .key_inputs
        .iter()
        .map(|i| i.name.as_str())
        .collect();
    for want in [
        "arch",
        "board",
        "toolchain.lock",
        "tree:kernel",
        "tree:scripts",
        "srchash:ports/foo",
        "sibling:brush",
    ] {
        assert!(inputs.contains(&want), "{want} missing in {inputs:?}");
    }
    assert!(!inputs.iter().any(|n| n.contains("README")), "{inputs:?}");

    // Two suites; a second worktree of the same sha gives the same key.
    let mut s = h.spec(TaskKind::Plan);
    s.env.insert("FLEET_SUITES".into(), "net regress".into());
    let d2 = h.run(s).await;
    d2.completed();
    assert_eq!(d2.result.planned.len(), 5);
    assert_eq!(d2.result.planned[0].name, "/bin/udptest");
    assert_eq!(d2.result.planned[0].boot_group, "net");
    assert_eq!(d2.result.key, Some(key.clone()));
    assert_eq!(d2.result.key_inputs, d.result.key_inputs);

    // The mirror was only read: no extra worktree, no stash, clean, same HEAD.
    let m = h.mirror();
    assert_eq!(git(&m, &["worktree", "list"]).lines().count(), 1);
    assert_eq!(git(&m, &["stash", "list"]), "");
    assert_eq!(git(&m, &["status", "--porcelain"]), "");
    assert_eq!(git(&m, &["rev-parse", "HEAD"]), h.sha);
    // The workspaces go once the server has everything.
    let ws = h.farm.join("ws");
    eventually("workspaces collected", || {
        std::fs::read_dir(&ws)
            .map(|d| d.count() == 0)
            .unwrap_or(true)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_key_follows_the_toolchain_lock_and_ignores_docs() {
    let mut h = Host::desk().await;
    let m = h.mirror();
    let k1 = h.plan().await.result.key.unwrap();

    // A docs-only commit, also deep in the tree and in a port.
    write(&m.join("README.md"), "# fake, edited\n", false);
    write(&m.join("kernel/NOTES.md"), "notes\n", false);
    write(&m.join("ports/foo/README.md"), "port notes\n", false);
    write(&m.join("docs/design.txt"), "design\n", false);
    h.sha = commit(&m, "docs");
    let k2 = h.plan().await.result.key.unwrap();
    assert_eq!(k1, k2, "a docs-only change must not move the key");

    // The toolchain lock moves it, and the input list says so.
    let before = h.plan().await.result.key_inputs;
    write(
        &m.join("ports/alpine/toolchain.lock"),
        "clang 20.0.0 sha256:bbbb\n",
        false,
    );
    h.sha = commit(&m, "toolchain");
    let d = h.plan().await;
    let k3 = d.result.key.clone().unwrap();
    assert_ne!(k2, k3);
    let diff = fleet_worker::buildkey::diff_inputs(&d.result.key_inputs, &before);
    assert!(
        diff.iter().any(|l| l.starts_with("toolchain.lock: ")),
        "{diff:?}"
    );

    // A sibling checkout the build reads moves it too.
    write(
        &h.base.join("siblings/brush/src/lib.rs"),
        "// brush 2\n",
        false,
    );
    commit(&h.base.join("siblings/brush"), "brush 2");
    let k4 = h.plan().await.result.key.unwrap();
    assert_ne!(k3, k4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_scan_gives_no_key() {
    let mut h = Host::desk().await;
    // The sibling checkout is broken: its HEAD cannot be read.
    let dotgit = h.base.join("siblings/brush/.git");
    std::fs::remove_dir_all(&dotgit).unwrap();
    std::fs::create_dir(&dotgit).unwrap();
    let s = h.spec(TaskKind::Plan);
    let d = h.run(s).await;
    let (cause, detail) = d.infra();
    assert_eq!(cause, InfraCause::Other);
    assert!(
        detail.contains("build key scan failed") && detail.contains("brush"),
        "{detail}"
    );
    assert_eq!(d.result.key, None, "never a guessed key");
    assert!(d.result.key_inputs.is_empty() && d.result.planned.is_empty());
    // A build fails the same way, before it builds anything.
    let s = h.spec(TaskKind::Build);
    let d = h.run(s).await;
    assert_eq!(d.infra().0, InfraCause::Other);
    assert_eq!(h.builds(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unknown_or_empty_suite_fails_the_plan() {
    let mut h = Host::desk().await;
    let mut s = h.spec(TaskKind::Plan);
    s.env.insert("FLEET_SUITES".into(), "regress nosuch".into());
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.result.rc, Some(2));
    assert!(d.result.planned.is_empty());
    assert!(
        d.log.contains("plan FAILED: unknown suite 'nosuch'"),
        "{}",
        d.log
    );

    let mut s = h.spec(TaskKind::Plan);
    s.env.insert("FLEET_SUITES".into(), "empty".into());
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.result.rc, Some(3), "an empty list is never a success");
    assert!(d.result.planned.is_empty());
    assert!(d.log.contains("lists no commands"), "{}", d.log);
}

/// Fails when `kernel/main.rs` or `notes.txt` says "seam".
const SEAM_SH: &str = r#"#!/bin/sh
echo counting
grep -h seam kernel/main.rs notes.txt && { echo "seam: 20 (expect 22)"; exit 1; }
exit 0
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quick_check_fails_the_plan_and_names_the_lane() {
    let mut h = Host::desk().await;
    let m = h.mirror();
    write(&m.join("scripts/seam.sh"), SEAM_SH, true);
    // The build calls `sh scripts/plain.sh`: git has it without execute bit.
    let plain = "#! /usr/bin/env sh\necho \"plain in $0\"\n[ -f notes.txt ]\n";
    write(&m.join("scripts/plain.sh"), plain, false);
    write(&m.join("notes.txt"), "ok\n", false);
    let base = commit(&m, "a check");
    let branch = |name: &str, from: &str, file: &str, text: &str| {
        git(&m, &["checkout", "-q", "-b", name, from]);
        write(&m.join(file), text, false);
        commit(&m, name)
    };
    let merge = |lanes: &[&str]| {
        git(&m, &["checkout", "-q", "--detach", &base]);
        for l in lanes {
            git(&m, &["merge", "-q", "--no-ff", "-m", "merge", l]);
        }
        git(&m, &["rev-parse", "HEAD"])
    };
    let good = branch("good", &base, "x.txt", "fine\n");
    let bad = branch("bad", &base, "kernel/main.rs", "seam\n");
    let fine = merge(&[&good]);
    let tip = merge(&[&good, &bad]);
    // Main is broken, `repair` mends it and `other` does not.
    let broken = branch("broken", &base, "notes.txt", "seam\n");
    let repair = branch("repair", &broken, "notes.txt", "ok\n");
    let other = branch("other", &broken, "y.txt", "y\n");
    git(&m, &["checkout", "-q", "main"]);

    let plan = async |h: &mut Host, sha: &str, base: &str, lanes: &[&str]| {
        h.sha = sha.to_string();
        let mut s = h.spec(TaskKind::Plan);
        let checks = "scripts/seam.sh scripts/plain.sh scripts/not-there.sh";
        s.env.insert(ENV_QUICK_CHECKS.into(), checks.into());
        s.env.insert(ENV_BASE.into(), base.into());
        s.env.insert(ENV_LANES.into(), lanes.join(" "));
        h.run(s).await
    };
    let d = plan(&mut h, &fine, &base, &[&good]).await;
    assert_eq!(d.result.rc, Some(0), "{}", d.log);
    assert!(d.log.contains("not-there.sh: this commit does not have it"));
    assert!(
        d.log.contains("quick check scripts/plain.sh: ok"),
        "{}",
        d.log
    );
    assert!(!d.log.contains("on the base"), "{}", d.log);

    let d = plan(&mut h, &tip, &base, &[&good, &bad]).await;
    d.completed();
    assert_eq!(d.result.rc, Some(4), "{}", d.log);
    let f = &d.result.failed_checks;
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].check, "scripts/seam.sh");
    assert_eq!(f[0].lines, ["counting", "seam", "seam: 20 (expect 22)"]);
    assert!(!f[0].on_base);
    assert_eq!(f[0].lanes, [Sha::new(bad)]);

    let d = plan(&mut h, &other, &broken, &[&other, &repair]).await;
    let f = &d.result.failed_checks;
    assert!(f[0].on_base, "{}", d.log);
    assert_eq!(f[0].lanes, [Sha::new(other)]);
}

// ---- build

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn build_stores_the_artifact_and_a_second_build_is_a_cache_hit() {
    let mut h = Host::desk().await;
    let planned_key = h.plan().await.result.key.unwrap();
    let mut s = h.spec(TaskKind::Build);
    s.key = Some(planned_key.clone());
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.result.rc, Some(0), "{}", d.log);
    assert_eq!(
        d.result.key,
        Some(planned_key.clone()),
        "plan and build agree on the key"
    );
    assert!(d.log.contains("built x86_64"), "{}", d.log);
    let rec = d
        .result
        .artifact
        .clone()
        .expect("a build reports its artifact");
    assert_eq!(
        (rec.key.clone(), rec.arch, rec.board.clone(), rec.kind),
        (
            planned_key.clone(),
            Arch::X86_64,
            None,
            ArtifactKind::ImageSet
        )
    );
    assert_eq!(rec.built_on.as_str(), "desk");
    assert_eq!(rec.kernel_tag.as_deref(), Some(&h.sha[..10]));
    let mut paths: Vec<&str> = rec.files.iter().map(|f| f.path.as_str()).collect();
    paths.sort();
    assert_eq!(
        paths,
        vec![
            "disk-x86_64.img",
            "disk-x86_64.img.files",
            "target/final-x86_64/kernel",
            "userland/target/x86_64-unknown-none/release/init"
        ]
    );
    assert!(rec.files.iter().all(|f| f.sha256.len() == 64 && f.size > 0));
    let id = h.id(&planned_key, None);
    let cache = h.cache();
    assert!(cache.entry_dir(&id).join(".complete").is_file());
    cache.verify(&id, &cache.lookup(&id).unwrap()).unwrap();
    assert_eq!(h.builds(), 1);

    // Same key again: nothing is built.
    let s = h.spec(TaskKind::Build);
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.result.artifact, Some(rec));
    assert!(d.log.contains("build: cached"), "{}", d.log);
    assert_eq!(h.builds(), 1, "a cache hit skips the build");

    // A damaged cache entry is not a hit.
    std::fs::write(cache.files_dir(&id).join("disk-x86_64.img"), b"bitrot").unwrap();
    let s = h.spec(TaskKind::Build);
    let d = h.run(s).await;
    d.completed();
    assert!(d.log.contains("integrity check"), "{}", d.log);
    assert_eq!(h.builds(), 2);
    cache.verify(&id, &cache.lookup(&id).unwrap()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_build_whose_key_differs_from_the_plan_names_the_inputs() {
    let mut h = Host::desk().await;
    let planned = h.plan().await;
    // The sibling moves between the plan and the build.
    write(
        &h.base.join("siblings/brush/src/lib.rs"),
        "// moved\n",
        false,
    );
    commit(&h.base.join("siblings/brush"), "moved");
    let mut s = h.spec(TaskKind::Build);
    s.key = planned.result.key.clone();
    let d = h.run(s).await;
    let (cause, detail) = d.infra();
    assert_eq!(cause, InfraCause::Other);
    assert!(detail.contains("build key mismatch"), "{detail}");
    assert!(
        detail.contains("sibling:brush: "),
        "the moved input is named: {detail}"
    );
    assert!(
        !detail.contains("tree:kernel"),
        "only the differing inputs: {detail}"
    );
    assert_ne!(d.result.key, planned.result.key);
    assert!(!d.result.key_inputs.is_empty());
    assert_eq!(h.builds(), 0, "nothing was built under a wrong key");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_staged_sibling_copy_stands_for_the_state_it_names() {
    let mut h = Host::desk().await;
    let planned = h.plan().await;
    // The checkout becomes a plain copy that names the HEAD it was made from.
    let brush = h.base.join("siblings/brush");
    let head = git(&brush, &["rev-parse", "HEAD"]);
    std::fs::remove_dir_all(brush.join(".git")).unwrap();
    write(
        &brush.join(fleet_worker::buildkey::SIBLING_MARKER),
        &format!("{}\n", head.trim()),
        false,
    );
    let d = h.plan().await;
    assert_eq!(
        d.result.key, planned.result.key,
        "the same key as a checkout"
    );
    // A copy of another state moves the key; a copy that names nothing is no input.
    write(
        &brush.join(fleet_worker::buildkey::SIBLING_MARKER),
        "0000\n",
        false,
    );
    let d = h.plan().await;
    assert_ne!(d.result.key, planned.result.key);
    let diff =
        fleet_worker::buildkey::diff_inputs(&d.result.key_inputs, &planned.result.key_inputs);
    assert!(
        diff.iter().any(|l| l.starts_with("sibling:brush: ")),
        "{diff:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_builds_store_nothing() {
    let mut h = Host::desk().await;
    for (fault, rc) in [("fail", 101), ("nolist", 96), ("stalekernel", 96)] {
        let mut s = h.spec(TaskKind::Build);
        s.env.insert("FAKE_BUILD_FAULT".into(), fault.into());
        let d = h.run(s).await;
        d.completed();
        assert_eq!(d.result.rc, Some(rc), "{fault}: {}", d.log);
        assert!(d.result.artifact.is_none(), "{fault}");
        assert!(d.log.contains("build FAILED"), "{fault}: {}", d.log);
        let key = d.result.key.clone().unwrap();
        assert!(h.cache().lookup(&h.id(&key, None)).is_none(), "{fault}");
    }
    let mut s = h.spec(TaskKind::Build);
    s.env.insert("FAKE_BUILD_FAULT".into(), "enospc".into());
    let d = h.run(s).await;
    assert_eq!(d.infra().0, InfraCause::Enospc);
    // A commit without the strict packer mode cannot be built here.
    let m = h.mirror();
    std::fs::remove_file(m.join("scripts/imgmanifest.py")).unwrap();
    h.sha = commit(&m, "no strict mode");
    let before = h.builds();
    let s = h.spec(TaskKind::Build);
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.result.rc, Some(97), "{}", d.log);
    assert_eq!(h.builds(), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn builds_and_harness_runs_go_through_the_host_wrapper() {
    let mut h = Host::new("desk", false, None, |cfg, base| {
        let w = base.join("wrap.sh");
        write(
            &w,
            "#!/bin/sh\nstep=$1; shift\necho \"$step $FLEET_STEP $FLEET_ARCH $FLEET_SHA $(basename \"$PWD\")\" >> \"$WRAP_LOG\"\n[ -n \"$WRAP_INFRA\" ] && { echo 'wrapper: port tree missing'; exit 70; }\nexec \"$@\"\n",
            true,
        );
        cfg.wrapper = vec![w.to_str().unwrap().to_string()];
        cfg.env.insert(
            "WRAP_LOG".into(),
            base.join("wrap.log").to_str().unwrap().into(),
        );
    })
    .await;
    let planned = h.plan().await.result.planned;
    let log = h.base.join("wrap.log");
    assert!(!log.exists(), "the list mode does not need the wrapper");
    let key = h.build().await;
    let s = h.shard(&key, &planned);
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.rows.len(), 4, "{}", d.log);
    let text = std::fs::read_to_string(&log).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(
        lines[0],
        format!("build build x86_64 {} tree", h.sha),
        "{text}"
    );
    assert!(
        lines.len() >= 2
            && lines[1..]
                .iter()
                .all(|l| l.starts_with("test test x86_64 ")),
        "{text}"
    );

    // The wrapper could not prepare the tree: an infra failure, never a
    // failed build of the commit.
    let m = h.mirror();
    write(
        &m.join("kernel/main.rs"),
        "fn main() { /* next */ }\n",
        false,
    );
    h.sha = commit(&m, "next");
    let mut s = h.spec(TaskKind::Build);
    s.env.insert("WRAP_INFRA".into(), "1".into());
    let d = h.run(s).await;
    assert_eq!(d.infra().0, InfraCause::Other, "{}", d.log);
    assert!(d.result.artifact.is_none());
}

// ---- tests

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_reports_one_row_per_command_and_both_final_lines() {
    let mut h = Host::desk().await;
    let planned = h.plan().await.result.planned;
    let key = h.build().await;
    let mut s = h.shard(&key, &planned);
    s.env
        .insert("FAKE_FAIL".into(), "/bin/nettest --quick".into());
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.rows.len(), 4, "{}", d.log);
    assert_eq!(
        d.result.commands, d.rows,
        "the result repeats the streamed rows"
    );
    assert_eq!(d.status("/bin/vfstest"), Some(CommandStatus::Ok));
    assert_eq!(d.status("/bin/nettest --quick"), Some(CommandStatus::Fail));
    assert_eq!(d.status("host:own.sh"), Some(CommandStatus::Ok));
    assert_eq!(d.status("host:shared.sh"), Some(CommandStatus::Ok));
    let r = &d.rows[0];
    assert_eq!(
        (r.ran_host.as_str(), r.accel, r.rc),
        ("desk", Some(Accel::Kvm), Some(0))
    );
    assert!(d.result.final_lines_seen, "{}", d.log);
    // The shared boot and the script that boots its own VM ran apart.
    assert_eq!(d.result.boots_seen, Some(2));
    assert_eq!(h.boots(), 2);
    assert_eq!(d.log.matches("runtests rc=").count(), 2, "{}", d.log);
    assert!(
        d.log.contains("artifact x86_64/-/") && d.log.contains("verified"),
        "{}",
        d.log
    );

    // Exactly the commands of the shard run, nothing else of the suite.
    let before = h.boots();
    let mut s = h.shard(&key, &planned[..1]);
    s.kind = TaskKind::HostTest;
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.rows.len(), 1);
    assert_eq!(d.rows[0].name, "/bin/vfstest");
    assert!(d.result.final_lines_seen);
    assert_eq!(h.boots(), before + 1);

    // No key, or no commands: refused, never an empty pass.
    let mut s = h.shard(&key, &planned);
    s.key = None;
    assert!(h.run(s).await.infra().1.contains("without a build key"));
    let s = h.shard(&key, &[]);
    let d = h.run(s).await;
    assert!(d.infra().1.contains("empty command list"));
    assert!(d.rows.is_empty() && !d.result.final_lines_seen);
    // A key this host never built.
    let other = BuildKey::new("f".repeat(64));
    let s = h.shard(&other, &planned);
    assert!(h.run(s).await.infra().1.contains("no artifact"));
}

/// The harness calls every host script that exits with 0 ok. What the
/// script's own log says decides (design 8.4).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_script_that_skipped_itself_is_a_skip_not_a_pass() {
    let mut h = Host::desk().await;
    let planned = h.plan().await.result.planned;
    let key = h.build().await;
    // (what host:own.sh and host:shared.sh print, seconds, their statuses)
    use CommandStatus::*;
    let cases = [
        (
            "own: SKIP (no GPU here)",
            "shared: SKIP one check\nshared: PASS",
            "0.1",
            [Skip, Ok],
        ),
        // Printed nothing, took no time, left no log: nothing ran.
        ("nolog", "own: PASS", "0.0", [NotRun, Ok]),
        // No log, but it took its time: believed.
        ("nolog", "RESULT: SKIP (x86_64 only)", "4.2", [Ok, Skip]),
    ];
    for (own, shared, secs, want) in cases {
        let mut s = h.shard(&key, &planned);
        s.env.insert("FAKE_SAYS_own_sh".into(), own.into());
        s.env.insert("FAKE_SAYS_shared_sh".into(), shared.into());
        s.env.insert("FAKE_SECS".into(), secs.into());
        let d = h.run(s).await;
        d.completed();
        let got = ["host:own.sh", "host:shared.sh"].map(|n| d.status(n).unwrap());
        assert_eq!(got, want, "{}", d.log);
        assert_eq!(d.rows.len(), 4, "one row each: {}", d.log);
        assert!(d.result.final_lines_seen, "{}", d.log);
        assert!(
            d.rows.iter().all(|r| !r.unproven()),
            "a pass in no time says why it is believed: {:?}",
            d.rows
        );
        let why = |n: &str| d.rows.iter().find(|r| r.name == n).unwrap().detail.clone();
        if want[0] == Skip {
            assert_eq!(why("host:own.sh").as_deref(), Some("no GPU here"));
        }
        if want[1] == Skip {
            assert_eq!(why("host:shared.sh").as_deref(), Some("x86_64 only"));
        }
    }
}

/// The fake harness retries a failed command by itself, as the real one
/// does, unless told not to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_harness_does_not_retry_by_itself() {
    let mut h = Host::desk().await;
    let planned = h.plan().await.result.planned;
    let key = h.build().await;
    let mut s = h.shard(&key, &planned);
    s.env.insert("FAKE_FAIL".into(), "host:shared.sh".into());
    // Not even when the task or the host asks for it.
    s.env.insert("RUNTESTS_RETRY_FAILED".into(), "1".into());
    let d = h.run(s).await;
    assert_eq!(
        d.status("host:shared.sh"),
        Some(CommandStatus::Fail),
        "{}",
        d.log
    );
    assert!(!d.log.contains("--- retry"), "{}", d.log);
}

/// A suite may list a command several times: the harness runs it that often.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_the_suite_repeats_is_one_row_with_every_run_in_it() {
    let mut h = Host::desk().await;
    let mut s = h.spec(TaskKind::Plan);
    s.env.insert("FLEET_SUITES".into(), "regress rep".into());
    let d = h.run(s).await;
    d.completed();
    let planned = d.result.planned;
    let mem = |p: &PlannedCommand| p.name == "/bin/memtest big";
    let found: Vec<_> = planned.iter().filter(|p| mem(p)).collect();
    assert_eq!(found.len(), 1, "one entry of the plan: {}", d.log);
    assert_eq!((found[0].repeat, found[0].suite.as_str()), (3, "rep"));
    assert!(planned.iter().filter(|p| !mem(p)).all(|p| p.repeat == 1));
    let key = h.build().await;
    let only: Vec<PlannedCommand> = planned.iter().filter(|p| mem(p)).cloned().collect();
    let d = h.run_shard(&key, &only, None).await;
    assert_eq!(d.rows.len(), 1, "{}", d.log);
    let r = &d.rows[0];
    assert_eq!((r.status, r.runs), (CommandStatus::Ok, 3));
    assert_eq!(d.result.commands, d.rows);
    // One bad run out of three.
    let d = h.run_shard(&key, &only, Some("2")).await;
    let r = &d.rows[0];
    assert_eq!((r.status, r.runs), (CommandStatus::Fail, 3), "{}", d.log);
    assert_eq!(r.detail.as_deref(), Some("in 1 of 3 runs"));
}

const HARNESS_PY: &str = r#"
import sys
HOST_ARCH_ONLY = {"own.sh": "aarch64", "shared.sh": "x86_64"}
print("noise of a module that prints when it is loaded")
def main():
    print("/bin/vfstest\nhost:own.sh --deep\nhost:own.sh\nhost:shared.sh")
if __name__ == "__main__":
    main()
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_plan_marks_commands_of_the_other_architecture() {
    let mut h = Host::desk().await;
    // A harness that cannot be asked: said so, and nothing is guessed.
    let d = h.plan().await;
    assert!(d.log.contains("did not say which scripts"), "{}", d.log);
    assert!(d.result.planned.iter().all(|c| c.not_applicable.is_none()));

    let mut h = Host::new("desk", false, None, |c, _| {
        c.harness = "harness/runtests.py".into();
        c.harness_interpreter = "python3".into();
    })
    .await;
    let m = h.mirror();
    write(&m.join("harness/runtests.py"), HARNESS_PY, false);
    h.sha = commit(&m, "a harness in python");
    let d = h.plan().await;
    d.completed();
    let marks: Vec<(&str, Option<&str>)> = d
        .result
        .planned
        .iter()
        .map(|c| (c.name.as_str(), c.not_applicable.as_deref()))
        .filter(|(n, _)| !n.starts_with("noise"))
        .collect();
    assert_eq!(
        marks,
        [
            ("/bin/vfstest", None),
            ("host:own.sh --deep", Some("aarch64 only")),
            ("host:own.sh", Some("aarch64 only")),
            ("host:shared.sh", None),
        ],
        "{}",
        d.log
    );
    assert!(
        d.log.contains("2 of them not applicable to x86_64"),
        "{}",
        d.log
    );
}

/// The rule comes from the harness in the tree, by its own pattern.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_plan_marks_commands_that_the_harness_never_retries() {
    let mut h = Host::new("desk", false, None, |c, _| {
        c.harness = "harness/runtests.py".into();
        c.harness_interpreter = "python3".into();
    })
    .await;
    let m = h.mirror();
    let marked = |d: &Done| -> Vec<String> {
        let p = d.result.planned.iter().filter(|c| c.no_retry);
        p.map(|c| c.name.clone()).collect()
    };
    // An older commit does not have it, and that is nothing to report.
    write(&m.join("harness/runtests.py"), HARNESS_PY, false);
    h.sha = commit(&m, "no pattern");
    let d = h.plan().await;
    d.completed();
    assert!(marked(&d).is_empty());
    assert!(!d.log.contains("NO_RETRY"), "{}", d.log);

    let with =
        |line: &str| HARNESS_PY.replace("import sys\n", &format!("import re, sys\n{line}\n"));
    // The lookahead is Python's own: no other engine is asked.
    let line = r#"NO_RETRY = re.compile(r"/bin/(?=vfs)(vfstest|race)\b|host:own\.sh$")"#;
    write(&m.join("harness/runtests.py"), &with(line), false);
    h.sha = commit(&m, "a pattern");
    let d = h.plan().await;
    d.completed();
    assert_eq!(marked(&d), ["/bin/vfstest", "host:own.sh"], "{}", d.log);
    let said = "one failed attempt is the verdict of: /bin/vfstest, host:own.sh";
    assert!(d.log.contains(said), "{}", d.log);

    // Not understood: said so, and the other marks stay.
    write(&m.join("harness/runtests.py"), &with("NO_RETRY = 7"), false);
    h.sha = commit(&m, "a broken pattern");
    let d = h.plan().await;
    d.completed();
    assert!(marked(&d).is_empty());
    assert!(
        d.log.contains("NO_RETRY of the harness is not understood"),
        "{}",
        d.log
    );
    assert!(d.result.planned.iter().any(|c| c.not_applicable.is_some()));
}

/// The limits are looked up the way the harness does it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_plan_hands_over_the_time_limits_the_harness_declares() {
    let mut h = Host::new("desk", false, None, |c, _| {
        c.harness = "harness/runtests.py".into();
        c.harness_interpreter = "python3".into();
    })
    .await;
    let m = h.mirror();
    let limits = |d: &Done| -> Vec<(String, u64)> {
        let p = d.result.planned.iter();
        p.filter_map(|c| Some((c.name.clone(), c.limit_s?)))
            .collect()
    };
    write(&m.join("harness/runtests.py"), HARNESS_PY, false);
    h.sha = commit(&m, "no limits");
    let d = h.plan().await;
    d.completed();
    assert!(limits(&d).is_empty());
    assert!(!d.log.contains("TIMEOUTS"), "{}", d.log);

    let with = |line: &str| HARNESS_PY.replace("import sys\n", &format!("import sys\n{line}\n"));
    let line = "HOST_TIMEOUTS = {'own.sh': 6000, 'shared': 50}\n\
                GUEST_TIMEOUTS = {'/bin/vfs': 900, 'vfstest': 1000.5, 'shared.sh': 70}";
    write(&m.join("harness/runtests.py"), &with(line), false);
    h.sha = commit(&m, "limits");
    let d = h.plan().await;
    d.completed();
    let want = [
        ("/bin/vfstest", 1001),
        ("host:own.sh --deep", 6000),
        ("host:own.sh", 6000),
    ];
    assert_eq!(
        limits(&d),
        want.map(|(n, l)| (n.to_string(), l)),
        "{}",
        d.log
    );

    // Not understood: said so, and the other marks stay.
    let line = "HOST_TIMEOUTS = {'own.sh': 'long'}\nGUEST_TIMEOUTS = {'vfstest': 900}";
    write(&m.join("harness/runtests.py"), &with(line), false);
    h.sha = commit(&m, "broken limits");
    let d = h.plan().await;
    d.completed();
    assert_eq!(limits(&d), [("/bin/vfstest".to_string(), 900)]);
    let said = "note: HOST_TIMEOUTS of the harness is not understood";
    assert!(d.log.contains(said), "{}", d.log);
    assert!(d.result.planned.iter().any(|c| c.not_applicable.is_some()));
}

const INIT: &str = "userland/target/x86_64-unknown-none/release/init";

/// The real kernel-module tests copy the tree and rebuild it with
/// `KMOD_ONLY=1`, which reads the built tree's `init`. A shard tree is a
/// checkout plus the artifact: without the built-tree files in the artifact
/// they failed as if the commit were broken.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn variant_tests_get_the_built_tree_files_as_their_own_copy() {
    let mut h = Host::desk().await;
    let planned = h.plan().await.result.planned;
    assert!(planned
        .iter()
        .any(|c| c.name == "host:own.sh" && c.needs_cargo));
    let key = h.build().await;
    let id = h.id(&key, None);
    let cached = h.cache().files_dir(&id).join(INIT);
    assert_eq!(std::fs::read_to_string(&cached).unwrap(), "init x86_64\n");
    let rec = h.cache().lookup(&id).unwrap();
    assert!(
        rec.files
            .iter()
            .any(|f| f.path == INIT && f.sha256.len() == 64),
        "checked like the images"
    );
    for _ in 0..2 {
        // The test appends to the init of its tree, twice over: the cached
        // file stays what the build made, and still passes its check.
        let s = h.shard(&key, &planned);
        let d = h.run(s).await;
        d.completed();
        assert_eq!(
            d.status("host:own.sh"),
            Some(CommandStatus::Ok),
            "{}",
            d.log
        );
        assert_eq!(std::fs::read_to_string(&cached).unwrap(), "init x86_64\n");
    }
    assert_eq!(h.builds(), 1);
}

/// A script that finds the image older than the kernel refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_images_of_a_test_keep_the_order_of_their_times() {
    let mut h = Host::new("order", false, None, |c, base| {
        let times = base.join("times.log");
        c.env
            .insert("FAKE_TIMES".into(), times.to_str().unwrap().into());
    })
    .await;
    let planned = h.plan().await.result.planned;
    let key = h.build().await;
    let rec = h.cache().lookup(&h.id(&key, None)).unwrap();
    let place = |p: &str| {
        let f = rec.files.iter().find(|f| f.path == p).unwrap();
        f.written.unwrap()
    };
    // The list has the image first, the build made the kernel first.
    assert!(place("target/final-x86_64/kernel") < place("disk-x86_64.img"));
    let s = h.shard(&key, &planned[..1]);
    h.run(s).await.completed();
    assert_eq!(
        std::fs::read_to_string(h.base.join("times.log")).unwrap(),
        "kernel/main.rs\ntarget/final-x86_64/kernel\ndisk-x86_64.img\n"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_artifact_without_the_built_tree_files_is_built_again_never_tested() {
    let mut h = Host::desk().await;
    let planned = h.plan().await.result.planned;
    let key = h.build().await;
    let id = h.id(&key, None);
    // As stored before these files belonged to an artifact.
    let entry = h.cache().entry_dir(&id);
    let mut rec = h.cache().lookup(&id).unwrap();
    rec.files.retain(|f| f.path != INIT);
    std::fs::write(entry.join("record.json"), serde_json::to_vec(&rec).unwrap()).unwrap();
    std::fs::remove_file(h.cache().files_dir(&id).join(INIT)).unwrap();

    // The variant test does not run without them, and it is no test failure.
    let boots = h.boots();
    let s = h.shard(&key, &planned);
    let d = h.run(s).await;
    let (cause, detail) = d.infra();
    assert_eq!(cause, InfraCause::Other);
    assert!(
        detail.contains("lacks the built-tree file") && detail.contains(INIT),
        "{detail}"
    );
    assert!(d.rows.is_empty(), "no command got a verdict: {}", d.log);
    assert_eq!(h.boots(), boots, "nothing booted");
    // Commands that read no built tree still use the images.
    let plain: Vec<PlannedCommand> = planned.iter().filter(|c| !c.needs_cargo).cloned().collect();
    let s = h.shard(&key, &plain);
    h.run(s).await.completed();

    // The build does not call the incomplete artifact a hit.
    let mut b = h.spec(TaskKind::Build);
    b.key = Some(key.clone());
    let d = h.run(b).await;
    assert!(
        d.log.contains("lacks") && d.log.contains("building again"),
        "{}",
        d.log
    );
    assert_eq!(d.result.key.as_ref(), Some(&key), "the key does not move");
    assert_eq!(h.builds(), 2);
    let s = h.shard(&key, &planned);
    let d = h.run(s).await;
    d.completed();
    assert_eq!(
        d.status("host:own.sh"),
        Some(CommandStatus::Ok),
        "{}",
        d.log
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_build_that_leaves_no_built_tree_file_stores_nothing() {
    let mut h = Host::desk().await;
    let mut b = h.spec(TaskKind::Build);
    b.env.insert("FAKE_BUILD_FAULT".into(), "noinit".into());
    let d = h.run(b).await;
    assert!(
        d.log.contains("built-tree file") && d.log.contains("missing"),
        "{}",
        d.log
    );
    assert!(d.result.artifact.is_none());
}

/// A host where a from-scratch build is too slow keeps one build tree.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_build_tree_is_reset_to_the_commit_and_stays_warm() {
    let mut h = Host::new("desk", false, None, |c, base| {
        c.build_tree = Some(base.join("farm/keep/tree").to_str().unwrap().into());
    })
    .await;
    let kept = h.base.join("farm/keep/tree");
    let first = h.build().await;
    assert_eq!(git(&kept, &["rev-parse", "HEAD"]).trim(), h.sha);
    assert!(kept.join("target/final-x86_64/kernel").is_file());
    assert!(
        h.base.join("farm/keep/brush").exists(),
        "the siblings are linked beside the kept tree"
    );
    // What a build leaves behind: outputs (ignored files) stay for the
    // next build; a stray file and an edited source do not survive.
    write(&kept.join("target/warm-marker"), "objects\n", false);
    write(&kept.join("stray.txt"), "left over\n", false);
    write(
        &kept.join("kernel/main.rs"),
        "fn main() { edited }\n",
        false,
    );

    // The next commit.
    let mirror = h.mirror();
    write(
        &mirror.join("kernel/main.rs"),
        "fn main() { second }\n",
        false,
    );
    let second_sha = commit(&mirror, "second");
    h.sha = second_sha.clone();
    let second = h.build().await;
    assert_ne!(first, second);
    assert_eq!(git(&kept, &["rev-parse", "HEAD"]).trim(), second_sha);
    assert_eq!(
        std::fs::read_to_string(kept.join("kernel/main.rs")).unwrap(),
        "fn main() { second }\n"
    );
    assert!(!kept.join("stray.txt").exists());
    assert!(
        kept.join("target/warm-marker").is_file(),
        "the tree stays warm"
    );
    assert_eq!(git(&kept, &["status", "--porcelain"]).trim(), "");
    // The artifact is the second commit's: its image and its kernel tag.
    let rec = h.cache().lookup(&h.id(&second, None)).unwrap();
    assert_eq!(rec.kernel_tag.as_deref(), Some(&second_sha[..10]));
    let img = h
        .cache()
        .files_dir(&h.id(&second, None))
        .join("disk-x86_64.img");
    assert!(std::fs::read_to_string(img).unwrap().contains("second"));
    assert_eq!(h.builds(), 2);
    // Tests still run in a tree of their own, from the artifact.
    let planned = h.plan().await.result.planned;
    let s = h.shard(&second, &planned);
    h.run(s).await.completed();
}

/// Builds start from a copy of the last good tree of their architecture.
/// Needs a file system that can share blocks; elsewhere the builds start
/// from nothing, and that is all there is to see.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_build_starts_from_a_copy_of_the_last_good_tree() {
    let mut h = Host::new("desk", false, None, |c, base| {
        c.warm_builds = Some(base.join("farm/warm").to_str().unwrap().into());
        c.warm_wait_s = 1;
        c.warm_check_mask = vec![r"TIME=([0-9]{4})\x00".into()];
        c.warm_check_ignore = vec!["userland/*".into()];
        c.warm_check_keep = vec![
            "target/final-{arch}/kernel".into(),
            "target/not-made".into(),
        ];
    })
    .await;
    let base = h.base.join("farm/warm/x86_64/base-0/tree");
    let place = h.base.join("farm/warm/x86_64/place-0/tree");
    let b = h.spec(TaskKind::Build);
    let d = h.run(b).await;
    d.completed();
    assert!(d.log.contains("cold: no earlier build here"));
    assert!(d.log.contains("place x86_64-0"), "{}", d.log);
    assert!(base.join("target/final-x86_64/kernel").is_file());
    assert!(!place.exists());
    let clones = std::process::Command::new("cp")
        .args(["--reflink=always"])
        .arg(base.join("kernel/main.rs"))
        .arg(h.base.join("farm/probe"))
        .output()
        .is_ok_and(|o| o.status.success());
    // An output, a stray file, and a source nobody changes, all long ago.
    write(&base.join("target/warm-marker"), "objects\n", false);
    write(&base.join("stray.txt"), "left over\n", false);
    let same = base.join("ports/foo/build.sh");
    let long_ago = std::time::SystemTime::now() - Duration::from_secs(86_400);
    let f = std::fs::File::options().write(true).open(&same).unwrap();
    f.set_modified(long_ago).unwrap();
    drop(f);

    let next = |h: &mut Host, text: &str| {
        let m = h.mirror();
        write(&m.join("kernel/main.rs"), text, false);
        h.sha = commit(&m, text);
    };
    next(&mut h, "fn main() { second }\n");
    let b = h.spec(TaskKind::Build);
    let d = h.run(b).await;
    let second = d.result.key.clone().unwrap();
    // What `fleet job` shows.
    let how = d.result.how.clone().unwrap();
    if clones {
        assert!(how.starts_with("warm: copied "), "{how}");
        assert!(
            how.ends_with(", 1 files differ, 0 crates compiled"),
            "{how}"
        );
    } else {
        // The base is there and cannot be copied: that is told.
        assert!(how.starts_with("cold: the last tree could not"), "{how}");
        assert!(d.result.copy_failed.is_some());
    }
    // Once more: the images are here, no tree is made.
    let mut again = h.spec(TaskKind::Build);
    again.key = Some(second.clone());
    let d = h.run(again).await;
    assert_eq!(d.result.how.as_deref(), Some("cached"));
    assert!(!d.log.contains("tree at"), "{}", d.log);
    assert_eq!(git(&base, &["rev-parse", "HEAD"]).trim(), h.sha);
    let main = std::fs::read_to_string(base.join("kernel/main.rs")).unwrap();
    assert_eq!(main, "fn main() { second }\n");
    let rec = h.cache().lookup(&h.id(&second, None)).unwrap();
    assert_eq!(rec.kernel_tag.as_deref(), Some(&h.sha[..10]));
    assert!(!base.join("stray.txt").exists());
    let warm = base.join("target/warm-marker").exists();
    assert_eq!(warm, clones);
    if clones {
        // Unchanged files keep their times, or cargo builds everything.
        let t = std::fs::metadata(&same).unwrap().modified().unwrap();
        assert!(t < long_ago + Duration::from_secs(5), "written again");
    }

    // The daily comparison: both agree, then the warm one picks up an old
    // output. Nothing is stored, and the next copy is of the cold tree.
    if clones {
        next(&mut h, "fn main() { compared }\n");
        let mut c = h.spec(TaskKind::Build);
        c.env.insert("FLEET_BUILD_COMPARE".into(), "1".into());
        let d = h.run(c.clone()).await;
        d.completed();
        let how = d.result.how.clone().unwrap();
        assert!(how.starts_with("warm and cold agree on "), "{how}");
        assert!(d.result.artifact.is_none());
        assert!(base.join("target/warm-marker").exists(), "the base stays");
        write(&base.join("target/stale"), "old\n", false);
        c.id = "j-1.t900".into();
        let d = h.run(c.clone()).await;
        assert_eq!(d.result.rc, Some(98), "{}", d.log);
        let how = d.result.how.clone().unwrap();
        assert!(
            how.contains("differ in 1 files: target/final-x86_64/kernel"),
            "{how}"
        );
        assert!(!base.join("target/stale").exists());
        // Both kernels are kept, to see what differs.
        let kept = h.base.join("farm/warm/differ").join(&h.sha);
        let read = |side: &str| std::fs::read(kept.join(side).join("target/final-x86_64/kernel"));
        assert_ne!(read("warm").unwrap(), read("cold").unwrap(), "{}", d.log);
        assert!(d.log.contains("kept both: "), "{}", d.log);
        assert!(!kept.join("warm/target/not-made").exists());

        // A kernel, and the image's list with its checksum. Only the time in
        // it may differ: `warm_check_mask`.
        c.env.insert("FAKE_LISTED".into(), "1".into());
        let both = "differ in 2 files: /boot/kernel, target/final-x86_64/kernel";
        let cases = [
            ("tag", "1111", "warm and cold agree on "),
            ("tag", "11111", both),
            ("tag", "", both),
            ("stale", "old", both),
            // The image has another kernel than the build made.
            ("oldimage", "old kernel", "differ in 1 files: /boot/kernel"),
        ];
        for (i, (file, text, want)) in cases.into_iter().enumerate() {
            write(&base.join("target").join(file), text, false);
            c.id = format!("j-1.t90{}", i + 1).into();
            let d = h.run(c.clone()).await;
            let how = d.result.how.clone().unwrap();
            assert!(how.contains(want), "{file} {text}: {how}");
            let rc = if i == 0 { 0 } else { 98 };
            assert_eq!(d.result.rc, Some(rc), "{}", d.log);
            let init = "ignored: userland/target/x86_64-unknown-none/release/init is equal";
            assert!(d.log.contains(init), "{}", d.log);
        }
        write(&base.join("target/warm-marker"), "objects\n", false);
    }

    // Another variant: the same place, so it can start from the plain tree,
    // and nothing finished in that tree passes for the variant's.
    if clones {
        for old in ["old.img", "initrd-old.cpio", "target/final-aarch64/kernel"] {
            write(&base.join(old), "the plain build's\n", false);
        }
        let mut v = h.spec(TaskKind::Build);
        v.env.insert("LEANDROS_KCONFIG".into(), "kvm".into());
        v.env.insert("FLEET_MAIN".into(), "1".into());
        next(&mut h, "fn main() { variant }\n");
        v.sha = h.sha.as_str().into();
        let d = h.run(v).await;
        d.completed();
        let how = d.result.how.clone().unwrap();
        assert!(how.contains(" (plain) in "), "{how}");
        assert!(d.log.contains("place x86_64-0"), "{}", d.log);
        // Main's, so it is the base now, for plain builds too.
        assert_eq!(git(&base, &["rev-parse", "HEAD"]).trim(), h.sha);
        assert!(base.join("target/warm-marker").exists());
        for old in ["old.img", "initrd-old.cpio", "target/final-aarch64/kernel"] {
            assert!(!base.join(old).exists(), "{old}");
        }
        assert!(base.join("target/final-x86_64/kernel").exists());
        next(&mut h, "fn main() { plain again }\n");
        let b = h.spec(TaskKind::Build);
        let d = h.run(b).await;
        let how = d.result.how.clone().unwrap();
        assert!(how.contains(" (kvm) in "), "{how}");
        std::fs::remove_dir_all(h.base.join("farm/warm/x86_64/base-0")).unwrap();
        next(&mut h, "fn main() { lane }\n");
        h.build().await;
        write(&base.join("target/warm-marker"), "objects\n", false);
    }

    // Somebody else is at work there and takes too long.
    next(&mut h, "fn main() { busy }\n");
    let warm_dir = h.base.join("farm/warm");
    let busy = fleet_worker::warm::Place::take(&warm_dir, "x86_64", "", 1).unwrap();
    assert!(busy.is_some());
    let b = h.spec(TaskKind::Build);
    let d = h.run(b).await;
    d.completed();
    assert!(d.log.contains("waiting for it"), "{}", d.log);
    assert!(d.log.contains("worktree at"), "in its own workspace");
    let how = d.result.how.clone().unwrap();
    assert!(how.starts_with("cold: all places for warm"), "{how}");
    assert!(d.result.copy_failed.is_none());
    drop(busy);

    // A build that fails is tried from nothing, and spoils no base.
    next(&mut h, "fn main() { third }\n");
    let mut bad = h.spec(TaskKind::Build);
    bad.env.insert("FAKE_BUILD_FAULT".into(), "fail".into());
    let before = h.builds();
    let d = h.run(bad).await;
    assert_ne!(d.result.rc, Some(0));
    assert_eq!(h.builds() - before, 1 + usize::from(clones), "{}", d.log);
    assert_eq!(d.log.contains("once more from nothing"), clones);
    let how = d.result.how.clone().unwrap();
    assert_eq!(how.starts_with("cold: built twice"), clones, "{how}");
    assert_eq!(base.join("target/warm-marker").exists(), clones);
    assert!(!place.exists());

    // A base that is broken costs a build from nothing, not the verdict.
    std::fs::write(base.join(".git/HEAD"), "nonsense").unwrap();
    h.build().await;
    assert_eq!(git(&base, &["rev-parse", "HEAD"]).trim(), h.sha);
    assert!(!base.join("target/warm-marker").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_corrupt_image_or_a_board_image_never_boots() {
    let mut h = Host::desk().await;
    let planned = h.plan().await.result.planned;
    let key = h.build().await;
    let cache = h.cache();
    let id = h.id(&key, None);

    // An rpi5 board artifact is refused for a QEMU shard.
    let mut s = h.shard(&key, &planned);
    s.board = Some("rpi5".into());
    let d = h.run(s).await;
    let (cause, detail) = d.infra();
    assert_eq!(cause, InfraCause::ImageMismatch);
    assert!(detail.contains("rpi5"), "{detail}");

    // One flipped byte in an image: mismatch, before any boot.
    let img = cache.files_dir(&id).join("disk-x86_64.img");
    let mut data = std::fs::read(&img).unwrap();
    data[0] ^= 1;
    std::fs::write(&img, &data).unwrap();
    let s = h.shard(&key, &planned);
    let d = h.run(s).await;
    let (cause, detail) = d.infra();
    assert_eq!(cause, InfraCause::ImageMismatch);
    assert!(detail.contains("disk-x86_64.img"), "{detail}");
    assert!(d.rows.is_empty());
    assert_eq!(h.boots(), 0, "nothing booted");

    // Only the board artifact of the key is on the host: still refused.
    let from = cache.entry_dir(&id);
    let to = cache.entry_dir(&h.id(&key, Some("rpi5")));
    std::fs::create_dir_all(to.parent().unwrap()).unwrap();
    std::fs::rename(&from, &to).unwrap();
    let s = h.shard(&key, &planned);
    let d = h.run(s).await;
    let (cause, detail) = d.infra();
    assert_eq!(cause, InfraCause::ImageMismatch);
    assert!(detail.contains("board artifact"), "{detail}");
    assert_eq!(h.boots(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn infra_failures_are_told_apart_from_test_failures() {
    let mut h = Host::desk().await;
    let planned: Vec<PlannedCommand> = h
        .plan()
        .await
        .result
        .planned
        .into_iter()
        .filter(|c| !c.self_boots)
        .collect();
    let key = h.build().await;
    for (fault, want) in [
        ("crash", InfraCause::HarnessCrash),
        ("enospc", InfraCause::Enospc),
        ("noqemu", InfraCause::QemuMissing),
        ("qemucrash", InfraCause::QemuCrashedEarly),
        ("noboot", InfraCause::GuestNeverBooted),
        ("hostkey", InfraCause::HostKeyChanged),
        ("boots2", InfraCause::HarnessCrash),
    ] {
        let mut s = h.shard(&key, &planned);
        s.env.insert("FAKE_FAULT".into(), fault.into());
        let d = h.run(s).await;
        let (cause, detail) = d.infra();
        assert_eq!(cause, want, "{fault}: {detail}\n{}", d.log);
        if fault == "boots2" {
            assert!(detail.contains("boot count inconsistent"), "{detail}");
        } else {
            assert!(d.rows.is_empty(), "{fault}: no command ran");
        }
    }
    // A harness that cannot be started at all.
    let mut bad = Host::new("desk2", false, None, |c, _| {
        c.harness_interpreter = "no-such-interpreter".into()
    })
    .await;
    let s = bad.spec(TaskKind::Plan);
    assert_eq!(bad.run(s).await.infra().0, InfraCause::HarnessCrash);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn harness_faults_never_read_as_a_pass() {
    let mut h = Host::desk().await;
    let planned: Vec<PlannedCommand> = h
        .plan()
        .await
        .result
        .planned
        .into_iter()
        .filter(|c| !c.self_boots)
        .collect();
    let key = h.build().await;

    // A dropped command: its row is missing, the others are there.
    let mut s = h.shard(&key, &planned);
    s.env
        .insert("FAKE_DROP".into(), "/bin/nettest --quick".into());
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.rows.len(), 2);
    assert_eq!(d.status("/bin/nettest --quick"), None);

    // Missing final lines: the shard is not complete.
    let mut s = h.shard(&key, &planned);
    s.env.insert("FAKE_FAULT".into(), "nofinal".into());
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.rows.len(), 3);
    assert!(!d.result.final_lines_seen, "{}", d.log);
    assert_eq!(d.result.boots_seen, None);

    // A guard line fails the run under its own name.
    let mut s = h.shard(&key, &planned);
    s.env.insert("FAKE_FAULT".into(), "guard".into());
    let d = h.run(s).await;
    d.completed();
    assert_eq!(
        d.status("sig_kick guard"),
        Some(CommandStatus::Fail),
        "{}",
        d.log
    );

    // FAIL overall with every command ok: an explicit failing row.
    let mut s = h.shard(&key, &planned);
    s.env.insert("FAKE_FAULT".into(), "overallfail".into());
    let d = h.run(s).await;
    d.completed();
    assert_eq!(
        d.status("fleet:overall[regress]"),
        Some(CommandStatus::Fail),
        "{}",
        d.log
    );
    assert!(d.result.final_lines_seen);

    // A command that is not in the suite at this commit is reported as
    // not run, not skipped over.
    let mut cmds = planned.clone();
    cmds.push(PlannedCommand {
        name: "/bin/gone".into(),
        suite: "regress".into(),
        boot_group: "regress".into(),
        self_boots: false,
        needs_cargo: false,
        not_applicable: None,
        repeat: 1,
        no_retry: false,
        limit_s: None,
    });
    let s = h.shard(&key, &cmds);
    let d = h.run(s).await;
    d.completed();
    assert_eq!(
        d.status("/bin/gone"),
        Some(CommandStatus::NotRun),
        "{}",
        d.log
    );
    assert_eq!(d.rows.len(), 4);

    // A command over its time limit: a timeout row, the rest unreported.
    let mut s = h.shard(&key, &planned);
    s.env
        .insert("FAKE_HANG".into(), "/bin/nettest --quick".into());
    s.command_timeouts.insert("/bin/nettest --quick".into(), 1);
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.status("/bin/vfstest"), Some(CommandStatus::Ok));
    assert_eq!(
        d.status("/bin/nettest --quick"),
        Some(CommandStatus::Timeout),
        "{}",
        d.log
    );
    assert_eq!(d.status("host:shared.sh"), None);
    assert!(!d.result.final_lines_seen);
    let why = |d: &Done| {
        let mut rows = d.result.commands.iter();
        let r = rows.find(|r| r.name == "/bin/nettest --quick").unwrap();
        r.detail.clone().unwrap_or_default()
    };
    assert_eq!(why(&d), "ran into its time limit of 1 s");

    // The limit of the whole task: the runner is stopped too, and still the
    // command it was at is named.
    let mut s = h.shard(&key, &planned);
    s.env
        .insert("FAKE_HANG".into(), "/bin/nettest --quick".into());
    s.timeout_s = 8;
    s.command_timeouts.insert("/bin/nettest --quick".into(), 60);
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.result.rc, None, "{}", d.log);
    let names: Vec<&str> = d.result.commands.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(names, ["/bin/vfstest", "/bin/nettest --quick"], "{}", d.log);
    assert_eq!(d.result.commands[1].status, CommandStatus::Timeout);
    assert_eq!(why(&d), "ran into its time limit of 8 s");
    assert!(!d.result.final_lines_seen);
}

// ---- artifact transfer

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pi_fetches_what_a_builder_uploaded_and_resumes_a_broken_transfer() {
    let store = test_store();
    let mut desk = Host::new("desk", false, Some(&store), |_, _| {}).await;
    let planned = desk.plan().await.result.planned;
    // The first PUT of the build's upload breaks after 10 bytes.
    store.mem.cut_after.lock().unwrap().push(10);
    let mut s = desk.spec(TaskKind::Build);
    s.upload = true;
    let d = desk.run(s).await;
    d.completed();
    let rec = d.result.artifact.clone().unwrap();
    let key = rec.key.clone();
    let id = desk.id(&key, None);
    assert!(d.log.contains("resuming at byte 10"), "{}", d.log);
    assert_eq!(store.mem.get_record(&id).unwrap(), Some(rec.clone()));
    for f in &rec.files {
        let up = store.mem.file(&id, &f.path).unwrap();
        assert_eq!(
            fleet_worker::buildkey::sha256_hex(&up),
            f.sha256,
            "{}",
            f.path
        );
    }

    // A host that does not receive images refuses the fetch (policy 4.3).
    let mut s = desk.spec(TaskKind::FetchArtifact);
    s.key = Some(key.clone());
    let d = desk.run(s).await;
    let (cause, detail) = d.infra();
    assert_eq!(cause, InfraCause::PathRefused);
    assert!(
        detail.contains("image-policy") && detail.contains("4.3"),
        "{detail}"
    );

    // The Pi: same commit in its mirror, nothing built there.
    let mut pi = Host::new("pi", true, Some(&store), |_, _| {}).await;
    pi.sha = desk.sha.clone();
    let m = pi.mirror();
    git(
        &m,
        &["fetch", "-q", desk.mirror().to_str().unwrap(), "main"],
    );
    assert_eq!(pi.builds(), 0);
    // The first GET breaks after 7 bytes.
    store.mem.calls.lock().unwrap().clear();
    store.mem.cut_after.lock().unwrap().push(7);
    let mut s = pi.spec(TaskKind::FetchArtifact);
    s.key = Some(key.clone());
    let d = pi.run(s).await;
    d.completed();
    assert_eq!(d.result.artifact, Some(rec.clone()), "{}", d.log);
    assert!(d.log.contains("resuming at byte 7"), "{}", d.log);
    let gets: Vec<u64> = store
        .mem
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.0 == "get")
        .map(|c| c.2)
        .collect();
    assert_eq!(
        &gets[..2],
        &[0, 7],
        "the second GET starts where the first one broke"
    );
    let cache = pi.cache();
    let pid = pi.id(&key, None);
    assert!(cache.entry_dir(&pid).join(".complete").is_file());
    cache.verify(&pid, &cache.lookup(&pid).unwrap()).unwrap();
    assert_eq!(cache.lookup(&pid).unwrap().built_on.as_str(), "desk");
    // The fetched image is what the Pi tests.
    let s = pi.shard(&key, &planned[..2]);
    let d = pi.run(s).await;
    d.completed();
    assert_eq!(d.rows.len(), 2);
    assert!(d
        .rows
        .iter()
        .all(|r| r.status == CommandStatus::Ok && r.ran_host.as_str() == "pi"));
    assert_eq!(pi.builds(), 0);
    // Fetching again transfers nothing.
    store.mem.calls.lock().unwrap().clear();
    let mut s = pi.spec(TaskKind::FetchArtifact);
    s.key = Some(key.clone());
    pi.run(s).await.completed();
    assert!(store.mem.calls.lock().unwrap().is_empty());

    // A file that arrives damaged is a mismatch, and nothing is stored.
    let mut other = Host::new("pi2", true, Some(&store), |_, _| {}).await;
    let mut bad = store.mem.file(&id, "disk-x86_64.img").unwrap();
    bad[0] ^= 1;
    store
        .mem
        .files
        .lock()
        .unwrap()
        .insert((id.clone(), "disk-x86_64.img".into()), bad);
    let mut s = other.spec(TaskKind::FetchArtifact);
    s.sha = Sha::new(desk.sha.clone());
    s.key = Some(key.clone());
    let d = other.run(s).await;
    assert_eq!(d.infra().0, InfraCause::ImageMismatch, "{}", d.log);
    assert!(other.cache().lookup(&other.id(&key, None)).is_none());

    // The manifest task sends the file list only, never an image.
    store.mem.calls.lock().unwrap().clear();
    store.mem.files.lock().unwrap().clear();
    let mut s = desk.spec(TaskKind::Manifest);
    s.key = Some(key.clone());
    let d = desk.run(s).await;
    d.completed();
    let man = d.result.artifact.unwrap();
    assert_eq!(man.kind, ArtifactKind::Manifest);
    assert_eq!(man.files.len(), 1);
    let sent: Vec<String> = store
        .mem
        .files
        .lock()
        .unwrap()
        .keys()
        .map(|k| k.1.clone())
        .collect();
    assert_eq!(sent, vec!["disk-x86_64.img.files".to_string()]);
}

// ---- garbage collection

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn low_disk_collects_the_cache_but_not_pinned_keys() {
    let mut h = Host::desk().await;
    let k1 = h.build().await;
    let m = h.mirror();
    write(&m.join("kernel/main.rs"), "fn main() { /* 2 */ }\n", false);
    h.sha = commit(&m, "second");
    let k2 = h.build().await;
    assert_ne!(k1, k2);
    let cache = h.cache();
    assert!(cache.lookup(&h.id(&k1, None)).is_some());
    // File times move in steps of some milliseconds: used at the same time,
    // neither would be the older one.
    std::thread::sleep(Duration::from_millis(50));
    assert!(cache.lookup(&h.id(&k2, None)).is_some());

    let held = |c: &Cache| {
        let mut k: Vec<BuildKey> = c.held().unwrap().into_iter().map(|h| h.key).collect();
        k.sort();
        k
    };
    let mut both = vec![k1.clone(), k2.clone()];
    both.sort();
    assert_eq!(held(&cache), both);

    // Room for the next task: the older set goes, however much is asked for;
    // the one used last stays as the base of the next transfer.
    {
        let hooks = RunnerHooks::new(
            h.cfg.clone(),
            PathBuf::from(EXE),
            "desk",
            h.state.clone(),
            None,
        );
        let guard = FsGuard::new(&[h.farm.to_str().unwrap()], &[]);
        hooks.gc(&guard, &[], CacheNeed::Room(1));
        assert!(cache.lookup(&h.id(&k1, None)).is_none(), "the oldest goes");
        assert_eq!(held(&cache), [k2.clone()], "and the server hears of it");
        hooks.gc(&guard, &[], CacheNeed::Room(u64::MAX));
        assert!(cache.lookup(&h.id(&k2, None)).is_some());
        // Back as it was.
        let sha = std::mem::replace(&mut h.sha, git(&m, &["rev-parse", "HEAD~1"]));
        assert_eq!(h.build().await, k1);
        h.sha = sha;
    }

    // The hooks' low-disk pass with a target of nothing: everything goes
    // except the key a held task names.
    let mut cfg = h.cfg.clone();
    cfg.artifact_cache_lowdisk_gb = Some(0);
    let hooks = RunnerHooks::new(cfg, PathBuf::from(EXE), "desk", h.state.clone(), None);
    let guard = FsGuard::new(&[h.farm.to_str().unwrap()], &[]);
    hooks.gc(&guard, std::slice::from_ref(&k2), CacheNeed::LowDisk);
    assert!(
        cache.lookup(&h.id(&k1, None)).is_none(),
        "unpinned key evicted"
    );
    assert!(cache.lookup(&h.id(&k2, None)).is_some(), "pinned key kept");
    // The routine pass stays within the size limit and removes nothing here.
    hooks.gc(&guard, &[], CacheNeed::Limit);
    assert!(cache.lookup(&h.id(&k2, None)).is_some());
    // A guard that does not cover the cache deletes nothing.
    let elsewhere = FsGuard::new(&[h.base.join("state").to_str().unwrap()], &[]);
    hooks.gc(&elsewhere, &[], CacheNeed::LowDisk);
    assert!(cache.lookup(&h.id(&k2, None)).is_some());
    // Outside the cache nothing was touched.
    assert!(h.mirror().join("kernel/main.rs").is_file());
    assert!(h.base.join("siblings/brush/src/lib.rs").is_file());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kinds_without_a_runner_still_need_an_argv() {
    let mut h = Host::desk().await;
    let s = h.spec(TaskKind::DeviceStep);
    let id = s.id.clone();
    h.offer(s).await;
    loop {
        match tokio::time::timeout(WAIT, h.peer.rx.recv())
            .await
            .unwrap()
            .unwrap()
        {
            WorkerMsg::TaskRefused { task, reason, .. } => {
                assert_eq!(task, id);
                assert!(reason.contains("empty argv"), "{reason}");
                break;
            }
            WorkerMsg::Heartbeat { .. } => {}
            other => panic!("expected a refusal, got {other:?}"),
        }
    }
    // A task with an argv runs as before, whatever its kind.
    let mut s = h.spec(TaskKind::Build);
    s.argv = vec!["true".into()];
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.result.rc, Some(0));
    assert!(d.result.key.is_none() && d.result.artifact.is_none());
}

// ---- compile checks and board images

/// A host set up for the Pi 5 check, with a `cargo` that writes down what
/// it is asked.
async fn pi_builder() -> Host {
    Host::new("desk", false, None, |c, base| {
        let bin = base.join("bin");
        write(
            &bin.join("cargo"),
            "#!/bin/sh\necho \"$* :: $RUSTFLAGS\" >> \"$CARGO_LOG\"\n",
            true,
        );
        let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
        c.env.insert("PATH".into(), path);
        c.env.insert(
            "CARGO_LOG".into(),
            base.join("cargo.log").display().to_string(),
        );
        c.checks.insert(
            "rpi5".into(),
            CheckCfg {
                tree: base.join("farm/check/tree").display().to_string(),
                ..Default::default()
            },
        );
        c.boards.insert("rpi5".into(), Default::default());
    })
    .await
}

impl Host {
    fn check(&mut self, base: Option<&str>) -> TaskSpec {
        let mut s = self.spec(TaskKind::Check);
        s.env.insert(ENV_CHECK.into(), "rpi5".into());
        if let Some(b) = base {
            s.env.insert(ENV_BASE.into(), b.into());
        }
        s
    }

    fn change(&mut self, file: &str, text: &str) {
        let m = self.mirror();
        write(&m.join(file), text, false);
        self.sha = commit(&m, file);
    }

    fn board(&mut self, fault: &str) -> TaskSpec {
        let mut s = self.spec(TaskKind::Build);
        s.board = Some("rpi5".into());
        s.env.insert("FAKE_BUILD_FAULT".into(), fault.into());
        s
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_check_runs_in_a_warm_tree_and_names_the_first_error() {
    let mut h = pi_builder().await;
    let first = h.sha.clone();
    let s = h.check(None);
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.result.rc, Some(0), "{}", d.log);
    assert!(d.log.contains("step=check warm=1"), "{}", d.log);
    // The kernel variants, with the features Kconfig gives.
    let calls = std::fs::read_to_string(h.base.join("cargo.log")).unwrap();
    let calls: Vec<&str> = calls.lines().collect();
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert!(calls
        .iter()
        .all(|c| c.starts_with("check -p kernel --features drv-x")));
    assert!(calls[2].contains("target/check-aarch64-modules"));
    assert!(calls[2].ends_with("linkers/aarch64.ld"));
    let tree = h.base.join("farm/check/tree");
    let conf = tree.join("target/kconfig-check-aarch64-modules/.config");
    let conf = std::fs::read_to_string(conf).unwrap();
    assert!(conf.contains("CONFIG_B=y") && conf.contains("CONFIG_NVME=m"));

    // The next commit is broken: a verdict, with the first error in the
    // last line. The tree is the same one, still warm.
    h.change("kernel/main.rs", "broken\n");
    let s = h.check(Some(&first));
    let d = h.run(s).await;
    d.completed();
    assert_eq!(d.result.rc, Some(1), "{}", d.log);
    assert!(d.log.contains("warm=2"), "{}", d.log);
    let last = d.log.lines().rfind(|l| !l.is_empty()).unwrap();
    assert!(
        last.contains("check rpi5 FAILED: error[E0425]: cannot find value --> kernel/main.rs:1:1"),
        "{last}"
    );

    // A lane on a broken main: nobody's fault here.
    let broken = h.sha.clone();
    h.change("README.md", "more\n");
    let s = h.check(Some(&broken));
    let d = h.run(s).await;
    let (_, detail) = d.infra();
    assert!(detail.contains("fails on the base"), "{detail}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pi_image_is_checked_before_it_counts_as_built() {
    let mut h = pi_builder().await;
    let base = h.sha.clone();
    for (fault, want) in [
        ("noboard", "has no CONFIG_BOARD_RPI5=y"),
        ("stalepi", "does not carry the tag fleet-rpi5-"),
        (
            "nodrirc",
            "MISSING /usr/share/drirc.d/00-mesa-defaults.conf",
        ),
    ] {
        let s = h.board(fault);
        let d = h.run(s).await;
        d.completed();
        assert_eq!(d.result.rc, Some(96), "{fault}: {}", d.log);
        assert!(d.log.contains(want), "{fault}: {}", d.log);
        assert!(d.result.artifact.is_none());
    }
    // The Vulkan driver is the host's: a batch that packs images differently
    // must bring it, any other one only warns.
    h.change("ports/mesa/README.md", "packaging\n");
    let mut s = h.board("nov3dv");
    s.env.insert(ENV_BASE.into(), base.clone());
    let d = h.run(s).await;
    assert_eq!(d.result.rc, Some(96), "{}", d.log);
    assert!(d.log.contains("libvulkan_broadcom.so"), "{}", d.log);
    let base = h.sha.clone();
    h.change("docs/x.md", "text\n");
    let mut s = h.board("nov3dv");
    s.env.insert(ENV_BASE.into(), base);
    let d = h.run(s).await;
    assert_eq!(d.result.rc, Some(0), "{}", d.log);
    assert!(d.log.contains("WARNING"), "{}", d.log);
    let rec = d.result.artifact.unwrap();
    assert_eq!(rec.board.as_deref(), Some("rpi5"));
    assert_eq!(rec.kernel_tag, Some(format!("fleet-rpi5-{}", &h.sha[..10])));
    assert!(rec
        .files
        .iter()
        .any(|f| f.path == "target/final-x86_64/kernel-direct.bin"));

    // The host holds the board image of the key and nothing else.
    let planned = h.plan().await.result.planned;
    let s = h.shard(&rec.key, &planned);
    let d = h.run(s).await;
    assert_eq!(d.infra().0, InfraCause::ImageMismatch);
    assert_eq!(h.boots(), 0);
}

#[test]
fn a_worker_reports_the_checks_and_boards_of_its_config() {
    let mut c = RunnerConfig::new("/m", "/c", "h");
    c.boards.insert("rpi5".into(), Default::default());
    c.checks.insert("rpi5".into(), CheckCfg::default());
    let hooks = RunnerHooks::new(c, PathBuf::from(EXE), "desk", "/s".into(), None);
    assert_eq!(hooks.capabilities(), ["board:rpi5", "check:rpi5"]);
    let mut c = RunnerConfig::new("/m", "/c", "h");
    c.perf = Some(Default::default());
    let hooks = RunnerHooks::new(c, PathBuf::from(EXE), "desk", "/s".into(), None);
    assert_eq!(hooks.capabilities(), ["perf", "perf-cmdline"]);
}

// ---- speed tests

/// A host that measures, with commands that write down what they do.
async fn perf_host() -> Host {
    Host::new("perf1", false, None, |c, base| {
        let log = |w: &str| {
            let to = base.join("controls.log");
            vec![
                "sh".into(),
                "-c".into(),
                format!("echo {w} >> {}", to.display()),
            ]
        };
        c.perf = Some(fleet_worker::tasks::PerfHostCfg {
            start: log("on"),
            stop: log("off"),
            settle_s: 0,
            boot_limit_s: 20,
        });
    })
    .await
}

fn controls(h: &Host) -> String {
    std::fs::read_to_string(h.base.join("controls.log")).unwrap_or_default()
}

/// Builds the base and a commit, each with its speed, and asks to compare
/// them.
async fn perf_task(h: &mut Host, base: &str, commit_: &str) -> TaskSpec {
    let mut sides = Vec::new();
    for speed in [base, commit_] {
        let m = h.mirror();
        write(
            &m.join("kernel/main.rs"),
            &format!("// speed {speed}\n"),
            false,
        );
        h.sha = commit(&m, speed);
        let key = h.build().await;
        sides.push(PerfSide {
            sha: Sha::new(h.sha.clone()),
            key,
        });
    }
    let mut s = h.spec(TaskKind::PerfRun);
    let b = sides.pop().unwrap();
    s.key = Some(b.key.clone());
    s.perf = Some(PerfTask {
        a: sides.pop().unwrap(),
        b,
        spec: PerfSpec {
            base: Sha::new(""),
            command: "/bin/bench all".into(),
            pairs: 6,
            control_pairs: 3,
            timeout_s: None,
            lines: None,
            base_cmdline: None,
            commit_cmdline: None,
        },
        limit: 0.02,
    });
    s
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_speed_test_boots_pairs_and_puts_the_machine_back() {
    let mut h = perf_host().await;
    let mut s = perf_task(&mut h, "1000", "1100").await;
    // The second boot of pair 3 fails once.
    s.env.insert("FAKE_BAD_TAG".into(), "-p3b".into());
    let d = h.run(s).await;
    d.completed();
    let p = d.result.perf.clone().expect("samples");
    assert_eq!((p.stopped.as_deref(), p.built_on.as_str()), (None, "perf1"));
    let good: Vec<&PerfBoot> = p.boots.iter().filter(|b| b.dropped.is_none()).collect();
    assert_eq!(good.len(), 2 * (3 + 6), "{}", d.log);
    // The failed boot, and its partner if that had run.
    assert!((19..=20).contains(&p.boots.len()), "{}", d.log);
    let bad = |b: &&PerfBoot| b.dropped.is_some();
    assert!(p.boots.iter().filter(bad).all(|b| b.pair == 3));
    // Every other pair the other way round.
    let order: Vec<bool> = good.iter().take(6).map(|b| b.second).collect();
    assert_eq!(order, [false, true, true, false, false, true]);
    let rows = fleet_perf::judge(&p.boots, 0.02);
    let of = |m: &str| rows.iter().find(|r| r.metric == m).unwrap().clone();
    assert_eq!(of("BENCH op_ns").verdict, PerfVerdict::Fail);
    assert!((of("BENCH op_ns").ratio - 1.1).abs() < 1e-9);
    // It grows from boot to boot: the control says that it means nothing.
    assert_eq!(of("BENCH noise_ns").verdict, PerfVerdict::Inconclusive);
    // Each boot had fresh images.
    let log = std::fs::read_to_string(h.base.join("boots.log")).unwrap();
    assert!(!log.contains("used"), "{log}");
    assert_eq!(controls(&h), "on\noff\n");
    assert!(!h.state.join("perf-controls.json").exists());
    assert!(d.rows.is_empty(), "no test results: {:?}", d.rows);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_side_of_a_speed_test_boots_with_its_own_command_line() {
    let mut h = perf_host().await;
    let mut s = perf_task(&mut h, "1000", "1100").await;
    let p = s.perf.as_mut().unwrap();
    p.spec.base_cmdline = Some("opt=off".into());
    p.spec.commit_cmdline = Some("opt=on".into());
    let d = h.run(s).await;
    d.completed();
    let log = std::fs::read_to_string(h.base.join("boots.log.cmd")).unwrap();
    let of = |c: &str| log.lines().filter(|l| l.ends_with(c)).count();
    // The control boots the base twice per pair, the comparison once each.
    assert_eq!(of(" opt=off"), 2 * 3 + 6, "{log}");
    assert_eq!(of(" opt=on"), 6, "{log}");
    assert_eq!(of(" -"), 0, "{log}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_speed_test_that_is_stopped_leaves_no_changed_settings() {
    let mut h = perf_host().await;
    let mut s = perf_task(&mut h, "1000", "1001").await;
    s.env.insert("FAKE_FAULT".into(), "hangperf".into());
    let id = s.id.clone();
    h.offer(s).await;
    let marker = h.state.join("perf-controls.json");
    eventually("it measures", || controls(&h) == "on\n").await;
    let cancel = ServerMsg::Cancel {
        task: id.clone(),
        reason: "test".into(),
    };
    h.peer.tx.send(cancel).await.unwrap();
    let d = h.finish(&id).await;
    assert_eq!(d.result.outcome, TaskOutcome::Cancelled);
    eventually("the worker puts them back", || controls(&h) == "on\noff\n").await;
    eventually("and forgets them", || !marker.exists()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_speed_test_that_cannot_answer_says_so_early() {
    let mut h = perf_host().await;
    // A command without numbers.
    let s = perf_task(&mut h, "x", "y").await;
    let d = h.run(s).await;
    assert!(d.infra().1.contains("printed no line"), "{}", d.log);
    assert!(
        d.infra().1.contains("`fleet perf --lines <RE>`"),
        "{}",
        d.log
    );
    assert_eq!(controls(&h), "on\noff\n");
    // Images that are gone.
    let mut s = perf_task(&mut h, "10", "11").await;
    s.perf.as_mut().unwrap().a.key = BuildKey::new("ab".repeat(32));
    let d = h.run(s).await;
    assert_eq!(d.infra().0, InfraCause::ImageMismatch);
    assert_eq!(controls(&h), "on\noff\n", "nothing was changed for it");
    // A build for a speed test only has a key of its own.
    let mut b = h.spec(TaskKind::Build);
    let plain = h.build().await;
    b.env.insert(ENV_KEY_SALT.into(), "perf1".into());
    b.key = Some(fleet_perf::salted(&plain, "perf1"));
    let d = h.run(b).await;
    assert_eq!(d.result.rc, Some(0), "{}", d.log);
    assert_ne!(d.result.key.unwrap(), plain);
    let mut p = h.spec(TaskKind::Plan);
    p.env.insert(ENV_KEY_ONLY.into(), "1".into());
    let d = h.run(p).await;
    assert_eq!((d.result.key, d.result.planned.len()), (Some(plain), 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_command_that_fails_says_that_the_setup_is_wrong() {
    let mut h = Host::new("perf2", false, None, |c, _| {
        c.perf = Some(fleet_worker::tasks::PerfHostCfg {
            start: vec![
                "sh".into(),
                "-c".into(),
                "echo no rights >&2; exit 1".into(),
            ],
            settle_s: 0,
            ..Default::default()
        });
    })
    .await;
    let s = perf_task(&mut h, "1000", "1100").await;
    let d = h.run(s).await;
    match &d.result.outcome {
        TaskOutcome::Infra { detail, .. } => {
            assert!(detail.contains("start command"), "{detail}");
            assert!(detail.contains("no rights"), "{detail}");
            assert!(detail.contains(fleet_proto::BAD_SETUP), "{detail}");
        }
        o => panic!("{o:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_placement_control_is_the_base_built_from_a_changed_tree() {
    let mut h = Host::new("perf3", false, None, |c, _| {
        c.placement_script = Some("tools/place.sh".into());
        c.kernel_file = "target/final-{arch}/kernel".into();
    })
    .await;
    let m = h.mirror();
    write(&m.join("kernel/main.rs"), "// speed 1\n", false);
    h.sha = commit(&m, "base");
    let (base, base_key) = (h.sha.clone(), h.build().await);
    // Only the newer commit has the script.
    let script = format!(
        "#!/bin/sh\ngrep -q tag={} \"$2\" && ! grep -q tag={0} \"$3\" || {{ echo wrong kernels >&2; exit 1; }}\n\
         echo '// placed for '$1 >> \"$4/kernel/main.rs\"; echo 12 placed\n",
        &base[..10]
    );
    write(&m.join("tools/place.sh"), &script, true);
    write(&m.join("kernel/main.rs"), "// speed 2\n", false);
    h.sha = commit(&m, "commit");
    let (head, head_key) = (h.sha.clone(), h.build().await);

    h.sha = base.clone();
    let control = |h: &mut Host, like: String| {
        let mut b = h.spec(TaskKind::Build);
        b.env.insert(ENV_KEY_SALT.into(), like.clone());
        b.key = Some(fleet_perf::salted(&base_key, &like));
        b.env.insert(fleet_proto::ENV_PLACE_LIKE.into(), like);
        b
    };
    let b = control(&mut h, format!("{head} {head_key} {base_key}"));
    let key = b.key.clone().unwrap();
    let d = h.run(b).await;
    assert_eq!(d.result.rc, Some(0), "{}", d.log);
    assert_eq!(d.result.key.as_ref(), Some(&key));
    assert!(d.log.contains("12 placed"), "{}", d.log);
    let image = h
        .cache()
        .files_dir(&h.id(&key, None))
        .join("disk-x86_64.img");
    let image = std::fs::read_to_string(image).unwrap();
    assert!(
        image.contains("speed 1") && image.contains("placed for x86_64"),
        "{image}"
    );
    // The next build of the base has nothing of it.
    assert_eq!(h.build().await, base_key);

    // Images that are gone are no reason to try for long.
    let gone = "ab".repeat(32);
    let b = control(&mut h, format!("{head} {gone} {base_key}"));
    let d = h.run(b).await;
    let (cause, why) = d.infra();
    assert_eq!(cause, InfraCause::ImageMismatch);
    assert!(why.contains(fleet_proto::IMAGES_GONE), "{why}");
}

/// A host with a placement script that does what `FAKE_PLACE` says, and the
/// task for a control.
async fn placing(tweak: impl FnOnce(&mut RunnerConfig, &Path)) -> (Host, TaskSpec) {
    let mut h = Host::new("placing", false, None, |c, base| {
        c.placement_script = Some("tools/place.sh".into());
        c.kernel_file = "target/final-{arch}/kernel".into();
        tweak(c, base);
    })
    .await;
    let base = (h.sha.clone(), h.build().await);
    let m = h.mirror();
    let script = "#!/bin/sh\necho started\n\
                  [ \"$FAKE_PLACE\" = hang ] && exec sleep 60\n\
                  [ \"$FAKE_PLACE\" = fail ] && { echo no such symbol >&2; exit 3; }\n\
                  echo '// placed' >> \"$4/kernel/main.rs\"\n\
                  mkdir -p \"$4/target\"; echo x > \"$4/target/placed\"\n";
    write(&m.join("tools/place.sh"), script, true);
    write(&m.join("kernel/main.rs"), "// other\n", false);
    h.sha = commit(&m, "commit");
    let head = (h.sha.clone(), h.build().await);
    h.sha = base.0;
    let like = format!("{} {} {}", head.0, head.1, base.1);
    let mut b = h.spec(TaskKind::Build);
    b.env.insert(ENV_KEY_SALT.into(), like.clone());
    b.key = Some(fleet_perf::salted(&base.1, &like));
    b.env.insert(fleet_proto::ENV_PLACE_LIKE.into(), like);
    (h, b)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_placement_script_has_a_time_limit_and_can_be_stopped() {
    let (mut h, mut b) = placing(|c, _| c.placement_max_s = 1).await;
    b.env.insert("FAKE_PLACE".into(), "hang".into());
    let d = h.run(b.clone()).await;
    let why = d.infra().1;
    assert!(
        why.starts_with(fleet_proto::NO_CONTROL) && why.contains("more than 1 s"),
        "{why}"
    );
    // What it says last is the reason.
    b.id = TaskId::new("j-1.t90");
    b.env.insert("FAKE_PLACE".into(), "fail".into());
    let d = h.run(b).await;
    assert!(d.infra().1.contains("no such symbol"), "{}", d.log);

    let (mut h, mut b) = placing(|_, _| {}).await;
    b.env.insert("FAKE_PLACE".into(), "hang".into());
    let id = b.id.clone();
    h.offer(b).await;
    let mut log = String::new();
    while !log.contains("started") {
        let m = tokio::time::timeout(WAIT, h.peer.rx.recv()).await;
        let m = m.expect("the script starts").unwrap();
        if let Some(seq) = seq_of(&m) {
            h.peer.tx.send(ServerMsg::Ack { seq }).await.unwrap();
        }
        if let WorkerMsg::Log { data, .. } = m {
            log.push_str(&data);
        }
    }
    let cancel = ServerMsg::Cancel {
        task: id.clone(),
        reason: "test".into(),
    };
    h.peer.tx.send(cancel).await.unwrap();
    let d = h.finish(&id).await;
    assert_eq!(d.result.outcome, TaskOutcome::Cancelled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_placement_script_goes_through_the_host_wrapper() {
    let (mut h, b) = placing(|c, base| {
        let w = base.join("wrap.sh");
        let text = "#!/bin/sh\nstep=$1; shift\necho \"$step $(basename \"$1\") $FLEET_SHA\" >> \"$WRAP_LOG\"\n\
            # A build is a script of the tree and may run from another path to it.\n\
            [ $step = build ] && { p=./${1#\"$PWD\"/}; shift; exec \"$p\" \"$@\"; }\nexec \"$@\"\n";
        write(&w, text, true);
        c.wrapper = vec![w.to_str().unwrap().to_string()];
        let log = base.join("wrap.log");
        c.env
            .insert("WRAP_LOG".into(), log.to_str().unwrap().into());
    })
    .await;
    let log = h.base.join("wrap.log");
    std::fs::remove_file(&log).unwrap();
    let d = h.run(b).await;
    assert_eq!(d.result.rc, Some(0), "{}", d.log);
    let text = std::fs::read_to_string(&log).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 2, "{text}");
    assert_eq!(lines[0], format!("placement sh {}", h.sha));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_build_tree_has_nothing_left_of_a_placement_control() {
    let (mut h, mut b) = placing(|c, base| {
        c.build_tree = Some(base.join("farm/keep/tree").to_str().unwrap().into());
    })
    .await;
    let kept = h.base.join("farm/keep/tree");
    let placed = kept.join("target/placed");
    let source = || std::fs::read_to_string(kept.join("kernel/main.rs")).unwrap();
    let mirror = h.mirror();
    // Also when the control was not finished.
    for (n, how) in ["", "fail"].into_iter().enumerate() {
        b.id = TaskId::new(format!("j-1.t9{n}"));
        b.env.insert("FAKE_PLACE".into(), how.into());
        if how == "fail" {
            // Not the images of the first round.
            let other = format!("{} again", b.env[ENV_KEY_SALT]);
            let plain = fake_base_key(&mut h).await;
            b.key = Some(fleet_perf::salted(&plain, &other));
            b.env.insert(ENV_KEY_SALT.into(), other);
        }
        let d = h.run(b.clone()).await;
        assert_eq!(d.result.rc == Some(0), how.is_empty(), "{}", d.log);
        assert_eq!(placed.exists(), how.is_empty());
        write(&kept.join("target/warm-marker"), "objects\n", false);
        // The next build, of another commit.
        let base = h.sha.clone();
        write(&mirror.join("kernel/main.rs"), &format!("// {n}\n"), false);
        h.sha = commit(&mirror, "next");
        h.build().await;
        assert_eq!(source(), format!("// {n}\n"));
        assert!(!placed.exists() && !kept.join("target/warm-marker").exists());
        // The one after that starts from its outputs again.
        write(&kept.join("target/warm-marker"), "objects\n", false);
        write(&mirror.join("kernel/main.rs"), &format!("// {n}b\n"), false);
        h.sha = commit(&mirror, "one more");
        h.build().await;
        assert!(kept.join("target/warm-marker").exists());
        h.sha = base;
    }
}

/// The key of the current commit, without building it.
async fn fake_base_key(h: &mut Host) -> BuildKey {
    let mut p = h.spec(TaskKind::Plan);
    p.env.insert(ENV_KEY_ONLY.into(), "1".into());
    h.run(p).await.result.key.unwrap()
}
