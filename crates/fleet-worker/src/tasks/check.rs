//! Compile checks in a tree the host keeps warm, and what is checked on a
//! finished board image before it counts as built.
//!
//! A check is a list of commands of the commit (`scripts/check-rpi5.sh`)
//! and of kernel feature variants for `cargo check`: some driver stubs only
//! compile when a driver is a module, which no board's own config has. The
//! variants need nothing but the commit's Kconfig scripts.
//!
//! A check that fails is run once more on the commit the batch was merged
//! onto: when that fails too, the host or main is broken, and the result
//! says nothing about the lanes.

use super::*;
use fleet_proto::{ENV_BASE, ENV_CHECK};

/// One `cargo check` of the kernel with a set of Kconfig lines.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KernelVariant {
    pub name: String,
    /// `x86_64` or `aarch64`.
    pub arch: String,
    /// Lines after those of `configs/<arch>_defconfig`.
    #[serde(default)]
    pub kconfig: Vec<String>,
}

/// One compile check of this host (`[runner.checks.<name>]`). For the name
/// `rpi5` everything but `tree` has a default.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckCfg {
    /// The checkout this check keeps between runs, under a farm root, with
    /// room for the sibling links beside it. One check at a time runs in it.
    pub tree: String,
    /// Programs of the commit with their arguments, run in the tree.
    #[serde(default)]
    pub commands: Option<Vec<Vec<String>>>,
    #[serde(default)]
    pub kernel: Option<Vec<KernelVariant>>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

impl CheckCfg {
    /// The config with the built-in parts of the check `name` filled in.
    pub fn resolved(&self, name: &str) -> (Vec<Vec<String>>, Vec<KernelVariant>) {
        let (mut commands, mut kernel) = (vec![], vec![]);
        if name == "rpi5" {
            let modules: Vec<String> = [
                "CONFIG_MODULES=y",
                "CONFIG_VIRTIO_NET=m",
                "CONFIG_NVME=m",
                "CONFIG_IWLWIFI=m",
                "CONFIG_BRCMF=m",
                "CONFIG_ENA=m",
                "CONFIG_R8169=m",
            ]
            .map(String::from)
            .to_vec();
            let v = |arch: &str, name: &str, kconfig: &[String]| KernelVariant {
                name: name.to_string(),
                arch: arch.to_string(),
                kconfig: kconfig.to_vec(),
            };
            commands = vec![vec!["scripts/check-rpi5.sh".to_string()]];
            kernel = vec![
                v("x86_64", "default", &[]),
                v("x86_64", "modules", &modules),
                v("aarch64", "modules", &modules),
            ];
        }
        (
            self.commands.clone().unwrap_or(commands),
            self.kernel.clone().unwrap_or(kernel),
        )
    }
}

impl BoardCfg {
    /// The settings with the built-in ones of the board `name` where the
    /// host's config says nothing.
    pub fn resolved(&self, name: &str) -> BoardCfg {
        let mut b = self.clone();
        if name != "rpi5" {
            return b;
        }
        let fill = |list: &mut Vec<String>, with: &[&str]| {
            if list.is_empty() {
                *list = with.iter().map(|s| s.to_string()).collect();
            }
        };
        fill(&mut b.build_args, &["--rpi5"]);
        fill(
            &mut b.artifact_files,
            &[
                "f2fs-data0-{arch}.img",
                "f2fs-data0-{arch}.img.files",
                "?f2fs-data0-{arch}.img.gpu",
                "initrd-{arch}.cpio",
                "target/final-{arch}/kernel",
                "target/final-{arch}/kernel-direct",
                "target/final-{arch}/kernel-direct.bin",
                "target/kconfig-{arch}/.config",
            ],
        );
        fill(&mut b.strict_files, &["f2fs-data0-{arch}.img.files"]);
        fill(&mut b.kconfig, &["CONFIG_BOARD_RPI5=y"]);
        for (field, with) in [
            (&mut b.kernel_file, "target/final-{arch}/kernel-direct.bin"),
            (&mut b.kernel_tag, "fleet-rpi5-{sha}"),
            (&mut b.image, "f2fs-data0-{arch}.img"),
        ] {
            if field.is_empty() {
                *field = with.to_string();
            }
        }
        for (k, v) in [("LEANDROS_BOARD", "rpi5"), ("LEANDROS_SKIP_PORTAL", "1")] {
            b.env.entry(k.to_string()).or_insert_with(|| v.to_string());
        }
        b
    }
}

/// Lists the paths of an f2fs image with the commit's own reader
/// (`scripts/fsck-f2fs.py`): arguments are the tree, the image and the
/// wanted paths; exit 1 names the missing ones.
const IMAGE_PATHS_PY: &str = r#"
import contextlib, importlib.util, io, sys
tree, img, want = sys.argv[1], sys.argv[2], sys.argv[3:]
sys.dont_write_bytecode = True
sys.path.insert(0, tree + "/scripts")
spec = importlib.util.spec_from_file_location("fsck_f2fs", tree + "/scripts/fsck-f2fs.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
fs = mod.Fsck(mod.Vol(img))
with contextlib.redirect_stdout(io.StringIO()):
    fs.run()
parent = {}
for d, name, child, _ in fs.lx_ftypes:
    if isinstance(name, bytes):
        name = name.decode(errors="replace")
    if name not in (".", ".."):
        parent.setdefault(child, (d, name))
def path(i, depth=0):
    if i not in parent or depth > 64:
        return ""
    d, name = parent[i]
    return path(d, depth + 1) + "/" + name
have = {path(i) for i in parent}
missing = [p for p in want if p not in have]
print("image check: %d paths, %d/%d wanted present" % (len(have), len(want) - len(missing), len(want)))
if missing:
    print("MISSING " + " ".join(missing))
    sys.exit(1)
"#;

/// The Vulkan driver of the Pi 5 comes from a stage the host shares, not
/// from the commit alone: it only blocks a batch that touches its packaging.
const V3DV_FILES: [&str; 2] = [
    "/usr/lib/libvulkan_broadcom.so",
    "/usr/share/vulkan/icd.d/broadcom_icd.aarch64.json",
];

fn is_packaging(path: &str) -> bool {
    matches!(
        path,
        "scripts/mkfs-f2fs-populated.py" | "scripts/build-all.sh"
    ) || path.starts_with("ports/mesa/")
}

/// What a Pi 5 image of this commit must hold, or why the commit cannot be
/// right. `/sys` is made at run time where the commit has a sysfs server;
/// Mesa's settings file comes from the commit or from the Mesa packages.
fn rpi5_wants(tree: &Path) -> Result<Vec<&'static str>, String> {
    let mut want = Vec::new();
    match std::fs::read_to_string(tree.join("servers/sysfs/src/tree.rs")) {
        Ok(t) if t.contains("2000000.v3d") => {}
        Ok(_) => return Err("servers/sysfs/src/tree.rs lacks the v3d device".to_string()),
        Err(_) => want.extend([
            "/sys/devices/platform/axi/2000000.v3d/uevent",
            "/sys/devices/platform/axi/2000000.v3d/subsystem",
        ]),
    }
    if tree.join("ports/mesa/data/01-leandros-v3d.conf").is_file() {
        want.push("/usr/share/drirc.d/01-leandros-v3d.conf");
    } else if !tree.join("ports/mesa/patches").is_dir() {
        want.push("/usr/share/drirc.d/00-mesa-defaults.conf");
    }
    Ok(want)
}

/// The first error of a compiler or script, for the one line people see.
#[derive(Default)]
struct FirstError {
    error: Option<String>,
    at: Option<String>,
    said: Option<String>,
    last: Option<String>,
    enospc: bool,
}

impl FirstError {
    fn line(&mut self, l: &str) {
        let t = l.trim();
        if t.is_empty() {
            return;
        }
        self.enospc |= t.contains("No space left on device");
        if self.error.is_none() {
            if l.starts_with("error: ") || l.starts_with("error[E") {
                self.error = Some(t.to_string());
            }
        } else if self.at.is_none() {
            self.at = t.strip_prefix("--> ").map(str::to_string);
        }
        if self.said.is_none() && t.contains("FAILED") {
            self.said = Some(t.to_string());
        }
        self.last = Some(t.to_string());
    }

    fn text(self, rc: i32) -> String {
        let what = self
            .error
            .or(self.said)
            .or(self.last)
            .unwrap_or_else(|| format!("rc={rc}, no output"));
        let what: String = what.chars().take(300).collect();
        match self.at {
            Some(at) => format!("{what} --> {at}"),
            None => what,
        }
    }
}

impl Runner {
    pub(super) fn check(&mut self) -> Result<i32, Fail> {
        let name = self.spec().env.get(ENV_CHECK).cloned().unwrap_or_default();
        let cfg = self
            .tf
            .cfg
            .checks
            .get(&name)
            .cloned()
            .ok_or_else(|| other(format!("check {name:?} is not configured on this host")))?;
        let Some(why) = self.check_commit(&name, &cfg)? else {
            say(format!("check {name}: ok"));
            return Ok(0);
        };
        let sha = self.spec().sha.clone();
        let base = self.spec().env.get(ENV_BASE).cloned();
        if let Some(base) = base.filter(|b| b != sha.as_str()) {
            say(format!("check {name} failed: {why}"));
            say(format!("the same check on the base {}", short(&base)));
            self.tf.spec.sha = fleet_proto::Sha::new(base.clone());
            let on_base = self.check_commit(&name, &cfg);
            self.tf.spec.sha = sha;
            if let Some(theirs) = on_base? {
                return Err(other(format!(
                    "the check fails on the base {} too ({theirs}): main or this host is broken",
                    short(&base)
                )));
            }
        }
        say(format!("check {name} FAILED: {why}"));
        Ok(1)
    }

    /// Runs the check at the task's sha; `Some` says what failed first.
    fn check_commit(&mut self, name: &str, cfg: &CheckCfg) -> Result<Option<String>, Fail> {
        let tree = self.checkout_into(Some(expand_home(&cfg.tree)))?;
        let (commands, kernel) = cfg.resolved(name);
        if commands.is_empty() && kernel.is_empty() {
            return Err(other(format!("check {name:?} has nothing to run")));
        }
        for argv in &commands {
            let Some((prog, args)) = argv.split_first() else {
                return Err(other(format!("check {name:?} has an empty command")));
            };
            let path = if prog.contains('/') && !prog.starts_with('/') {
                let p = tree.join(prog);
                if !p.is_file() {
                    return Ok(Some(format!("this commit has no {prog}")));
                }
                p
            } else {
                PathBuf::from(prog)
            };
            let mut cmd = self.wrapped("check", path.as_os_str());
            // What the script shows of the compiler's output: enough to
            // hold the errors after the warnings.
            cmd.args(args).env("CHECK_TAIL", "5000");
            if let Some(why) = self.check_step(cmd, prog, &tree, &cfg.env)? {
                return Ok(Some(why));
            }
        }
        for v in &kernel {
            if let Some(why) = self.kernel_variant(v, &tree, &cfg.env)? {
                return Ok(Some(format!("kernel {} {}: {why}", v.arch, v.name)));
            }
        }
        Ok(None)
    }

    fn check_step(
        &self,
        mut cmd: Command,
        what: &str,
        tree: &Path,
        env: &BTreeMap<String, String>,
    ) -> Result<Option<String>, Fail> {
        self.child_env(&mut cmd, &self.run_id("-check"));
        cmd.env("CARGO_BUILD_JOBS", self.tf.cfg.build_jobs.to_string())
            .envs(env)
            .current_dir(tree);
        let t0 = Instant::now();
        let piped =
            spawn_piped(cmd).map_err(|e| other(format!("cannot start {what}: {}", e.kind())))?;
        let mut first = FirstError::default();
        let (rc, _) = piped.run(None, |l| first.line(l), || None);
        say(format!("{what} rc={rc} {}s", t0.elapsed().as_secs()));
        if rc == 0 {
            return Ok(None);
        }
        if rc == RC_INFRA && !self.tf.cfg.wrapper.is_empty() {
            return Err(other(
                "the host's wrapper could not prepare the check tree (see the task log)",
            ));
        }
        if first.enospc {
            return Err((
                InfraCause::Enospc,
                "no space left on device during the check".into(),
            ));
        }
        Ok(Some(first.text(rc)))
    }

    /// `cargo check` of the kernel with the features one Kconfig variant
    /// gives, by the commit's own Kconfig script.
    fn kernel_variant(
        &self,
        v: &KernelVariant,
        tree: &Path,
        env: &BTreeMap<String, String>,
    ) -> Result<Option<String>, Fail> {
        let arch = v.arch.as_str();
        let rel = format!("target/kconfig-check-{arch}-{}", v.name);
        crate::cache::safe_rel(&rel).map_err(other)?;
        let dir = tree.join(&rel);
        std::fs::create_dir_all(&dir).map_err(|e| io_fail("check tree", e))?;
        let defconfig = format!("configs/{arch}_defconfig");
        let Ok(mut text) = std::fs::read_to_string(tree.join(&defconfig)) else {
            return Ok(Some(format!("this commit has no {defconfig}")));
        };
        for l in &v.kconfig {
            text.push('\n');
            text.push_str(l);
        }
        text.push('\n');
        let (input, config) = (dir.join(".config.in"), dir.join(".config"));
        std::fs::write(&input, text).map_err(|e| io_fail("check tree", e))?;
        let kconfig = |args: &[&std::ffi::OsStr]| -> Result<Result<String, String>, Fail> {
            let mut cmd = Command::new("python3");
            cmd.arg(tree.join("scripts/kconfig/to-cargo.py"))
                .args(args)
                .current_dir(tree)
                .stdin(std::process::Stdio::null());
            self.child_env(&mut cmd, &self.run_id("-check"));
            let out = cmd
                .output()
                .map_err(|e| other(format!("cannot run python3: {}", e.kind())))?;
            let err = String::from_utf8_lossy(&out.stderr);
            Ok(if out.status.success() {
                Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
            } else {
                Err(format!(
                    "Kconfig: {}",
                    err.lines().last().unwrap_or("no message")
                ))
            })
        };
        if let Err(why) = kconfig(&[
            "olddefconfig".as_ref(),
            "--arch".as_ref(),
            arch.as_ref(),
            "--config".as_ref(),
            input.as_os_str(),
            "--out".as_ref(),
            config.as_os_str(),
        ])? {
            return Ok(Some(why));
        }
        let features = match kconfig(&[
            "features".as_ref(),
            "--arch".as_ref(),
            arch.as_ref(),
            "--config".as_ref(),
            config.as_os_str(),
            "--kmod-list".as_ref(),
            dir.join("kmod-list").as_os_str(),
        ])? {
            Ok(f) => f,
            Err(why) => return Ok(Some(why)),
        };
        say(format!("kernel {arch} {}: features={features}", v.name));
        let mut cmd = self.wrapped("check", "cargo".as_ref());
        cmd.args(["check", "-p", "kernel"]);
        if !features.is_empty() {
            cmd.args(["--features", &features]);
        }
        cmd.arg("--target")
            .arg(tree.join(format!("targets/{arch}-unknown-kernel.json")))
            .arg("--target-dir")
            .arg(format!("target/check-{arch}-{}", v.name))
            .args([
                "--release",
                "-Z",
                "build-std=core,alloc",
                "-Zbuild-std-features=compiler-builtins-mem",
                "-Zjson-target-spec",
            ])
            .env(
                "RUSTFLAGS",
                format!(
                    "-C link-arg=-T{}",
                    tree.join(format!("linkers/{arch}.ld")).display()
                ),
            );
        self.check_step(cmd, "cargo check", tree, env)
    }

    /// The checks of a built board image. `Some` names what is wrong.
    pub(super) fn board_image(&self, tree: &Path, bc: &BoardCfg) -> Result<Option<String>, Fail> {
        let arch = self.arch();
        if !bc.kconfig.is_empty() {
            let rel = format!("target/kconfig-{arch}/.config");
            let text = std::fs::read_to_string(tree.join(&rel)).unwrap_or_default();
            for want in &bc.kconfig {
                if !text.lines().any(|l| l == want) {
                    return Ok(Some(format!("{rel} has no {want}")));
                }
            }
        }
        if bc.image.is_empty() {
            return Ok(None);
        }
        let (image, _) = subst(&bc.image, arch);
        let rpi5 = self.spec().board.as_deref() == Some("rpi5");
        let mut want = bc.image_paths.clone();
        if rpi5 {
            match rpi5_wants(tree) {
                Ok(w) => want.extend(w.into_iter().map(String::from)),
                Err(why) => return Ok(Some(why)),
            }
        }
        if let Some(missing) = self.image_lacks(tree, &image, &want)? {
            return Ok(Some(format!("{image}: {missing}")));
        }
        if rpi5 {
            let v3dv = V3DV_FILES.map(String::from);
            if let Some(missing) = self.image_lacks(tree, &image, &v3dv)? {
                if self.packaging_changed(tree) {
                    return Ok(Some(format!("{image}: {missing}")));
                }
                say(format!(
                    "WARNING: {image}: {missing}; the commit does not touch its packaging, so this does not fail the build"
                ));
            }
        }
        Ok(None)
    }

    /// Runs the path lister on the image; `Some` is its complaint.
    fn image_lacks(
        &self,
        tree: &Path,
        image: &str,
        want: &[String],
    ) -> Result<Option<String>, Fail> {
        let mut cmd = Command::new("python3");
        cmd.args(["-I", "-c", IMAGE_PATHS_PY])
            .arg(tree)
            .arg(tree.join(image))
            .args(want)
            .current_dir(tree);
        self.child_env(&mut cmd, &self.run_id("-image"));
        let piped =
            spawn_piped(cmd).map_err(|e| other(format!("cannot run python3: {}", e.kind())))?;
        let mut last = String::new();
        let (rc, _) = piped.run(None, |l| last = l.trim().to_string(), || None);
        Ok((rc != 0).then_some(last))
    }

    /// Whether the batch changes how the image is packed. Without a base
    /// (a run by hand, the nightly) it does not; when git cannot tell, yes.
    fn packaging_changed(&self, tree: &Path) -> bool {
        let Some(base) = self.spec().env.get(ENV_BASE) else {
            return false;
        };
        let range = [base.as_str(), self.spec().sha.as_str()];
        match buildkey::git(tree, &["diff", "--name-only", range[0], range[1]]) {
            Ok(out) => String::from_utf8_lossy(&out).lines().any(is_packaging),
            Err(_) => true,
        }
    }
}

fn short(sha: &str) -> &str {
    sha.get(..10).unwrap_or(sha)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_error_and_its_place() {
        let mut e = FirstError::default();
        for l in [
            "warning: unused",
            "   --> kernel/src/a.rs:1:1",
            "error[E0425]: cannot find value `x`",
            "  --> drivers/src/rpi/b.rs:7:9",
            "error: could not compile `kernel`",
            "check: FAILED",
        ] {
            e.line(l);
        }
        assert_eq!(
            e.text(1),
            "error[E0425]: cannot find value `x` --> drivers/src/rpi/b.rs:7:9"
        );
        let mut e = FirstError::default();
        e.line("check-rpi5: rpi_misc_logic host tests FAILED");
        e.line("later");
        assert_eq!(e.text(1), "check-rpi5: rpi_misc_logic host tests FAILED");
        assert_eq!(FirstError::default().text(3), "rc=3, no output");
    }

    #[test]
    fn the_pi_settings_need_no_config() {
        let b = BoardCfg::default().resolved("rpi5");
        assert_eq!(b.build_args, ["--rpi5"]);
        assert_eq!(b.env["LEANDROS_BOARD"], "rpi5");
        assert_eq!(b.env["LEANDROS_SKIP_PORTAL"], "1");
        assert_eq!(b.kernel_file, "target/final-{arch}/kernel-direct.bin");
        assert!(b.kernel_tag.contains("{sha}"));
        // What the host's config says wins; another board gets nothing.
        let own = BoardCfg {
            build_args: vec!["--rpi5".into(), "--more".into()],
            ..Default::default()
        };
        assert_eq!(own.resolved("rpi5").build_args.len(), 2);
        assert_eq!(own.resolved("other").artifact_files.len(), 0);
        let (commands, kernel) = CheckCfg::default().resolved("rpi5");
        assert_eq!(commands, [["scripts/check-rpi5.sh"]]);
        let names: Vec<String> = kernel
            .iter()
            .map(|v| format!("{}-{}", v.arch, v.name))
            .collect();
        assert_eq!(
            names,
            ["x86_64-default", "x86_64-modules", "aarch64-modules"]
        );
    }

    #[test]
    fn what_a_pi_image_must_hold_follows_the_commit() {
        let t = tempfile::tempdir().unwrap();
        let put = |rel: &str, text: &str| {
            let p = t.path().join(rel);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, text).unwrap();
        };
        assert_eq!(rpi5_wants(t.path()).unwrap().len(), 3);
        put("servers/sysfs/src/tree.rs", "nothing");
        assert!(rpi5_wants(t.path()).is_err());
        put("servers/sysfs/src/tree.rs", "\"2000000.v3d\"");
        assert_eq!(
            rpi5_wants(t.path()).unwrap(),
            ["/usr/share/drirc.d/00-mesa-defaults.conf"]
        );
        put("ports/mesa/patches/x.patch", "");
        assert!(rpi5_wants(t.path()).unwrap().is_empty());
        put("ports/mesa/data/01-leandros-v3d.conf", "");
        assert_eq!(
            rpi5_wants(t.path()).unwrap(),
            ["/usr/share/drirc.d/01-leandros-v3d.conf"]
        );
    }
}
