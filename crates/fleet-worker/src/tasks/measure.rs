//! `PerfRun`: two commits against each other on this machine, which runs
//! nothing else meanwhile.
//!
//! First the base against itself, then pairs of base and commit; every other
//! pair the other way round, so that a slow drift hits both alike. Each boot
//! is a fresh one of fresh copies of the images and gives one value for each
//! metric. A pair in which the processor throttled, or a boot failed, is
//! dropped as a whole and measured again.

use super::*;
use fleet_proto::{PerfBoot, PerfPhase, PerfReading, PerfSamples, PerfSide, PerfTask};

/// `[runner.perf]`: this host measures speed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct PerfHostCfg {
    /// Sets the machine up, e.g. `["sudo", "-n", "<path>", "start",
    /// "{limit}"]`; `stop` undoes it. See [`crate::controls`]. `{limit}` is
    /// the seconds after which the machine should undo it by itself.
    pub start: Vec<String>,
    pub stop: Vec<String>,
    /// Before the first boot the machine may calm down and cool for this
    /// long; it starts as soon as it is idle and gets no cooler.
    pub settle_s: u64,
    /// Seconds a boot with its command may take, when the request does not
    /// say it.
    pub boot_limit_s: u64,
}

impl Default for PerfHostCfg {
    fn default() -> Self {
        Self {
            start: Vec::new(),
            stop: Vec::new(),
            settle_s: 600,
            boot_limit_s: 900,
        }
    }
}

/// Dropped pairs that are measured again, at most.
const SPARE_PAIRS: u32 = 6;
/// Between two looks at a machine that calms down.
const LOOK: Duration = Duration::from_secs(20);

/// One of the two, ready to boot.
struct Side {
    runner: Runner,
    tree: PathBuf,
    rec: ArtifactRecord,
    /// Extra kernel command line of this side's boots.
    cmdline: Option<String>,
}

fn short(sha: &fleet_proto::Sha) -> &str {
    sha.short()
}

/// Why the two readings around a boot spoil it.
fn spoiled(a: &PerfReading, b: &PerfReading) -> Option<String> {
    let now = |r: &PerfReading| r.pi_throttled.map(|t| t & 0xf).unwrap_or(0);
    if a.throttles != b.throttles || now(a) != 0 || now(b) != 0 || a.pi_throttled != b.pi_throttled
    {
        return Some("the processor throttled".into());
    }
    None
}

impl Runner {
    fn side(&self, s: &PerfSide, name: &str, cmdline: Option<String>) -> Result<Side, Fail> {
        let mut tf = self.tf.clone();
        tf.spec.sha = s.sha.clone();
        tf.spec.key = Some(s.key.clone());
        tf.spec.perf = None;
        tf.workspace = self.tf.workspace.join(name);
        let mut runner = Runner::new(tf, None);
        let id = runner.artifact_id(&s.key)?;
        let Some(rec) = self.cache.lookup(&id) else {
            return Err((
                InfraCause::ImageMismatch,
                format!(
                    "no artifact {id} on this host: {}",
                    fleet_proto::IMAGES_GONE
                ),
            ));
        };
        self.cache
            .verify_and_index(&self.guard, &id, &rec)
            .map_err(cache_fail)?;
        let tree = runner.checkout()?;
        Ok(Side {
            runner,
            tree,
            rec,
            cmdline,
        })
    }

    pub(super) fn measure(&mut self) -> Result<i32, Fail> {
        let t0 = Instant::now();
        let task = self
            .spec()
            .perf
            .clone()
            .ok_or_else(|| other("a speed test without its request"))?;
        let cfg = self
            .tf
            .cfg
            .perf
            .clone()
            .ok_or_else(|| other("speed tests are not configured on this host"))?;
        let lines = task.spec.lines.as_deref().unwrap_or(fleet_perf::LINES);
        let lines = regex::Regex::new(lines).map_err(|e| other(format!("--lines: {e}")))?;
        let mut pins = Vec::new();
        for s in [&task.a, &task.b] {
            let id = self.artifact_id(&s.key)?;
            pins.push(self.cache.pin(&self.guard, &id).map_err(cache_fail)?);
        }
        let mut sides = [
            self.side(&task.a, "a", task.spec.base_cmdline.clone())?,
            self.side(&task.b, "b", task.spec.commit_cmdline.clone())?,
        ];
        if sides[0].rec.built_on != sides[1].rec.built_on {
            return Err((
                InfraCause::ImageMismatch,
                format!(
                    "the images come from {} and {}: {}",
                    sides[0].rec.built_on,
                    sides[1].rec.built_on,
                    fleet_proto::IMAGES_GONE
                ),
            ));
        }
        // Room to put everything back and to report.
        let end = t0 + Duration::from_secs(self.spec().timeout_s.saturating_sub(90));
        let marker = self.tf.perf_marker.clone().unwrap_or_default();
        let left = end.saturating_duration_since(Instant::now()).as_secs();
        crate::controls::start(&marker, &cfg.start, &cfg.stop, left + 300).map_err(|e| {
            let bad = fleet_proto::BAD_SETUP;
            other(format!(
                "the start command of [runner.perf] in worker.toml failed: {e}; {bad}"
            ))
        })?;
        let out = self.all_pairs(&task, &cfg, &lines, &mut sides, end);
        match crate::controls::restore(&marker) {
            Ok(true) => say("the machine's settings are back"),
            Ok(false) => {}
            // The worker goes on trying.
            Err(e) => say(format!("the machine's settings are NOT back yet: {e}")),
        }
        let (boots, stopped) = out?;
        if let Some(why) = &stopped {
            say(format!("ended early: {why}"));
        }
        for r in fleet_perf::judge(&boots, task.limit) {
            say(format!(
                "{} {:+.1} % {}",
                r.metric,
                (r.ratio - 1.0) * 100.0,
                r.verdict.as_str()
            ));
        }
        self.report.perf = Some(PerfSamples {
            built_on: sides[0].rec.built_on.clone(),
            boots,
            stopped,
        });
        Ok(0)
    }

    fn all_pairs(
        &mut self,
        task: &PerfTask,
        cfg: &PerfHostCfg,
        lines: &regex::Regex,
        sides: &mut [Side; 2],
        end: Instant,
    ) -> Result<(Vec<PerfBoot>, Option<String>), Fail> {
        settle(cfg.settle_s);
        let limit = Duration::from_secs(cfg.boot_limit_s + task.spec.timeout_s.unwrap_or(0));
        let mut boots: Vec<PerfBoot> = Vec::new();
        let (mut spare, mut longest) = (SPARE_PAIRS, 0.0f64);
        for (phase, pairs) in [
            (PerfPhase::Control, task.spec.control_pairs),
            (PerfPhase::Compare, task.spec.pairs),
        ] {
            let mut pair = 1;
            while pair <= pairs {
                let left = end.saturating_duration_since(Instant::now());
                if left.as_secs_f64() < 2.5 * longest {
                    return Ok((boots, Some("its time is over".into())));
                }
                let at = boots.len();
                let mut why = None;
                for second in [pair % 2 == 0, pair % 2 == 1] {
                    let side = usize::from(second && phase == PerfPhase::Compare);
                    let b =
                        self.boot(task, &mut sides[side], lines, limit, (phase, pair, second))?;
                    longest = longest.max(b.seconds);
                    if b.before.on_ac == Some(false) || b.after.on_ac == Some(false) {
                        return Ok((boots, Some("the machine ran on battery".into())));
                    }
                    why = b.dropped.clone();
                    boots.push(b);
                    if why.is_some() {
                        break;
                    }
                }
                if let Some(why) = why {
                    say(format!("  this pair does not count: {why}"));
                    boots[at..].iter_mut().for_each(|b| {
                        b.dropped.get_or_insert_with(|| why.clone());
                    });
                    if spare == 0 {
                        return Ok((
                            boots,
                            Some(format!("too many pairs were lost, last: {why}")),
                        ));
                    }
                    spare -= 1;
                    continue;
                }
                if boots[at..].iter().all(|b| b.metrics.is_empty()) {
                    return Err(other(format!(
                        "the command printed no line with a number that matches {:?}; \
                         `fleet perf --lines <RE>` says which lines of its output count",
                        lines.as_str()
                    )));
                }
                pair += 1;
            }
            if phase == PerfPhase::Control && fleet_perf::accepted(&boots, task.limit).is_empty() {
                let why = "the base differs from itself in every metric: this machine is too noisy";
                return Ok((boots, Some(why.into())));
            }
        }
        Ok((boots, None))
    }

    /// One boot of one side with the command.
    fn boot(
        &self,
        task: &PerfTask,
        side: &mut Side,
        lines: &regex::Regex,
        limit: Duration,
        (phase, pair, second): (PerfPhase, u32, bool),
    ) -> Result<PerfBoot, Fail> {
        let r = &side.runner;
        let id = r.artifact_id(r.spec().key.as_ref().expect("set above"))?;
        for f in &side.rec.files {
            let to = side.tree.join(&f.path);
            let to = self
                .guard
                .check_write(&to)
                .map_err(|e| (InfraCause::PathRefused, e.to_string()))?;
            let _ = std::fs::remove_file(&to);
            copy_file(&self.cache.files_dir(&id).join(&f.path), &to)
                .map_err(|e| io_fail("image copy", e))?;
        }
        restore_order(&side.tree, &side.rec.files).map_err(|e| io_fail("image times", e))?;
        let what = match phase {
            PerfPhase::Control => "c",
            PerfPhase::Compare => "p",
        };
        let tag = self.run_id(&format!("-{what}{pair}{}", if second { "b" } else { "a" }));
        let mut args: Vec<String> = Vec::new();
        if let Some(t) = task.spec.timeout_s {
            args.extend(["--timeout".into(), t.to_string()]);
        }
        if let Some(c) = &side.cmdline {
            args.extend(["--cmdline".into(), c.clone()]);
        }
        args.push(task.spec.command.clone());
        let log = r.tf.workspace.join("logs").join(format!("{tag}.log"));
        let out_dir = r.tf.workspace.join("logs").join(format!("tests-{tag}"));
        let mut cmd = reaped(r.harness_cmd(&side.tree, &tag, &args, true));
        r.child_env(&mut cmd, &tag);
        let file = std::fs::File::create(&log).map_err(|e| io_fail("boot log", e))?;
        let err = file.try_clone().map_err(|e| io_fail("boot log", e))?;
        cmd.stdin(std::process::Stdio::null())
            .stdout(file)
            .stderr(err);
        let before = crate::metrics::perf_reading();
        let t0 = Instant::now();
        let mut child = cmd.spawn().map_err(|e| {
            (
                InfraCause::HarnessCrash,
                format!("cannot start the harness: {}", e.kind()),
            )
        })?;
        let mut told = false;
        let rc = loop {
            match child.try_wait() {
                Ok(Some(st)) => break exit_code(st),
                Ok(None) => {}
                Err(_) => break -1,
            }
            if t0.elapsed() > limit && !told {
                told = true;
                let _ = nix::sys::signal::kill(
                    nix::unistd::Pid::from_raw(child.id() as i32),
                    nix::sys::signal::Signal::SIGTERM,
                );
            } else if t0.elapsed() > limit + Duration::from_secs(20) {
                let _ = child.kill();
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        let seconds = t0.elapsed().as_secs_f64();
        let after = crate::metrics::perf_reading();
        // Everything the guest said is in here; the harness's own output has
        // only the end of it.
        let text = std::fs::read(out_dir.join("results.txt")).unwrap_or_default();
        let metrics = fleet_perf::parse(&String::from_utf8_lossy(&text), lines);
        let dropped = if told {
            Some(format!("not done after {} s", limit.as_secs()))
        } else if rc != 0 {
            let said = std::fs::read(&log).unwrap_or_default();
            let said = String::from_utf8_lossy(&said);
            let mut last: Vec<&str> = said
                .lines()
                .rev()
                .filter(|l| !l.trim().is_empty())
                .take(12)
                .collect();
            last.reverse();
            last.iter().for_each(|l| say(format!("  | {l}")));
            Some(format!("the boot or the command failed (rc={rc})"))
        } else {
            spoiled(&before, &after)
        };
        let t = |r: &PerfReading| r.temp_c.map_or("?".into(), |t| format!("{t:.0}"));
        say(format!(
            "{} {pair} {}: {seconds:.0} s, {} -> {} C, {} MHz, load {:.1}: {}",
            match phase {
                PerfPhase::Control => "control",
                PerfPhase::Compare => "pair",
            },
            short(&r.spec().sha),
            t(&before),
            t(&after),
            after.mhz.map_or("?".into(), |m| m.to_string()),
            before.load1,
            metrics
                .iter()
                .map(|(k, v)| format!("{k}={v:.4}"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
        // Disk images of 40 boots would add up.
        let _ = std::fs::remove_dir_all(&out_dir);
        Ok(PerfBoot {
            phase,
            pair,
            second,
            seconds,
            before,
            after,
            dropped,
            metrics,
        })
    }
}

/// Whether a machine has become as quiet as it gets: neither its load nor its
/// temperature falls any more. (Some have a load of 2 while they do nothing.)
fn calm(last: Option<&PerfReading>, now: &PerfReading) -> bool {
    let Some(last) = last else {
        return now.load1 < 0.5 && now.temp_c.is_none();
    };
    let cooling = matches!((last.temp_c, now.temp_c), (Some(l), Some(t)) if l - t >= 1.0);
    let easing = now.load1 >= 0.5 && last.load1 - now.load1 >= 0.1 * last.load1;
    !cooling && !easing
}

/// Waits until the machine is quiet, but not for ever.
fn settle(max_s: u64) {
    let t0 = Instant::now();
    let mut last = None;
    while t0.elapsed().as_secs() < max_s {
        let now = crate::metrics::perf_reading();
        if calm(last.as_ref(), &now) {
            break;
        }
        last = Some(now);
        std::thread::sleep(LOOK);
    }
    if max_s > 0 {
        let r = crate::metrics::perf_reading();
        say(format!(
            "waited {} s for a quiet machine: load {:.1}, {} C, governor {}",
            t0.elapsed().as_secs(),
            r.load1,
            r.temp_c.map_or("?".into(), |t| format!("{t:.0}")),
            r.governor.unwrap_or("?".into())
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_machine_is_quiet_when_nothing_falls_any_more() {
        let r = |load1, temp_c| PerfReading {
            load1,
            temp_c,
            ..Default::default()
        };
        let hot = r(6.0, Some(80.0));
        assert!(!calm(None, &hot));
        assert!(!calm(Some(&hot), &r(6.0, Some(70.0))), "it cools");
        assert!(!calm(Some(&hot), &r(4.0, Some(80.0))), "work ends");
        assert!(calm(Some(&r(2.0, Some(56.0))), &r(2.0, Some(55.5))));
        assert!(calm(None, &r(0.1, None)));
        assert!(!calm(None, &r(0.1, Some(50.0))), "one look is not enough");
    }

    #[test]
    fn a_boot_is_spoiled_by_throttling() {
        let r = |throttles, pi_throttled| PerfReading {
            throttles,
            pi_throttled,
            ..Default::default()
        };
        assert!(spoiled(&r(Some(5), None), &r(Some(5), None)).is_none());
        assert!(spoiled(&r(Some(5), None), &r(Some(6), None)).is_some());
        // Bits from 16 on tell of the past only.
        assert!(spoiled(&r(None, Some(0x50000)), &r(None, Some(0x50000))).is_none());
        assert!(spoiled(&r(None, Some(0)), &r(None, Some(0x50000))).is_some());
        assert!(spoiled(&r(None, Some(0x4)), &r(None, Some(0x4))).is_some());
    }
}
