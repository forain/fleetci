//! The merge queue runner (design 12): persists `fleet_queue::Queue`, feeds
//! it events and carries out its actions, and the push gate (12.6).
//!
//! Git work (test merges, changed paths, hygiene, the fast-forward of local
//! main) happens only through [`crate::git::Git`] in the configured git dir.
//! FleetCI never pushes: the gate is a check, and `push-done` only records
//! what the caller did.
//!
//! `queue.mode`: `off` does nothing; `shadow` runs everything but records a
//! fast-forward as the event `queue.shadow-verdict` without moving a ref;
//! `live` fast-forwards local main with a compare-and-swap.

use crate::config::{HygieneConfig, QueueMode, ServerConfig};
use crate::engine::types::{JobMeta, JobRec};
use crate::engine::EngineError;
use crate::git::{Git, Ident};
use crate::hub::Core;
use anyhow::{anyhow, Context, Result};
use fleet_proto::{
    Arch, BaseOutcome, EntryState, Exclusive, GateCheck, JobId, JobKind, JobSpec, LedgerSummary,
    PushCheckReport, PushDone, QueueAddRequest, QueueStatus, Sha, TaskKind, Verdict,
};
use fleet_queue::{
    glob_match, Action, BaseReport, Event, LaneMerge, LaneRef, MergeOutcome, NewEntry, OnBase,
    Queue, QueueError, StageId,
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// In shadow mode no ref moves, so the queue runs on a main of its own
/// until the real one moves.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Shadow {
    /// The real main last seen.
    real: Option<Sha>,
    /// What main would be had the shadow verdicts been acted on.
    main: Option<Sha>,
}

#[derive(Default)]
pub struct MqState {
    queue: Option<Queue>,
    /// Actions returned by the queue and not yet carried out.
    pending: VecDeque<Action>,
    shadow: Shadow,
}

fn queue_err(e: QueueError) -> EngineError {
    match e {
        QueueError::UnknownLane(_) => EngineError::NotFound(e.to_string()),
        QueueError::NotFullSha(_) | QueueError::Invalid(_) => EngineError::Usage(e.to_string()),
        _ => EngineError::Conflict(e.to_string()),
    }
}

struct Patterns {
    attribution: Vec<Regex>,
    secrets: Vec<(String, Regex)>,
    forbidden: Vec<String>,
}

impl Patterns {
    fn new(h: &HygieneConfig) -> Result<Self> {
        Ok(Self {
            attribution: h
                .attribution_patterns
                .iter()
                .map(|p| Regex::new(p).with_context(|| format!("pattern {p:?}")))
                .collect::<Result<_>>()?,
            secrets: h
                .secret_patterns
                .iter()
                .map(|p| Ok((p.name.clone(), Regex::new(&p.regex)?)))
                .collect::<Result<_>>()?,
            forbidden: h.forbidden_paths.clone(),
        })
    }

    fn attribution_hit(&self, text: &str) -> bool {
        self.attribution.iter().any(|r| r.is_match(text))
    }

    fn forbidden_hit(&self, path: &str) -> bool {
        self.forbidden.iter().any(|g| glob_match(g, path))
    }
}

/// One commit of a range: who and what.
struct CommitInfo {
    sha: String,
    author: String,
    committer: String,
    message: String,
}

fn commits(git: &Git, range: &str) -> Result<Vec<CommitInfo>> {
    let out = git.run(&[
        "log",
        "--format=%H%x1f%an <%ae>%x1f%cn <%ce>%x1f%B%x1e",
        range,
        "--",
    ])?;
    Ok(out
        .split('\x1e')
        .filter_map(|rec| {
            let mut f = rec.trim_start_matches('\n').splitn(4, '\x1f');
            Some(CommitInfo {
                sha: f.next().filter(|s| !s.is_empty())?.to_string(),
                author: f.next()?.to_string(),
                committer: f.next()?.to_string(),
                message: f.next()?.to_string(),
            })
        })
        .collect())
}

/// Attribution findings of a commit list, one line each.
fn attribution_findings(p: &Patterns, list: &[CommitInfo]) -> Vec<String> {
    let mut out = Vec::new();
    for c in list {
        let short = &c.sha[..c.sha.len().min(10)];
        for (what, text) in [
            ("author", &c.author),
            ("committer", &c.committer),
            ("message", &c.message),
        ] {
            if p.attribution_hit(text) {
                out.push(format!(
                    "commit {short}: {what} carries a forbidden attribution"
                ));
            }
        }
    }
    out
}

/// The hygiene check of one lane against the batch base (batchq's
/// `gate_lane`, minus everything that looked at a worktree): attribution in
/// the lane's commits, and paths its diff must not touch.
fn lane_hygiene(git: &Git, p: &Patterns, base: &Sha, sha: &Sha) -> Result<Option<String>> {
    let mut found = attribution_findings(p, &commits(git, &format!("{base}..{sha}"))?);
    for path in git.diff_names(base, sha, true)? {
        if p.forbidden_hit(&path) {
            found.push(format!("the diff touches {path}"));
        }
    }
    Ok((!found.is_empty()).then(|| found.join("; ")))
}

/// The test merge of a batch: each lane in order onto the base, in the
/// object store only.
fn test_merge(
    git: &Git,
    cfg: &ServerConfig,
    base: &Sha,
    lanes: &[LaneRef],
    descs: &BTreeMap<String, String>,
    now: i64,
) -> Result<(Vec<LaneMerge>, Option<Sha>, Vec<String>)> {
    let p = Patterns::new(&cfg.hygiene)?;
    let who = Ident {
        name: cfg.queue.committer_name.clone(),
        email: cfg.queue.committer_email.clone(),
        when: now,
    };
    let mut cur = base.clone();
    let mut outcomes = Vec::new();
    for l in lanes {
        let outcome = if git.rev_parse(l.sha.as_str())?.as_ref() != Some(&l.sha) {
            MergeOutcome::Conflict {
                detail: format!("commit {} is not in the git dir", l.sha.short()),
            }
        } else if git.is_ancestor(&l.sha, &cur)? {
            MergeOutcome::AlreadyMerged
        } else if let Some(detail) = lane_hygiene(git, &p, base, &l.sha)? {
            MergeOutcome::Hygiene { detail }
        } else {
            match git.merge_tree(&cur, &l.sha)? {
                Ok(tree) => {
                    let desc = descs.get(&l.lane).map(String::as_str).unwrap_or("");
                    let msg = if desc.trim().is_empty() {
                        format!("Merge lane {}", l.lane)
                    } else {
                        desc.trim().to_string()
                    };
                    cur = git.commit_tree(&tree, &[&cur, &l.sha], &msg, &who)?;
                    MergeOutcome::Merged
                }
                Err(detail) => MergeOutcome::Conflict { detail },
            }
        };
        outcomes.push(LaneMerge {
            lane: l.lane.clone(),
            outcome,
        });
    }
    if &cur == base {
        return Ok((outcomes, None, vec![]));
    }
    let changed = git.diff_names(base, &cur, false)?;
    Ok((outcomes, Some(cur), changed))
}

/// The push gate (design 12.6) for the range `base..sha`.
pub fn push_check(
    git: &Git,
    h: &HygieneConfig,
    sha: &Sha,
    base: Option<&Sha>,
) -> Result<PushCheckReport> {
    let p = Patterns::new(h)?;
    let range = match base {
        Some(b) => format!("{b}..{sha}"),
        None => sha.to_string(),
    };
    let list = commits(git, &range)?;
    let mut checks = Vec::new();
    let mut check = |name: &str, detail: Vec<String>| {
        checks.push(GateCheck {
            name: name.to_string(),
            ok: detail.is_empty(),
            detail,
        })
    };
    check("attribution", attribution_findings(&p, &list));

    // Every path any commit of the range touches: a file added and removed
    // again inside the range still travels in the history.
    let touched = git.run(&[
        "log",
        "--format=",
        "--name-only",
        "-z",
        "--no-renames",
        "-m",
        &range,
        "--",
    ])?;
    let paths: BTreeSet<&str> = touched
        .split(['\0', '\n'])
        .filter(|s| !s.is_empty())
        .collect();
    check(
        "paths",
        paths
            .iter()
            .filter(|path| p.forbidden_hit(path))
            .map(|path| format!("forbidden path {path}"))
            .collect(),
    );

    // Added lines, per commit and file. A hit names the pattern, never the text.
    let patch = git.run(&[
        "log",
        "--format=commit %h",
        "-p",
        "-U0",
        "--no-color",
        "--no-ext-diff",
        "--no-renames",
        &range,
        "--",
    ])?;
    let mut secrets = BTreeSet::new();
    let (mut commit, mut file) = (String::new(), String::new());
    for line in patch.lines() {
        if let Some(c) = line.strip_prefix("commit ") {
            commit = c.to_string();
        } else if let Some(f) = line.strip_prefix("+++ ") {
            file = f.strip_prefix("b/").unwrap_or(f).to_string();
        } else if let Some(added) = line.strip_prefix('+') {
            for (name, re) in &p.secrets {
                if re.is_match(added) {
                    secrets.insert(format!(
                        "commit {commit}: {file} adds a line matching {name}"
                    ));
                }
            }
        }
    }
    check("secrets", secrets.into_iter().collect());

    let numstat = git.run(&[
        "log",
        "--format=commit %h",
        "--numstat",
        "--no-renames",
        &range,
        "--",
    ])?;
    let mut binaries = BTreeSet::new();
    let mut commit = String::new();
    for line in numstat.lines() {
        if let Some(c) = line.strip_prefix("commit ") {
            commit = c.to_string();
        } else if let Some(path) = line.strip_prefix("-\t-\t") {
            binaries.insert(format!("commit {commit}: binary file {path}"));
        }
    }
    check("binaries", binaries.into_iter().collect());

    if h.fsck {
        let mut args = vec!["fsck", "--no-dangling", "--no-progress", "--no-reflogs"];
        if !h.fsck_full {
            args.push("--connectivity-only");
        }
        let detail = match git.run(&args) {
            Ok(out) => out
                .lines()
                .filter(|l| !l.trim().is_empty() && !l.starts_with("notice:"))
                .take(20)
                .map(str::to_string)
                .collect(),
            Err(e) => {
                // An old commit graph names commits that are gone; the
                // objects themselves may be fine.
                let mut plain = vec!["-c", "core.commitGraph=false"];
                plain.extend(&args);
                vec![match git.run(&plain) {
                    Ok(_) => format!(
                        "only the commit graph is out of date, all objects are good; repair it: \
                         git --git-dir={0} commit-graph write --reachable",
                        git.dir().display()
                    ),
                    Err(_) => e.to_string(),
                }]
            }
        };
        check("fsck", detail);
    }

    check(
        "fast-forward",
        match base {
            Some(b) if !git.is_ancestor(b, sha)? => vec![format!(
                "{} does not contain the last pushed commit {}",
                sha.short(),
                b.short()
            )],
            _ => vec![],
        },
    );
    Ok(PushCheckReport {
        sha: sha.clone(),
        base: base.cloned(),
        ok: checks.iter().all(|c| c.ok),
        commits: list.len() as u32,
        checks,
    })
}

/// `<leg>: <command>` lines as [`JobMeta::only`].
fn by_leg(commands: &[String]) -> BTreeMap<String, Vec<String>> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (leg, c) in commands.iter().filter_map(|c| c.split_once(": ")) {
        out.entry(leg.to_string()).or_default().push(c.to_string());
    }
    out
}

/// What a finished batch job says about its base.
fn base_report(rec: &JobRec, verdict: Verdict) -> BaseReport {
    let commands: Vec<OnBase> = rec
        .legs
        .values()
        .flat_map(|l| l.on_base.iter().map(move |f| (l, f)))
        .filter(|(_, f)| f.outcome == BaseOutcome::FailsToo)
        .map(|(l, f)| OnBase {
            command: format!("{}: {}", l.leg, f.command),
            text: format!("{}: {}", l.leg, f.text()),
        })
        .collect();
    // For each lane every leg has to agree.
    let failed = || {
        rec.legs
            .values()
            .filter(|l| l.verdict == Some(Verdict::Fail))
    };
    let mergeable = rec
        .meta
        .lanes
        .iter()
        .filter(|lane| failed().all(|l| l.mergeable.contains(lane)))
        .cloned()
        .collect();
    BaseReport {
        only: verdict == Verdict::Fail && !commands.is_empty(),
        commands,
        mergeable,
    }
}

const CHECKOUT_KEY: &str = "queue_checkout";

/// A fast-forward `queue.checkout` has not followed yet.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct CheckoutDebt {
    /// The commit its files and index are at.
    from: Sha,
    to: Sha,
    /// The reason the alert was written for.
    #[serde(default)]
    told: Option<String>,
}

impl Core {
    pub(crate) fn git(&self) -> std::result::Result<Git, EngineError> {
        self.cfg
            .queue
            .git_dir
            .as_ref()
            .map(Git::new)
            .ok_or_else(|| {
                EngineError::Usage("queue.git_dir is not configured on the server".to_string())
            })
    }

    /// Runs blocking git work off the async threads.
    async fn blocking<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        tokio::task::spawn_blocking(f)
            .await
            .map_err(|e| anyhow!("git task failed: {e}"))?
    }

    pub(crate) async fn mq_load(&self) -> Result<()> {
        let mut st = self.mq.lock().await;
        let mut queue: Queue = match self.db.kv_get("queue").await? {
            Some(s) => serde_json::from_str(&s).context("the stored merge queue")?,
            None => Queue::new(self.cfg.queue.tuning.clone()),
        };
        queue.set_config(self.cfg.queue.tuning.clone());
        st.pending = match self.db.kv_get("queue_pending").await? {
            Some(s) => serde_json::from_str(&s).unwrap_or_default(),
            None => VecDeque::new(),
        };
        st.shadow = match self.db.kv_get("queue_shadow").await? {
            Some(s) => serde_json::from_str(&s).unwrap_or_default(),
            None => Shadow::default(),
        };
        // Requests whose answers were lost with the old process.
        for a in queue.pending_actions() {
            if !st.pending.contains(&a) {
                st.pending.push_back(a);
            }
        }
        st.queue = Some(queue);
        // The last fast-forward may have been cut off before the checkout
        // followed. No reason not to start.
        if let Err(e) = self.sync_checkout(true).await {
            tracing::error!("the queue's checkout: {e:#}");
        }
        Ok(())
    }

    async fn mq_save(&self, st: &MqState) -> Result<()> {
        let queue = st.queue.as_ref().expect("loaded at start");
        *self.main_now.lock().expect("not poisoned") = queue.main().cloned();
        *self.main_broken.lock().expect("not poisoned") = queue
            .broken_on_main()
            .iter()
            .map(|b| b.text.clone())
            .collect();
        self.db
            .kv_set_many(&[
                ("queue", serde_json::to_string(queue)?),
                ("queue_pending", serde_json::to_string(&st.pending)?),
                ("queue_shadow", serde_json::to_string(&st.shadow)?),
            ])
            .await
    }

    /// Feeds one event; the returned actions are stored with the new queue
    /// state before anything is carried out.
    async fn mq_step(
        &self,
        st: &mut MqState,
        ev: Event,
    ) -> Result<std::result::Result<(), QueueError>> {
        let now = self.clock.now();
        let queue = st.queue.as_mut().expect("loaded at start");
        match queue.step(now, ev) {
            Ok(actions) => {
                st.pending.extend(actions);
                self.mq_save(st).await?;
                Ok(Ok(()))
            }
            Err(e) => Ok(Err(e)),
        }
    }

    /// Carries out the pending actions in order.
    async fn mq_drain(&self, st: &mut MqState) -> Result<()> {
        let mode = self.cfg.queue.mode;
        while let Some(action) = st.pending.pop_front() {
            let passive = matches!(
                action,
                Action::Ledger { .. } | Action::Record { .. } | Action::Alert { .. }
            );
            if mode != QueueMode::Off || passive {
                if let Err(e) = self.mq_perform(st, action.clone()).await {
                    // Still owed: try again on the next turn.
                    st.pending.push_front(action);
                    return Err(e);
                }
            }
            self.mq_save(st).await?;
        }
        Ok(())
    }

    async fn mq_perform(&self, st: &mut MqState, action: Action) -> Result<()> {
        let now = self.clock.now();
        match action {
            Action::TestMerge { stage, base, lanes } => {
                let git = self.git().map_err(|e| anyhow!("{e}"))?;
                let cfg = self.cfg.clone();
                let descs: BTreeMap<String, String> = st
                    .queue
                    .as_ref()
                    .expect("loaded")
                    .view()
                    .entries
                    .into_iter()
                    .filter(|e| matches!(e.state, EntryState::Waiting | EntryState::Testing))
                    .map(|e| (e.lane, e.desc))
                    .collect();
                let (b, l) = (base.clone(), lanes.clone());
                let (outcomes, tip, changed_paths) = self
                    .blocking(move || test_merge(&git, &cfg, &b, &l, &descs, now))
                    .await?;
                self.emit_full(
                    "queue.test-merge",
                    None,
                    None,
                    None,
                    "queue",
                    json!({"stage": stage, "base": base, "tip": tip, "outcomes": outcomes,
                           "changed_paths": changed_paths.len()}),
                )
                .await?;
                let ev = Event::TestMergeResult {
                    stage,
                    outcomes,
                    tip,
                    changed_paths,
                };
                if let Err(e) = self.mq_step(st, ev).await? {
                    tracing::error!("the queue refused a test-merge result: {e}");
                }
            }
            Action::StartBatchJob {
                stage,
                base,
                tip,
                lanes,
                arches,
                extra_legs,
                only,
            } => {
                // A restart can ask twice: one job per stage and tip. A job
                // the queue has had its answer from is not it: after an
                // infrastructure error the same stage asks for a new one.
                let existing = self
                    .db
                    .list_jobs(&crate::engine::store::JobFilter {
                        kind: Some("queue-batch".to_string()),
                        sha: Some(tip.to_string()),
                        limit: 50,
                        ..Default::default()
                    })
                    .await?
                    .into_iter()
                    .find(|(_, m)| m.stage == Some(stage.0) && !m.queue_reported)
                    .map(|(j, _)| j.id);
                let job = match existing {
                    Some(id) => id,
                    None => {
                        let spec = JobSpec {
                            kind: JobKind::QueueBatch,
                            sha: tip.clone(),
                            suites: self.cfg.queue.suites.clone(),
                            arches,
                            kcfg: None,
                            board: None,
                            cmdline: None,
                            machine: None,
                            checks: vec![],
                            env: BTreeMap::new(),
                            priority: 0,
                            card_key: None,
                            lane: None,
                            full: false,
                            fresh: false,
                            keep: false,
                            keep_output: false,
                            perf: None,
                        };
                        let queue = st.queue.as_ref().expect("loaded");
                        let lane_shas = queue
                            .view()
                            .entries
                            .into_iter()
                            .filter(|e| e.state == EntryState::Testing && lanes.contains(&e.lane))
                            .map(|e| (e.lane, e.sha))
                            .collect();
                        let meta = JobMeta {
                            lane_shas,
                            stage: Some(stage.0),
                            lanes,
                            base: Some(base),
                            extra_legs,
                            only: by_leg(&only),
                            ..Default::default()
                        };
                        self.create_job(spec, "queue", meta)
                            .await
                            .map_err(|e| anyhow!("starting the batch job: {e}"))?
                            .id
                    }
                };
                if let Err(e) = self.mq_step(st, Event::JobStarted { stage, job }).await? {
                    tracing::error!("the queue refused a job start: {e}");
                }
            }
            Action::CancelJob { job, .. } => {
                if let Some(job) = job {
                    match self
                        .cancel_job(&job, "queue", true, "its stage was discarded")
                        .await
                    {
                        Ok(_) | Err(EngineError::Conflict(_)) | Err(EngineError::NotFound(_)) => {}
                        Err(e) => return Err(anyhow!("cancelling {job}: {e}")),
                    }
                    self.mark_reported(&job).await?;
                }
            }
            Action::FastForward {
                main_from,
                main_to,
                lanes,
            } => match self.cfg.queue.mode {
                QueueMode::Live => {
                    let git = self.git().map_err(|e| anyhow!("{e}"))?;
                    let name = self.cfg.queue.main_ref.clone();
                    let (from, to) = (main_from.clone(), main_to.clone());
                    // Written before the ref moves: a crash in between
                    // leaves the note that the checkout has to follow.
                    self.owe_checkout(&main_from, &main_to).await?;
                    let why = format!("fleet queue: merged {}", lanes.join(" "));
                    let moved = self
                        .blocking(move || {
                            if git.rev_parse(&name)?.as_ref() == Some(&to) {
                                return Ok(Ok(())); // done before a restart
                            }
                            git.update_ref(&name, &to, &from, &why)
                        })
                        .await?;
                    match moved {
                        Ok(()) => {
                            self.emit_full(
                                "queue.fast-forward",
                                None,
                                None,
                                None,
                                "queue",
                                json!({"ref": self.cfg.queue.main_ref, "from": main_from,
                                       "to": main_to, "lanes": lanes}),
                            )
                            .await?;
                            self.sync_checkout(true).await?;
                            self.note_main_keys(&main_to).await?;
                        }
                        Err(reason) => {
                            self.unowe_checkout(&main_from, &main_to).await?;
                            self.emit_full(
                                "queue.fast-forward-refused",
                                None,
                                None,
                                None,
                                "queue",
                                json!({"from": main_from, "to": main_to, "reason": reason}),
                            )
                            .await?;
                            let ev = Event::FastForwardRefused {
                                tip: main_to,
                                reason,
                            };
                            if let Err(e) = self.mq_step(st, ev).await? {
                                tracing::error!("the queue refused a fast-forward answer: {e}");
                            }
                        }
                    }
                }
                QueueMode::Shadow => {
                    st.shadow.main = Some(main_to.clone());
                    self.emit_full(
                        "queue.shadow-verdict",
                        None,
                        None,
                        None,
                        "queue",
                        json!({"would": "fast-forward", "ref": self.cfg.queue.main_ref,
                               "from": main_from, "to": main_to, "lanes": lanes}),
                    )
                    .await?;
                }
                QueueMode::Off => {}
            },
            Action::Ledger { line } => {
                let path = self.cfg.state_dir().join("queue.log");
                let text = format!("{now} {line}\n");
                let _ = self
                    .blocking(move || {
                        use std::io::Write;
                        if let Some(d) = path.parent() {
                            std::fs::create_dir_all(d)?;
                        }
                        let mut f = std::fs::OpenOptions::new()
                            .create(true)
                            .append(true)
                            .open(&path)?;
                        f.write_all(text.as_bytes())?;
                        Ok(())
                    })
                    .await;
                self.emit_full(
                    "queue.ledger",
                    None,
                    None,
                    None,
                    "queue",
                    json!({"line": line}),
                )
                .await?;
            }
            Action::Record { kind, detail } => {
                self.emit_full(&kind, None, None, None, "queue", detail)
                    .await?;
            }
            Action::Alert { message } => {
                self.emit_full(
                    "alert.queue",
                    None,
                    None,
                    None,
                    "queue",
                    json!({"message": message}),
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn checkout_debt(&self) -> Result<Option<CheckoutDebt>> {
        Ok(match self.db.kv_get(CHECKOUT_KEY).await? {
            Some(s) => serde_json::from_str(&s).ok(),
            None => None,
        })
    }

    async fn owe_checkout(&self, from: &Sha, to: &Sha) -> Result<()> {
        if self.cfg.queue.checkout.is_none() || from == to {
            return Ok(());
        }
        // Somebody may have dealt with the last one by hand since.
        self.sync_checkout(true).await?;
        // What an earlier fast-forward still owes is paid with this one.
        let old = self.checkout_debt().await?;
        let debt = match old {
            Some(d) if &d.to == to => d,
            Some(d) if &d.to == from => CheckoutDebt {
                from: d.from,
                to: to.clone(),
                told: None,
            },
            _ => CheckoutDebt {
                from: from.clone(),
                to: to.clone(),
                told: None,
            },
        };
        self.db
            .kv_set(CHECKOUT_KEY, &serde_json::to_string(&debt)?)
            .await
    }

    /// The ref did not move after all.
    async fn unowe_checkout(&self, from: &Sha, to: &Sha) -> Result<()> {
        match self.checkout_debt().await? {
            Some(d) if &d.to == to && &d.from == from => self.db.kv_del(CHECKOUT_KEY).await,
            Some(d) if &d.to == to => {
                let d = CheckoutDebt {
                    to: from.clone(),
                    ..d
                };
                self.db
                    .kv_set(CHECKOUT_KEY, &serde_json::to_string(&d)?)
                    .await
            }
            _ => Ok(()),
        }
    }

    /// Brings `queue.checkout` to where the last fast-forward moved main.
    ///
    /// Main is moved first and stays moved even if this is refused: the
    /// merge was tested and is right, and somebody's unfinished edit is no
    /// reason to stop the queue. The debt is stored, and tried again with
    /// the next fast-forward, at the start of the server and once a minute;
    /// the alert is written once per reason.
    pub(crate) async fn sync_checkout(&self, now: bool) -> Result<()> {
        let Some(path) = self.cfg.queue.checkout.clone() else {
            return Ok(());
        };
        let Some(debt) = self.checkout_debt().await? else {
            return Ok(());
        };
        let t = self.clock.now();
        {
            let mut last = self.checkout_tried.lock().expect("not poisoned");
            if !now && t - *last < 60 {
                return Ok(());
            }
            *last = t;
        }
        let git = self.git().map_err(|e| anyhow!("{e}"))?;
        let branch = self.cfg.queue.main_ref.clone();
        let d = debt.clone();
        let done = self
            .blocking(move || {
                let main = git.rev_parse(&branch)?;
                if main.as_ref() == Some(&d.from) {
                    return Ok(None); // not moved yet: the action is still pending
                }
                let c = crate::git::Checkout::new(path);
                let command = c.command(&d.from, &d.to);
                let res = match c.sync(&branch, &d.from, &d.to) {
                    Ok(r) => r,
                    Err(e) => crate::git::Synced::Refused(format!("{e:#}")),
                };
                Ok(Some((res, command)))
            })
            .await?;
        let Some((res, command)) = done else {
            return Ok(());
        };
        use crate::git::Synced;
        match res {
            Synced::Done | Synced::OtherBranch => {
                self.db.kv_del(CHECKOUT_KEY).await?;
                let what = if res == Synced::Done {
                    "queue.checkout-synced"
                } else {
                    "queue.checkout-other-branch"
                };
                let detail = json!({"from": debt.from, "to": debt.to});
                self.emit_full(what, None, None, None, "queue", detail)
                    .await?;
            }
            Synced::Refused(why) if debt.told.as_ref() != Some(&why) => {
                let message = format!(
                    "main was moved to {}, but the files of the checkout could not follow: {why}. \
                     Nothing there was changed; it looks as if it reverted the merge, so do not commit there. \
                     Move what is in the way aside, then run: {command}",
                    debt.to.short()
                );
                self.emit_full(
                    "alert.queue-checkout",
                    None,
                    None,
                    None,
                    "queue",
                    json!({"message": message, "reason": why, "fix": command}),
                )
                .await?;
                let debt = CheckoutDebt {
                    told: Some(why),
                    ..debt
                };
                self.db
                    .kv_set(CHECKOUT_KEY, &serde_json::to_string(&debt)?)
                    .await?;
            }
            Synced::Refused(_) => {}
        }
        Ok(())
    }

    async fn mark_reported(&self, job: &JobId) -> Result<()> {
        if let Some(mut rec) = self.db.load_job(job).await? {
            if !rec.meta.queue_reported {
                rec.meta.queue_reported = true;
                // An open job is also in memory; keep both in step.
                if let Some(j) = self.engine.lock().await.jobs.get_mut(job) {
                    j.meta.queue_reported = true;
                }
                self.db.save_job(&rec.job, &rec.meta).await?;
            }
        }
        Ok(())
    }

    /// The keys of the job that tested `sha` are main's keys now (10.5).
    async fn note_main_keys(&self, sha: &Sha) -> Result<()> {
        let jobs = self
            .db
            .list_jobs(&crate::engine::store::JobFilter {
                sha: Some(sha.to_string()),
                limit: 20,
                ..Default::default()
            })
            .await?;
        let now = self.clock.now();
        for (job, _) in jobs {
            if job.verdict != Some(Verdict::Pass) {
                continue;
            }
            if let Some(rec) = self.db.load_job(&job.id).await? {
                for leg in rec.legs.values() {
                    if let Some(key) = &leg.key {
                        self.db
                            .add_main_key(key, leg.arch, sha.as_str(), now)
                            .await?;
                    }
                }
            }
            break;
        }
        Ok(())
    }

    /// One turn of the queue: report finished batch jobs, notice moved
    /// branches, tick with the current main, and carry out what follows.
    /// Called from the server tick; tests call it directly.
    pub async fn mq_pump(&self) -> Result<()> {
        if self.cfg.queue.mode == QueueMode::Off {
            return Ok(());
        }
        let git = self.git().map_err(|e| anyhow!("{e}"))?;
        let mut st = self.mq.lock().await;
        self.mq_drain(&mut st).await?;
        self.sync_checkout(false).await?;

        for id in self.db.unreported_queue_jobs().await? {
            let Some(rec) = self.db.load_job(&id).await? else {
                continue;
            };
            if let Some(stage) = rec.meta.stage {
                let verdict = rec.job.verdict.unwrap_or(Verdict::Cancelled);
                // Policy 4.2: only architectures whose ledger gave a verdict count.
                let arches: Vec<Arch> = Arch::ALL
                    .into_iter()
                    .filter(|a| {
                        rec.legs.get(a.as_str()).is_some_and(|l| {
                            matches!(l.verdict, Some(Verdict::Pass | Verdict::Fail))
                        })
                    })
                    .collect();
                let mut summary = LedgerSummary::default();
                rec.legs.values().for_each(|l| summary.add(&l.summary));
                let base = base_report(&rec, verdict);
                let known = |leg: &str, c: &str| {
                    let name = format!("{leg}: {c}");
                    base.commands.iter().any(|b| b.command == name)
                };
                let culprit_commands: Vec<String> = rec
                    .legs
                    .values()
                    .flat_map(|l| l.failed.iter().map(move |c| (&l.leg, c)))
                    .filter(|(l, c)| !known(l, c))
                    .map(|(l, c)| format!("{l}: {c}"))
                    .collect();
                let base = BaseReport {
                    only: base.only && culprit_commands.is_empty(),
                    ..base
                };
                let mut blamed: BTreeMap<String, Vec<String>> = BTreeMap::new();
                for (lane, of) in rec.legs.values().flat_map(|l| &l.blamed) {
                    blamed.entry(lane.clone()).or_default().extend(of.clone());
                }
                let ev = Event::JobFinished {
                    blamed,
                    base,
                    summary: (summary.planned > 0).then(|| summary.text()),
                    stage: StageId(stage),
                    verdict,
                    arches,
                    flaky_ok: rec.legs.values().any(|l| !l.flaky_ok.is_empty()),
                    culprit_commands,
                };
                if let Err(e) = self.mq_step(&mut st, ev).await? {
                    tracing::error!("the queue refused a job result: {e}");
                }
            }
            self.mark_reported(&id).await?;
            self.mq_drain(&mut st).await?;
        }

        let live: Vec<(String, Sha)> = st
            .queue
            .as_ref()
            .expect("loaded")
            .view()
            .entries
            .into_iter()
            .filter(|e| matches!(e.state, EntryState::Waiting | EntryState::Testing))
            .map(|e| (e.lane, e.sha))
            .collect();
        let prefix = self.cfg.queue.lane_ref_prefix.clone();
        let main_ref = self.cfg.queue.main_ref.clone();
        let g = git.clone();
        let lanes = live.clone();
        let (tips, real_main) = self
            .blocking(move || {
                let mut tips = Vec::new();
                for (lane, _) in &lanes {
                    tips.push(g.rev_parse(&format!("{prefix}{lane}"))?);
                }
                Ok((tips, g.rev_parse(&main_ref)?))
            })
            .await?;
        for ((lane, sha), tip) in live.into_iter().zip(tips) {
            if tip.as_ref() != Some(&sha) {
                let _ = self
                    .mq_step(&mut st, Event::BranchMoved { lane, tip })
                    .await?;
            }
        }
        let Some(real_main) = real_main else {
            return Err(anyhow!(
                "{} does not exist in the git dir",
                self.cfg.queue.main_ref
            ));
        };
        let main = if self.cfg.queue.mode == QueueMode::Shadow {
            if st.shadow.real.as_ref() != Some(&real_main) {
                st.shadow.real = Some(real_main.clone());
                st.shadow.main = Some(real_main.clone());
            }
            st.shadow.main.clone().unwrap_or(real_main)
        } else {
            real_main
        };
        // Timing benchmarks hold hosts: no speculation meanwhile (12.3). A
        // test shard that runs alone is over in minutes and does not count.
        let quiet = {
            let leases = self.db.leases().await?;
            let eng = self.engine.lock().await;
            leases.iter().any(|l| {
                let shard = eng
                    .task(&l.holder)
                    .is_some_and(|t| t.spec.kind == TaskKind::TestShard);
                l.kind == Exclusive::Quiet && !shard
            })
        };
        let depth_limit = if quiet {
            1
        } else {
            self.cfg.queue.depth.max(1)
        };
        if let Err(e) = self
            .mq_step(&mut st, Event::Tick { main, depth_limit })
            .await?
        {
            tracing::error!("the queue refused a tick: {e}");
        }
        self.mq_drain(&mut st).await?;
        self.bump();
        Ok(())
    }

    /// The commit local main points at, for `compare --against main`.
    pub async fn main_sha(&self) -> std::result::Result<Sha, EngineError> {
        let git = self.git().map_err(|_| {
            EngineError::Usage(
                "`main` cannot be resolved: queue.git_dir is not configured; name a full sha"
                    .to_string(),
            )
        })?;
        let name = self.cfg.queue.main_ref.clone();
        let shown = name.clone();
        self.blocking(move || git.rev_parse(&name))
            .await?
            .ok_or_else(|| EngineError::NotFound(format!("{shown} does not exist in the git dir")))
    }

    // ---------------------------------------------------------- client side

    pub async fn queue_status(&self) -> Result<QueueStatus> {
        let st = self.mq.lock().await;
        let q = st.queue.as_ref().expect("loaded at start");
        let mut view = q.view();
        for stage in view.train.iter_mut().flat_map(|t| &mut t.stages) {
            if let Some(job) = &stage.job {
                stage.job_state = self.job_rec(job).await.ok().map(|r| r.job.state);
            }
        }
        let lanes: Vec<String> = view
            .entries
            .iter()
            .filter(|e| matches!(e.state, EntryState::Waiting | EntryState::Testing))
            .map(|e| e.lane.clone())
            .collect();
        Ok(QueueStatus {
            perf: self.perf_notes(&lanes).await?,
            view,
            mode: self.cfg.queue.mode.as_str().to_string(),
            pause_reason: q.pause_reason().map(str::to_string),
            main: q.main().cloned(),
            last_push: self.db.kv_get("last_push").await?.map(Sha::new),
        })
    }

    async fn queue_event(&self, ev: Event) -> std::result::Result<QueueStatus, EngineError> {
        {
            let mut st = self.mq.lock().await;
            self.mq_step(&mut st, ev).await?.map_err(queue_err)?;
            self.mq_drain(&mut st).await?;
        }
        self.bump();
        Ok(self.queue_status().await?)
    }

    pub async fn queue_add(
        &self,
        req: QueueAddRequest,
        actor: &str,
    ) -> std::result::Result<QueueStatus, EngineError> {
        let lane_ok = !req.lane.is_empty()
            && !req.lane.contains("..")
            && !req.lane.starts_with('-')
            && req
                .lane
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/'));
        if !lane_ok {
            return Err(EngineError::Usage(format!(
                "lane name {:?} is not usable",
                req.lane
            )));
        }
        let p = Patterns::new(&self.cfg.hygiene)?;
        if p.attribution_hit(&req.desc) {
            return Err(EngineError::Refused(
                "the description carries a forbidden attribution; it would become a merge commit message"
                    .to_string(),
            ));
        }
        let git = self.git()?;
        let name = format!("{}{}", self.cfg.queue.lane_ref_prefix, req.lane);
        let branch_tip = self.blocking(move || git.rev_parse(&name)).await?;
        self.queue_event(Event::Add(NewEntry {
            lane: req.lane,
            sha: req.sha,
            desc: req.desc,
            priority: req.priority,
            added_by: actor.to_string(),
            card_key: req.card_key,
            branch_tip,
        }))
        .await
    }

    pub async fn queue_remove(
        &self,
        lane: &str,
        actor: &str,
    ) -> std::result::Result<QueueStatus, EngineError> {
        self.queue_event(Event::Remove {
            lane: lane.to_string(),
            reason: format!("removed by {actor}"),
            by: actor.to_string(),
        })
        .await
    }

    pub async fn queue_pause(
        &self,
        on: bool,
        reason: &str,
        actor: &str,
    ) -> std::result::Result<QueueStatus, EngineError> {
        let ev = if on {
            Event::Pause {
                reason: if reason.is_empty() {
                    format!("paused by {actor}")
                } else {
                    format!("{reason} (by {actor})")
                },
            }
        } else {
            Event::Resume
        };
        let out = self.queue_event(ev).await?;
        self.emit_full(
            if on { "queue.pause" } else { "queue.resume" },
            None,
            None,
            None,
            actor,
            json!({"reason": reason}),
        )
        .await?;
        Ok(out)
    }

    pub async fn queue_batch_size(
        &self,
        k: Option<u32>,
        actor: &str,
    ) -> std::result::Result<QueueStatus, EngineError> {
        if k == Some(0) {
            return Err(EngineError::Usage(
                "the batch size must be at least 1".to_string(),
            ));
        }
        let out = self.queue_event(Event::SetBatchSize { size: k }).await?;
        self.emit_full("queue.batch-size", None, None, None, actor, json!({"k": k}))
            .await?;
        Ok(out)
    }

    /// The push gate for `base..sha`, where base is the last recorded push
    /// (or `queue.push_base_ref` before the first one).
    pub async fn push_check(
        &self,
        sha: &Sha,
        actor: &str,
    ) -> std::result::Result<PushCheckReport, EngineError> {
        if !sha.is_full() {
            return Err(EngineError::Usage(
                "a full 40-hex sha is needed".to_string(),
            ));
        }
        let git = self.git()?;
        let last = self.db.kv_get("last_push").await?.map(Sha::new);
        let base_ref = self.cfg.queue.push_base_ref.clone();
        let hygiene = self.cfg.hygiene.clone();
        let s = sha.clone();
        let report = self
            .blocking(move || {
                if git.rev_parse(s.as_str())?.as_ref() != Some(&s) {
                    return Ok(None);
                }
                let base = match (last, base_ref) {
                    (Some(l), _) => Some(l),
                    (None, Some(r)) => git.rev_parse(&r)?,
                    (None, None) => None,
                };
                // A recorded push that is gone from the git dir cannot be a base.
                let base = match base {
                    Some(b) if git.rev_parse(b.as_str())?.is_some() => Some(b),
                    _ => None,
                };
                push_check(&git, &hygiene, &s, base.as_ref()).map(Some)
            })
            .await?;
        let Some(report) = report else {
            return Err(EngineError::NotFound(format!(
                "no commit {sha} in the git dir"
            )));
        };
        if report.ok {
            self.db.kv_set("push_checked", sha.as_str()).await?;
        }
        self.emit_full(
            "queue.push-check",
            None,
            None,
            None,
            actor,
            json!({"sha": sha, "base": report.base, "ok": report.ok, "commits": report.commits,
                   "failed": report.checks.iter().filter(|c| !c.ok).map(|c| &c.name).collect::<Vec<_>>()}),
        )
        .await?;
        Ok(report)
    }

    /// Records that the caller pushed `sha`. Only a sha whose gate passed.
    pub async fn push_done(
        &self,
        sha: &Sha,
        actor: &str,
    ) -> std::result::Result<PushDone, EngineError> {
        if self.db.kv_get("push_checked").await?.as_deref() != Some(sha.as_str()) {
            return Err(EngineError::Refused(format!(
                "{} has no passing push-check; run push-check first",
                sha.short()
            )));
        }
        let previous = self.db.kv_get("last_push").await?.map(Sha::new);
        self.db.kv_set("last_push", sha.as_str()).await?;
        self.emit_full(
            "queue.push-done",
            None,
            None,
            None,
            actor,
            json!({"sha": sha, "previous": previous}),
        )
        .await?;
        Ok(PushDone {
            sha: sha.clone(),
            previous,
        })
    }
}
