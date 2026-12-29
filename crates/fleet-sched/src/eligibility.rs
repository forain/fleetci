//! Eligibility (design 7.2.1): may this host run this task at all?
//!
//! Eligibility looks at configuration, state and leases, not at live load;
//! that is admission (7.2.2).

use crate::skip::SkipLists;
use crate::state::{is_quiet_shard, HostState, QueuedTask};
use crate::SchedError;
use fleet_proto::{
    Accel, Arch, Exclusive, ImagePolicy, MachineId, MachineState, MachineTag, TaskId, TaskKind,
    TaskSpec, Ts,
};
use serde::{Deserialize, Serialize};

/// Where the images of a placed task come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ImageSource {
    /// The task uses no images, or produces them.
    None,
    /// The image set of the task's key is already complete on the host.
    Local,
    /// The host has to build the key itself first (policy 4.3).
    BuildHere,
    /// The host receives the image set (`receives_images`).
    Transfer,
}

/// Why a host is not eligible for a task.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "why", rename_all = "kebab-case")]
pub enum Ineligible {
    /// Offline, draining, quarantined, away, rebooting or needs an upgrade.
    NotOnline { state: MachineState },
    /// The worker has not registered, so its capabilities are unknown.
    NotRegistered,
    /// The machine offers none of the task's accelerations for its arch.
    ArchAccel,
    /// The machine lacks the role the task needs.
    MissingTag { tag: MachineTag },
    /// A command of the task is on the host's skip list.
    SkipListed { command: String, reason: String },
    /// The task must test images built on the host, and the host is not a
    /// builder for the arch.
    NotABuilder,
    /// The host neither receives images nor builds them for the arch.
    NoImageSource,
    /// An image transfer to a host that does not receive images.
    ImageTransferForbidden,
    /// The task needs cargo and the host has none.
    NeedsCargo,
    /// The worker's config has no such check or board (or it is too old to
    /// say so).
    NotConfigured { capability: String },
    /// The task is pinned to another machine.
    PinnedElsewhere { pin: MachineId },
    /// Another task holds an exclusive lease on the host.
    LeaseHeld { kind: Exclusive, holder: TaskId },
    /// The task failed here twice for infrastructure reasons (8.5).
    RetryExcluded,
    /// The task needs more cpus or memory than the machine has.
    TooSmall,
}

impl std::fmt::Display for Ineligible {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Ineligible::NotOnline { state } => {
                write!(f, "is {}", format!("{state:?}").to_lowercase())
            }
            Ineligible::NotRegistered => write!(f, "has never connected"),
            Ineligible::ArchAccel => write!(f, "cannot run guests of this architecture"),
            Ineligible::MissingTag { tag } => write!(f, "has not the role {tag:?}"),
            Ineligible::SkipListed { command, reason } => {
                write!(f, "may not run {command}: {reason}")
            }
            Ineligible::NotABuilder => write!(f, "does not build the images it would test"),
            Ineligible::NoImageSource => write!(f, "can neither get nor build the images"),
            Ineligible::ImageTransferForbidden => write!(f, "receives no images"),
            Ineligible::NeedsCargo => write!(f, "has no cargo"),
            Ineligible::NotConfigured { capability } => write!(f, "is not set up for {capability}"),
            Ineligible::PinnedElsewhere { pin } => write!(f, "the task is only for {pin}"),
            Ineligible::LeaseHeld { holder, .. } => write!(f, "is held for {holder}"),
            Ineligible::RetryExcluded => {
                write!(
                    f,
                    "is left out for now: it failed, refused or is in use by the farm scripts"
                )
            }
            Ineligible::TooSmall => write!(f, "is too small"),
        }
    }
}

/// What an eligible host would give the task.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Eligible {
    /// The acceleration the task's guests get; `None` for a task without guests.
    pub accel: Option<Accel>,
    pub image: ImageSource,
    /// A build on a host that is no regular builder (an overflow builder):
    /// the placement decides whether it is worth it.
    #[serde(default)]
    pub overflow: bool,
}

fn builder_tag(arch: Arch) -> MachineTag {
    match arch {
        Arch::X86_64 => MachineTag::BuilderX86,
        Arch::Aarch64 => MachineTag::BuilderA64,
    }
}

fn tester_tag(arch: Arch) -> MachineTag {
    match arch {
        Arch::X86_64 => MachineTag::TesterX86,
        Arch::Aarch64 => MachineTag::TesterA64,
    }
}

/// Policy 4.3 as a hard check: a task that moves an image to `host` is an
/// error unless the host receives images. The server calls this before it
/// acts on any transfer; [`crate::plan`] reports it as `Decision::Error`.
pub fn check_image_transfer(spec: &TaskSpec, host: &HostState) -> Result<(), SchedError> {
    if spec.kind == TaskKind::FetchArtifact && !host.view.policy.receives_images {
        return Err(SchedError::ImageTransferToNonReceiver {
            task: spec.id.clone(),
            machine: host.id().clone(),
        });
    }
    Ok(())
}

/// Where the task's images would come from on `host`.
fn image_source(spec: &TaskSpec, host: &HostState) -> Result<ImageSource, Ineligible> {
    let req = &spec.requirements;
    if spec.kind == TaskKind::FetchArtifact {
        return if host.view.policy.receives_images {
            Ok(ImageSource::Transfer)
        } else {
            Err(Ineligible::ImageTransferForbidden)
        };
    }
    if spec.kind == TaskKind::Build || req.image_policy == ImagePolicy::NoImages {
        return Ok(ImageSource::None);
    }
    let local = match &spec.key {
        Some(key) => host.has_artifact(key, req.arch, spec.board.as_deref()),
        // Without a key there is nothing to build or send.
        None => true,
    };
    let builder = host.has_tag(builder_tag(req.arch));
    let built = if local {
        ImageSource::Local
    } else {
        ImageSource::BuildHere
    };
    match req.image_policy {
        ImagePolicy::BuildHere if builder => Ok(built),
        ImagePolicy::BuildHere => Err(Ineligible::NotABuilder),
        ImagePolicy::MayReceive if host.view.policy.receives_images => Ok(if local {
            ImageSource::Local
        } else {
            ImageSource::Transfer
        }),
        // A host that does not receive images is never sent one: it tests
        // the key only if it builds it itself.
        // Also one that builds no more: what it has it can test.
        ImagePolicy::MayReceive if builder || local => Ok(built),
        ImagePolicy::MayReceive => Err(Ineligible::NoImageSource),
        ImagePolicy::NoImages => Ok(ImageSource::None),
    }
}

/// Eligibility of `host` for `task` at `now` (7.2.1).
pub fn eligible(
    task: &QueuedTask,
    host: &HostState,
    skips: &SkipLists,
    now: Ts,
) -> Result<Eligible, Ineligible> {
    check(task, host, skips, now, Leases::Count)
}

/// [`eligible`] for a host that empties for shards that run alone, or runs
/// one: those shards and their lease are overlooked. The caller decides
/// whether the task ends before the host is empty or waits for them.
pub(crate) fn eligible_beside_drain(
    task: &QueuedTask,
    host: &HostState,
    skips: &SkipLists,
    now: Ts,
) -> Result<Eligible, Ineligible> {
    check(task, host, skips, now, Leases::BesideDrain)
}

/// [`eligible`] once whatever has the host for itself now is over.
pub(crate) fn eligible_once_free(
    task: &QueuedTask,
    host: &HostState,
    skips: &SkipLists,
    now: Ts,
) -> Result<Eligible, Ineligible> {
    check(task, host, skips, now, Leases::Ignore)
}

/// What [`check`] makes of leases and of tasks that have the host for
/// themselves.
#[derive(Clone, Copy, PartialEq)]
enum Leases {
    Count,
    /// Those of shards that run alone are overlooked.
    BesideDrain,
    Ignore,
}

fn check(
    task: &QueuedTask,
    host: &HostState,
    skips: &SkipLists,
    now: Ts,
    leases: Leases,
) -> Result<Eligible, Ineligible> {
    let spec = &task.spec;
    let req = &spec.requirements;

    if let Some(pin) = &req.pin {
        if pin != host.id() {
            return Err(Ineligible::PinnedElsewhere { pin: pin.clone() });
        }
    }
    if host.view.state != MachineState::Online {
        return Err(Ineligible::NotOnline {
            state: host.view.state,
        });
    }
    let Some(info) = &host.view.info else {
        return Err(Ineligible::NotRegistered);
    };
    if task.excluded_hosts.contains(host.id()) {
        return Err(Ineligible::RetryExcluded);
    }
    // A quiet lease shuts the host for everything else; so does a device
    // lease, because the machine is about to leave for its device boot.
    // Shards that run alone share theirs: they run one after the other.
    let shares = is_quiet_shard(spec) || leases == Leases::BesideDrain;
    let count = leases != Leases::Ignore;
    if let Some(l) = host
        .live_leases(now)
        .find(|l| count && l.holder != spec.id && !(l.shards && shares))
    {
        return Err(Ineligible::LeaseHeld {
            kind: l.kind,
            holder: l.holder.clone(),
        });
    }
    // The same while such a task runs there, lease or not: it may have
    // started at once on an idle host.
    let alone = |s: &fleet_proto::TaskSpec| s.requirements.exclusive != Exclusive::None;
    if let Some(t) = host.active.iter().find(|t| {
        count && alone(&t.spec) && t.spec.id != spec.id && !(shares && is_quiet_shard(&t.spec))
    }) {
        return Err(Ineligible::LeaseHeld {
            kind: t.spec.requirements.exclusive,
            holder: t.spec.id.clone(),
        });
    }

    let accel = if req.accel.is_empty() {
        None
    } else {
        Some(host.accel_for(req).ok_or(Ineligible::ArchAccel)?)
    };

    let tag = match spec.kind {
        TaskKind::Build => Some(builder_tag(req.arch)),
        TaskKind::TestShard | TaskKind::HostTest if accel.is_some() => Some(tester_tag(req.arch)),
        TaskKind::PerfRun => Some(MachineTag::PerfHost),
        _ => None,
    };
    let mut overflow = false;
    if let Some(tag) = tag {
        if !host.has_tag(tag) {
            // An overflow builder: aarch64 image sets only, never a board
            // artifact, and only with cargo.
            overflow = spec.kind == TaskKind::Build
                && req.arch == Arch::Aarch64
                && spec.board.is_none()
                && host.has_tag(MachineTag::OverflowBuilderA64)
                && info.has_cargo;
            if !overflow {
                return Err(Ineligible::MissingTag { tag });
            }
        }
    }
    if spec.kind == TaskKind::DeviceStep
        && !host.has_tag(MachineTag::DeviceLaptop)
        && !host.has_tag(MachineTag::DevicePi)
    {
        let tag = if req.arch == Arch::X86_64 {
            MachineTag::DeviceLaptop
        } else {
            MachineTag::DevicePi
        };
        return Err(Ineligible::MissingTag { tag });
    }

    if (req.needs_cargo || spec.commands.iter().any(|c| c.needs_cargo)) && !info.has_cargo {
        return Err(Ineligible::NeedsCargo);
    }
    if let Some(capability) = spec.capability() {
        if !info.capabilities.contains(&capability) {
            return Err(Ineligible::NotConfigured { capability });
        }
    }
    for c in &spec.commands {
        if let Some(reason) = skips.skip_reason(&c.name, &host.class, Some(host.id())) {
            return Err(Ineligible::SkipListed {
                command: c.name.clone(),
                reason: reason.to_string(),
            });
        }
    }

    let image = image_source(spec, host)?;

    let usable_cpus = info.cpus.saturating_sub(host.view.policy.reserved_cpus);
    if req.cpus > usable_cpus || req.mem_mb > info.mem_mb {
        return Err(Ineligible::TooSmall);
    }
    Ok(Eligible {
        accel,
        image,
        overflow,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::skip::{HostClass, SkipScope};
    use crate::state::HeldLease;
    use crate::testkit::*;
    use fleet_proto::PriorityClass;

    fn elig(task: &QueuedTask, host: &HostState) -> Result<Eligible, Ineligible> {
        eligible(task, host, &SkipLists::default(), NOW)
    }

    #[test]
    fn only_online_hosts() {
        let t = shard("t", Arch::Aarch64, &["a"]);
        let cases = [
            (MachineState::Online, true),
            (MachineState::Offline, false),
            (MachineState::Draining, false),
            (MachineState::Quarantined, false),
            (MachineState::Away, false),
            (MachineState::Rebooting, false),
            (MachineState::NeedsUpgrade, false),
        ];
        for (state, ok) in cases {
            let mut h = mac();
            h.view.state = state;
            let got = elig(&t, &h);
            assert_eq!(got.is_ok(), ok, "{state:?}: {got:?}");
            if !ok {
                assert_eq!(got, Err(Ineligible::NotOnline { state }));
            }
        }
        let mut h = mac();
        h.view.info = None;
        assert_eq!(elig(&t, &h), Err(Ineligible::NotRegistered));
    }

    #[test]
    fn arch_and_accel_table() {
        // (host, arch, acceptable accel, expected accel or None for ineligible)
        let hw = [Accel::Hvf, Accel::Kvm];
        let any = [Accel::Hvf, Accel::Kvm, Accel::Tcg];
        let cases: Vec<(HostState, Arch, &[Accel], Option<Accel>)> = vec![
            (mac(), Arch::Aarch64, &hw, Some(Accel::Hvf)),
            (pi1(), Arch::Aarch64, &hw, Some(Accel::Kvm)),
            (desktop(), Arch::Aarch64, &hw, None),
            (desktop(), Arch::Aarch64, &any, Some(Accel::Tcg)),
            (desktop(), Arch::X86_64, &any, Some(Accel::Kvm)),
            (laptop(), Arch::X86_64, &hw, Some(Accel::Kvm)),
            (laptop(), Arch::Aarch64, &any, None),
            (mac(), Arch::X86_64, &any, None),
            (pi2(), Arch::X86_64, &any, None),
        ];
        for (host, arch, accel, want) in cases {
            let mut t = shard("t", arch, &["a"]);
            t.spec.requirements.accel = accel.to_vec();
            let got = elig(&t, &host);
            match want {
                Some(a) => assert_eq!(got.map(|e| e.accel), Ok(Some(a)), "{} {arch:?}", host.id()),
                None => assert_eq!(got, Err(Ineligible::ArchAccel), "{} {arch:?}", host.id()),
            }
        }
    }

    #[test]
    fn roles_come_from_tags() {
        let mut build = shard("b", Arch::Aarch64, &[]);
        build.spec.kind = TaskKind::Build;
        build.spec.requirements.accel.clear();
        assert!(elig(&build, &mac()).is_ok());
        assert!(elig(&build, &desktop()).is_ok()); // the desktop builds both arches
        assert_eq!(
            elig(&build, &pi1()),
            Err(Ineligible::MissingTag {
                tag: MachineTag::BuilderA64
            })
        );
        assert_eq!(
            elig(&build, &laptop()),
            Err(Ineligible::MissingTag {
                tag: MachineTag::BuilderA64
            })
        );

        let mut perf = shard("p", Arch::X86_64, &[]);
        perf.spec.kind = TaskKind::PerfRun;
        assert!(elig(&perf, &desktop()).is_ok());
        assert_eq!(
            elig(&perf, &laptop()),
            Err(Ineligible::MissingTag {
                tag: MachineTag::PerfHost
            })
        );

        let mut dev = shard("d", Arch::Aarch64, &[]);
        dev.spec.kind = TaskKind::DeviceStep;
        dev.spec.requirements.accel.clear();
        dev.spec.requirements.image_policy = ImagePolicy::NoImages;
        assert!(elig(&dev, &pi1()).is_ok());
        assert_eq!(
            elig(&dev, &mac()),
            Err(Ineligible::MissingTag {
                tag: MachineTag::DevicePi
            })
        );

        let mut no_tester = mac();
        no_tester.view.tags.retain(|t| *t != MachineTag::TesterA64);
        let t = shard("t", Arch::Aarch64, &["a"]);
        assert_eq!(
            elig(&t, &no_tester),
            Err(Ineligible::MissingTag {
                tag: MachineTag::TesterA64
            })
        );
    }

    #[test]
    fn skip_list_excludes_host_class_and_machine() {
        let mut skips = SkipLists::default();
        skips.add(
            "host:fsabitest.py",
            SkipScope::Class(HostClass::new("pi")),
            "compiles Rust",
        );
        skips.add(
            "snd",
            SkipScope::Machine(MachineId::new("pi2")),
            "qemu differs",
        );
        let t = shard("t", Arch::Aarch64, &["boot", "host:fsabitest.py"]);
        let got = eligible(&t, &pi1(), &skips, NOW);
        assert_eq!(
            got,
            Err(Ineligible::SkipListed {
                command: "host:fsabitest.py".into(),
                reason: "compiles Rust".into()
            })
        );
        assert!(eligible(&t, &mac(), &skips, NOW).is_ok());
        let u = shard("u", Arch::Aarch64, &["snd"]);
        assert!(eligible(&u, &pi1(), &skips, NOW).is_ok());
        assert!(matches!(
            eligible(&u, &pi2(), &skips, NOW),
            Err(Ineligible::SkipListed { .. })
        ));
    }

    #[test]
    fn image_policy_table() {
        use ImagePolicy::*;
        use ImageSource as S;
        // (host, policy, key already local, expected)
        let cases: Vec<(
            HostState,
            ImagePolicy,
            bool,
            Result<ImageSource, Ineligible>,
        )> = vec![
            (mac(), BuildHere, false, Ok(S::BuildHere)),
            (mac(), BuildHere, true, Ok(S::Local)),
            (desktop(), BuildHere, false, Ok(S::BuildHere)),
            // A Pi is not a builder: it cannot test "what it built".
            (pi1(), BuildHere, false, Err(Ineligible::NotABuilder)),
            (pi1(), BuildHere, true, Err(Ineligible::NotABuilder)),
            // The Pis may receive.
            (pi1(), MayReceive, false, Ok(S::Transfer)),
            (pi2(), MayReceive, true, Ok(S::Local)),
            // A non-Pi is never sent an image: it builds the key itself.
            (mac(), MayReceive, false, Ok(S::BuildHere)),
            (mac(), MayReceive, true, Ok(S::Local)),
            (desktop(), MayReceive, false, Ok(S::BuildHere)),
            (mac(), NoImages, false, Ok(S::None)),
            (pi1(), NoImages, false, Ok(S::None)),
        ];
        for (mut host, policy, local, want) in cases {
            let mut t = shard("t", Arch::Aarch64, &["a"]);
            t.spec.requirements.image_policy = policy;
            if local {
                have_key(&mut host, &t);
            }
            let got = elig(&t, &host).map(|e| e.image);
            assert_eq!(got, want, "{} {policy:?} local={local}", host.id());
            // The invariant behind policy 4.3: a transfer only ever targets a receiver.
            if got == Ok(S::Transfer) {
                assert!(host.view.policy.receives_images);
            }
        }
        // A non-receiving host that is not a builder for the arch has no image source at all.
        let mut t = shard("t", Arch::X86_64, &["a"]);
        t.spec.requirements.image_policy = MayReceive;
        let mut h = laptop();
        h.view.tags.retain(|t| *t != MachineTag::BuilderX86);
        assert_eq!(elig(&t, &h), Err(Ineligible::NoImageSource));
    }

    #[test]
    fn image_never_sent_to_a_non_pi() {
        for host in fleet() {
            let mut fetch = shard("f", Arch::Aarch64, &[]);
            fetch.spec.kind = TaskKind::FetchArtifact;
            fetch.spec.requirements.accel.clear();
            let receives = host.view.policy.receives_images;
            assert_eq!(receives, matches!(host.id().as_str(), "pi1" | "pi2"));
            let check = check_image_transfer(&fetch.spec, &host);
            let got = elig(&fetch, &host);
            if receives {
                assert_eq!(check, Ok(()));
                assert_eq!(got.map(|e| e.image), Ok(ImageSource::Transfer));
            } else {
                assert_eq!(
                    check,
                    Err(SchedError::ImageTransferToNonReceiver {
                        task: "f".into(),
                        machine: host.id().clone()
                    })
                );
                assert_eq!(
                    got,
                    Err(Ineligible::ImageTransferForbidden),
                    "{}",
                    host.id()
                );
            }
        }
    }

    #[test]
    fn needs_cargo_keeps_tasks_off_the_pis() {
        let mut t = shard("t", Arch::Aarch64, &["a"]);
        t.spec.requirements.needs_cargo = true;
        assert_eq!(elig(&t, &pi1()), Err(Ineligible::NeedsCargo));
        assert!(elig(&t, &mac()).is_ok());
        // Declared on a command instead of the task.
        let mut u = shard("u", Arch::Aarch64, &["a", "b"]);
        u.spec.commands[1].needs_cargo = true;
        assert_eq!(elig(&u, &pi2()), Err(Ineligible::NeedsCargo));
        assert!(elig(&u, &mac()).is_ok());
    }

    #[test]
    fn pin_allows_only_the_named_host() {
        let mut t = shard("t", Arch::Aarch64, &["a"]);
        t.spec.requirements.pin = Some("pi2".into());
        for host in fleet() {
            let got = elig(&t, &host);
            if host.id().as_str() == "pi2" {
                assert!(got.is_ok());
            } else {
                assert_eq!(
                    got,
                    Err(Ineligible::PinnedElsewhere { pin: "pi2".into() }),
                    "{}",
                    host.id()
                );
            }
        }
    }

    #[test]
    fn quiet_lease_excludes_host() {
        let t = shard("t", Arch::X86_64, &["a"]);
        for kind in [Exclusive::Quiet, Exclusive::Device] {
            let mut h = desktop();
            h.leases.push(HeldLease {
                kind,
                holder: "perf".into(),
                expires: NOW + 600,
                since: 0,
                shards: false,
                class: None,
                measures: false,
            });
            // Everything else is shut out, whatever its priority.
            for class in [
                PriorityClass::Queue,
                PriorityClass::Device,
                PriorityClass::Lane,
                PriorityClass::Soak,
            ] {
                let mut other = t.clone();
                other.class = class;
                assert_eq!(
                    elig(&other, &h),
                    Err(Ineligible::LeaseHeld {
                        kind,
                        holder: "perf".into()
                    })
                );
            }
            // The holder itself may run there.
            let mut holder = t.clone();
            holder.spec.id = "perf".into();
            assert!(elig(&holder, &h).is_ok());
            // An expired lease no longer counts.
            h.leases[0].expires = NOW;
            assert!(elig(&t, &h).is_ok());
        }
    }

    #[test]
    fn retry_exclusion_and_size() {
        let mut t = shard("t", Arch::Aarch64, &["a"]);
        t.excluded_hosts = vec!["mac".into()];
        assert_eq!(elig(&t, &mac()), Err(Ineligible::RetryExcluded));
        assert!(elig(&t, &pi1()).is_ok());

        let mut big = shard("big", Arch::Aarch64, &["a"]);
        big.spec.requirements.mem_mb = 64 * 1024;
        assert_eq!(elig(&big, &pi1()), Err(Ineligible::TooSmall));
        assert!(elig(&big, &mac()).is_ok());
        let mut wide = shard("wide", Arch::Aarch64, &["a"]);
        wide.spec.requirements.cpus = 4;
        let mut h = pi1();
        h.view.policy.reserved_cpus = 1;
        assert_eq!(elig(&wide, &h), Err(Ineligible::TooSmall));
    }
}
