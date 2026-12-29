//! Test fixtures: the five machines of design section 3 and task builders.

use crate::skip::HostClass;
use crate::state::{ActiveTask, HostState, LocalArtifact, QueuedTask, SchedState};
use fleet_proto::*;

pub const NOW: Ts = 1_800_000_000;

#[allow(clippy::too_many_arguments)]
fn host(
    name: &str,
    class: &str,
    arch: Arch,
    caps: &[(Arch, Accel)],
    cpus: u32,
    mem_gb: u64,
    tags: &[MachineTag],
    receives_images: bool,
    max_guests: u32,
    disk_floor_gb: u32,
    has_cargo: bool,
    psi: bool,
) -> HostState {
    let id = MachineId::new(name);
    let mem_mb = mem_gb * 1024;
    HostState {
        view: MachineView {
            id: id.clone(),
            state: MachineState::Online,
            tags: tags.to_vec(),
            policy: MachinePolicy {
                receives_images,
                max_guests,
                max_parallel_builds: 1,
                reserved_cpus: 0,
                disk_floor_gb,
                disk_headroom_mb: 0,
                farm_roots: vec!["/farm".to_string()],
                protected_paths: vec![],
                never_reboot: name == "mac",
                speed_first: false,
            },
            info: Some(MachineInfo {
                image_cache_mb: None,
                id: id.clone(),
                arch,
                guest_caps: caps
                    .iter()
                    .map(|&(arch, accel)| GuestCap { arch, accel })
                    .collect(),
                cpus,
                mem_mb,
                os: "test".to_string(),
                worker_version: "0".to_string(),
                has_cargo,
                capabilities: vec![fleet_proto::PERF_CAPABILITY.to_string()],
            }),
            snapshot: Some(Snapshot {
                machine: id,
                ts: NOW - 5,
                cpu_pct: 3.0,
                load1: 0.5,
                load5: 0.5,
                load15: 0.5,
                psi: Psi {
                    available: psi,
                    ..Default::default()
                },
                mem_used_mb: mem_mb / 5,
                mem_free_mb: mem_mb - mem_mb / 5,
                swap_used_mb: 0,
                system_disks: vec![],
                disks: vec![DiskFree {
                    root: "/farm".to_string(),
                    free_mb: 200 * 1024,
                    total_mb: 500 * 1024,
                }],
                temp_c: None,
                throttled: None,
                on_ac: None,
                running_tasks: vec![],
                guest_count: 0,
                flags: vec![],
                flag_notes: Default::default(),
            }),
            last_seen: Some(NOW - 5),
            state_reason: None,
        },
        class: HostClass::new(class),
        active: vec![],
        leases: vec![],
        local_artifacts: vec![],
        transfer_s: None,
        last_drain: None,
        last_measured: None,
        measures_planned: false,
        measure_waits: None,
        waiting_builds: vec![],
    }
}

pub fn desktop() -> HostState {
    use MachineTag::*;
    host(
        "desktop",
        "desktop",
        Arch::X86_64,
        &[(Arch::X86_64, Accel::Kvm), (Arch::Aarch64, Accel::Tcg)],
        32,
        64,
        &[BuilderX86, BuilderA64, TesterX86, TesterA64, PerfHost],
        false,
        16,
        20,
        true,
        true,
    )
}

pub fn mac() -> HostState {
    use MachineTag::*;
    let caps = [(Arch::Aarch64, Accel::Hvf)];
    host(
        "mac",
        "mac",
        Arch::Aarch64,
        &caps,
        16,
        128,
        &[BuilderA64, TesterA64, PerfHost],
        false,
        12,
        40,
        true,
        false,
    )
}

pub fn laptop() -> HostState {
    use MachineTag::*;
    let caps = [(Arch::X86_64, Accel::Kvm)];
    let mut h = host(
        "laptop",
        "laptop",
        Arch::X86_64,
        &caps,
        8,
        16,
        &[BuilderX86, TesterX86, DeviceLaptop],
        false,
        4,
        20,
        true,
        true,
    );
    h.view.snapshot.as_mut().unwrap().on_ac = Some(true);
    h
}

fn pi(name: &str, floor: u32, tags: &[MachineTag]) -> HostState {
    let caps = [(Arch::Aarch64, Accel::Kvm)];
    let mut h = host(
        name,
        "pi",
        Arch::Aarch64,
        &caps,
        4,
        16,
        tags,
        true,
        2,
        floor,
        false,
        true,
    );
    let s = h.view.snapshot.as_mut().unwrap();
    s.temp_c = Some(55.0);
    s.throttled = Some(0);
    h
}

pub fn pi1() -> HostState {
    pi("pi1", 20, &[MachineTag::TesterA64, MachineTag::DevicePi])
}

pub fn pi2() -> HostState {
    pi("pi2", 12, &[MachineTag::TesterA64])
}

pub fn fleet() -> Vec<HostState> {
    vec![desktop(), mac(), laptop(), pi1(), pi2()]
}

pub fn snap(h: &mut HostState) -> &mut Snapshot {
    h.view.snapshot.as_mut().unwrap()
}

pub fn cmd(name: &str) -> PlannedCommand {
    PlannedCommand {
        name: name.to_string(),
        suite: "s".to_string(),
        boot_group: "g".to_string(),
        self_boots: false,
        needs_cargo: false,
        not_applicable: None,
        repeat: 1,
        no_retry: false,
        limit_s: None,
    }
}

/// A lane-class test shard of `names` with one guest, 2 GB, any acceleration.
pub fn shard(id: &str, arch: Arch, names: &[&str]) -> QueuedTask {
    QueuedTask {
        spec: TaskSpec {
            id: TaskId::new(id),
            job: JobId::new("j1"),
            kind: TaskKind::TestShard,
            sha: Sha::new("0123456789abcdef0123456789abcdef01234567"),
            requirements: Requirements {
                arch,
                accel: vec![Accel::Hvf, Accel::Kvm, Accel::Tcg],
                cpus: 2,
                mem_mb: 2048,
                disk_mb: 4096,
                guests: 1,
                exclusive: Exclusive::None,
                image_policy: ImagePolicy::MayReceive,
                needs_cargo: false,
                pin: None,
            },
            depends_on: vec![],
            commands: names.iter().map(|n| cmd(n)).collect(),
            argv: vec![],
            env: Default::default(),
            key: Some(BuildKey::new("k1")),
            board: None,
            timeout_s: 3600,
            command_timeouts: Default::default(),
            keep: false,
            keep_output: false,
            attempt: 1,
            upload: false,
            perf: None,
        },
        class: PriorityClass::Lane,
        priority: 0,
        created: NOW - 100,
        excluded_hosts: vec![],
        avoid_hosts: vec![],
        only_quiet_since: None,
        waiting_since: None,
        needed_since: None,
        lane: None,
    }
}

/// Marks the task's image set as complete on the host.
pub fn have_key(h: &mut HostState, t: &QueuedTask) {
    h.local_artifacts.push(LocalArtifact {
        key: t.spec.key.clone().unwrap(),
        arch: t.spec.requirements.arch,
        board: t.spec.board.clone(),
    });
}

/// Puts `t` on the host as a task that has been running for `elapsed` s and
/// that the latest snapshot already shows.
pub fn run_on(h: &mut HostState, t: &QueuedTask, elapsed: i64) {
    let s = snap(h);
    s.running_tasks.push(t.spec.id.clone());
    s.guest_count += t.spec.requirements.guests;
    s.mem_free_mb = s.mem_free_mb.saturating_sub(t.spec.requirements.mem_mb);
    s.mem_used_mb += t.spec.requirements.mem_mb;
    h.active.push(ActiveTask {
        may_stop: t.class == PriorityClass::Lane,
        extra: false,
        kept: false,
        spec: t.spec.clone(),
        state: TaskState::Running,
        class: t.class,
        started: Some(NOW - elapsed),
        lease_expires: Some(NOW + 300),
    });
}

pub fn state(hosts: Vec<HostState>, queued: Vec<QueuedTask>) -> SchedState {
    SchedState {
        now: NOW,
        hosts,
        queued,
        history: Default::default(),
        speeds: crate::estimate::SpeedFactors::seeded(),
        skips: Default::default(),
        config: Default::default(),
        build_kinds: Vec::new(),
        prep: Default::default(),
    }
}
