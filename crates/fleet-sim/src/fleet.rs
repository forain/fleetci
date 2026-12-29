//! The fleet model: the five machines of design section 3, with their
//! architecture, acceleration, roles, policy and true speeds.
//!
//! The speeds here are the simulator's ground truth: how fast a machine
//! really is. The scheduler under test starts from its own seed table and
//! has to learn the rest from the results it is fed.

use crate::workload::AvailEvent;
use anyhow::{bail, Context, Result};
use fleet_proto::{Accel, Arch, GuestCap, MachineTag};
use serde::{Deserialize, Serialize};

/// True relative speed of guests of one (arch, accel) on a machine.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct GuestSpeed {
    pub arch: Arch,
    pub accel: Accel,
    pub factor: f64,
}

/// True relative speed of builds for one arch on a machine.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct BuildSpeed {
    pub arch: Arch,
    pub factor: f64,
}

/// One machine of the model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MachineModel {
    pub name: String,
    /// Host class for skip lists, history and flaky re-runs.
    pub class: String,
    pub arch: Arch,
    pub caps: Vec<GuestCap>,
    pub cpus: u32,
    pub mem_gb: u64,
    pub tags: Vec<MachineTag>,
    pub receives_images: bool,
    /// Kept for speed tests: ordinary shards go elsewhere if they can.
    #[serde(default)]
    pub speed_first: bool,
    pub max_guests: u32,
    pub max_parallel_builds: u32,
    pub disk_floor_gb: u32,
    pub has_cargo: bool,
    /// The host reports pressure-stall numbers (Linux).
    pub psi: bool,
    pub guest_speed: Vec<GuestSpeed>,
    pub build_speed: Vec<BuildSpeed>,
    /// Seconds to send one image set to this machine.
    pub transfer_s: Option<f64>,
    /// Free disk, of which running tasks use little.
    #[serde(default = "d_free")]
    pub free_disk_gb: u64,
}

fn d_free() -> u64 {
    200
}

impl MachineModel {
    /// The acceleration the machine offers for guests of `arch`, best first.
    pub fn accel_for(&self, arch: Arch) -> Option<Accel> {
        [Accel::Hvf, Accel::Kvm, Accel::Tcg]
            .into_iter()
            .find(|a| self.caps.iter().any(|c| c.arch == arch && c.accel == *a))
    }

    pub fn guest_factor(&self, arch: Arch, accel: Accel) -> f64 {
        self.guest_speed
            .iter()
            .find(|s| s.arch == arch && s.accel == accel)
            .map_or(1.0, |s| s.factor)
            .max(0.001)
    }

    pub fn build_factor(&self, arch: Arch) -> f64 {
        self.build_speed
            .iter()
            .find(|s| s.arch == arch)
            .map_or(1.0, |s| s.factor)
            .max(0.001)
    }
}

/// The fleet and what happens to it during a run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FleetModel {
    pub machines: Vec<MachineModel>,
    pub availability: Vec<AvailEvent>,
}

fn cap(arch: Arch, accel: Accel) -> GuestCap {
    GuestCap { arch, accel }
}

fn gs(arch: Arch, accel: Accel, factor: f64) -> GuestSpeed {
    GuestSpeed {
        arch,
        accel,
        factor,
    }
}

impl Default for FleetModel {
    /// The five machines of design section 3. Speeds follow its measured
    /// numbers: a Pi KVM guest is about 6.3 times faster than desktop TCG,
    /// and a cold Pi build takes 3286 s against 450 s on the Mac.
    fn default() -> Self {
        use Accel::*;
        use Arch::*;
        use MachineTag::*;
        let pi = |name: &str, floor: u32, tags: Vec<MachineTag>| MachineModel {
            name: name.to_string(),
            class: "pi".to_string(),
            arch: Aarch64,
            caps: vec![cap(Aarch64, Kvm)],
            cpus: 4,
            mem_gb: 16,
            tags,
            receives_images: true,
            speed_first: false,
            max_guests: 2,
            max_parallel_builds: 1,
            disk_floor_gb: floor,
            has_cargo: false,
            psi: true,
            guest_speed: vec![gs(Aarch64, Kvm, 0.4)],
            build_speed: vec![BuildSpeed {
                arch: Aarch64,
                factor: 450.0 / 3286.0,
            }],
            transfer_s: Some(60.0),
            free_disk_gb: d_free(),
        };
        FleetModel {
            machines: vec![
                MachineModel {
                    name: "desktop".to_string(),
                    class: "desktop".to_string(),
                    arch: X86_64,
                    caps: vec![cap(X86_64, Kvm), cap(Aarch64, Tcg)],
                    cpus: 32,
                    mem_gb: 64,
                    tags: vec![BuilderX86, BuilderA64, TesterX86, TesterA64, PerfHost],
                    receives_images: false,
                    speed_first: false,
                    max_guests: 16,
                    max_parallel_builds: 1,
                    disk_floor_gb: 20,
                    has_cargo: true,
                    psi: true,
                    guest_speed: vec![gs(X86_64, Kvm, 1.0), gs(Aarch64, Tcg, 0.4 / 6.3)],
                    build_speed: vec![],
                    transfer_s: None,
                    free_disk_gb: d_free(),
                },
                MachineModel {
                    name: "mac".to_string(),
                    class: "mac".to_string(),
                    arch: Aarch64,
                    caps: vec![cap(Aarch64, Hvf)],
                    cpus: 16,
                    mem_gb: 128,
                    tags: vec![BuilderA64, TesterA64, PerfHost],
                    receives_images: false,
                    speed_first: false,
                    max_guests: 12,
                    max_parallel_builds: 1,
                    disk_floor_gb: 40,
                    has_cargo: true,
                    psi: false,
                    guest_speed: vec![gs(Aarch64, Hvf, 1.0)],
                    build_speed: vec![],
                    transfer_s: None,
                    free_disk_gb: d_free(),
                },
                MachineModel {
                    name: "laptop".to_string(),
                    class: "laptop".to_string(),
                    arch: X86_64,
                    caps: vec![cap(X86_64, Kvm)],
                    cpus: 8,
                    mem_gb: 16,
                    tags: vec![BuilderX86, TesterX86, DeviceLaptop],
                    receives_images: false,
                    speed_first: false,
                    max_guests: 4,
                    max_parallel_builds: 1,
                    disk_floor_gb: 20,
                    has_cargo: true,
                    psi: true,
                    guest_speed: vec![gs(X86_64, Kvm, 0.45)],
                    build_speed: vec![BuildSpeed {
                        arch: X86_64,
                        factor: 0.4,
                    }],
                    transfer_s: None,
                    free_disk_gb: d_free(),
                },
                pi("pi1", 20, vec![TesterA64, DevicePi]),
                pi("pi2", 12, vec![TesterA64]),
            ],
            availability: vec![],
        }
    }
}

/// One `[[machine]]` table of a fleet file. Only `name` is required: every
/// other field overrides the built-in machine of that name. A new name
/// starts from an idle x86_64 KVM tester and builder.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct MachinePatch {
    name: String,
    #[serde(default)]
    remove: bool,
    class: Option<String>,
    arch: Option<Arch>,
    caps: Option<Vec<GuestCap>>,
    cpus: Option<u32>,
    mem_gb: Option<u64>,
    tags: Option<Vec<MachineTag>>,
    receives_images: Option<bool>,
    speed_first: Option<bool>,
    max_guests: Option<u32>,
    max_parallel_builds: Option<u32>,
    disk_floor_gb: Option<u32>,
    has_cargo: Option<bool>,
    psi: Option<bool>,
    guest_speed: Option<Vec<GuestSpeed>>,
    build_speed: Option<Vec<BuildSpeed>>,
    transfer_s: Option<f64>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct FleetFile {
    #[serde(default)]
    machine: Vec<MachinePatch>,
    #[serde(default)]
    availability: Vec<AvailEvent>,
}

impl FleetModel {
    pub fn machine(&self, name: &str) -> Option<&MachineModel> {
        self.machines.iter().find(|m| m.name == name)
    }

    /// The built-in fleet with a TOML override applied:
    ///
    /// ```toml
    /// [[machine]]
    /// name = "pi2"
    /// max_guests = 1
    ///
    /// [[availability]]
    /// machine = "mac"
    /// kind = "stall"
    /// start_s = 3600
    /// duration_s = 1800
    /// ```
    pub fn from_toml(text: &str) -> Result<Self> {
        let file: FleetFile = toml::from_str(text).context("fleet file")?;
        let mut fleet = FleetModel::default();
        for p in file.machine {
            if p.name.is_empty() {
                bail!("fleet file: a machine without a name");
            }
            if p.remove {
                fleet.machines.retain(|m| m.name != p.name);
                continue;
            }
            let at = match fleet.machines.iter().position(|m| m.name == p.name) {
                Some(i) => i,
                None => {
                    fleet.machines.push(MachineModel {
                        name: p.name.clone(),
                        class: p.name.clone(),
                        arch: Arch::X86_64,
                        caps: vec![cap(Arch::X86_64, Accel::Kvm)],
                        cpus: 8,
                        mem_gb: 16,
                        tags: vec![MachineTag::BuilderX86, MachineTag::TesterX86],
                        receives_images: false,
                        speed_first: false,
                        max_guests: 4,
                        max_parallel_builds: 1,
                        disk_floor_gb: 20,
                        has_cargo: true,
                        psi: true,
                        guest_speed: vec![],
                        build_speed: vec![],
                        transfer_s: None,
                        free_disk_gb: d_free(),
                    });
                    fleet.machines.len() - 1
                }
            };
            let m = &mut fleet.machines[at];
            macro_rules! set {
                ($($f:ident),*) => { $( if let Some(v) = p.$f { m.$f = v; } )* };
            }
            set!(
                class,
                arch,
                caps,
                cpus,
                mem_gb,
                tags,
                receives_images,
                speed_first,
                max_guests,
                max_parallel_builds,
                disk_floor_gb,
                has_cargo,
                psi,
                guest_speed,
                build_speed
            );
            if p.transfer_s.is_some() {
                m.transfer_s = p.transfer_s;
            }
        }
        for a in &file.availability {
            if fleet.machine(&a.machine).is_none() {
                bail!(
                    "fleet file: availability names unknown machine {:?}",
                    a.machine
                );
            }
            if a.duration_s <= 0 || a.start_s < 0 {
                bail!("fleet file: availability of {:?} has a bad time", a.machine);
            }
        }
        fleet.availability = file.availability;
        Ok(fleet)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workload::AvailKind;

    #[test]
    fn default_is_the_design_fleet() {
        let f = FleetModel::default();
        let names: Vec<&str> = f.machines.iter().map(|m| m.name.as_str()).collect();
        assert_eq!(names, ["desktop", "mac", "laptop", "pi1", "pi2"]);
        let pi = f.machine("pi2").unwrap();
        assert!(pi.receives_images && !pi.has_cargo);
        assert_eq!(pi.disk_floor_gb, 12);
        assert_eq!(
            f.machine("mac").unwrap().accel_for(Arch::Aarch64),
            Some(Accel::Hvf)
        );
        assert_eq!(f.machine("mac").unwrap().accel_for(Arch::X86_64), None);
        let d = f.machine("desktop").unwrap();
        assert_eq!(d.accel_for(Arch::Aarch64), Some(Accel::Tcg));
        let ratio =
            pi.guest_factor(Arch::Aarch64, Accel::Kvm) / d.guest_factor(Arch::Aarch64, Accel::Tcg);
        assert!(
            (4.0..=10.0).contains(&ratio),
            "Pi KVM is 4 to 10 times desktop TCG"
        );
    }

    #[test]
    fn toml_override() {
        let f = FleetModel::from_toml(
            r#"
            [[machine]]
            name = "pi2"
            max_guests = 1
            guest_speed = [{ arch = "aarch64", accel = "kvm", factor = 0.5 }]

            [[machine]]
            name = "laptop"
            remove = true

            [[machine]]
            name = "spare"
            tags = ["tester-x86"]

            [[availability]]
            machine = "mac"
            kind = "stall"
            start_s = 3600
            duration_s = 1800
            "#,
        )
        .unwrap();
        assert_eq!(f.machine("pi2").unwrap().max_guests, 1);
        assert_eq!(
            f.machine("pi2")
                .unwrap()
                .guest_factor(Arch::Aarch64, Accel::Kvm),
            0.5
        );
        assert!(f.machine("laptop").is_none());
        assert_eq!(
            f.machine("spare").unwrap().tags,
            vec![MachineTag::TesterX86]
        );
        assert_eq!(f.availability[0].kind, AvailKind::Stall);
        assert!(FleetModel::from_toml("[[availability]]\nmachine = \"nope\"\nkind = \"outage\"\nstart_s = 1\nduration_s = 2\n").is_err());
        assert!(FleetModel::from_toml("[[machine]]\nname = \"mac\"\nbogus = 1\n").is_err());
    }
}
