//! fleet-web: server-rendered pages (design section 17).
//!
//! Pure rendering: the server hands in API types and gets HTML back. Pages
//! update live over SSE with a few lines of inline script; there is no build
//! step and no external asset. P0 has the Fleet home page (17.1) and the
//! Events page (17.7). Both are read-only.

use askama::Template;
use fleet_proto::{Arch, Event, HealthFlag, MachineState, MachineView, MemLevel, Ts};
use serde::{Deserialize, Serialize};

mod flow;
mod jobs;
mod main_tests;
pub use flow::*;
pub use jobs::*;
pub use main_tests::*;

pub use askama::Error;

/// SSE endpoint the Fleet page listens to: each message is a fresh
/// [`fleet_fragment`].
pub const FLEET_STREAM_PATH: &str = "/ui/fleet/stream";
/// SSE endpoint the Events page listens to: each message is one
/// [`event_rows`] row.
pub const EVENTS_STREAM_PATH: &str = "/ui/events/stream";

/// The files that make the UI an installable app: path, content type, bytes.
/// Browsers offer the installation only over HTTPS (or on localhost).
pub const APP_FILES: [(&str, &str, &[u8]); 7] = [
    (
        "/app.webmanifest",
        "application/manifest+json",
        include_bytes!("../static/app.webmanifest"),
    ),
    (
        "/sw.js",
        "text/javascript; charset=utf-8",
        include_bytes!("../static/sw.js"),
    ),
    (
        "/offline",
        "text/html; charset=utf-8",
        include_bytes!("../static/offline.html"),
    ),
    (
        "/icon.svg",
        "image/svg+xml",
        include_bytes!("../static/icon.svg"),
    ),
    (
        "/icon-192.png",
        "image/png",
        include_bytes!("../static/icon-192.png"),
    ),
    (
        "/icon-512.png",
        "image/png",
        include_bytes!("../static/icon-512.png"),
    ),
    (
        "/icon-maskable-512.png",
        "image/png",
        include_bytes!("../static/icon-maskable-512.png"),
    ),
];

/// The `Content-Security-Policy` these pages are written for: inline style
/// and script only, same-origin streams, icons and app files, nothing external.
pub const CONTENT_SECURITY_POLICY: &str =
    "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src 'self'; manifest-src 'self'; worker-src 'self'; base-uri 'none'; form-action 'self'";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AlertLevel {
    Info,
    Warn,
    Bad,
}

/// One line of the top banner (also listed by `/health`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Alert {
    pub level: AlertLevel,
    #[serde(default)]
    pub machine: Option<String>,
    pub text: String,
}

/// One machine as the Fleet page needs it.
#[derive(Clone, Debug)]
pub struct MachineInput {
    pub view: MachineView,
    /// The host arch from the config, shown until the worker reports its own.
    pub config_arch: Arch,
}

/// Input of the Fleet page.
#[derive(Clone, Debug)]
pub struct FleetInput {
    /// Open jobs: running, queued.
    pub jobs: (usize, usize),
    pub machines: Vec<MachineInput>,
    pub alerts: Vec<Alert>,
    pub now: Ts,
}

/// Input of the Events page.
#[derive(Clone, Debug)]
pub struct EventsInput {
    /// Newest first.
    pub events: Vec<Event>,
    /// The current filter values, echoed into the form.
    pub kind: String,
    pub machine: String,
    pub since: String,
    pub now: Ts,
}

// ------------------------------------------------------------ formatting

/// `42 s`, `7 min`, `3 h 05 min`, `2 d 4 h`.
pub fn fmt_age(secs: i64) -> String {
    let s = secs.max(0);
    if s < 120 {
        format!("{s} s")
    } else if s < 2 * 3600 {
        format!("{} min", s / 60)
    } else if s < 2 * 86400 {
        format!("{} h {:02} min", s / 3600, (s % 3600) / 60)
    } else {
        format!("{} d {} h", s / 86400, (s % 86400) / 3600)
    }
}

/// `2026-01-31 14:05:09` (UTC).
pub fn fmt_ts(ts: Ts) -> String {
    let days = ts.div_euclid(86400);
    let rem = ts.rem_euclid(86400);
    // Civil date from days since 1970-01-01 (proleptic Gregorian).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}",
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

/// `512 MB`, `7.5 GB`, `1.2 TB`.
pub fn fmt_mb(mb: u64) -> String {
    if mb < 1024 {
        format!("{mb} MB")
    } else if mb < 1024 * 1024 {
        format!("{:.1} GB", mb as f64 / 1024.0)
    } else {
        format!("{:.1} TB", mb as f64 / (1024.0 * 1024.0))
    }
}

fn kebab<T: Serialize>(v: &T) -> String {
    serde_json::to_value(v)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default()
}

fn pct(v: f32) -> u32 {
    if v.is_finite() {
        v.round().clamp(0.0, 100.0) as u32
    } else {
        0
    }
}

fn ratio_pct(part: u64, whole: u64) -> u32 {
    if whole == 0 {
        0
    } else {
        ((part as f64 / whole as f64) * 100.0)
            .round()
            .clamp(0.0, 100.0) as u32
    }
}

/// Percent-encodes a query value.
fn query_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

// ------------------------------------------------------------ fleet page

struct AlertVm {
    class: &'static str,
    text: String,
}

struct BarVm {
    label: String,
    pct: u32,
    text: String,
    class: &'static str,
}

struct FlagVm {
    name: String,
    note: String,
    class: &'static str,
}

struct CardVm {
    name: String,
    state: String,
    state_class: &'static str,
    stale: bool,
    arch: String,
    accel: String,
    hw: String,
    reason: String,
    has_snapshot: bool,
    cpu_pct: u32,
    load: String,
    mem_pct: u32,
    mem_class: &'static str,
    mem_label: String,
    psi: Vec<BarVm>,
    disks: Vec<BarVm>,
    temp: String,
    power: String,
    power_class: &'static str,
    /// `(job id, task id)`.
    tasks: Vec<(String, String)>,
    guests: u32,
    flags: Vec<FlagVm>,
    last_seen: String,
    tags: String,
}

#[derive(Template)]
#[template(path = "fleet_body.html")]
struct FleetBody {
    alerts: Vec<AlertVm>,
    summary: String,
    cards: Vec<CardVm>,
}

#[derive(Template)]
#[template(path = "fleet.html")]
struct FleetPage {
    page: &'static str,
    body: String,
    stream_path: &'static str,
}

fn state_class(s: MachineState) -> &'static str {
    match s {
        MachineState::Online => "ok",
        MachineState::Draining | MachineState::Away | MachineState::Rebooting => "warn",
        MachineState::Quarantined | MachineState::NeedsUpgrade => "bad",
        MachineState::Offline => "muted",
    }
}

fn level_class(v: f32, warn: f32, bad: f32) -> &'static str {
    if v >= bad {
        "bad"
    } else if v >= warn {
        "warn"
    } else {
        ""
    }
}

fn card(m: &MachineInput, now: Ts) -> CardVm {
    let v = &m.view;
    let live = matches!(
        v.state,
        MachineState::Online | MachineState::Draining | MachineState::Quarantined
    );
    let (arch, accel, hw) = match &v.info {
        Some(i) => {
            let accel = i
                .guest_caps
                .iter()
                .map(|c| format!("{} {}", kebab(&c.accel), c.arch.as_str()))
                .collect::<Vec<_>>()
                .join(", ");
            let hw = format!(
                "{} cpus · {} · {} · worker {}",
                i.cpus,
                fmt_mb(i.mem_mb),
                i.os,
                i.worker_version
            );
            (i.arch.as_str().to_string(), accel, hw)
        }
        None => (
            m.config_arch.as_str().to_string(),
            String::new(),
            String::new(),
        ),
    };
    let mut c = CardVm {
        name: v.id.to_string(),
        state: if v.is_idle() {
            "idle".to_string()
        } else {
            kebab(&v.state)
        },
        state_class: if v.is_idle() {
            "info"
        } else {
            state_class(v.state)
        },
        stale: !live,
        arch,
        accel,
        hw,
        reason: v.state_reason.clone().unwrap_or_default(),
        has_snapshot: false,
        cpu_pct: 0,
        load: String::new(),
        mem_pct: 0,
        mem_class: "",
        mem_label: String::new(),
        psi: Vec::new(),
        disks: Vec::new(),
        temp: String::new(),
        power: String::new(),
        power_class: "",
        tasks: Vec::new(),
        guests: 0,
        flags: Vec::new(),
        last_seen: match v.last_seen {
            Some(t) => format!("{} ago", fmt_age(now - t)),
            None => "never".to_string(),
        },
        tags: v.tags.iter().map(kebab).collect::<Vec<_>>().join(" · "),
    };
    let Some(s) = &v.snapshot else { return c };
    c.has_snapshot = true;
    c.cpu_pct = pct(s.cpu_pct);
    c.load = format!("{:.1} {:.1} {:.1}", s.load1, s.load5, s.load15);
    let total = match &v.info {
        Some(i) if i.mem_mb > 0 => i.mem_mb,
        _ => s.mem_used_mb + s.mem_free_mb,
    };
    c.mem_pct = ratio_pct(s.mem_used_mb, total);
    c.mem_class = level_class(c.mem_pct as f32, 85.0, 95.0);
    c.mem_label = format!(
        "{} used · {} free",
        fmt_mb(s.mem_used_mb),
        fmt_mb(s.mem_free_mb)
    );
    if s.swap_used_mb > 0 {
        c.mem_label
            .push_str(&format!(" · swap {}", fmt_mb(s.swap_used_mb)));
    }
    if s.psi.available {
        let bar = |label: &str, some: f32, full: Option<f32>, warn: f32, bad: f32| {
            let worst = full.unwrap_or(some).max(some);
            BarVm {
                label: label.to_string(),
                pct: pct(worst),
                text: match full {
                    Some(f) => format!("{some:.0}% / {f:.0}%"),
                    None => format!("{some:.0}%"),
                },
                class: level_class(full.unwrap_or(some), warn, bad),
            }
        };
        c.psi
            .push(bar("cpu", s.psi.cpu_some_avg10, None, 60.0, 90.0));
        c.psi.push(bar(
            "mem",
            s.psi.mem_some_avg10,
            Some(s.psi.mem_full_avg10.max(s.psi.mem_full_avg60)),
            10.0,
            20.0,
        ));
        c.psi.push(bar(
            "io",
            s.psi.io_some_avg10,
            Some(s.psi.io_full_avg10),
            20.0,
            40.0,
        ));
    }
    if let Some(level) = s.psi.mem_level {
        c.psi.push(BarVm {
            label: "mem".to_string(),
            pct: s.psi.mem_avail_pct.map_or(0, |a| pct(100.0 - f32::from(a))),
            text: match s.psi.mem_avail_pct {
                Some(a) => format!("{} · {a}% available", level.as_str()),
                None => level.as_str().to_string(),
            },
            class: match level {
                MemLevel::Normal => "",
                MemLevel::Warn => "warn",
                MemLevel::Critical => "bad",
            },
        });
    }
    let floor_mb = u64::from(v.policy.disk_floor_gb) * 1024;
    for d in &s.disks {
        let used = d.total_mb.saturating_sub(d.free_mb);
        c.disks.push(BarVm {
            label: d.root.clone(),
            pct: ratio_pct(used, d.total_mb),
            text: format!("{} free of {}", fmt_mb(d.free_mb), fmt_mb(d.total_mb)),
            class: if d.free_mb < floor_mb {
                "bad"
            } else if d.free_mb < floor_mb * 2 {
                "warn"
            } else {
                ""
            },
        });
    }
    // `/` and temporary files, only when they get short.
    for d in s.system_disks.iter().filter(|d| d.free_mb < 10 * 1024) {
        let used = d.total_mb.saturating_sub(d.free_mb);
        let short = d.free_mb < (5 * 1024).min(d.total_mb / 10);
        if d.total_mb < 50 * 1024 && !short {
            continue;
        }
        c.disks.push(BarVm {
            label: d.root.clone(),
            pct: ratio_pct(used, d.total_mb),
            text: format!("{} free of {}", fmt_mb(d.free_mb), fmt_mb(d.total_mb)),
            class: if short { "bad" } else { "warn" },
        });
    }
    let mut temp = Vec::new();
    if let Some(t) = s.temp_c {
        temp.push(format!("{t:.0} °C"));
    }
    if let Some(t) = s.throttled {
        temp.push(if t == 0 {
            "not throttled".to_string()
        } else {
            format!("throttled {t:#x}")
        });
    }
    c.temp = temp.join(" · ");
    if let Some(ac) = s.on_ac {
        c.power = if ac { "on AC" } else { "on battery" }.to_string();
        c.power_class = if ac { "ok" } else { "warn" };
    }
    // A task id is `<job id>.t<n>`.
    c.tasks = s
        .running_tasks
        .iter()
        .map(|t| {
            let id = t.to_string();
            let job = id.split('.').next().unwrap_or_default().to_string();
            (job, id)
        })
        .collect();
    c.guests = s.guest_count;
    for f in &s.flags {
        let name = kebab(f);
        c.flags.push(FlagVm {
            note: s.flag_notes.get(&name).cloned().unwrap_or_default(),
            name,
            class: match f {
                HealthFlag::Unhealthy | HealthFlag::Lowdisk => "bad",
                HealthFlag::Pressure | HealthFlag::Thermal | HealthFlag::OnBattery => "warn",
            },
        });
    }
    c
}

fn fleet_body(input: &FleetInput) -> FleetBody {
    let online = input
        .machines
        .iter()
        .filter(|m| {
            matches!(
                m.view.state,
                MachineState::Online | MachineState::Draining | MachineState::Quarantined
            )
        })
        .count();
    let live = |m: &&MachineInput| {
        !matches!(
            m.view.state,
            MachineState::Offline | MachineState::NeedsUpgrade
        )
    };
    let tasks: usize = input
        .machines
        .iter()
        .filter(live)
        .filter_map(|m| m.view.snapshot.as_ref())
        .map(|s| s.running_tasks.len())
        .sum();
    let guests: u32 = input
        .machines
        .iter()
        .filter(live)
        .filter_map(|m| m.view.snapshot.as_ref())
        .map(|s| s.guest_count)
        .sum();
    FleetBody {
        alerts: input
            .alerts
            .iter()
            .map(|a| AlertVm {
                class: match a.level {
                    AlertLevel::Info => "info",
                    AlertLevel::Warn => "warn",
                    AlertLevel::Bad => "bad",
                },
                text: a.text.clone(),
            })
            .collect(),
        summary: format!(
            "{online} of {} machines online · {tasks} task{} running · {guests} guest{} · jobs: {} running, {} queued · {} UTC",
            input.machines.len(),
            if tasks == 1 { "" } else { "s" },
            if guests == 1 { "" } else { "s" },
            input.jobs.0,
            input.jobs.1,
            fmt_ts(input.now)
        ),
        cards: input.machines.iter().map(|m| card(m, input.now)).collect(),
    }
}

/// The part of the Fleet page that changes: banner, summary and cards. The
/// page swaps it in whenever the stream sends a new one.
pub fn fleet_fragment(input: &FleetInput) -> Result<String, Error> {
    fleet_body(input).render()
}

/// The whole Fleet home page.
pub fn fleet_page(input: &FleetInput) -> Result<String, Error> {
    FleetPage {
        page: "fleet",
        body: fleet_fragment(input)?,
        stream_path: FLEET_STREAM_PATH,
    }
    .render()
}

// ----------------------------------------------------------- events page

struct EventVm {
    id: u64,
    when: String,
    age: String,
    kind: String,
    machine: String,
    actor: String,
    detail: String,
    alert: bool,
}

struct SinceOption {
    value: &'static str,
    label: &'static str,
    selected: bool,
}

#[derive(Template)]
#[template(path = "event_rows.html")]
struct EventRows {
    events: Vec<EventVm>,
}

#[derive(Template)]
#[template(path = "events.html")]
struct EventsPage {
    page: &'static str,
    kind: String,
    machine: String,
    since_options: Vec<SinceOption>,
    stream_url: String,
    rows: String,
    count: usize,
}

/// Windows the Events page offers.
pub const SINCE_CHOICES: [(&str, &str); 5] = [
    ("1h", "last hour"),
    ("6h", "last 6 hours"),
    ("1d", "last day"),
    ("7d", "last 7 days"),
    ("30d", "last 30 days"),
];

fn event_vm(e: &Event, now: Ts) -> EventVm {
    let mut detail = match &e.detail {
        serde_json::Value::Null => String::new(),
        d => d.to_string(),
    };
    if detail.chars().count() > 400 {
        detail = detail.chars().take(400).collect::<String>() + "…";
    }
    EventVm {
        id: e.id,
        when: fmt_ts(e.ts),
        age: format!("{} ago", fmt_age(now - e.ts)),
        kind: e.kind.clone(),
        machine: e
            .machine
            .as_ref()
            .map(|m| m.to_string())
            .unwrap_or_default(),
        actor: e.actor.clone(),
        detail,
        alert: e.kind.starts_with("alert."),
    }
}

/// Table rows for `events`, in the given order. The Events stream sends one
/// row per new event.
pub fn event_rows(events: &[Event], now: Ts) -> Result<String, Error> {
    EventRows {
        events: events.iter().map(|e| event_vm(e, now)).collect(),
    }
    .render()
}

/// The Events page: the audit log with its filter form.
pub fn events_page(input: &EventsInput) -> Result<String, Error> {
    let newest = input.events.iter().map(|e| e.id).max().unwrap_or(0);
    let mut stream_url = format!("{EVENTS_STREAM_PATH}?after={newest}");
    if !input.kind.is_empty() {
        stream_url.push_str(&format!("&type={}", query_escape(&input.kind)));
    }
    if !input.machine.is_empty() {
        stream_url.push_str(&format!("&machine={}", query_escape(&input.machine)));
    }
    let known = SINCE_CHOICES.iter().any(|(v, _)| *v == input.since);
    EventsPage {
        page: "events",
        kind: input.kind.clone(),
        machine: input.machine.clone(),
        since_options: SINCE_CHOICES
            .iter()
            .map(|(value, label)| SinceOption {
                value,
                label,
                selected: *value == input.since || (!known && *value == "1h"),
            })
            .collect(),
        stream_url,
        rows: event_rows(&input.events, input.now)?,
        count: input.events.len(),
    }
    .render()
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_proto::*;
    use std::collections::BTreeMap;

    fn policy() -> MachinePolicy {
        MachinePolicy {
            receives_images: false,
            max_guests: 4,
            max_parallel_builds: 1,
            reserved_cpus: 0,
            disk_floor_gb: 20,
            disk_headroom_mb: 0,
            farm_roots: vec!["/farm".into()],
            protected_paths: vec![],
            never_reboot: false,
            speed_first: false,
        }
    }

    fn snapshot(id: &str) -> Snapshot {
        Snapshot {
            machine: id.into(),
            ts: 1_000,
            cpu_pct: 37.4,
            load1: 3.25,
            load5: 2.0,
            load15: 1.0,
            psi: Psi {
                cpu_some_avg10: 12.0,
                mem_full_avg60: 25.0,
                available: true,
                ..Default::default()
            },
            mem_used_mb: 8 * 1024,
            mem_free_mb: 24 * 1024,
            swap_used_mb: 0,
            system_disks: vec![],
            disks: vec![DiskFree {
                root: "/farm".into(),
                free_mb: 10 * 1024,
                total_mb: 100 * 1024,
            }],
            temp_c: Some(61.0),
            throttled: Some(0x50000),
            on_ac: Some(false),
            running_tasks: vec![TaskId::new("j-000007.t2")],
            guest_count: 3,
            flags: vec![HealthFlag::Lowdisk, HealthFlag::OnBattery],
            flag_notes: BTreeMap::from([(
                "lowdisk".to_string(),
                "10 GB free < 20 GB <floor>".to_string(),
            )]),
        }
    }

    fn machine(id: &str, state: MachineState, with_data: bool) -> MachineInput {
        MachineInput {
            view: MachineView {
                id: id.into(),
                state,
                tags: vec![MachineTag::TesterA64, MachineTag::DevicePi],
                policy: policy(),
                info: with_data.then(|| MachineInfo {
                    image_cache_mb: None,
                    id: id.into(),
                    arch: Arch::Aarch64,
                    guest_caps: vec![GuestCap {
                        arch: Arch::Aarch64,
                        accel: Accel::Kvm,
                    }],
                    cpus: 4,
                    mem_mb: 32 * 1024,
                    os: "linux".into(),
                    worker_version: "0.1.0".into(),
                    has_cargo: false,
                    capabilities: vec![],
                }),
                snapshot: with_data.then(|| snapshot(id)),
                last_seen: with_data.then_some(1_000),
                state_reason: None,
            },
            config_arch: Arch::Aarch64,
        }
    }

    #[test]
    fn formats() {
        assert_eq!(fmt_ts(0), "1970-01-01 00:00:00");
        assert_eq!(fmt_ts(951_782_400), "2000-02-29 00:00:00");
        assert_eq!(fmt_ts(1_798_761_599), "2026-12-31 23:59:59");
        assert_eq!(fmt_age(42), "42 s");
        assert_eq!(fmt_age(600), "10 min");
        assert_eq!(fmt_age(3 * 3600 + 300), "3 h 05 min");
        assert_eq!(fmt_age(2 * 86400 + 4 * 3600), "2 d 4 h");
        assert_eq!(fmt_mb(512), "512 MB");
        assert_eq!(fmt_mb(7680), "7.5 GB");
        assert_eq!(query_escape("a b&c"), "a%20b%26c");
    }

    #[test]
    fn fleet_page_shows_every_card_field() {
        let input = FleetInput {
            jobs: (1, 2),
            machines: vec![
                machine("pi1", MachineState::Online, true),
                machine("mac", MachineState::Offline, false),
            ],
            alerts: vec![Alert {
                level: AlertLevel::Bad,
                machine: Some("pi1".into()),
                text: "pi1: lowdisk".into(),
            }],
            now: 1_012,
        };
        let html = fleet_page(&input).unwrap();
        for want in [
            "id=\"m-pi1\"",
            "id=\"m-mac\"",
            ">online<",
            ">offline<",
            "kvm aarch64",
            "4 cpus",
            "37% · load 3.2 2.0 1.0",
            "8.0 GB used · 24.0 GB free",
            "mem 0% / 25%",
            "10.0 GB free of 100.0 GB",
            "61 °C",
            "throttled 0x50000",
            "on battery",
            "j-000007.t2",
            "3 guests",
            "lowdisk: 10 GB free &#60; 20 GB &#60;floor&#62;",
            "last seen 12 s ago",
            "last seen never",
            "tester-a64 · device-pi",
            "class=\"banner\"",
            "pi1: lowdisk",
            "1 of 2 machines online",
            "No snapshot yet.",
            "new EventSource(\"/ui/fleet/stream\")",
        ] {
            assert!(html.contains(want), "missing {want:?} in:\n{html}");
        }
        // Nothing external: no URLs with a scheme anywhere in the page.
        assert!(!html.contains("http://") && !html.contains("https://") && !html.contains("src="));
        // The disk bar is below the floor, so it is marked bad.
        assert!(
            html.contains("class=\"bar bad\"><i style=\"width:90%\""),
            "{html}"
        );
    }

    #[test]
    fn a_drained_machine_is_idle_once_its_tasks_are_done() {
        let render = |m| {
            fleet_fragment(&FleetInput {
                jobs: (1, 2),
                machines: vec![m],
                alerts: vec![],
                now: 1_000,
            })
            .unwrap()
        };
        let mut m = machine("pi1", MachineState::Draining, true);
        m.view.snapshot.as_mut().unwrap().running_tasks = vec!["j-1.t1".into()];
        assert!(render(m.clone()).contains("pill warn\">draining<"));
        m.view.snapshot.as_mut().unwrap().running_tasks.clear();
        assert!(render(m.clone()).contains("pill info\">idle<"));
        // A machine that takes work is not relabelled.
        m.view.state = MachineState::Online;
        assert!(render(m).contains("pill ok\">online<"));
    }

    #[test]
    fn macos_memory_level_is_shown_without_psi() {
        let mut m = machine("mac", MachineState::Online, true);
        m.view.snapshot.as_mut().unwrap().psi = Psi {
            mem_level: Some(MemLevel::Warn),
            mem_avail_pct: Some(12),
            ..Default::default()
        };
        let html = fleet_fragment(&FleetInput {
            jobs: (1, 2),
            machines: vec![m],
            alerts: vec![],
            now: 1_000,
        })
        .unwrap();
        assert!(html.contains("mem warn · 12% available"), "{html}");
        assert!(!html.contains("not available on this host"));
    }

    #[test]
    fn fragment_is_the_page_body_and_has_no_document_shell() {
        let input = FleetInput {
            jobs: (1, 2),
            machines: vec![machine("pi1", MachineState::Draining, true)],
            alerts: vec![],
            now: 1_000,
        };
        let frag = fleet_fragment(&input).unwrap();
        assert!(!frag.contains("<html") && !frag.contains("<script"));
        assert!(frag.contains(">draining<"));
        assert!(!frag.contains("class=\"banner\""));
        assert!(fleet_page(&input).unwrap().contains(&frag));
    }

    #[test]
    fn events_page_escapes_and_filters() {
        let ev = Event {
            id: 7,
            ts: 3_600,
            kind: "alert.machine-offline".into(),
            machine: Some("pi2".into()),
            job: None,
            task: None,
            actor: "server".into(),
            detail: serde_json::json!({"note": "<b>x</b>"}),
        };
        let html = events_page(&EventsInput {
            events: vec![ev.clone()],
            kind: "alert & co".into(),
            machine: String::new(),
            since: "7d".into(),
            now: 3_700,
        })
        .unwrap();
        assert!(html.contains("1970-01-01 01:00:00"));
        assert!(html.contains("alert.machine-offline"));
        assert!(html.contains("class=\"alert\""));
        assert!(!html.contains("<b>x</b>"));
        assert!(
            html.contains("data-stream=\"/ui/events/stream?after=7&#38;type=alert%20%26%20co\""),
            "{html}"
        );
        assert!(html.contains("value=\"7d\" selected"));
        let row = event_rows(&[ev], 3_700).unwrap();
        assert!(row.trim_start().starts_with("<tr") && row.contains(">pi2<"));
        let empty = events_page(&EventsInput {
            events: vec![],
            kind: String::new(),
            machine: String::new(),
            since: "1h".into(),
            now: 0,
        })
        .unwrap();
        assert!(empty.contains("No events match."));
    }
}
