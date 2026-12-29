//! Human output: compact tables, one screen.

use fleet_proto::{Event, MachineState, MachineView, Snapshot, Ts};
use serde::Serialize;

/// Aligns `rows` under `headers`. Columns are separated by two spaces; the
/// last column is not padded.
pub fn table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let cols = headers.len();
    let mut width: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    for r in rows {
        for (i, c) in r.iter().enumerate().take(cols) {
            width[i] = width[i].max(c.chars().count());
        }
    }
    let mut out = String::new();
    let mut line = |cells: Vec<&str>| {
        let mut s = String::new();
        for (i, c) in cells.iter().enumerate().take(cols) {
            if i > 0 {
                s.push_str("  ");
            }
            s.push_str(c);
            if i + 1 < cols {
                s.extend(std::iter::repeat_n(
                    ' ',
                    width[i].saturating_sub(c.chars().count()),
                ));
            }
        }
        out.push_str(s.trim_end());
        out.push('\n');
    };
    line(headers.to_vec());
    for r in rows {
        line(r.iter().map(String::as_str).collect());
    }
    out
}

pub fn kebab<T: Serialize>(v: &T) -> String {
    serde_json::to_value(v)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default()
}

/// `42s`, `7m`, `3h05m`, `2d4h`.
pub fn age(secs: i64) -> String {
    let s = secs.max(0);
    if s < 120 {
        format!("{s}s")
    } else if s < 2 * 3600 {
        format!("{}m", s / 60)
    } else if s < 2 * 86400 {
        format!("{}h{:02}m", s / 3600, (s % 3600) / 60)
    } else {
        format!("{}d{}h", s / 86400, (s % 86400) / 3600)
    }
}

/// `2026-01-31 14:05:09` (UTC).
pub fn utc(ts: Ts) -> String {
    let days = ts.div_euclid(86400);
    let rem = ts.rem_euclid(86400);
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

pub fn gb(mb: u64) -> String {
    if mb < 1024 {
        format!("{mb}M")
    } else {
        format!("{:.1}G", mb as f64 / 1024.0)
    }
}

/// Parses `90s`, `15m`, `1h`, `2d`: the grammar the server accepts for
/// `since=`. Checked locally so a typo is a usage error before any request.
pub fn parse_duration(s: &str) -> Option<i64> {
    let s = s.trim();
    let (i, unit) = s.char_indices().last()?;
    let mul = match unit {
        's' => 1,
        'm' => 60,
        'h' => 3600,
        'd' => 86400,
        _ => return None,
    };
    let n: i64 = s[..i].parse().ok()?;
    (n >= 0).then(|| n.checked_mul(mul)).flatten()
}

fn min_disk_free(s: &Snapshot) -> String {
    s.disks
        .iter()
        .map(|d| d.free_mb)
        .min()
        .map(gb)
        .unwrap_or_else(|| "-".into())
}

fn flags(s: &Snapshot) -> String {
    if s.flags.is_empty() {
        "-".into()
    } else {
        s.flags.iter().map(kebab).collect::<Vec<_>>().join(",")
    }
}

fn arch(m: &MachineView) -> String {
    match &m.info {
        Some(i) => {
            let accel: Vec<String> = i.guest_caps.iter().map(|c| kebab(&c.accel)).collect();
            let mut uniq: Vec<String> = Vec::new();
            for a in accel {
                if !uniq.contains(&a) {
                    uniq.push(a);
                }
            }
            if uniq.is_empty() {
                i.arch.as_str().to_string()
            } else {
                format!("{}/{}", i.arch.as_str(), uniq.join("+"))
            }
        }
        None => "-".into(),
    }
}

/// The machine table of `fleet machines` and `fleet status`.
pub fn machines_table(machines: &[MachineView], now: Ts) -> String {
    let rows: Vec<Vec<String>> = machines
        .iter()
        .map(|m| {
            // Numbers of a machine that is not there would be stale: show its last-seen age only.
            let live = !matches!(
                m.state,
                MachineState::Offline | MachineState::NeedsUpgrade | MachineState::Away
            );
            let snap = m.snapshot.as_ref().filter(|_| live);
            let dash = || "-".to_string();
            vec![
                m.id.to_string(),
                shown_state(m),
                arch(m),
                snap.map(|s| format!("{:.0}%", s.cpu_pct))
                    .unwrap_or_else(dash),
                snap.map(|s| format!("{:.1}", s.load1)).unwrap_or_else(dash),
                snap.map(|s| {
                    format!(
                        "{}/{}",
                        gb(s.mem_used_mb),
                        gb(s.mem_used_mb + s.mem_free_mb)
                    )
                })
                .unwrap_or_else(dash),
                snap.map(min_disk_free).unwrap_or_else(dash),
                snap.map(|s| s.running_tasks.len().to_string())
                    .unwrap_or_else(dash),
                snap.map(flags).unwrap_or_else(dash),
                m.last_seen
                    .map(|t| age(now - t))
                    .unwrap_or_else(|| "never".into()),
            ]
        })
        .collect();
    table(
        &[
            "MACHINE", "STATE", "ARCH", "CPU", "LOAD", "MEM", "DISK", "TASKS", "FLAGS", "SEEN",
        ],
        &rows,
    )
}

/// The detail block of `fleet machine <name>`.
pub fn machine_detail(m: &MachineView, now: Ts) -> String {
    let mut out = String::new();
    let mut kv = |k: &str, v: String| out.push_str(&format!("{k:<10} {v}\n"));
    kv("machine", m.id.to_string());
    kv(
        "state",
        match &m.state_reason {
            Some(r) => format!("{} ({r})", shown_state(m)),
            None => shown_state(m),
        },
    );
    kv(
        "tags",
        m.tags.iter().map(kebab).collect::<Vec<_>>().join(" "),
    );
    match &m.info {
        Some(i) => {
            let caps: Vec<String> = i
                .guest_caps
                .iter()
                .map(|c| format!("{}:{}", c.arch.as_str(), kebab(&c.accel)))
                .collect();
            kv(
                "host",
                format!(
                    "{} {} cpus {} {} worker {}",
                    i.arch.as_str(),
                    i.cpus,
                    gb(i.mem_mb),
                    i.os,
                    i.worker_version
                ),
            );
            kv("guests", caps.join(" "));
        }
        None => kv("host", "never registered".into()),
    }
    kv(
        "last seen",
        m.last_seen
            .map(|t| format!("{} ago ({} UTC)", age(now - t), utc(t)))
            .unwrap_or_else(|| "never".into()),
    );
    kv(
        "policy",
        format!(
            "max_guests={} max_builds={} disk_floor={}G receives_images={} never_reboot={} speed_first={}",
            m.policy.max_guests,
            m.policy.max_parallel_builds,
            m.policy.disk_floor_gb,
            m.policy.receives_images,
            m.policy.never_reboot,
            m.policy.speed_first
        ),
    );
    if let Some(s) = &m.snapshot {
        kv(
            "cpu",
            format!(
                "{:.0}%  load {:.2} {:.2} {:.2}",
                s.cpu_pct, s.load1, s.load5, s.load15
            ),
        );
        kv(
            "memory",
            format!(
                "{} used, {} free, swap {}",
                gb(s.mem_used_mb),
                gb(s.mem_free_mb),
                gb(s.swap_used_mb)
            ),
        );
        if s.psi.available {
            kv(
                "pressure",
                format!(
                    "cpu {:.0}%  mem {:.0}%/{:.0}% (full avg60 {:.0}%)  io {:.0}%/{:.0}%",
                    s.psi.cpu_some_avg10,
                    s.psi.mem_some_avg10,
                    s.psi.mem_full_avg10,
                    s.psi.mem_full_avg60,
                    s.psi.io_some_avg10,
                    s.psi.io_full_avg10
                ),
            );
        }
        if let Some(level) = s.psi.mem_level {
            kv(
                "pressure",
                match s.psi.mem_avail_pct {
                    Some(a) => format!("mem {} ({a}% available)", level.as_str()),
                    None => format!("mem {}", level.as_str()),
                },
            );
        }
        for d in s.disks.iter().chain(&s.system_disks) {
            kv(
                "disk",
                format!("{}  {} free of {}", d.root, gb(d.free_mb), gb(d.total_mb)),
            );
        }
        if let Some(t) = s.temp_c {
            kv(
                "temp",
                format!(
                    "{t:.0} C{}",
                    s.throttled
                        .map(|v| format!("  throttled {v:#x}"))
                        .unwrap_or_default()
                ),
            );
        }
        if let Some(ac) = s.on_ac {
            kv(
                "power",
                if ac {
                    "on AC".into()
                } else {
                    "on battery".into()
                },
            );
        }
        kv(
            "tasks",
            if s.running_tasks.is_empty() {
                format!("none ({} guests)", s.guest_count)
            } else {
                format!(
                    "{} ({} guests)",
                    s.running_tasks
                        .iter()
                        .map(|t| t.to_string())
                        .collect::<Vec<_>>()
                        .join(" "),
                    s.guest_count
                )
            },
        );
        for f in &s.flags {
            let name = kebab(f);
            let note = s
                .flag_notes
                .get(&name)
                .map(|n| format!("  {n}"))
                .unwrap_or_default();
            kv("flag", format!("{name}{note}"));
        }
    }
    out
}

/// The `--history` table of `fleet machine`.
pub fn history_table(history: &[Snapshot]) -> String {
    let rows: Vec<Vec<String>> = history
        .iter()
        .map(|s| {
            vec![
                utc(s.ts),
                format!("{:.0}%", s.cpu_pct),
                format!("{:.1}", s.load1),
                gb(s.mem_used_mb),
                min_disk_free(s),
                s.temp_c
                    .map(|t| format!("{t:.0}"))
                    .unwrap_or_else(|| "-".into()),
                s.running_tasks.len().to_string(),
                s.guest_count.to_string(),
                flags(s),
            ]
        })
        .collect();
    table(
        &[
            "TIME (UTC)",
            "CPU",
            "LOAD",
            "MEM",
            "DISK",
            "TEMP",
            "TASKS",
            "GUESTS",
            "FLAGS",
        ],
        &rows,
    )
}

/// The table of `fleet events`.
pub fn events_table(events: &[Event]) -> String {
    let rows: Vec<Vec<String>> = events
        .iter()
        .map(|e| {
            let mut detail = match &e.detail {
                serde_json::Value::Null => String::new(),
                d => d.to_string(),
            };
            if detail.chars().count() > 100 {
                detail = detail.chars().take(99).collect::<String>() + "…";
            }
            vec![
                utc(e.ts),
                e.kind.clone(),
                e.machine
                    .as_ref()
                    .map(|m| m.to_string())
                    .unwrap_or_else(|| "-".into()),
                e.actor.clone(),
                detail,
            ]
        })
        .collect();
    table(&["TIME (UTC)", "TYPE", "MACHINE", "ACTOR", "DETAIL"], &rows)
}

/// The state as people read it: a drained machine with nothing left to
/// finish is "idle". JSON output keeps the real state.
fn shown_state(m: &MachineView) -> String {
    if m.is_idle() {
        "idle".to_string()
    } else {
        kebab(&m.state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_aligns_columns_and_trims_line_ends() {
        let t = table(
            &["A", "LONGER", "C"],
            &[
                vec!["xxxx".into(), "y".into(), "z".into()],
                vec!["x".into(), "".into(), "".into()],
            ],
        );
        assert_eq!(t, "A     LONGER  C\nxxxx  y       z\nx\n");
        assert_eq!(table(&["ONLY"], &[]), "ONLY\n");
    }

    #[test]
    fn small_formats() {
        assert_eq!(age(5), "5s");
        assert_eq!(age(600), "10m");
        assert_eq!(age(3 * 3600 + 300), "3h05m");
        assert_eq!(age(3 * 86400), "3d0h");
        assert_eq!(utc(951_782_400), "2000-02-29 00:00:00");
        assert_eq!(gb(512), "512M");
        assert_eq!(gb(1536), "1.5G");
        assert_eq!(parse_duration("1h"), Some(3600));
        assert_eq!(parse_duration("90s"), Some(90));
        assert_eq!(parse_duration("2d"), Some(172_800));
        assert_eq!(parse_duration("1"), None);
        assert_eq!(parse_duration("h"), None);
        assert_eq!(parse_duration("-1h"), None);
        assert_eq!(parse_duration(""), None);
    }
}
