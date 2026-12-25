//! The Flow page: `fleet flow` for the browser.

use crate::{fmt_age, fmt_ts, Error};
use askama::Template;
use fleet_proto::FlowReport;

#[derive(Template)]
#[template(path = "flow.html")]
struct FlowPage<'a> {
    page: &'static str,
    r: &'a FlowReport,
    wait: String,
    /// Day, commits, lanes, and the width of its bar.
    days: Vec<(String, String, String, u32)>,
    /// Purpose, hours, percent.
    time: Vec<(&'a str, String, u32)>,
    oldest: Option<String>,
}

pub fn flow_page(r: &FlowReport) -> Result<String, Error> {
    let most = r
        .per_day
        .iter()
        .map(|d| d.commits)
        .max()
        .unwrap_or(0)
        .max(1);
    let day = |ts| fmt_ts(ts).split(' ').next().unwrap_or_default().to_string();
    FlowPage {
        page: "flow",
        wait: r.median_wait_s.map_or("–".into(), fmt_age),
        days: r
            .per_day
            .iter()
            .map(|d| {
                let (c, m) = match d.before_fleetci {
                    true => ("before FleetCI".to_string(), String::new()),
                    false => (d.commits.to_string(), d.merges.to_string()),
                };
                (day(d.day), c, m, d.commits * 100 / most)
            })
            .collect(),
        time: r
            .time
            .iter()
            .map(|t| {
                (
                    t.what.as_str(),
                    format!("{:.1} h", t.hours),
                    t.percent.round() as u32,
                )
            })
            .collect(),
        oldest: r.oldest.as_ref().map(|o| {
            let why = o.why.join("; ");
            format!(
                "{} ({}) for {}: {why}",
                o.task,
                o.kind,
                fmt_age(o.waiting_s)
            )
        }),
        r,
    }
    .render()
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_proto::{FlowDay, FlowLane, FlowShare};

    #[test]
    fn the_page_shows_the_report() {
        let html = flow_page(&FlowReport {
            hours: 24,
            merges: 3,
            commits: 41,
            per_day: vec![FlowDay {
                day: 86_400,
                merges: 3,
                commits: 41,
                before_fleetci: false,
            }],
            median_wait_s: Some(3_600),
            time: vec![FlowShare {
                what: "queue: passed".into(),
                hours: 1.25,
                percent: 80.4,
            }],
            oldest: None,
            lanes: vec![FlowLane {
                lane: "<x>".into(),
                running: 1,
                queued: 2,
            }],
            stands: Some("the merge queue has not moved for 31 min".into()),
        })
        .unwrap();
        for s in [
            "not moved for 31",
            "41 commits in 3 lanes",
            "data-refresh",
            "queue: passed",
            "width:80%",
            "1970-01-02",
            "Nothing waits",
        ] {
            assert!(html.contains(s), "{s}: {html}");
        }
        assert!(!html.contains("<x>"));
    }
}
