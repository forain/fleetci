//! The Tests page: every test of main and how long ago it passed.

use crate::{fmt_age, Error};
use askama::Template;
use fleet_proto::{MainTestView, Ts};

struct Row<'a> {
    t: &'a MainTestView,
    class: &'static str,
    passed: String,
    ran: String,
}

#[derive(Template)]
#[template(path = "tests.html")]
struct TestsPage<'a> {
    page: &'static str,
    rows: Vec<Row<'a>>,
    all: usize,
    never: usize,
    old: usize,
    other: usize,
}

pub fn tests_page(list: &[MainTestView], now: Ts) -> Result<String, Error> {
    let age = |t: Option<Ts>| t.map_or("never".to_string(), |t| fmt_age(now - t));
    let week = |t: &&MainTestView| t.last_pass.is_some_and(|p| now - p > 7 * 86_400);
    let runs = || list.iter().filter(|t| t.applies);
    TestsPage {
        page: "tests",
        rows: list
            .iter()
            .map(|t| Row {
                t,
                class: match (t.applies, t.result.as_str(), t.last_pass) {
                    (false, ..) => "",
                    (_, "failed", _) => "bad",
                    (_, _, None) => "warn",
                    (_, "skipped", _) => "warn",
                    _ => "ok",
                },
                passed: age(t.last_pass),
                ran: age(t.last_run),
            })
            .collect(),
        all: runs().count(),
        never: runs().filter(|t| t.last_pass.is_none()).count(),
        old: runs().filter(week).count(),
        other: list.len() - runs().count(),
    }
    .render()
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_proto::Arch;

    #[test]
    fn the_page_says_what_never_passed_and_why_something_does_not_run() {
        let t = |command: &str, last_pass, applies, note: Option<&str>| MainTestView {
            arch: Arch::X86_64,
            suite: "s".into(),
            command: command.into(),
            in_queue: false,
            last_run: last_pass,
            last_pass,
            result: if last_pass.is_some() { "passed" } else { "" }.into(),
            job: None,
            running: None,
            applies,
            note: note.map(str::to_string),
        };
        let list = [
            t("/bin/<new>", None, true, None),
            t("/bin/old", Some(0), true, None),
            t("host:board", None, false, Some("left out: needs a board")),
        ];
        let html = tests_page(&list, 9 * 86_400).unwrap();
        assert!(html.contains("2 tests"), "{html}");
        assert!(html.contains("1 never passed"), "{html}");
        assert!(html.contains("1 not for more than 7 days"), "{html}");
        assert!(html.contains("left out: needs a board"));
        assert!(!html.contains("/bin/<new>"), "escaped");
    }
}
