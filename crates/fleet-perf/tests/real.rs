//! The gate on samples of real runs, and against what the script this
//! replaces said about them.

use fleet_perf::*;
use fleet_proto::PerfVerdict::{Fail, Inconclusive, Pass};
use fleet_proto::{PerfBoot, PerfPhase, PerfRow, PerfVerdict};
use std::collections::BTreeMap;

/// `<AA|AB> TAB <A|A2|B> TAB <metric> TAB <value>`, in the order of the boots.
fn boots(file: &str) -> Vec<PerfBoot> {
    let path = format!("{}/tests/samples/{file}.tsv", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(path).unwrap();
    let mut seen: BTreeMap<(PerfPhase, bool, String), u32> = BTreeMap::new();
    let mut out: BTreeMap<(PerfPhase, u32, bool), PerfBoot> = BTreeMap::new();
    for l in text.lines() {
        let f: Vec<&str> = l.split('\t').collect();
        let phase = match f[0] {
            "AA" => PerfPhase::Control,
            _ => PerfPhase::Compare,
        };
        let second = f[1] != "A";
        let n = seen.entry((phase, second, f[2].to_string())).or_default();
        *n += 1;
        let b = out.entry((phase, *n, second)).or_insert_with(|| PerfBoot {
            phase,
            pair: *n,
            second,
            seconds: 1.0,
            before: Default::default(),
            after: Default::default(),
            dropped: None,
            metrics: BTreeMap::new(),
        });
        b.metrics.insert(f[2].to_string(), f[3].parse().unwrap());
    }
    out.into_values().collect()
}

fn verdicts(rows: &[PerfRow]) -> Vec<(&str, String, PerfVerdict)> {
    let name = |r: &PerfRow| r.metric.strip_prefix("BENCH ").unwrap().len();
    rows.iter()
        .map(|r| {
            let short = &r.metric[r.metric.len() - name(r)..];
            (short, format!("{:.3}", r.ratio), r.verdict)
        })
        .collect()
}

fn check(file: &str, want: &[(&str, &str, PerfVerdict)], all: PerfVerdict) {
    let b = boots(file);
    let rows = judge(&b, LIMIT);
    let want: Vec<_> = want.iter().map(|w| (w.0, w.1.to_string(), w.2)).collect();
    assert_eq!(verdicts(&rows), want, "{file}: {rows:#?}");
    assert_eq!(overall(&rows), all, "{file}");
}

// The ratios are those of the script. Where the verdict differs from its
// verdict, that is said.

#[test]
fn quiet_metrics_get_the_answer_they_always_got() {
    check(
        "stat-a64",
        &[
            ("fstat_all", "1.011", Pass),
            ("fstat_one", "1.015", Pass),
            ("openclose_all", "1.020", Pass),
            ("openclose_one", "1.035", Fail),
            ("stat_all", "1.042", Fail),
            ("stat_one", "1.047", Fail),
        ],
        Fail,
    );
}

#[test]
fn noisy_metrics_get_no_answer_and_the_others_do() {
    check(
        "mix-a64",
        &[
            ("epoll_ns", "1.015", Pass),
            ("fork_ns", "1.021", Fail),
            ("forkexec_ns", "1.008", Pass),
            ("fsync4k_us", "1.011", Inconclusive), // PASS, with its control rejected
            ("msync_ms", "1.006", Inconclusive),   // the same
            ("pipe_ns", "1.008", Pass),
            ("seqread2x_ms", "1.000", Pass),
            ("seqw256_ms", "0.972", Inconclusive), // the same
            ("tmpfs_ns", "1.021", Fail),
            ("unix_ns", "1.015", Pass),
        ],
        Fail,
    );
    check(
        "mix-x86",
        &[
            ("epoll_ns", "1.022", Fail),
            ("fork_ns", "0.993", Pass),
            ("forkexec_ns", "0.998", Pass),
            ("fsync4k_us", "1.518", Inconclusive), // FAIL, with its control rejected
            ("msync_ms", "0.986", Inconclusive),   // PASS, anything from -15 % to +6 %
            ("pipe_ns", "1.006", Pass),
            ("seqread2x_ms", "1.008", Pass),
            ("seqw256_ms", "1.008", Pass),
            ("tmpfs_ns", "0.975", Pass),
            ("unix_ns", "1.042", Fail),
        ],
        Fail,
    );
}

#[test]
fn the_same_boots_against_themselves_pass() {
    // The base's own boots as both sides: whatever is quiet passes.
    for file in ["stat-a64", "stat-x86", "mix-a64", "mix-x86", "mix2-x86"] {
        let mut b = boots(file);
        let a: Vec<PerfBoot> = b
            .iter()
            .filter(|b| b.phase == PerfPhase::Compare && !b.second)
            .cloned()
            .collect();
        b.retain(|b| b.phase == PerfPhase::Control || !b.second);
        b.extend(a.into_iter().map(|b| PerfBoot { second: true, ..b }));
        let ok = accepted(&b, LIMIT);
        for r in judge(&b, LIMIT) {
            let want = if ok.contains(&r.metric) {
                Pass
            } else {
                Inconclusive
            };
            assert_eq!(r.verdict, want, "{file}: {r:?}");
        }
    }
}

#[test]
fn a_dropped_boot_takes_its_pair_along_and_no_other() {
    let mut b = boots("stat-a64");
    let full = judge(&b, LIMIT);
    let i = b
        .iter()
        .position(|b| b.phase == PerfPhase::Compare && b.pair == 3 && b.second)
        .unwrap();
    b[i].dropped = Some("throttled".into());
    let rows = judge(&b, LIMIT);
    assert!(rows.iter().all(|r| r.pairs == 14));
    for (a, b) in full.iter().zip(&rows) {
        assert!((a.ratio - b.ratio).abs() < 0.003, "{a:?} {b:?}");
    }
    // Measured again, it counts once more.
    let mut again = b[i].clone();
    again.dropped = None;
    b.push(again);
    assert_eq!(judge(&b, LIMIT), full);
}

#[test]
fn too_little_is_no_answer() {
    let b = boots("stat-a64");
    let few: Vec<PerfBoot> = b
        .iter()
        .filter(|b| b.phase == PerfPhase::Control || b.pair <= 5)
        .cloned()
        .collect();
    let rows = judge(&few, LIMIT);
    assert!(rows.iter().all(|r| r.verdict == Inconclusive));
    let no_control: Vec<PerfBoot> = b
        .into_iter()
        .filter(|b| b.phase == PerfPhase::Compare)
        .collect();
    assert_eq!(overall(&judge(&no_control, LIMIT)), Inconclusive);
    assert_eq!(overall(&[]), Inconclusive);
}

#[test]
fn intervals_by_rank() {
    let v: Vec<f64> = (1..=15).map(f64::from).collect();
    assert_eq!(median_interval(&v), Some((4.0, 12.0)));
    assert_eq!(median_interval(&v[..6]), Some((1.0, 6.0)));
    assert_eq!(median_interval(&v[..5]), None);
    assert_eq!(MIN_PAIRS, 6);
    assert_eq!(median(vec![3.0, 1.0, 2.0]), 2.0);
    assert_eq!(median(vec![4.0, 1.0, 2.0, 3.0]), 2.5);
}

#[test]
fn numbers_are_read_from_the_usual_tools() {
    let re = regex::Regex::new(LINES).unwrap();
    let out = "\
login: root\r
forkbomb: forked=2000 errno=11 in 1.5s
kallocab: MiB=64 alloc_ns=12.5 free_ns=8
wrbench: seq 512.0 MB/s
hotbench: getpid 41.5
BENCH pipe_ns=4677 fork_ns=187353
BENCH pipe_ns=4679
note: BENCH x=1
other: y=2
";
    let got = parse(out, &re);
    let want: BTreeMap<String, f64> = [
        ("forkbomb s@4000forks", 6.0),
        ("kallocab 64MiB alloc_ns", 12.5),
        ("kallocab 64MiB free_ns", 8.0),
        ("wrbench seq ms/GiB", 2000.0),
        ("hotbench getpid ns", 41.5),
        ("BENCH pipe_ns", 4678.0),
        ("BENCH fork_ns", 187353.0),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    assert_eq!(got, want);
    let own = regex::Regex::new("^other:").unwrap();
    assert_eq!(parse(out, &own).len(), 1);
}

#[test]
fn a_summary_names_what_is_slow() {
    let rows = judge(&boots("mix-x86"), LIMIT);
    let s = summary(&rows);
    assert!(
        s.starts_with("2 slower: BENCH epoll_ns (+2.2 %), BENCH unix_ns (+4.2 %)"),
        "{s}"
    );
    assert!(
        s.contains("2 unclear: ") && s.ends_with("6 within the limit"),
        "{s}"
    );
}

#[test]
fn a_placement_control_excuses_only_what_it_clears() {
    use fleet_proto::{PerfRow, PerfVerdict};
    let row = |metric: &str, ratio: f64, verdict| PerfRow {
        metric: metric.into(),
        base: 1.0,
        commit: ratio,
        ratio,
        interval: Some((ratio, ratio)),
        control: Some(1.0),
        pairs: 8,
        verdict,
        why: None,
        placed: None,
    };
    use PerfVerdict::*;
    let mut first = vec![
        row("moved", 1.05, Fail),
        row("slow", 1.08, Fail),
        row("noisy", 1.05, Fail),
        row("missing", 1.05, Fail),
        row("fine", 1.0, Pass),
        row("unclear", 1.0, Inconclusive),
    ];
    let control = vec![
        row("moved", 1.001, Pass),
        row("slow", 1.05, Fail),
        row("noisy", 1.0, Inconclusive),
        // The first run said it was fine: that stands.
        row("fine", 1.1, Fail),
        row("unclear", 1.0, Pass),
    ];
    fleet_perf::with_placement(&mut first, &control);
    let v: Vec<_> = first.iter().map(|r| r.verdict).collect();
    assert_eq!(v, [Pass, Fail, Fail, Fail, Pass, Inconclusive]);
    let p: Vec<_> = first.iter().map(|r| r.placed).collect();
    assert_eq!(p, [Some(1.001), Some(1.05), Some(1.0), None, None, None]);
    assert_eq!(first[0].ratio, 1.05, "what was measured stays");
}
