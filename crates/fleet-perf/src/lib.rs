//! What the numbers of a speed test say. Pure functions: the output of a
//! guest command to metrics, and samples to a verdict per metric.

use fleet_proto::{BuildKey, PerfBoot, PerfPhase, PerfRow, PerfVerdict};
use std::collections::{BTreeMap, BTreeSet};

/// A commit may be slower than its base by this much.
pub const LIMIT: f64 = 0.02;
/// Fewer pairs give no interval, so never an answer.
pub const MIN_PAIRS: u32 = 6;
/// Lines that carry numbers, unless the request says otherwise.
pub const LINES: &str =
    r"^(forkbomb:|kallocab:|wrbench: .* MB/s|hotbench: [a-z0-9_]+ [0-9]+|BENCH )";

/// What is wrong with a pattern for lines, if anything is.
pub fn bad_pattern(p: &str) -> Option<String> {
    regex::Regex::new(p).err().map(|e| e.to_string())
}

/// The key of images built only for speed tests, by one builder: they are never
/// mixed with those of another, and tests never use them.
pub fn salted(key: &BuildKey, salt: &str) -> BuildKey {
    use sha2::Digest;
    let sum = sha2::Sha256::digest(format!("{key}\nspeed test on {salt}\n"));
    BuildKey::new(sum.iter().map(|b| format!("{b:02x}")).collect::<String>())
}

/// A name that is a word, for `name=1.5` and `name: x 1.5 MB/s`.
fn is_word(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// The leading number of `v`: `12.5ns` is 12.5.
fn number(v: &str) -> Option<f64> {
    let end = v
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(v.len());
    v[..end].trim_end_matches('.').parse().ok()
}

/// The metrics of one line. All are "lower is better": a throughput becomes
/// the time for a GiB.
fn line_metrics(line: &str) -> Vec<(String, f64)> {
    let words: Vec<&str> = line.split_whitespace().collect();
    let tag = words.first().map_or("", |w| w.trim_end_matches(':'));
    if let ["hotbench:", name, ns] = words[..] {
        return number(ns)
            .map(|v| (format!("hotbench {name} ns"), v))
            .into_iter()
            .collect();
    }
    // wrbench: seq 812.5 MB/s
    if let [_, name, speed, "MB/s", ..] = words[..] {
        return match number(speed) {
            Some(v) if v > 0.0 && is_word(name) => {
                vec![(format!("{tag} {name} ms/GiB"), 1_024_000.0 / v)]
            }
            _ => Vec::new(),
        };
    }
    let pairs: Vec<(&str, f64)> = words
        .iter()
        .filter_map(|w| w.trim_end_matches([',', ';']).split_once('='))
        .filter(|(k, _)| is_word(k))
        .filter_map(|(k, v)| Some((k, number(v)?)))
        .collect();
    let get = |k: &str| pairs.iter().find(|p| p.0 == k).map(|p| p.1);
    if tag == "forkbomb" {
        // It forks until it may not; the time grows with the square.
        let secs = words.iter().find_map(|w| {
            let w = w.trim_matches(['(', ')', ',', ';']).strip_suffix('s')?;
            w.parse::<f64>().ok()
        });
        if let (Some(n), Some(s)) = (get("forked").filter(|n| *n > 0.0), secs) {
            return vec![(
                "forkbomb s@4000forks".into(),
                s * (4000.0 / n) * (4000.0 / n),
            )];
        }
    }
    let size = get("MiB").map_or(String::new(), |m| format!(" {m}MiB"));
    let info = ["MiB", "forked", "errno", "status", "oom_kills"];
    pairs
        .into_iter()
        .filter(|(k, _)| !info.contains(k))
        .map(|(k, v)| (format!("{tag}{size} {k}"), v))
        .collect()
}

/// The numbers one boot gave: of a metric that is there more than once, the
/// median. A boot is one sample.
pub fn parse(output: &str, lines: &regex::Regex) -> BTreeMap<String, f64> {
    let mut all: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for l in output.lines().map(str::trim) {
        if !lines.is_match(l) {
            continue;
        }
        for (k, v) in line_metrics(l) {
            if v.is_finite() && v > 0.0 {
                all.entry(k).or_default().push(v);
            }
        }
    }
    all.into_iter().map(|(k, v)| (k, median(v))).collect()
}

/// Of a list that is not empty.
pub fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    let n = v.len();
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    }
}

/// Where the median of what `v` was drawn from lies, with at least 95 %. By
/// ranks (the sign test), so single outliers and any shape of noise are fine.
/// `None` for fewer than six.
pub fn median_interval(v: &[f64]) -> Option<(f64, f64)> {
    let n = v.len();
    let mut v = v.to_vec();
    v.sort_by(f64::total_cmp);
    // The largest k with P(fewer than k below the median) <= 2.5 %.
    let (mut k, mut sum, mut term) = (0, 0.0, 0.5f64.powi(n as i32));
    while k < n {
        sum += term;
        if sum > 0.025 {
            break;
        }
        term *= (n - k) as f64 / (k + 1) as f64;
        k += 1;
    }
    (k > 0).then(|| (v[k - 1], v[n - k]))
}

/// (first, second) of each pair that counts.
type Pairs = BTreeMap<String, Vec<(f64, f64)>>;

fn pairs_of(boots: &[PerfBoot], phase: PerfPhase) -> Pairs {
    let mut by: BTreeMap<u32, [Option<&PerfBoot>; 2]> = BTreeMap::new();
    for b in boots
        .iter()
        .filter(|b| b.phase == phase && b.dropped.is_none())
    {
        by.entry(b.pair).or_default()[usize::from(b.second)] = Some(b);
    }
    let mut out = Pairs::new();
    for p in by.into_values() {
        let [Some(a), Some(b)] = p else { continue };
        for (k, x) in &a.metrics {
            if let Some(y) = b.metrics.get(k) {
                out.entry(k.clone()).or_default().push((*x, *y));
            }
        }
    }
    out
}

/// Median of the seconds to median of the firsts.
fn ratio(p: &[(f64, f64)]) -> (f64, f64, f64) {
    let a = median(p.iter().map(|x| x.0).collect());
    let b = median(p.iter().map(|x| x.1).collect());
    (a, b, b / a)
}

/// The metrics whose control is within `limit`.
pub fn accepted(boots: &[PerfBoot], limit: f64) -> BTreeSet<String> {
    pairs_of(boots, PerfPhase::Control)
        .into_iter()
        .filter(|(_, p)| (ratio(p).2 - 1.0).abs() <= limit)
        .map(|(k, _)| k)
        .collect()
}

/// The verdict for each metric.
///
/// The ratio of the medians decides against the limit, as long as the noise
/// leaves it a meaning: the base against itself is within the limit, a PASS
/// is not possibly twice the limit, and a FAIL is certainly slower at all.
/// Everything else is INCONCLUSIVE.
pub fn judge(boots: &[PerfBoot], limit: f64) -> Vec<PerfRow> {
    let control = pairs_of(boots, PerfPhase::Control);
    let row = |(metric, p): (String, Vec<(f64, f64)>)| {
        let (base, commit, r) = ratio(&p);
        let each: Vec<f64> = p.iter().map(|(a, b)| b / a).collect();
        let interval = median_interval(&each);
        let control = control.get(&metric).map(|p| ratio(p).2);
        let pc = |r: f64| format!("{:+.1} %", (r - 1.0) * 100.0);
        let (verdict, why) = match (control, interval) {
            (None, _) => (
                PerfVerdict::Inconclusive,
                Some("the base was not compared with itself".to_string()),
            ),
            (Some(c), _) if (c - 1.0).abs() > limit => (
                PerfVerdict::Inconclusive,
                Some(format!("the base differs from itself by {}", pc(c))),
            ),
            (_, None) => (
                PerfVerdict::Inconclusive,
                Some(format!("only {} pairs", p.len())),
            ),
            (_, Some((_, hi))) if r - 1.0 <= limit && hi - 1.0 <= 2.0 * limit => {
                (PerfVerdict::Pass, None)
            }
            (_, Some((lo, _))) if r - 1.0 > limit && lo > 1.0 => (PerfVerdict::Fail, None),
            (_, Some((lo, hi))) => (
                PerfVerdict::Inconclusive,
                Some(format!("too noisy: {} to {}", pc(lo), pc(hi))),
            ),
        };
        PerfRow {
            metric,
            base,
            commit,
            ratio: r,
            interval,
            control,
            pairs: p.len() as u32,
            verdict,
            why,
            placed: None,
        }
    };
    pairs_of(boots, PerfPhase::Compare)
        .into_iter()
        .map(row)
        .collect()
}

/// Puts what the placement control says into the rows of the first run. The
/// control is the base's code at the commit's addresses, `rows` compares the
/// commit with it. A metric that was slower and is not slower than the control
/// only suffers from where its code lies: that is no fault of the commit.
/// Without a clear answer it stays slower.
pub fn with_placement(first: &mut [PerfRow], rows: &[PerfRow]) {
    let pc = |r: f64| format!("{:+.1} %", (r - 1.0) * 100.0);
    for r in first.iter_mut().filter(|r| r.verdict == PerfVerdict::Fail) {
        let Some(c) = rows.iter().find(|c| c.metric == r.metric) else {
            r.why = Some("the placement control did not measure it".into());
            continue;
        };
        r.placed = Some(c.ratio);
        r.why = Some(match c.verdict {
            PerfVerdict::Pass => {
                r.verdict = PerfVerdict::Pass;
                format!(
                    "its code only lies elsewhere: {} against the base at the same addresses",
                    pc(c.ratio)
                )
            }
            PerfVerdict::Fail => format!(
                "the code is slower: {} against the base at the same addresses",
                pc(c.ratio)
            ),
            PerfVerdict::Inconclusive => format!(
                "the placement control gave no answer ({})",
                c.why.as_deref().unwrap_or("unclear")
            ),
        });
    }
}

/// One metric that is slower fails the test; one that could not be told
/// leaves it open. No metric at all is no answer.
pub fn overall(rows: &[PerfRow]) -> PerfVerdict {
    let any = |v| rows.iter().any(|r| r.verdict == v);
    if any(PerfVerdict::Fail) {
        PerfVerdict::Fail
    } else if rows.is_empty() || any(PerfVerdict::Inconclusive) {
        PerfVerdict::Inconclusive
    } else {
        PerfVerdict::Pass
    }
}

/// `2 slower: BENCH a (+3.5 %), BENCH b (+4.2 %); 1 unclear; 4 fine`
pub fn summary(rows: &[PerfRow]) -> String {
    let of = |v| rows.iter().filter(move |r| r.verdict == v);
    let mut out = Vec::new();
    let bad: Vec<String> = of(PerfVerdict::Fail)
        .map(|r| format!("{} ({:+.1} %)", r.metric, (r.ratio - 1.0) * 100.0))
        .collect();
    if !bad.is_empty() {
        out.push(format!("{} slower: {}", bad.len(), bad.join(", ")));
    }
    let unclear: Vec<&str> = of(PerfVerdict::Inconclusive)
        .map(|r| r.metric.as_str())
        .collect();
    if !unclear.is_empty() {
        out.push(format!("{} unclear: {}", unclear.len(), unclear.join(", ")));
    }
    out.push(format!(
        "{} within the limit",
        of(PerfVerdict::Pass).count()
    ));
    out.join("; ")
}
