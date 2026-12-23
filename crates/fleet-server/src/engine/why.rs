//! What a task's log says about its failure, short enough for a job's note.

/// The runner's own lines.
const OURS: &str = "[fleet-runner] ";
const MAX: usize = 700;

fn plain(line: &str) -> String {
    // Without colours.
    let mut out = String::new();
    let mut esc = false;
    for c in line.chars() {
        match c {
            '\u{1b}' => esc = true,
            _ if esc => esc = !c.is_ascii_alphabetic(),
            c if c.is_control() => out.push(' '),
            c => out.push(c),
        }
    }
    out.trim().chars().take(240).collect()
}

fn join(lines: &[String]) -> Option<String> {
    let text = lines.join(" | ");
    (!text.is_empty()).then(|| text.chars().take(MAX).collect())
}

/// Why a build failed: the compiler's first errors, else the last lines the
/// script wrote before it said that it failed.
pub(super) fn build(log: &str) -> Option<String> {
    let lines: Vec<&str> = log.lines().collect();
    let end = lines
        .iter()
        .rposition(|l| l.starts_with(OURS) && l.contains(" build rc="))
        .unwrap_or(lines.len());
    // Of a build tried twice, the last try.
    let start = lines[..end]
        .iter()
        .rposition(|l| {
            l.strip_prefix(OURS)
                .is_some_and(|l| l.starts_with("build: "))
        })
        .map_or(0, |i| i + 1);
    let said: Vec<String> = lines[start..end]
        .iter()
        .filter(|l| !l.starts_with(OURS))
        .map(|l| plain(l))
        .filter(|l| !l.is_empty())
        .collect();
    let error = |l: &String| {
        (l.starts_with("error: ") || l.starts_with("error[E")) && !l.contains("could not compile")
    };
    let mut errors = Vec::new();
    for (i, _) in said.iter().enumerate().filter(|(_, l)| error(l)).take(3) {
        errors.push(said[i].clone());
        errors.extend(said.get(i + 1).filter(|l| l.starts_with("-->")).cloned());
    }
    if !errors.is_empty() {
        return join(&errors);
    }
    let end = said
        .iter()
        .rposition(|l| l.starts_with("BUILD FAILED"))
        .unwrap_or(said.len());
    join(&said[end.saturating_sub(6)..end])
}

/// Why a plan failed, from its beginning: a list of all known suites may
/// follow.
pub(super) fn plan(log: &str) -> Option<String> {
    let l = log.lines().rev().find_map(|l| {
        l.strip_prefix(OURS)
            .and_then(|l| l.strip_prefix("plan FAILED: "))
    })?;
    join(&[plain(l)])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_check_of_the_build_script_is_quoted() {
        let one = "[fleet-runner] build: scripts/build-all.sh --arch aarch64 \n\
                   Build started\n\
                   test result: ok. 22 passed\n\
                   \u{1b}[31mseam: a.rs lock calls 20 (expect 22)\u{1b}[0m\n\
                   b.rs: lock calls 2\n\
                   BUILD FAILED: build-all.sh (exit 1)\n\
                   [fleet-runner] cold, 0 crates compiled\n\
                   [fleet-runner] build rc=1 2s\n\
                   [fleet-runner] build FAILED\n";
        let why = build(&one.repeat(2)).unwrap();
        assert_eq!(
            why,
            "Build started | test result: ok. 22 passed | \
             seam: a.rs lock calls 20 (expect 22) | b.rs: lock calls 2"
        );
    }

    #[test]
    fn a_compile_error_is_quoted_with_its_place() {
        let log = "[fleet-runner] build: x\n   Compiling kernel\n\
                   error[E0425]: cannot find value `x`\n  --> kernel/main.rs:1:1\n   |\n\
                   error: could not compile `kernel`\nlater line\nBUILD FAILED: x\n\
                   [fleet-runner] build rc=101 9s\n";
        assert_eq!(
            build(log).unwrap(),
            "error[E0425]: cannot find value `x` | --> kernel/main.rs:1:1"
        );
        assert_eq!(build(""), None);
    }

    #[test]
    fn an_unknown_suite_is_named_before_the_known_ones() {
        let log = format!(
            "[fleet-runner] plan FAILED: unknown suite 'nosuch'; known: {}\n",
            "suite, ".repeat(200)
        );
        let why = plan(&log).unwrap();
        assert!(why.starts_with("unknown suite 'nosuch'"), "{why}");
        assert!(why.len() < 300);
    }
}
