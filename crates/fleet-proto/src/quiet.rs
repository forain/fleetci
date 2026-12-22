//! A build log without what nobody needs to read: complete warnings of rustc
//! and cargo, and cargo's progress lines. Errors and all other output stay.
//!
//! The rule is strict where it could hide too much. A `warning:` line counts
//! as rustc's only when the next line names a place (`-->`), and only lines
//! of the shape rustc gives to a diagnostic belong to it. The log page has
//! the same rule in JavaScript (`log.html`).

/// What to do with a line, as far as it can be said yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum In {
    Text,
    /// After a `warning:` line that is held back.
    Head,
    /// In a warning of rustc.
    Block,
    /// ... after its blank line: a `note:` or `help:` may still follow.
    Tail,
}

/// Takes a log line by line and gives back the lines to show.
#[derive(Debug)]
pub struct Quiet {
    state: In,
    held: String,
    pub warnings: u32,
    pub hidden: u32,
}

impl Default for Quiet {
    fn default() -> Self {
        Self {
            state: In::Text,
            held: String::new(),
            warnings: 0,
            hidden: 0,
        }
    }
}

fn is_warning(l: &str) -> bool {
    l.strip_prefix("warning")
        .is_some_and(|r| r.starts_with(": ") || (r.starts_with('[') && r.contains("]: ")))
}

/// ``warning: `x` (lib) generated 3 warnings``
fn is_summary(l: &str) -> bool {
    let Some((_, n)) = l.split_once(" generated ") else {
        return false;
    };
    let mut w = n.split(' ');
    l.starts_with("warning: `")
        && w.next().is_some_and(|n| n.parse::<u32>().is_ok())
        && w.next().is_some_and(|x| x.starts_with("warning"))
}

/// `   Compiling libc v0.2.1`, `    Finished ...`
fn is_progress(l: &str) -> bool {
    let word = l.trim_start();
    let indented = l.len() - word.len() >= 2;
    indented
        && [
            "Compiling ",
            "Finished ",
            "Checking ",
            "Fresh ",
            "Blocking ",
        ]
        .iter()
        .any(|w| word.starts_with(w))
}

fn is_place(l: &str) -> bool {
    l.starts_with(' ') && l.trim_start().starts_with("--> ")
}

fn is_sub(l: &str) -> bool {
    l.starts_with("note: ") || l.starts_with("help: ")
}

/// A line of the body of a diagnostic: a gutter with or without a line
/// number, a place, a note, or the indented rest of a note.
fn is_body(l: &str) -> bool {
    let t = l.trim_start();
    let gutter = t.trim_start_matches(|c: char| c.is_ascii_digit());
    let numbered = gutter.len() < t.len();
    let mark = gutter.trim_start();
    let bar = |c: &[char]| mark.is_empty() || mark.starts_with(c);
    is_sub(l)
        || l == "..."
        || (numbered && gutter.starts_with(' ') && bar(&['|', '+', '-', '~']))
        || (l.starts_with(' ')
            && (t.starts_with(['|', '=']) || t.starts_with("--> ") || t.starts_with("::: ")))
        || l.starts_with("          ")
}

impl Quiet {
    /// One line, with or without its line end. Calls `show` for each line
    /// that is to be seen; that can be the line before as well.
    pub fn line(&mut self, line: &str, show: &mut dyn FnMut(&str)) {
        let l = line.trim_end_matches(['\n', '\r']);
        match self.state {
            In::Head => {
                let held = std::mem::take(&mut self.held);
                if is_place(l) {
                    self.state = In::Block;
                    self.warnings += 1;
                    self.hidden += 2;
                    return;
                }
                // Not rustc's: a tool may have something to say.
                show(&held);
            }
            In::Block | In::Tail if l.is_empty() => {
                if self.state == In::Block {
                    self.state = In::Tail;
                    self.hidden += 1;
                    return;
                }
            }
            In::Block if is_body(l) && !is_progress(l) => {
                self.hidden += 1;
                return;
            }
            In::Tail if is_sub(l) => {
                self.state = In::Block;
                self.hidden += 1;
                return;
            }
            _ => {}
        }
        self.state = In::Text;
        if is_summary(l) || is_progress(l) {
            self.hidden += 1;
        } else if is_warning(l) {
            self.state = In::Head;
            self.held = line.to_string();
        } else {
            show(line);
        }
    }

    /// The end of the log: a line that was held back, and what was hidden.
    pub fn end(&mut self, show: &mut dyn FnMut(&str)) -> Option<String> {
        if self.state == In::Head {
            show(&std::mem::take(&mut self.held));
        }
        self.state = In::Text;
        let (n, m) = (self.warnings, self.hidden);
        self.warnings = 0;
        self.hidden = 0;
        (m > 0).then(|| {
            let s = if n == 1 { "" } else { "s" };
            format!("{n} warning{s}, {m} lines hidden (--raw shows them)")
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quiet(log: &str) -> (String, Option<String>) {
        let (mut q, mut out) = (Quiet::default(), String::new());
        for l in log.split_inclusive('\n') {
            q.line(l, &mut |l| out += l);
        }
        let end = q.end(&mut |l| out += l);
        (out, end)
    }

    #[test]
    fn warnings_go_and_errors_stay() {
        let log = r#"[fleet-runner] build: scripts/build-all.sh
   Compiling hello v0.1.0 (/x/hello)
warning: constant `A` is never used
  --> a/src/main.rs:41:34
   |
41 | const A: usize = 0;
   |       ^
...
92 | ...8; }
   |
   = note: `#[warn(dead_code)]` on by default
           and more of it

warning: unnecessary parentheses
  --> a/src/main.rs:7:1
   |
7  |     (x)
   |     ^ ^
   |
help: remove these parentheses
   |
7  -     (x)
7  +     x
   |

note: the lint level is defined here
  --> a/src/main.rs:1:9

warning: `hello` (bin "hello") generated 2 warnings (run `cargo fix` to apply 1 suggestion)
error[E0308]: mismatched types
  --> b/src/lib.rs:3:5
   |
3  |     1u8
   |     ^^^ expected `u32`, found `u8`

error: could not compile `b` (lib) due to 1 previous error
    Finished `release` profile [optimized] target(s) in 6.29s
"#;
        let (out, end) = quiet(log);
        assert!(out.starts_with("[fleet-runner] build: scripts/build-all.sh\nerror[E0308]"));
        assert!(out.contains("3  |     1u8\n") && out.contains("could not compile"));
        for gone in [
            "hello",
            "never used",
            "parentheses",
            "lint level",
            "Finished",
        ] {
            assert!(!out.contains(gone), "{gone}: {out}");
        }
        let all = log.lines().count();
        let hidden = all - out.lines().count();
        let want = format!("2 warnings, {hidden} lines hidden (--raw shows them)");
        assert_eq!(end.unwrap(), want);
    }

    #[test]
    fn what_only_looks_like_a_warning_stays() {
        for log in [
            // Tools, and tests that print the word.
            "warning: could not reach the mirror\nnext\n",
            "warning: last line",
            "warning: a\nwarning: b\n  FAIL x\n",
            "x.c:1:2: warning: unused variable 'c' [-Wunused-variable]\n    1 | int c;\n",
            "  Compilingx\nFinished tests\n=== t: RC=1 [fail, 1.0s] fails=1\n",
            "    12 | not in a warning\n   = note: neither\n",
        ] {
            assert_eq!(quiet(log), (log.to_string(), None));
        }
        // Output right behind a warning is no part of it.
        let head = "warning: unused\n  --> a.rs:1:1\n   |\n1  | x\n   | ^\n";
        for tail in [
            "FAIL: test 3\n",
            "  FAIL: test 3\n",
            "error: aborting\n",
            "\n  indented result\n",
            "\nmake: *** [all] Error 1\n",
            "thread 'main' panicked at a.rs:1:1:\n",
            "3 tests failed\n",
        ] {
            let (out, _) = quiet(&format!("{head}{tail}"));
            assert_eq!(out, tail.trim_start_matches('\n'), "{tail:?}");
        }
    }
}
