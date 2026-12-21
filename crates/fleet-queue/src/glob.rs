//! Minimal path globs for the leg rules.
//!
//! `*` matches any run of characters except `/`, `**` matches any run of
//! characters including `/`, `?` matches one character except `/`. Everything
//! else is literal. A pattern must match the whole path.

/// True when `path` matches `pattern`.
pub fn glob_match(pattern: &str, path: &str) -> bool {
    matches(pattern.as_bytes(), path.as_bytes())
}

fn matches(p: &[u8], s: &[u8]) -> bool {
    match p.first() {
        None => s.is_empty(),
        Some(b'*') if p.get(1) == Some(&b'*') => {
            let rest = &p[2..];
            (0..=s.len()).any(|i| matches(rest, &s[i..]))
        }
        Some(b'*') => {
            let rest = &p[1..];
            let mut i = 0;
            loop {
                if matches(rest, &s[i..]) {
                    return true;
                }
                if i == s.len() || s[i] == b'/' {
                    return false;
                }
                i += 1;
            }
        }
        Some(b'?') => !s.is_empty() && s[0] != b'/' && matches(&p[1..], &s[1..]),
        Some(c) => s.first() == Some(c) && matches(&p[1..], &s[1..]),
    }
}

#[cfg(test)]
mod tests {
    use super::glob_match;

    #[test]
    fn globs() {
        let cases = [
            ("kvm/**", "kvm/src/vcpu.rs", true),
            ("kvm/**", "kvmx/src/vcpu.rs", false),
            ("configs/kvm.config", "configs/kvm.config", true),
            ("configs/kvm.config", "configs/kvm.config.bak", false),
            (
                "arch/aarch64/src/**el2**",
                "arch/aarch64/src/boot/el2_entry.rs",
                true,
            ),
            ("arch/aarch64/src/**el2**", "arch/x86_64/src/el2.rs", false),
            ("drivers/src/*.rs", "drivers/src/rpi.rs", true),
            ("drivers/src/*.rs", "drivers/src/rpi/gpio.rs", false),
            ("scripts/mkfs-**", "scripts/mkfs-ext4.sh", true),
            ("a?c", "abc", true),
            ("a?c", "a/c", false),
            ("**", "", true),
        ];
        for (pat, path, want) in cases {
            assert_eq!(glob_match(pat, path), want, "{pat} vs {path}");
        }
    }
}
