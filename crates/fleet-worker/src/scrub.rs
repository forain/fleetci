//! Log scrubber (design 10.6, policy 4.9).
//!
//! Task output is scrubbed line by line before it is stored for upload or
//! leaves the host. The patterns come from the server as shared config
//! ([`ScrubConfig`]); the built-in set from [`default_scrub_config`] is
//! always applied as well, so a server that sends an empty list cannot turn
//! scrubbing off.

use fleet_proto::{ScrubConfig, ScrubPattern};
use regex::Regex;

/// A line longer than this is cut and scrubbed in pieces, so a task that
/// never prints a newline cannot grow the buffer without bound.
pub const MAX_LINE: usize = 64 * 1024;

/// The built-in pattern set. The server may ship exactly this as its shared
/// scrubber config.
///
/// * Dropped lines: the kernel command line (it can carry a Wi-Fi PSK).
/// * Masked: PSK and password assignments, DMI/SPD/USB serial numbers,
///   UUIDs, MAC addresses, private and link-local IPv4 and IPv6 addresses.
pub fn default_scrub_config() -> ScrubConfig {
    let m = |name: &str, regex: &str| ScrubPattern {
        name: name.to_string(),
        regex: regex.to_string(),
    };
    ScrubConfig {
        drop_line: vec![
            // "Kernel command line: ..." and "Unknown kernel command line parameters ...".
            r"(?i)kernel command line".to_string(),
            // x86 early boot: "Command line: BOOT_IMAGE=...".
            r"(?i)\bcommand line:".to_string(),
        ],
        mask: vec![
            m(
                "psk",
                r#"(?i)\b(?:wpa_)?(?:psk|passphrase|sae_password)\s*[=:]\s*(?:"[^"]*"|'[^']*'|\S+)"#,
            ),
            m(
                "password",
                r#"(?i)\b\w*(?:password|passwd)\w*\s*[=:]\s*(?:"[^"]*"|'[^']*'|\S+)"#,
            ),
            // dmidecode / SPD / USB: "Serial Number: X", "SerialNumber: X", "board_serial=X".
            m(
                "serial",
                r"(?i)\b(?:\w+[_ ])?serial(?:[ _]?(?:number|num|no\.?|#))\s*[:=]\s*\S+",
            ),
            m(
                "serial",
                r"(?i)\b(?:product|board|chassis|system|disk|device)[_ ]serial\s*[:=]\s*\S+",
            ),
            // /proc/cpuinfo on a Pi: "Serial\t\t: 10000000abcdef01".
            m("serial", r"(?i)^\s*serial\s*:\s*[0-9a-f]{8,}"),
            m(
                "uuid",
                r"(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
            ),
            m("mac", r"(?i)\b(?:[0-9a-f]{2}[:-]){5}[0-9a-f]{2}\b"),
            m(
                "ip",
                r"\b(?:10(?:\.\d{1,3}){3}|172\.(?:1[6-9]|2\d|3[01])(?:\.\d{1,3}){2}|192\.168(?:\.\d{1,3}){2}|169\.254(?:\.\d{1,3}){2})\b",
            ),
            // fc00::/7 (unique local) and fe80::/10 (link-local), with an optional zone.
            m(
                "ip6",
                r"(?i)\b(?:f[cd][0-9a-f]{2}|fe[89ab][0-9a-f])(?::[0-9a-f]{0,4}){2,7}(?:%[0-9a-z._-]+)?",
            ),
        ],
    }
}

/// Compiled scrubber patterns.
#[derive(Clone, Debug)]
pub struct Scrubber {
    drop_line: Vec<Regex>,
    mask: Vec<(String, Regex)>,
}

impl Default for Scrubber {
    fn default() -> Self {
        Self::exact(&default_scrub_config()).expect("built-in scrub patterns compile")
    }
}

impl Scrubber {
    /// Compiles exactly the given config.
    pub fn exact(cfg: &ScrubConfig) -> Result<Self, regex::Error> {
        let drop_line = cfg
            .drop_line
            .iter()
            .map(|r| Regex::new(r))
            .collect::<Result<_, _>>()?;
        let mask = cfg
            .mask
            .iter()
            .map(|p| Regex::new(&p.regex).map(|r| (format!("[scrubbed:{}]", p.name), r)))
            .collect::<Result<_, _>>()?;
        Ok(Self { drop_line, mask })
    }

    /// Compiles the built-in set plus whatever `cfg` adds to it. The built-in
    /// patterns run first.
    pub fn with_defaults(cfg: &ScrubConfig) -> Result<Self, regex::Error> {
        let mut all = default_scrub_config();
        for d in &cfg.drop_line {
            if !all.drop_line.contains(d) {
                all.drop_line.push(d.clone());
            }
        }
        for p in &cfg.mask {
            if !all.mask.contains(p) {
                all.mask.push(p.clone());
            }
        }
        Self::exact(&all)
    }

    /// Scrubs one line (without its newline). `None` means the line is dropped.
    pub fn scrub_line(&self, line: &str) -> Option<String> {
        if self.drop_line.iter().any(|r| r.is_match(line)) {
            return None;
        }
        let mut cur = std::borrow::Cow::Borrowed(line);
        for (rep, re) in &self.mask {
            if let std::borrow::Cow::Owned(s) = re.replace_all(&cur, regex::NoExpand(rep)) {
                cur = std::borrow::Cow::Owned(s);
            }
        }
        Some(cur.into_owned())
    }

    /// Scrubs a short free-form text (a flag note, an error detail). Dropped
    /// lines vanish; the rest is joined again.
    pub fn scrub_text(&self, text: &str) -> String {
        text.lines()
            .filter_map(|l| self.scrub_line(l))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// Turns a raw byte stream into scrubbed, complete lines.
///
/// Nothing is emitted for an incomplete line: a secret split across two
/// reads would otherwise slip through. Invalid UTF-8 is replaced.
#[derive(Debug, Default)]
pub struct LineScrubber {
    buf: Vec<u8>,
}

impl LineScrubber {
    pub fn new() -> Self {
        Self::default()
    }

    /// Bytes held back because their line is not complete yet.
    pub fn pending(&self) -> usize {
        self.buf.len()
    }

    fn emit(line: &[u8], scrubber: &Scrubber, out: &mut String) {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let text = String::from_utf8_lossy(line);
        if let Some(s) = scrubber.scrub_line(&text) {
            out.push_str(&s);
            out.push('\n');
        }
    }

    /// Feeds raw bytes; appends the scrubbed complete lines to `out`.
    /// Returns the number of raw bytes that were consumed into complete
    /// lines by this call or earlier held-back input (so a reader can
    /// remember a restart position that always sits on a line start).
    pub fn push(&mut self, data: &[u8], scrubber: &Scrubber, out: &mut String) -> usize {
        self.buf.extend_from_slice(data);
        let mut start = 0;
        loop {
            let rest = &self.buf[start..];
            match rest.iter().position(|&b| b == b'\n') {
                Some(nl) if nl <= MAX_LINE => {
                    Self::emit(&rest[..nl], scrubber, out);
                    start += nl + 1;
                }
                _ if rest.len() > MAX_LINE => {
                    // Cut on a character boundary where possible.
                    let mut cut = MAX_LINE;
                    while cut > MAX_LINE - 4 && (rest[cut] & 0xC0) == 0x80 {
                        cut -= 1;
                    }
                    Self::emit(&rest[..cut], scrubber, out);
                    start += cut;
                }
                _ => break,
            }
        }
        self.buf.drain(..start);
        start
    }

    /// Flushes a final line that has no newline. Returns the raw bytes consumed.
    pub fn finish(&mut self, scrubber: &Scrubber, out: &mut String) -> usize {
        let n = self.buf.len();
        if n > 0 {
            let buf = std::mem::take(&mut self.buf);
            Self::emit(&buf, scrubber, out);
        }
        n
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(line: &str) -> Option<String> {
        Scrubber::default().scrub_line(line)
    }
    fn m(line: &str) -> String {
        s(line).expect("line kept")
    }

    #[test]
    fn default_patterns_compile_and_round_trip_as_config() {
        let cfg = default_scrub_config();
        Scrubber::exact(&cfg).unwrap();
        let json = serde_json::to_string(&cfg).unwrap();
        assert_eq!(serde_json::from_str::<ScrubConfig>(&json).unwrap(), cfg);
    }

    #[test]
    fn drops_kernel_cmdline_lines() {
        assert_eq!(
            s("[    0.000000] Kernel command line: root=/dev/vda wifi.psk=hunter2 quiet"),
            None
        );
        assert_eq!(
            s("[    0.000000] Command line: BOOT_IMAGE=/vmlinuz psk=hunter2"),
            None
        );
        assert_eq!(s("Unknown kernel command line parameters \"psk=hunter2\", will be passed to user space."), None);
        assert_eq!(s("KERNEL COMMAND LINE: x"), None);
        // Ordinary lines stay.
        assert_eq!(
            m("[    0.1] Booting Linux on physical CPU 0x0"),
            "[    0.1] Booting Linux on physical CPU 0x0"
        );
        assert_eq!(
            m("the command line tool finished"),
            "the command line tool finished"
        );
    }

    #[test]
    fn masks_psk_and_passwords() {
        assert_eq!(m("wifi: psk=hunter2 ok"), "wifi: [scrubbed:psk] ok");
        assert_eq!(m("wpa_passphrase=correct-horse"), "[scrubbed:psk]");
        assert_eq!(m("  psk=\"two words\" # c"), "  [scrubbed:psk] # c");
        assert_eq!(m("wpa_psk: abcdef"), "[scrubbed:psk]");
        assert_eq!(m("PSK = s3cret"), "[scrubbed:psk]");
        assert_eq!(
            m("login password=abc123 done"),
            "login [scrubbed:password] done"
        );
        assert_eq!(m("WEBPASSWORD=deadbeef"), "[scrubbed:password]");
        assert_eq!(m("Password: 'a b'"), "[scrubbed:password]");
        assert_eq!(m("passwd=x; next"), "[scrubbed:password] next");
        for line in [
            "psk=hunter2",
            "x wpa_passphrase = hunter2",
            "password=hunter2",
            "db_password: hunter2",
        ] {
            assert!(!m(line).contains("hunter2"), "{line}");
        }
        // No assignment, nothing to hide.
        assert_eq!(
            m("asking for the password now"),
            "asking for the password now"
        );
    }

    #[test]
    fn masks_serials() {
        assert_eq!(m("\tSerial Number: 5CG8123ABC"), "\t[scrubbed:serial]");
        assert_eq!(
            m("usb 1-1: SerialNumber: 0123456789AB"),
            "usb 1-1: [scrubbed:serial]"
        );
        assert_eq!(m("board_serial=PF1ABCDE"), "[scrubbed:serial]");
        assert_eq!(m("Product Serial: XYZ99"), "[scrubbed:serial]");
        assert_eq!(m("Serial\t\t: 10000000abcdef01"), "[scrubbed:serial]");
        assert_eq!(m("SPD Serial No. : 1A2B3C4D"), "[scrubbed:serial]");
        assert_eq!(m("serial_number = 77"), "[scrubbed:serial]");
        // The serial driver banner carries no serial number.
        assert_eq!(
            m("Serial: 8250/16550 driver, 4 ports"),
            "Serial: 8250/16550 driver, 4 ports"
        );
        assert_eq!(
            m("serial8250: ttyS0 at I/O 0x3f8"),
            "serial8250: ttyS0 at I/O 0x3f8"
        );
    }

    #[test]
    fn masks_uuids_and_macs() {
        assert_eq!(
            m("root=UUID=0a1b2c3d-1111-2222-3333-444455556666 ro"),
            "root=UUID=[scrubbed:uuid] ro"
        );
        assert_eq!(
            m("id 0A1B2C3D-1111-2222-3333-444455556666."),
            "id [scrubbed:uuid]."
        );
        assert_eq!(m("eth0: 52:54:00:12:34:56 up"), "eth0: [scrubbed:mac] up");
        assert_eq!(m("bssid AA-BB-CC-DD-EE-FF"), "bssid [scrubbed:mac]");
        // Too short for a MAC, or not hex.
        assert_eq!(m("time 12:34:56 ok"), "time 12:34:56 ok");
        assert_eq!(m("zz:54:00:12:34:56"), "zz:54:00:12:34:56");
        // A git sha or a plain hex number is not a UUID.
        assert_eq!(
            m("commit 0123456789abcdef0123456789abcdef01234567"),
            "commit 0123456789abcdef0123456789abcdef01234567"
        );
    }

    #[test]
    fn masks_private_ipv4_only() {
        assert_eq!(m("ssh 10.0.2.15 port 22"), "ssh [scrubbed:ip] port 22");
        assert_eq!(m("gw 192.168.1.1/24"), "gw [scrubbed:ip]/24");
        assert_eq!(
            m("172.16.0.1 172.31.255.254"),
            "[scrubbed:ip] [scrubbed:ip]"
        );
        assert_eq!(m("apipa 169.254.10.20"), "apipa [scrubbed:ip]");
        assert_eq!(
            m("http://192.168.0.7:8080/x"),
            "http://[scrubbed:ip]:8080/x"
        );
        // Public, loopback and near-miss ranges stay readable.
        for keep in [
            "8.8.8.8",
            "127.0.0.1",
            "172.15.0.1",
            "172.32.0.1",
            "192.169.1.1",
            "11.0.0.1",
            "110.1.2.3",
            "169.253.1.1",
        ] {
            assert_eq!(m(keep), keep);
        }
    }

    #[test]
    fn masks_private_and_link_local_ipv6_only() {
        assert_eq!(
            m("inet6 fe80::5054:ff:fe12:3456%eth0 scope link"),
            "inet6 [scrubbed:ip6] scope link"
        );
        assert_eq!(m("addr fd12:3456:789a:1::1/64"), "addr [scrubbed:ip6]/64");
        assert_eq!(m("fc00::1"), "[scrubbed:ip6]");
        assert_eq!(m("FE80::1"), "[scrubbed:ip6]");
        assert_eq!(m("febf:1:2:3:4:5:6:7 x"), "[scrubbed:ip6] x");
        // Global, loopback, multicast and non-addresses stay.
        for keep in [
            "2001:db8::1",
            "::1",
            "ff02::1",
            "fec0::1",
            "fe80",
            "fd00",
            "feed:face",
        ] {
            assert_eq!(m(keep), keep);
        }
    }

    #[test]
    fn several_secrets_on_one_line() {
        let got = m("dhcp 52:54:00:aa:bb:cc -> 192.168.7.9 via fe80::1 psk=abc uuid 0a1b2c3d-1111-2222-3333-444455556666");
        assert_eq!(got, "dhcp [scrubbed:mac] -> [scrubbed:ip] via [scrubbed:ip6] [scrubbed:psk] uuid [scrubbed:uuid]");
    }

    #[test]
    fn replacement_is_literal_and_server_patterns_add_to_defaults() {
        let cfg = ScrubConfig {
            drop_line: vec!["^SECRET-LINE".into()],
            mask: vec![ScrubPattern {
                name: "tok$1".into(),
                regex: r"token-(\w+)".into(),
            }],
        };
        let sc = Scrubber::with_defaults(&cfg).unwrap();
        assert_eq!(sc.scrub_line("SECRET-LINE 1"), None);
        assert_eq!(
            sc.scrub_line("a token-xyz b").unwrap(),
            "a [scrubbed:tok$1] b"
        );
        // The defaults are still on.
        assert_eq!(sc.scrub_line("psk=1").unwrap(), "[scrubbed:psk]");
        assert_eq!(sc.scrub_line("Kernel command line: x"), None);
        // An empty server config cannot switch scrubbing off.
        let sc = Scrubber::with_defaults(&ScrubConfig::default()).unwrap();
        assert_eq!(sc.scrub_line("at 10.1.2.3").unwrap(), "at [scrubbed:ip]");
        // A broken pattern is an error, not a silent pass-through.
        let bad = ScrubConfig {
            drop_line: vec!["(".into()],
            mask: vec![],
        };
        assert!(Scrubber::with_defaults(&bad).is_err());
    }

    #[test]
    fn scrub_text_handles_multiple_lines() {
        let sc = Scrubber::default();
        assert_eq!(
            sc.scrub_text("a 10.0.0.1\nKernel command line: x\nb"),
            "a [scrubbed:ip]\nb"
        );
    }

    #[test]
    fn line_buffering_holds_back_partial_lines() {
        let sc = Scrubber::default();
        let mut ls = LineScrubber::new();
        let mut out = String::new();
        // A secret split across two reads must not leak its first half.
        assert_eq!(ls.push(b"hello\nwifi psk=hun", &sc, &mut out), 6);
        assert_eq!(out, "hello\n");
        assert_eq!(ls.pending(), 12);
        assert_eq!(ls.push(b"ter2 end\ntail", &sc, &mut out), 21);
        assert_eq!(out, "hello\nwifi [scrubbed:psk] end\n");
        assert_eq!(ls.finish(&sc, &mut out), 4);
        assert_eq!(out, "hello\nwifi [scrubbed:psk] end\ntail\n");
        assert_eq!(ls.finish(&sc, &mut out), 0);
    }

    #[test]
    fn line_buffering_drops_lines_and_strips_cr() {
        let sc = Scrubber::default();
        let mut ls = LineScrubber::new();
        let mut out = String::new();
        let n = ls.push(b"a\r\nKernel command line: psk=1\r\n\nb\n", &sc, &mut out);
        assert_eq!(n, 34);
        assert_eq!(out, "a\n\nb\n");
        // A dropped final line without newline stays dropped.
        let mut out = String::new();
        ls.push(b"Command line: x", &sc, &mut out);
        ls.finish(&sc, &mut out);
        assert_eq!(out, "");
    }

    #[test]
    fn invalid_utf8_and_overlong_lines() {
        let sc = Scrubber::default();
        let mut ls = LineScrubber::new();
        let mut out = String::new();
        ls.push(b"bad \xff\xfe byte 10.0.0.1\n", &sc, &mut out);
        assert_eq!(out, "bad \u{fffd}\u{fffd} byte [scrubbed:ip]\n");
        let mut out = String::new();
        let big = vec![b'x'; MAX_LINE * 2 + 10];
        let n = ls.push(&big, &sc, &mut out);
        assert_eq!(n, MAX_LINE * 2);
        assert_eq!(ls.pending(), 10);
        assert_eq!(out.len(), MAX_LINE * 2 + 2);
        let mut out = String::new();
        // A multi-byte character on the cut is not torn apart.
        let mut ls = LineScrubber::new();
        let mut data = vec![b'a'; MAX_LINE - 1];
        data.extend_from_slice("é".as_bytes());
        data.extend_from_slice(b"zz\n");
        ls.push(&data, &sc, &mut out);
        assert!(!out.contains('\u{fffd}'), "character torn");
    }
}
