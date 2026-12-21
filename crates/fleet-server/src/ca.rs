//! The small private CA of design section 15, behind `fleet-server ca`.
//!
//! `ca init` creates the CA; `ca issue <machine>` signs a client certificate
//! whose CN is the machine name (the worker's identity on the wire);
//! `ca issue-server <dns-or-ip>...` signs the certificate of the worker
//! listener. Keys are ECDSA P-256, written with mode 0600, and never belong
//! in a repository.

use anyhow::{bail, Context, Result};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, DnType,
    ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose,
};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

pub const CA_CERT_FILE: &str = "ca.pem";
pub const CA_KEY_FILE: &str = "ca.key";
/// Lifetime of the CA certificate.
pub const CA_DAYS: u64 = 3650;
/// Default lifetime of issued certificates.
pub const LEAF_DAYS: u64 = 825;

const DAY: Duration = Duration::from_secs(86400);

/// The files of one issued certificate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Issued {
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// Writes `data` to a new file with the given Unix mode. With `force` an
/// existing file is replaced, otherwise it is an error.
fn write_new(path: &Path, data: &[u8], mode: u32, force: bool) -> Result<()> {
    if force && path.exists() {
        std::fs::remove_file(path).with_context(|| format!("replacing {}", path.display()))?;
    }
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(mode);
    }
    #[cfg(not(unix))]
    let _ = mode;
    let mut f = opts.open(path).with_context(|| {
        format!(
            "creating {} (it must not exist yet; use --force to replace)",
            path.display()
        )
    })?;
    f.write_all(data)?;
    f.sync_all()?;
    Ok(())
}

fn validity(params: &mut CertificateParams, days: u64) {
    let now = SystemTime::now();
    // Backdated by a day so a worker with a slow clock still accepts it.
    params.not_before = (now - DAY).into();
    params.not_after = (now + DAY * days as u32).into();
}

fn check_name(name: &str) -> Result<()> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        bail!("machine name {name:?}: use letters, digits, '-' and '_' only");
    }
    Ok(())
}

/// Creates the CA in `dir`: `ca.pem` and `ca.key` (0600). Refuses to replace
/// an existing CA: that would orphan every issued certificate.
pub fn init(dir: &Path) -> Result<Issued> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let cert_path = dir.join(CA_CERT_FILE);
    let key_path = dir.join(CA_KEY_FILE);
    if cert_path.exists() || key_path.exists() {
        bail!(
            "a CA already exists in {}; remove it by hand if you really want a new one",
            dir.display()
        );
    }
    let key = KeyPair::generate().context("generating the CA key")?;
    let mut params = CertificateParams::new(Vec::<String>::new())?;
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, "leandros-fleet private CA");
    params.distinguished_name = dn;
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    validity(&mut params, CA_DAYS);
    let cert = params
        .self_signed(&key)
        .context("signing the CA certificate")?;
    write_new(&key_path, key.serialize_pem().as_bytes(), 0o600, false)?;
    write_new(&cert_path, cert.pem().as_bytes(), 0o644, false)?;
    Ok(Issued {
        cert: cert_path,
        key: key_path,
    })
}

/// Loads the CA of `dir` as an issuer.
fn load(dir: &Path) -> Result<(Certificate, KeyPair)> {
    let cert_path = dir.join(CA_CERT_FILE);
    let key_path = dir.join(CA_KEY_FILE);
    let cert_pem = std::fs::read_to_string(&cert_path).with_context(|| {
        format!(
            "reading {} (run `fleet-server ca init` first)",
            cert_path.display()
        )
    })?;
    let key_pem = std::fs::read_to_string(&key_path)
        .with_context(|| format!("reading {}", key_path.display()))?;
    let key = KeyPair::from_pem(&key_pem).context("parsing the CA key")?;
    // rcgen signs with an in-memory issuer rebuilt from the stored
    // certificate: same subject and key, so chains verify against ca.pem.
    let params =
        CertificateParams::from_ca_cert_pem(&cert_pem).context("parsing the CA certificate")?;
    let issuer = params
        .self_signed(&key)
        .context("rebuilding the CA issuer")?;
    Ok((issuer, key))
}

fn issue(
    ca_dir: &Path,
    out_dir: &Path,
    file_stem: &str,
    mut params: CertificateParams,
    days: u64,
    force: bool,
) -> Result<Issued> {
    let (issuer, issuer_key) = load(ca_dir)?;
    validity(&mut params, days);
    let key = KeyPair::generate().context("generating a key")?;
    let cert = params
        .signed_by(&key, &issuer, &issuer_key)
        .context("signing the certificate")?;
    std::fs::create_dir_all(out_dir).with_context(|| format!("creating {}", out_dir.display()))?;
    let out = Issued {
        cert: out_dir.join(format!("{file_stem}.pem")),
        key: out_dir.join(format!("{file_stem}.key")),
    };
    if !force && (out.cert.exists() || out.key.exists()) {
        bail!(
            "{} or its key already exists; use --force to replace",
            out.cert.display()
        );
    }
    write_new(&out.key, key.serialize_pem().as_bytes(), 0o600, force)?;
    write_new(&out.cert, cert.pem().as_bytes(), 0o644, force)?;
    Ok(out)
}

/// Issues the client certificate of one machine: CN = `machine`, client
/// authentication only. Writes `<out_dir>/<machine>.pem` and `.key` (0600).
pub fn issue_client(
    ca_dir: &Path,
    out_dir: &Path,
    machine: &str,
    days: u64,
    force: bool,
) -> Result<Issued> {
    check_name(machine)?;
    let mut params = CertificateParams::new(Vec::<String>::new())?;
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, machine);
    params.distinguished_name = dn;
    params.is_ca = IsCa::NoCa;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    issue(ca_dir, out_dir, machine, params, days, force)
}

/// Issues the certificate of the worker listener for the given DNS names
/// and IP addresses. Writes `<out_dir>/server.pem` and `server.key` (0600).
pub fn issue_server(
    ca_dir: &Path,
    out_dir: &Path,
    names: &[String],
    days: u64,
    force: bool,
) -> Result<Issued> {
    if names.is_empty() {
        bail!("give at least one DNS name or IP address the workers will dial");
    }
    let mut params = CertificateParams::new(names.to_vec()).context("parsing the names")?;
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, "fleet-server");
    params.distinguished_name = dn;
    params.is_ca = IsCa::NoCa;
    params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    issue(ca_dir, out_dir, "server", params, days, force)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::{common_name, read_certs, read_key};

    #[cfg(unix)]
    fn mode(p: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(p).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn init_then_issue_writes_private_keys_0600() {
        let tmp = tempfile::tempdir().unwrap();
        let ca_dir = tmp.path().join("ca");
        let ca = init(&ca_dir).unwrap();
        assert!(
            init(&ca_dir).is_err(),
            "a second init must not replace the CA"
        );

        let out = tmp.path().join("issued");
        let pi = issue_client(&ca_dir, &out, "pi1", LEAF_DAYS, false).unwrap();
        let der = read_certs(&pi.cert).unwrap();
        assert_eq!(common_name(&der[0]).as_deref(), Some("pi1"));
        read_key(&pi.key).unwrap();
        assert!(issue_client(&ca_dir, &out, "pi1", LEAF_DAYS, false).is_err());
        issue_client(&ca_dir, &out, "pi1", LEAF_DAYS, true).unwrap();
        assert!(issue_client(&ca_dir, &out, "../evil", LEAF_DAYS, false).is_err());

        let srv = issue_server(
            &ca_dir,
            &out,
            &["127.0.0.1".into(), "localhost".into()],
            LEAF_DAYS,
            false,
        )
        .unwrap();
        read_certs(&srv.cert).unwrap();
        assert!(issue_server(&ca_dir, &out, &[], LEAF_DAYS, true).is_err());

        #[cfg(unix)]
        for key in [&ca.key, &pi.key, &srv.key] {
            assert_eq!(mode(key), 0o600, "{}", key.display());
        }
        let _ = ca;
    }
}
