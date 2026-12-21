//! Where the server is and who we are: `~/.config/leandros-fleet/cli.toml`,
//! overridden by `FLEET_URL` / `FLEET_TOKEN`.

use crate::client::CliError;
use serde::Deserialize;
use std::path::{Path, PathBuf};

pub const DEFAULT_URL: &str = "http://127.0.0.1:7080";

#[derive(Clone, PartialEq, Eq)]
pub struct Settings {
    /// Base URL of the server, without a trailing slash.
    pub url: String,
    /// Needed only by commands that change something.
    pub token: Option<String>,
}

impl std::fmt::Debug for Settings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let token = self.token.as_ref().map(|_| "<redacted>");
        f.debug_struct("Settings")
            .field("url", &self.url)
            .field("token", &token)
            .finish()
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileSettings {
    url: Option<String>,
    token: Option<String>,
}

/// `$XDG_CONFIG_HOME/leandros-fleet/cli.toml` or `~/.config/leandros-fleet/cli.toml`.
pub fn default_path(env: &dyn Fn(&str) -> Option<String>) -> Option<PathBuf> {
    let base = match env("XDG_CONFIG_HOME").filter(|v| !v.is_empty()) {
        Some(x) => PathBuf::from(x),
        None => PathBuf::from(env("HOME").filter(|v| !v.is_empty())?).join(".config"),
    };
    Some(base.join("leandros-fleet").join("cli.toml"))
}

impl Settings {
    pub fn new(url: impl Into<String>, token: Option<String>) -> Self {
        Self {
            url: url.into().trim_end_matches('/').to_string(),
            token: token.filter(|t| !t.is_empty()),
        }
    }

    /// Resolves the settings. Precedence: `--url`, then the environment,
    /// then the file, then the default URL. A missing default file is fine;
    /// a missing `--config` file is a usage error.
    pub fn resolve(
        url_flag: Option<&str>,
        config_flag: Option<&Path>,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self, CliError> {
        let (path, explicit) = match config_flag {
            Some(p) => (Some(p.to_path_buf()), true),
            None => (default_path(env), false),
        };
        let mut file = FileSettings::default();
        if let Some(path) = path {
            match std::fs::read_to_string(&path) {
                Ok(text) => {
                    file = toml::from_str(&text).map_err(|e| {
                        CliError::usage(format!("{}: {}", path.display(), e.message()))
                    })?;
                }
                Err(e) if !explicit && e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(CliError::usage(format!("{}: {e}", path.display()))),
            }
        }
        let nonempty = |v: Option<String>| v.filter(|s| !s.trim().is_empty());
        let url = url_flag
            .map(str::to_string)
            .or_else(|| nonempty(env("FLEET_URL")))
            .or(nonempty(file.url))
            .unwrap_or_else(|| DEFAULT_URL.to_string());
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return Err(CliError::usage(format!(
                "server URL {url:?} must start with http:// or https://"
            )));
        }
        let token = nonempty(env("FLEET_TOKEN")).or(nonempty(file.token));
        Ok(Self::new(url, token))
    }
}
