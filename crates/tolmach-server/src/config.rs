//! `tolmach.toml`: server, coordination and sessions.
//!
//! `${VAR}` and `${VAR:-default}` are expanded from the environment before parsing, so the
//! same file works on a laptop and in a pod (`${POD_NAME}`, `${POD_IP}`). Secrets are never
//! written in the file: each credential names a file or an environment variable.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use tolmach_engine::{Endpoint, SessionSpec};
use tolmach_model::{Symbol, VenueId};
use tolmach_venue::{InstrumentSpec, Role, Secret, SessionSettings};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub coordination: CoordinationConfig,
    #[serde(default)]
    pub auth: crate::auth::AuthConfig,
    #[serde(default)]
    pub orders: OrdersConfig,
    #[serde(rename = "session", default)]
    pub sessions: Vec<SessionConfig>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    #[serde(default = "default_listen")]
    pub listen: String,
    /// This replica's name; defaults to the host name.
    pub identity: Option<String>,
    /// `host:port` where other replicas reach this one's feed (for relays).
    pub advertise: Option<String>,
    /// Updates a WebSocket client may lag behind before it is conflated.
    #[serde(default = "default_lag")]
    pub client_lag: usize,
    /// Token a standby presents to the leader when relaying (needed with `auth.mode = "tokens"`).
    pub relay_token_file: Option<String>,
    /// Serve HTTPS/WSS, and talk TLS to other replicas.
    pub tls: Option<crate::tls::TlsSettings>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen: default_listen(),
            identity: None,
            advertise: None,
            client_lag: default_lag(),
            relay_token_file: None,
            tls: None,
        }
    }
}

fn default_listen() -> String {
    "0.0.0.0:8080".into()
}
fn default_lag() -> usize {
    256
}

#[derive(Debug, Default, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum StoreKind {
    /// In process: idempotency and state for this replica's lifetime.
    #[default]
    Memory,
    /// Postgres: orders survive restarts and failovers (`tolmach-store-pg`).
    Postgres,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrdersConfig {
    #[serde(default)]
    pub store: StoreKind,
    /// `postgres://user:pass@host:5432/db`, from a file or an environment variable. Add
    /// `?sslmode=require` to refuse a plain connection.
    pub postgres_url: Option<SecretSource>,
    /// Connect over TLS, verifying the server certificate.
    #[serde(default)]
    pub postgres_tls: bool,
    /// CA that signed the server certificate (CloudNativePG: the `<cluster>-ca` secret);
    /// without it the public web roots are trusted. Implies `postgres_tls`.
    pub postgres_ca_file: Option<String>,
    /// Seconds a venue has to answer an order or a cancel before it is flagged in doubt
    /// (default 10).
    pub ack_timeout_seconds: Option<u64>,
}

#[derive(Debug, Default, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum CoordinationMode {
    /// One process, always the leader.
    #[default]
    Single,
    /// Kubernetes Leases: replicas elect one leader per session.
    Kubernetes,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoordinationConfig {
    #[serde(default)]
    pub mode: CoordinationMode,
    pub namespace: Option<String>,
    #[serde(default = "default_prefix")]
    pub lease_prefix: String,
    #[serde(default = "d10")]
    pub lease_duration_secs: u64,
    #[serde(default = "d2")]
    pub renew_every_secs: u64,
    #[serde(default = "d2")]
    pub retry_every_secs: u64,
}

impl Default for CoordinationConfig {
    fn default() -> Self {
        Self {
            mode: CoordinationMode::Single,
            namespace: None,
            lease_prefix: default_prefix(),
            lease_duration_secs: 10,
            renew_every_secs: 2,
            retry_every_secs: 2,
        }
    }
}

fn default_prefix() -> String {
    "tolmach-".into()
}
fn d10() -> u64 {
    10
}
fn d2() -> u64 {
    2
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionConfig {
    pub name: String,
    /// `false` keeps the session configured but not started, e.g. until a cut-over from
    /// another client that holds the venue's only CompIDs.
    #[serde(default = "yes")]
    pub enabled: bool,
    pub venue: String,
    pub role: Role,
    pub host: String,
    pub port: u16,
    #[serde(default = "yes")]
    pub tls: bool,
    pub sni: Option<String>,
    pub sender_comp_id: String,
    pub target_comp_id: String,
    pub heartbeat_secs: Option<u64>,
    #[serde(default)]
    pub symbols: Vec<String>,
    #[serde(default)]
    pub credentials: BTreeMap<String, SecretSource>,
    #[serde(default)]
    pub options: BTreeMap<String, String>,
    #[serde(default)]
    pub instruments: Vec<InstrumentSpec>,
    /// How replicas share this session: `lease` (one leader, standbys relay), `independent`
    /// (every replica keeps its own session; venues that allow it), `auto` (independent for
    /// market data where the venue allows concurrent sessions, otherwise lease).
    #[serde(default)]
    pub ha: HaMode,
}

#[derive(Debug, Default, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum HaMode {
    #[default]
    Auto,
    Lease,
    Independent,
}

fn yes() -> bool {
    true
}

/// Where a credential comes from.
#[derive(Debug, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum SecretSource {
    /// The file's content, trimmed; with `last_token`, only its last whitespace-separated word.
    File {
        file: String,
        #[serde(default)]
        last_token: bool,
    },
    Env {
        env: String,
    },
}

impl SecretSource {
    pub fn load(&self) -> Result<Secret> {
        match self {
            SecretSource::File { file, last_token } => {
                let path = expand_home(file);
                let raw =
                    std::fs::read_to_string(&path).with_context(|| format!("credential file {}", path.display()))?;
                let v = if *last_token {
                    raw.split_whitespace().last().unwrap_or_default().to_string()
                } else {
                    raw.trim().to_string()
                };
                if v.is_empty() {
                    bail!("credential file {} is empty", path.display());
                }
                Ok(Secret::new(v))
            }
            SecretSource::Env { env } => {
                let v = std::env::var(env).with_context(|| format!("credential variable {env} is not set"))?;
                Ok(Secret::new(v.trim()))
            }
        }
    }
}

pub fn expand_home(p: &str) -> PathBuf {
    match p.strip_prefix("~/") {
        Some(rest) => std::env::var_os("HOME").map(PathBuf::from).unwrap_or_default().join(rest),
        None => PathBuf::from(p),
    }
}

/// Expands `${VAR}` and `${VAR:-default}`. Comment lines are left alone, so a config can
/// document the syntax.
pub fn expand_env(text: &str) -> Result<String> {
    let mut out = String::with_capacity(text.len());
    for line in text.split_inclusive('\n') {
        if line.trim_start().starts_with('#') {
            out.push_str(line);
        } else {
            out.push_str(&expand_line(line)?);
        }
    }
    Ok(out)
}

fn expand_line(text: &str) -> Result<String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find("${") {
        out.push_str(&rest[..i]);
        let after = &rest[i + 2..];
        let end = after.find('}').context("unterminated ${ in config")?;
        let expr = &after[..end];
        let (name, default) = match expr.split_once(":-") {
            Some((n, d)) => (n, Some(d)),
            None => (expr, None),
        };
        match (std::env::var(name), default) {
            (Ok(v), _) => out.push_str(&v),
            (Err(_), Some(d)) => out.push_str(d),
            (Err(_), None) => bail!("config refers to ${{{name}}}, which is not set"),
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        Self::parse(&text)
    }

    pub fn parse(text: &str) -> Result<Self> {
        let cfg: Config = toml::from_str(&expand_env(text)?).context("parsing config")?;
        let mut names = std::collections::BTreeSet::new();
        for s in &cfg.sessions {
            if !names.insert(&s.name) {
                bail!("session name {} is used twice", s.name);
            }
        }
        Ok(cfg)
    }

    pub fn identity(&self) -> String {
        self.server.identity.clone().or_else(|| std::env::var("HOSTNAME").ok()).unwrap_or_else(|| "tolmach".into())
    }
}

impl SessionConfig {
    /// `replica` is this replica's identity; venues may use it (Binance `auto` SenderCompID).
    pub fn to_spec(&self, replica: &str) -> Result<SessionSpec> {
        let mut credentials = BTreeMap::new();
        for (k, src) in &self.credentials {
            credentials
                .insert(k.clone(), src.load().with_context(|| format!("session {}: credential {k}", self.name))?);
        }
        Ok(SessionSpec {
            name: self.name.clone(),
            endpoint: Endpoint { host: self.host.clone(), port: self.port, tls: self.tls, sni: self.sni.clone() },
            settings: SessionSettings {
                venue: VenueId::new(&self.venue),
                role: self.role,
                sender_comp_id: self.sender_comp_id.clone(),
                target_comp_id: self.target_comp_id.clone(),
                heartbeat: self.heartbeat_secs.map(std::time::Duration::from_secs),
                credentials,
                options: {
                    let mut o = self.options.clone();
                    // Unique per replica *and* session: venues such as Binance require distinct
                    // SenderCompIDs across all of an account's active sessions.
                    o.entry("replica".into()).or_insert_with(|| format!("{replica}/{}", self.name));
                    o
                },
                instruments: self.instruments.clone(),
            },
            symbols: self.symbols.iter().map(|s| Symbol::new(s.as_str())).collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_full_config_with_env_and_secret_files() {
        let dir = std::env::temp_dir().join(format!("tolmach-cfg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let pw = dir.join("pw");
        std::fs::write(&pw, "s3cret\n").unwrap();
        let key = dir.join("key");
        std::fs::write(&key, "label words: APIKEY123\n").unwrap();
        // SAFETY: test-only environment mutation, single-threaded at this point.
        unsafe { std::env::set_var("TOLMACH_TEST_IP", "10.1.2.3") };
        let text = format!(
            r#"
[server]
identity = "${{TOLMACH_TEST_NAME:-replica-0}}"
advertise = "${{TOLMACH_TEST_IP}}:8080"

[coordination]
mode = "kubernetes"
namespace = "fix"

[[session]]
name = "lmax-md"
venue = "lmax"
role = "market-data"
host = "fix-marketdata.london-demo.lmax.com"
port = 443
sender_comp_id = "someone"
target_comp_id = "LMXBDM"
symbols = ["EUR/USD"]
credentials.password = {{ file = "{pw}" }}
credentials.api_key = {{ file = "{key}", last_token = true }}

[[session.instruments]]
symbol = "GBP/USD"
security_id = "4002"
"#,
            pw = pw.display(),
            key = key.display()
        );
        let cfg = Config::parse(&text).unwrap();
        assert_eq!(cfg.identity(), "replica-0");
        assert_eq!(cfg.server.advertise.as_deref(), Some("10.1.2.3:8080"));
        assert_eq!(cfg.coordination.mode, CoordinationMode::Kubernetes);
        let spec = cfg.sessions[0].to_spec("replica-0").unwrap();
        assert_eq!(spec.settings.credentials["password"].expose(), "s3cret");
        assert_eq!(spec.settings.credentials["api_key"].expose(), "APIKEY123");
        assert_eq!(spec.settings.instruments[0].fields["security_id"], "4002");
        assert!(spec.endpoint.tls);
        assert!(!format!("{:?}", spec.settings).contains("s3cret"), "secrets never in Debug output");
    }

    #[test]
    fn comments_are_not_expanded() {
        let cfg = Config::parse(
            "# ${UNSET_IN_A_COMMENT} is fine here\n[server]\nlisten = \"${TOLMACH_UNSET_PORT:-0.0.0.0:9}\"\n",
        )
        .unwrap();
        assert_eq!(cfg.server.listen, "0.0.0.0:9");
    }

    #[test]
    fn missing_env_is_an_error() {
        assert!(Config::parse("[server]\nidentity = \"${TOLMACH_SURELY_UNSET}\"\n").is_err());
    }
}
