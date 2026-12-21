//! Who may connect, see which instruments, and trade where.
//!
//! Clients present a bearer token, either as `Authorization: Bearer <token>` or, for
//! browsers (which cannot set headers on a WebSocket), as the subprotocol `bearer.<token>`
//! next to `tolmach.v1`. The configuration holds only SHA-256 hashes of tokens (or the path
//! of a file with the token), never a token itself.
//!
//! A token's orders are its own: it places, cancels and lists only them, and receives only
//! their updates. `see_orders` lets it also read other owners' orders (never act on them).
//!
//! Tokens can live in `auth.tokens_file` as well as inline. That file, and every token
//! `file`, is re-read while the gateway runs ([`LiveAuth::watch`]): a valid change applies
//! within `reload_seconds` without a restart and without touching any venue session; an
//! invalid one is refused whole and the previous tokens stay. A connection whose token was
//! removed or whose rights changed is closed, so the client reconnects under the new rights.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use axum::http::HeaderMap;
use base64::Engine as _;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tolmach_model::InstrumentKey;
use tracing::{error, info};

/// The subprotocol a browser offers next to its `bearer.<token>`; the server selects it.
pub const SUBPROTOCOL: &str = "tolmach.v1";

#[derive(Debug, Default, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum AuthMode {
    /// Anyone may read every instrument; nobody may trade.
    #[default]
    None,
    /// Only configured tokens.
    Tokens,
}

#[derive(Debug, Default, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    #[serde(default)]
    pub mode: AuthMode,
    #[serde(rename = "token", default)]
    pub tokens: Vec<TokenConfig>,
    /// A file with more `[[token]]` entries, re-read while running.
    pub tokens_file: Option<String>,
    /// How often `tokens_file` and token files are checked for changes (default 5).
    pub reload_seconds: Option<u64>,
}

/// The layout of `auth.tokens_file`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct TokensFile {
    #[serde(rename = "token", default)]
    tokens: Vec<TokenConfig>,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct TokenConfig {
    /// Who this is (shown in logs and used as the order owner).
    pub name: String,
    /// Hex SHA-256 of the token (`tolmach token new` prints both).
    pub sha256: Option<String>,
    /// Or a file holding the token itself (a mounted Secret).
    pub file: Option<String>,
    /// Instruments this token may see: `*`, `venue:*`, `venue:SYMBOL`, `*:SYMBOL`.
    #[serde(default)]
    pub allow: Vec<String>,
    /// Venues this token may place and cancel orders on.
    #[serde(default)]
    pub orders: Vec<String>,
    /// Other owners (token names) whose orders this token may read, or `*` for all of them
    /// (which includes execution reports that match no order). Read only: placing and
    /// cancelling stay with each order's owner. A token always sees its own orders.
    #[serde(default)]
    pub see_orders: Vec<String>,
    /// Replica-to-replica token: may act on behalf of other owners and receive the order
    /// feed. Give it only to the relay.
    #[serde(default)]
    pub internal: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Pattern {
    venue: Option<String>,
    symbol: Option<String>,
}

impl Pattern {
    fn parse(s: &str) -> Result<Self> {
        let any = |x: &str| (x != "*").then(|| x.to_string());
        if s == "*" {
            return Ok(Self { venue: None, symbol: None });
        }
        let (v, sym) = s.split_once(':').with_context(|| format!("instrument pattern `{s}`: expected venue:SYMBOL"))?;
        Ok(Self { venue: any(v), symbol: any(sym) })
    }
    fn matches(&self, k: &InstrumentKey) -> bool {
        self.venue.as_deref().is_none_or(|v| v == k.venue.as_str())
            && self.symbol.as_deref().is_none_or(|s| s == k.symbol.as_str())
    }
}

/// An authenticated client.
#[derive(Debug, PartialEq, Eq)]
pub struct Principal {
    pub name: String,
    allow: Vec<Pattern>,
    orders: Vec<String>,
    see_orders: Vec<String>,
    pub internal: bool,
    /// The hash of the token presented; `None` for anonymous access.
    key: Option<[u8; 32]>,
}

impl Principal {
    pub fn anonymous() -> Arc<Self> {
        Arc::new(Self {
            name: "anonymous".into(),
            allow: vec![Pattern { venue: None, symbol: None }],
            orders: vec![],
            see_orders: vec![],
            internal: false,
            key: None,
        })
    }
    pub fn can_read(&self, k: &InstrumentKey) -> bool {
        self.allow.iter().any(|p| p.matches(k))
    }
    pub fn can_trade(&self, venue: &str) -> bool {
        self.orders.iter().any(|v| v == "*" || v == venue)
    }
    /// May read the orders of `owner`. The empty owner holds execution reports that matched
    /// no order: only `*` sees those.
    pub fn sees_orders_of(&self, owner: &str) -> bool {
        if owner.is_empty() {
            return self.sees_all_orders();
        }
        owner == self.name || self.sees_all_orders() || self.see_orders.iter().any(|o| o == owner)
    }
    pub fn sees_all_orders(&self) -> bool {
        self.see_orders.iter().any(|o| o == "*")
    }
    /// The other owners named in `see_orders` (not `*`, not itself).
    pub fn other_owners_seen(&self) -> impl Iterator<Item = &str> {
        self.see_orders.iter().map(String::as_str).filter(|o| *o != "*" && *o != self.name)
    }
    pub fn key(&self) -> Option<&[u8; 32]> {
        self.key.as_ref()
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AuthError {
    #[error("missing bearer token")]
    Missing,
    #[error("unknown token")]
    Unknown,
}

pub struct Authenticator {
    mode: AuthMode,
    by_hash: HashMap<[u8; 32], Arc<Principal>>,
}

pub fn sha256(token: &str) -> [u8; 32] {
    Sha256::digest(token.as_bytes()).into()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, o) in out.iter_mut().enumerate() {
        *o = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(out)
}

/// A new random token and its hash, for `tolmach token new`.
pub fn new_token() -> (String, String) {
    let mut raw = [0u8; 32];
    getrandom::fill(&mut raw).expect("OS randomness");
    let token = format!("tlm_{}", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw));
    let h = hex(&sha256(&token));
    (token, h)
}

fn tokens_file_path(cfg: &AuthConfig) -> Option<PathBuf> {
    cfg.tokens_file.as_deref().map(crate::config::expand_home)
}

fn read_tokens_file(path: &std::path::Path) -> Result<Vec<TokenConfig>> {
    let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let f: TokensFile = toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
    Ok(f.tokens)
}

/// A hash of everything the tokens are built from: `tokens_file` and every token `file`.
/// Unreadable parts hash as their error, so a file that appears or disappears counts too.
fn fingerprint(cfg: &AuthConfig) -> [u8; 32] {
    let mut h = Sha256::new();
    let mut files: Vec<String> = cfg.tokens.iter().filter_map(|t| t.file.clone()).collect();
    if let Some(path) = tokens_file_path(cfg) {
        match std::fs::read(&path) {
            Ok(b) => {
                h.update(&b);
                if let Ok(f) = toml::from_str::<TokensFile>(&String::from_utf8_lossy(&b)) {
                    files.extend(f.tokens.into_iter().filter_map(|t| t.file));
                }
            }
            Err(e) => h.update(e.to_string().as_bytes()),
        }
    }
    for f in files {
        h.update(f.as_bytes());
        match std::fs::read(crate::config::expand_home(&f)) {
            Ok(b) => h.update(&b),
            Err(e) => h.update(e.to_string().as_bytes()),
        }
    }
    h.finalize().into()
}

impl Authenticator {
    /// Builds the tokens from the inline `[[auth.token]]` entries and `auth.tokens_file`.
    pub fn from_config(cfg: &AuthConfig) -> Result<Self> {
        let from_file = match tokens_file_path(cfg) {
            Some(p) => read_tokens_file(&p)?,
            None => Vec::new(),
        };
        let mut by_hash = HashMap::new();
        let mut names = std::collections::HashSet::new();
        for t in cfg.tokens.iter().chain(from_file.iter()) {
            if t.name.trim().is_empty() {
                bail!("a token needs a name");
            }
            if !names.insert(t.name.clone()) {
                bail!("two tokens are named {}: the name is the order owner, so it must be unique", t.name);
            }
            if let Some(o) = t.see_orders.iter().find(|o| o.trim().is_empty()) {
                bail!("token {}: see_orders has an empty entry {o:?}", t.name);
            }
            let hash = match (&t.sha256, &t.file) {
                (Some(h), None) => unhex(&h.to_ascii_lowercase())
                    .with_context(|| format!("token {}: sha256 must be 64 hex digits", t.name))?,
                (None, Some(f)) => {
                    let path = crate::config::expand_home(f);
                    let tok = std::fs::read_to_string(&path)
                        .with_context(|| format!("token {}: reading {}", t.name, path.display()))?;
                    sha256(tok.trim())
                }
                _ => bail!("token {}: set exactly one of sha256 or file", t.name),
            };
            let allow = t.allow.iter().map(|p| Pattern::parse(p)).collect::<Result<Vec<_>>>()?;
            let p = Arc::new(Principal {
                name: t.name.clone(),
                allow,
                orders: t.orders.clone(),
                see_orders: t.see_orders.clone(),
                internal: t.internal,
                key: Some(hash),
            });
            if by_hash.insert(hash, p).is_some() {
                bail!("token {} duplicates another token", t.name);
            }
        }
        if cfg.mode == AuthMode::Tokens && by_hash.is_empty() {
            bail!("auth mode is `tokens` but no [[auth.token]] is configured");
        }
        Ok(Self { mode: cfg.mode, by_hash })
    }

    pub fn mode(&self) -> AuthMode {
        self.mode
    }

    /// The principal a token hash maps to now.
    pub fn lookup(&self, key: &[u8; 32]) -> Option<Arc<Principal>> {
        self.by_hash.get(key).cloned()
    }

    pub fn len(&self) -> usize {
        self.by_hash.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_hash.is_empty()
    }

    /// Finds the caller. In mode `none` a missing token means anonymous read access; a
    /// presented token is still honoured, so trading can be granted.
    pub fn authenticate(&self, headers: &HeaderMap) -> Result<Arc<Principal>, AuthError> {
        match (bearer(headers), self.mode) {
            (Some(t), _) => self.by_hash.get(&sha256(&t)).cloned().ok_or(AuthError::Unknown),
            (None, AuthMode::None) => Ok(Principal::anonymous()),
            (None, AuthMode::Tokens) => Err(AuthError::Missing),
        }
    }
}

/// The tokens in force, swapped whole when the token files change.
pub struct LiveAuth {
    current: RwLock<Arc<Authenticator>>,
    /// The fingerprint of the files the current tokens were built from.
    applied: std::sync::Mutex<[u8; 32]>,
    generation: watch::Sender<u64>,
    pub reloads: AtomicU64,
    pub reload_failures: AtomicU64,
    /// False while the files on disk hold a change that was refused.
    pub in_sync: AtomicBool,
}

impl LiveAuth {
    /// Loads the tokens, remembering what they were built from, so a change made at any
    /// time after this call is picked up by [`LiveAuth::watch`].
    pub fn load(cfg: &AuthConfig) -> Result<Arc<Self>> {
        // Fingerprint first: a change racing the build is seen again later, never missed.
        let fp = fingerprint(cfg);
        let live = Self::new(Authenticator::from_config(cfg)?);
        *live.applied.lock().unwrap() = fp;
        Ok(live)
    }

    pub fn new(a: Authenticator) -> Arc<Self> {
        Arc::new(Self {
            current: RwLock::new(Arc::new(a)),
            applied: std::sync::Mutex::new([0; 32]),
            generation: watch::channel(0).0,
            reloads: AtomicU64::new(0),
            reload_failures: AtomicU64::new(0),
            in_sync: AtomicBool::new(true),
        })
    }

    pub fn get(&self) -> Arc<Authenticator> {
        self.current.read().unwrap().clone()
    }

    /// Changes on every applied reload.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.generation.subscribe()
    }

    pub fn generation(&self) -> u64 {
        *self.generation.borrow()
    }

    pub fn replace(&self, a: Authenticator) {
        *self.current.write().unwrap() = Arc::new(a);
        self.generation.send_modify(|g| *g += 1);
    }

    /// Whether the configuration has anything to re-read.
    pub fn reloadable(cfg: &AuthConfig) -> bool {
        cfg.tokens_file.is_some() || cfg.tokens.iter().any(|t| t.file.is_some())
    }

    /// Re-reads the token files every `reload_seconds` and applies a valid change.
    pub async fn watch(self: Arc<Self>, cfg: AuthConfig, mut stop: watch::Receiver<bool>) {
        let every = Duration::from_secs(cfg.reload_seconds.unwrap_or(5).max(1));
        let mut refused: Option<[u8; 32]> = None;
        loop {
            tokio::select! {
                _ = tokio::time::sleep(every) => {}
                _ = stop.changed() => return,
            }
            let fp = fingerprint(&cfg);
            if fp == *self.applied.lock().unwrap() {
                // A refused edit undone to exactly the tokens in force: nothing to apply, but
                // the files agree with what is in force again.
                if refused.take().is_some() {
                    self.in_sync.store(true, Ordering::Relaxed);
                    info!(generation = self.generation(), "token files are back to the tokens in force");
                }
                continue;
            }
            if Some(fp) == refused {
                continue;
            }
            match Authenticator::from_config(&cfg) {
                Ok(a) => {
                    let n = a.len();
                    self.replace(a);
                    self.reloads.fetch_add(1, Ordering::Relaxed);
                    self.in_sync.store(true, Ordering::Relaxed);
                    *self.applied.lock().unwrap() = fp;
                    refused = None;
                    info!(tokens = n, generation = self.generation(), "tokens reloaded");
                }
                Err(e) => {
                    self.reload_failures.fetch_add(1, Ordering::Relaxed);
                    self.in_sync.store(false, Ordering::Relaxed);
                    refused = Some(fp);
                    error!(error = format!("{e:#}"), "token files refused; the previous tokens stay in force");
                }
            }
        }
    }
}

fn bearer(headers: &HeaderMap) -> Option<String> {
    if let Some(v) = headers.get(axum::http::header::AUTHORIZATION).and_then(|v| v.to_str().ok())
        && let Some(t) = v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer "))
    {
        return Some(t.trim().to_string());
    }
    headers
        .get(axum::http::header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').map(str::trim).find_map(|p| p.strip_prefix("bearer.")).map(str::to_string))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn auth() -> (Authenticator, String) {
        let (token, hash) = new_token();
        let cfg = AuthConfig {
            mode: AuthMode::Tokens,
            tokens: vec![TokenConfig {
                name: "desk".into(),
                sha256: Some(hash),
                file: None,
                allow: vec!["lmax:*".into(), "binance:BTC/USDT".into()],
                orders: vec!["binance".into()],
                see_orders: vec![],
                internal: false,
            }],
            ..Default::default()
        };
        (Authenticator::from_config(&cfg).unwrap(), token)
    }

    #[test]
    fn header_and_subprotocol_tokens() {
        let (a, token) = auth();
        let mut h = HeaderMap::new();
        assert_eq!(a.authenticate(&h).unwrap_err(), AuthError::Missing);
        h.insert("authorization", HeaderValue::from_str(&format!("Bearer {token}")).unwrap());
        assert_eq!(a.authenticate(&h).unwrap().name, "desk");
        let mut h = HeaderMap::new();
        h.insert("sec-websocket-protocol", HeaderValue::from_str(&format!("tolmach.v1, bearer.{token}")).unwrap());
        assert_eq!(a.authenticate(&h).unwrap().name, "desk");
        h.insert("sec-websocket-protocol", HeaderValue::from_static("bearer.nope"));
        assert_eq!(a.authenticate(&h).unwrap_err(), AuthError::Unknown);
    }

    fn principal(a: &Authenticator, token: &str) -> Arc<Principal> {
        a.lookup(&sha256(token)).unwrap()
    }

    #[test]
    fn order_visibility() {
        let (t, h) = new_token();
        let (w, wh) = new_token();
        let tok = |name: &str, hash: &str, see: &[&str]| TokenConfig {
            name: name.into(),
            sha256: Some(hash.into()),
            file: None,
            allow: vec![],
            orders: vec![],
            see_orders: see.iter().map(|s| s.to_string()).collect(),
            internal: false,
        };
        let a = Authenticator::from_config(&AuthConfig {
            mode: AuthMode::Tokens,
            tokens: vec![tok("dev", &h, &[]), tok("ops", &wh, &["*"])],
            ..Default::default()
        })
        .unwrap();
        let dev = principal(&a, &t);
        assert!(dev.sees_orders_of("dev") && !dev.sees_orders_of("uat") && !dev.sees_orders_of(""));
        let ops = principal(&a, &w);
        assert!(ops.sees_orders_of("dev") && ops.sees_orders_of("uat") && ops.sees_orders_of(""));

        let dup = AuthConfig {
            mode: AuthMode::Tokens,
            tokens: vec![tok("dev", &h, &[]), tok("dev", &wh, &[])],
            ..Default::default()
        };
        let e = Authenticator::from_config(&dup).err().unwrap().to_string();
        assert!(e.contains("two tokens are named dev"), "{e}");
    }

    #[tokio::test]
    async fn the_tokens_file_reloads_and_a_bad_edit_keeps_the_old_tokens() {
        let dir = std::env::temp_dir().join(format!("tolmach-auth-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("tokens.toml");
        let (t1, h1) = new_token();
        let (t2, h2) = new_token();
        let write = |body: String| {
            // Like a ConfigMap update: a new file swapped in, never a half-written one.
            let tmp = dir.join("tokens.toml.tmp");
            std::fs::write(&tmp, body).unwrap();
            std::fs::rename(&tmp, &path).unwrap();
        };
        write(format!("[[token]]\nname = \"dev\"\nsha256 = \"{h1}\"\nallow = [\"*\"]\n"));
        let cfg = AuthConfig {
            mode: AuthMode::Tokens,
            tokens_file: Some(path.display().to_string()),
            reload_seconds: Some(1),
            ..Default::default()
        };
        let live = LiveAuth::load(&cfg).unwrap();
        let (_stop_tx, stop) = watch::channel(false);
        tokio::spawn(live.clone().watch(cfg.clone(), stop));
        let mut gen_rx = live.subscribe();
        assert!(live.get().lookup(&sha256(&t1)).is_some());

        // A valid change: a second token, and dev may now see uat's orders.
        write(format!(
            "[[token]]\nname = \"dev\"\nsha256 = \"{h1}\"\nallow = [\"*\"]\nsee_orders = [\"uat\"]\n\
             [[token]]\nname = \"uat\"\nsha256 = \"{h2}\"\n"
        ));
        tokio::time::timeout(Duration::from_secs(5), gen_rx.changed()).await.unwrap().unwrap();
        assert_eq!(live.generation(), 1);
        assert!(principal(&live.get(), &t1).sees_orders_of("uat"));
        assert!(live.get().lookup(&sha256(&t2)).is_some());

        // A broken edit is refused whole: the previous tokens stay, the failure is counted.
        write("[[token]]\nname = \"dev\"\nsha256 = \"not-hex\"\n".into());
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert_eq!(live.generation(), 1, "nothing applied");
        assert_eq!(live.reload_failures.load(Ordering::Relaxed), 1, "counted once, not every tick");
        assert!(!live.in_sync.load(Ordering::Relaxed));
        assert!(live.get().lookup(&sha256(&t2)).is_some(), "old tokens still in force");

        // Undone to exactly the tokens in force (a revert): nothing to apply, back in sync.
        write(format!(
            "[[token]]\nname = \"dev\"\nsha256 = \"{h1}\"\nallow = [\"*\"]\nsee_orders = [\"uat\"]\n\
             [[token]]\nname = \"uat\"\nsha256 = \"{h2}\"\n"
        ));
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert!(live.in_sync.load(Ordering::Relaxed), "a revert brings it back in sync");
        assert_eq!(live.generation(), 1, "and applies nothing");

        // Broken again, then fixed with a change: applied, back in sync.
        write("[[token]]\nname = \"dev\"\nsha256 = \"not-hex\"\n".into());
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert!(!live.in_sync.load(Ordering::Relaxed));
        assert_eq!(live.reload_failures.load(Ordering::Relaxed), 2);
        write(format!("[[token]]\nname = \"dev\"\nsha256 = \"{h1}\"\n"));
        tokio::time::timeout(Duration::from_secs(5), gen_rx.changed()).await.unwrap().unwrap();
        assert!(live.in_sync.load(Ordering::Relaxed));
        assert!(live.get().lookup(&sha256(&t2)).is_none(), "uat removed");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn entitlements() {
        let (a, token) = auth();
        let mut h = HeaderMap::new();
        h.insert("authorization", HeaderValue::from_str(&format!("Bearer {token}")).unwrap());
        let p = a.authenticate(&h).unwrap();
        assert!(p.can_read(&InstrumentKey::new("lmax", "GBP/USD")));
        assert!(p.can_read(&InstrumentKey::new("binance", "BTC/USDT")));
        assert!(!p.can_read(&InstrumentKey::new("binance", "ETH/USDT")));
        assert!(p.can_trade("binance") && !p.can_trade("lmax"));
        assert!(!Principal::anonymous().can_trade("binance"));
    }
}
