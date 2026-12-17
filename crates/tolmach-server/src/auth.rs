//! Who may connect, see which instruments, and trade where.
//!
//! Clients present a bearer token, either as `Authorization: Bearer <token>` or, for
//! browsers (which cannot set headers on a WebSocket), as the subprotocol `bearer.<token>`
//! next to `tolmach.v1`. The configuration holds only SHA-256 hashes of tokens (or the path
//! of a file with the token, hashed at start), never a token itself.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use axum::http::HeaderMap;
use base64::Engine as _;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tolmach_model::InstrumentKey;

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

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    #[serde(default)]
    pub mode: AuthMode,
    #[serde(rename = "token", default)]
    pub tokens: Vec<TokenConfig>,
}

#[derive(Debug, Deserialize)]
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
#[derive(Debug)]
pub struct Principal {
    pub name: String,
    allow: Vec<Pattern>,
    orders: Vec<String>,
    pub internal: bool,
}

impl Principal {
    pub fn anonymous() -> Arc<Self> {
        Arc::new(Self {
            name: "anonymous".into(),
            allow: vec![Pattern { venue: None, symbol: None }],
            orders: vec![],
            internal: false,
        })
    }
    pub fn can_read(&self, k: &InstrumentKey) -> bool {
        self.allow.iter().any(|p| p.matches(k))
    }
    pub fn can_trade(&self, venue: &str) -> bool {
        self.orders.iter().any(|v| v == "*" || v == venue)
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

impl Authenticator {
    pub fn from_config(cfg: &AuthConfig) -> Result<Self> {
        let mut by_hash = HashMap::new();
        for t in &cfg.tokens {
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
            let p = Arc::new(Principal { name: t.name.clone(), allow, orders: t.orders.clone(), internal: t.internal });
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
                internal: false,
            }],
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
