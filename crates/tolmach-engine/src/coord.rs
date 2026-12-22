//! Who may log on, and what a successor must know.
//!
//! A venue accepts one logon per CompID pair (Binance excepted), so replicas must agree on
//! a single leader per session. Leadership is a lease with a deadline: the leader renews
//! it while its session is healthy; a hung or dead leader stops renewing and a standby
//! takes over when the lease expires. The leader also fences itself: it stops writing
//! to the venue as soon as its own deadline passes, even if it cannot reach the
//! coordinator to learn that it lost the lease.
//!
//! What a successor needs to continue the same FIX session travels with the lease as
//! [`LeaseState`] — sequence *watermarks*, not exact numbers:
//! * `next_in_floor` lags the real value. Expecting a lower number than the venue sends is
//!   harmless: we ask for a resend and the venue gap-fills, or replays what the old leader
//!   already processed. Replayed execution reports are recognised by their ExecID in the
//!   order store and not published again; market data is superseded by the next update.
//! * `next_out_ceiling` leads the real value, and the leader never sends at or above it
//!   without persisting a higher one first. Starting above what the venue expects is
//!   harmless: the venue asks us for a resend and we gap-fill.
//!
//! So the lease is renewed every few seconds, not on every message, and no database is
//! involved. Orders need more (idempotent order state across failover); that belongs to
//! an order store, not to the session.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseState {
    /// The schedule epoch these numbers belong to.
    pub epoch: Option<DateTime<Utc>>,
    pub next_in_floor: u64,
    pub next_out_ceiling: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaderInfo {
    pub holder: String,
    /// Where the leader serves its feed (for relays), if it advertises one.
    pub address: Option<String>,
}

#[derive(Clone, Copy, Debug)]
pub struct LeaseTiming {
    /// A lease not renewed for this long may be taken over.
    pub duration: Duration,
    /// How often the leader renews.
    pub renew_every: Duration,
    /// How often a standby retries.
    pub retry_every: Duration,
}

impl Default for LeaseTiming {
    fn default() -> Self {
        Self {
            duration: Duration::from_secs(10),
            renew_every: Duration::from_secs(2),
            retry_every: Duration::from_secs(2),
        }
    }
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum CoordError {
    #[error("leadership lost to {0}")]
    Lost(String),
    #[error("coordinator unavailable: {0}")]
    Unavailable(String),
}

#[async_trait]
pub trait Coordinator: Send + Sync {
    /// This replica's identity (pod name).
    fn identity(&self) -> &str;
    fn timing(&self) -> LeaseTiming;
    /// One attempt to take the lease. `Ok(Some(state))` makes us leader; the state is what
    /// the previous leader last persisted (`None` if nothing yet).
    async fn try_acquire(&self, lease: &str) -> Result<Option<Option<LeaseState>>, CoordError>;
    /// Renews the lease and persists `state` with it.
    async fn renew(&self, lease: &str, state: &LeaseState) -> Result<(), CoordError>;
    /// Gives the lease up so a standby can take it at once.
    async fn release(&self, lease: &str) -> Result<(), CoordError>;
    async fn leader(&self, lease: &str) -> Result<Option<LeaderInfo>, CoordError>;
}

/// One process, no replicas: always the leader; state kept in memory.
pub struct LocalCoordinator {
    identity: String,
    state: Mutex<HashMap<String, LeaseState>>,
}

impl LocalCoordinator {
    pub fn new(identity: impl Into<String>) -> Arc<Self> {
        Arc::new(Self { identity: identity.into(), state: Mutex::new(HashMap::new()) })
    }
}

#[async_trait]
impl Coordinator for LocalCoordinator {
    fn identity(&self) -> &str {
        &self.identity
    }
    fn timing(&self) -> LeaseTiming {
        LeaseTiming { duration: Duration::from_secs(3600), ..Default::default() }
    }
    async fn try_acquire(&self, lease: &str) -> Result<Option<Option<LeaseState>>, CoordError> {
        Ok(Some(self.state.lock().unwrap().get(lease).cloned()))
    }
    async fn renew(&self, lease: &str, state: &LeaseState) -> Result<(), CoordError> {
        self.state.lock().unwrap().insert(lease.to_string(), state.clone());
        Ok(())
    }
    async fn release(&self, _lease: &str) -> Result<(), CoordError> {
        Ok(())
    }
    async fn leader(&self, _lease: &str) -> Result<Option<LeaderInfo>, CoordError> {
        Ok(Some(LeaderInfo { holder: self.identity.clone(), address: None }))
    }
}

/// Several replicas in one process sharing leases: for tests and demos. Same semantics as
/// the Kubernetes coordinator, including expiry measured on the observer's clock.
#[derive(Default)]
pub struct MemoryCluster {
    leases: Mutex<HashMap<String, Record>>,
}

struct Record {
    holder: String,
    address: Option<String>,
    renewed: Instant,
    state: Option<LeaseState>,
}

impl MemoryCluster {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
    pub fn member(self: &Arc<Self>, identity: &str, address: Option<&str>, timing: LeaseTiming) -> Arc<MemoryMember> {
        Arc::new(MemoryMember {
            cluster: self.clone(),
            identity: identity.to_string(),
            address: address.map(str::to_string),
            timing,
        })
    }
}

pub struct MemoryMember {
    cluster: Arc<MemoryCluster>,
    identity: String,
    address: Option<String>,
    timing: LeaseTiming,
}

#[async_trait]
impl Coordinator for MemoryMember {
    fn identity(&self) -> &str {
        &self.identity
    }
    fn timing(&self) -> LeaseTiming {
        self.timing
    }
    async fn try_acquire(&self, lease: &str) -> Result<Option<Option<LeaseState>>, CoordError> {
        let mut m = self.cluster.leases.lock().unwrap();
        let now = Instant::now();
        match m.get_mut(lease) {
            Some(r) if r.holder != self.identity && now.duration_since(r.renewed) < self.timing.duration => Ok(None),
            Some(r) => {
                r.holder = self.identity.clone();
                r.address = self.address.clone();
                r.renewed = now;
                Ok(Some(r.state.clone()))
            }
            None => {
                m.insert(
                    lease.to_string(),
                    Record { holder: self.identity.clone(), address: self.address.clone(), renewed: now, state: None },
                );
                Ok(Some(None))
            }
        }
    }
    async fn renew(&self, lease: &str, state: &LeaseState) -> Result<(), CoordError> {
        let mut m = self.cluster.leases.lock().unwrap();
        match m.get_mut(lease) {
            Some(r) if r.holder == self.identity => {
                r.renewed = Instant::now();
                r.state = Some(state.clone());
                Ok(())
            }
            Some(r) => Err(CoordError::Lost(r.holder.clone())),
            None => Err(CoordError::Lost(String::new())),
        }
    }
    async fn release(&self, lease: &str) -> Result<(), CoordError> {
        let mut m = self.cluster.leases.lock().unwrap();
        if let Some(r) = m.get_mut(lease)
            && r.holder == self.identity
        {
            r.renewed = Instant::now() - self.timing.duration * 2;
        }
        Ok(())
    }
    async fn leader(&self, lease: &str) -> Result<Option<LeaderInfo>, CoordError> {
        let m = self.cluster.leases.lock().unwrap();
        Ok(m.get(lease)
            .filter(|r| Instant::now().duration_since(r.renewed) < self.timing.duration)
            .map(|r| LeaderInfo { holder: r.holder.clone(), address: r.address.clone() }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn one_leader_then_takeover_after_expiry() {
        let c = MemoryCluster::new();
        let t = LeaseTiming { duration: Duration::from_millis(100), ..Default::default() };
        let a = c.member("a", Some("10.0.0.1:8080"), t);
        let b = c.member("b", None, t);
        assert_eq!(a.try_acquire("s").await.unwrap(), Some(None));
        assert_eq!(b.try_acquire("s").await.unwrap(), None);
        let st = LeaseState { epoch: None, next_in_floor: 5, next_out_ceiling: 1005 };
        a.renew("s", &st).await.unwrap();
        assert_eq!(b.leader("s").await.unwrap().unwrap().address.as_deref(), Some("10.0.0.1:8080"));
        tokio::time::sleep(Duration::from_millis(120)).await; // a hangs
        assert_eq!(b.try_acquire("s").await.unwrap(), Some(Some(st)), "b inherits the watermarks");
        assert_eq!(a.renew("s", &LeaseState::default()).await, Err(CoordError::Lost("b".into())), "a is fenced");
    }

    #[tokio::test]
    async fn release_hands_over_at_once() {
        let c = MemoryCluster::new();
        let t = LeaseTiming::default();
        let a = c.member("a", None, t);
        let b = c.member("b", None, t);
        a.try_acquire("s").await.unwrap();
        a.release("s").await.unwrap();
        assert!(b.try_acquire("s").await.unwrap().is_some());
    }
}
