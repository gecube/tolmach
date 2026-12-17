//! Leader election on Kubernetes Leases (`coordination.k8s.io/v1`), with session state.
//!
//! One Lease per FIX session, named `<prefix><session>`. Semantics follow client-go's
//! leader election:
//! * expiry is judged on the observer's own clock: a standby takes over only after it has
//!   seen the Lease unchanged for `leaseDurationSeconds`, so clock skew between nodes does
//!   not matter;
//! * every write is a compare-and-swap on `resourceVersion`, so two replicas can never both
//!   believe they won.
//!
//! Sequence watermarks ([`LeaseState`]) and the leader's feed address ride along as
//! annotations, so a new leader continues the FIX session without a database.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::Instant;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use k8s_openapi::api::coordination::v1::{Lease, LeaseSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{MicroTime, ObjectMeta};
use kube::api::{Api, PostParams};
use kube::{Client, Error as KubeError};
use tolmach_engine::coord::{CoordError, Coordinator, LeaderInfo, LeaseState, LeaseTiming};
use tracing::debug;

const A_EPOCH: &str = "tolmach/epoch";
const A_NEXT_IN: &str = "tolmach/next-in-floor";
const A_NEXT_OUT: &str = "tolmach/next-out-ceiling";
const A_ADDRESS: &str = "tolmach/address";

struct Observed {
    resource_version: String,
    seen_at: Instant,
}

pub struct K8sLeases {
    api: Api<Lease>,
    prefix: String,
    identity: String,
    address: Option<String>,
    timing: LeaseTiming,
    observed: Mutex<HashMap<String, Observed>>,
}

impl K8sLeases {
    /// Uses the in-cluster service account (or the local kubeconfig when run outside a
    /// cluster). `namespace` defaults to the client's namespace.
    pub async fn connect(
        namespace: Option<String>,
        prefix: String,
        identity: String,
        address: Option<String>,
        timing: LeaseTiming,
    ) -> Result<Self, KubeError> {
        let client = Client::try_default().await?;
        let api = match namespace {
            Some(ns) => Api::namespaced(client, &ns),
            None => Api::default_namespaced(client),
        };
        Ok(Self { api, prefix, identity, address, timing, observed: Mutex::new(HashMap::new()) })
    }

    fn name(&self, lease: &str) -> String {
        format!("{}{}", self.prefix, lease)
    }

    fn unavailable(e: KubeError) -> CoordError {
        CoordError::Unavailable(e.to_string())
    }

    fn is_conflict(e: &KubeError) -> bool {
        matches!(e, KubeError::Api(s) if s.code == 409)
    }

    /// Records when we first saw this resourceVersion; returns how long it has been unchanged.
    fn observe(&self, name: &str, rv: &str) -> std::time::Duration {
        let mut m = self.observed.lock().unwrap();
        match m.get(name) {
            Some(o) if o.resource_version == rv => o.seen_at.elapsed(),
            _ => {
                m.insert(name.to_string(), Observed { resource_version: rv.to_string(), seen_at: Instant::now() });
                std::time::Duration::ZERO
            }
        }
    }

    fn now() -> MicroTime {
        MicroTime(k8s_openapi::jiff::Timestamp::now())
    }
}

fn state_of(l: &Lease) -> Option<LeaseState> {
    let a = l.metadata.annotations.as_ref()?;
    Some(LeaseState {
        epoch: a.get(A_EPOCH).and_then(|s| DateTime::parse_from_rfc3339(s).ok()).map(|d| d.with_timezone(&Utc)),
        next_in_floor: a.get(A_NEXT_IN)?.parse().ok()?,
        next_out_ceiling: a.get(A_NEXT_OUT)?.parse().ok()?,
    })
}

fn put_state(annotations: &mut BTreeMap<String, String>, s: &LeaseState) {
    match s.epoch {
        Some(e) => annotations.insert(A_EPOCH.into(), e.to_rfc3339()),
        None => annotations.remove(A_EPOCH),
    };
    annotations.insert(A_NEXT_IN.into(), s.next_in_floor.to_string());
    annotations.insert(A_NEXT_OUT.into(), s.next_out_ceiling.to_string());
}

fn holder(l: &Lease) -> Option<&str> {
    l.spec.as_ref().and_then(|s| s.holder_identity.as_deref()).filter(|h| !h.is_empty())
}

#[async_trait]
impl Coordinator for K8sLeases {
    fn identity(&self) -> &str {
        &self.identity
    }

    fn timing(&self) -> LeaseTiming {
        self.timing
    }

    async fn try_acquire(&self, lease: &str) -> Result<Option<Option<LeaseState>>, CoordError> {
        let name = self.name(lease);
        let duration = self.timing.duration.as_secs().max(1) as i32;
        let current = self.api.get_opt(&name).await.map_err(Self::unavailable)?;
        let Some(mut l) = current else {
            let mut annotations = BTreeMap::new();
            if let Some(a) = &self.address {
                annotations.insert(A_ADDRESS.to_string(), a.clone());
            }
            let fresh = Lease {
                metadata: ObjectMeta {
                    name: Some(name.clone()),
                    annotations: Some(annotations),
                    labels: Some(BTreeMap::from([("app.kubernetes.io/managed-by".into(), "tolmach".into())])),
                    ..Default::default()
                },
                spec: Some(LeaseSpec {
                    holder_identity: Some(self.identity.clone()),
                    lease_duration_seconds: Some(duration),
                    acquire_time: Some(Self::now()),
                    renew_time: Some(Self::now()),
                    lease_transitions: Some(0),
                    ..Default::default()
                }),
            };
            return match self.api.create(&PostParams::default(), &fresh).await {
                Ok(_) => Ok(Some(None)),
                Err(e) if Self::is_conflict(&e) => Ok(None),
                Err(e) => Err(Self::unavailable(e)),
            };
        };
        let rv = l.metadata.resource_version.clone().unwrap_or_default();
        let unchanged_for = self.observe(&name, &rv);
        let current_holder = holder(&l).map(str::to_string);
        let ours = current_holder.as_deref() == Some(self.identity.as_str());
        let free = current_holder.is_none();
        if !ours && !free && unchanged_for < self.timing.duration {
            return Ok(None);
        }
        let state = state_of(&l);
        let spec = l.spec.get_or_insert_with(Default::default);
        if !ours {
            spec.lease_transitions = Some(spec.lease_transitions.unwrap_or(0) + 1);
            spec.acquire_time = Some(Self::now());
        }
        spec.holder_identity = Some(self.identity.clone());
        spec.lease_duration_seconds = Some(duration);
        spec.renew_time = Some(Self::now());
        let ann = l.metadata.annotations.get_or_insert_with(Default::default);
        match &self.address {
            Some(a) => ann.insert(A_ADDRESS.into(), a.clone()),
            None => ann.remove(A_ADDRESS),
        };
        match self.api.replace(&name, &PostParams::default(), &l).await {
            Ok(_) => {
                debug!(lease = %name, previous = ?current_holder, "lease acquired");
                Ok(Some(state))
            }
            Err(e) if Self::is_conflict(&e) => Ok(None),
            Err(e) => Err(Self::unavailable(e)),
        }
    }

    async fn renew(&self, lease: &str, state: &LeaseState) -> Result<(), CoordError> {
        let name = self.name(lease);
        let mut l = self.api.get(&name).await.map_err(Self::unavailable)?;
        match holder(&l) {
            Some(h) if h == self.identity => {}
            other => return Err(CoordError::Lost(other.unwrap_or_default().to_string())),
        }
        l.spec.get_or_insert_with(Default::default).renew_time = Some(Self::now());
        put_state(l.metadata.annotations.get_or_insert_with(Default::default), state);
        match self.api.replace(&name, &PostParams::default(), &l).await {
            Ok(_) => Ok(()),
            // Someone wrote in between: re-read and decide.
            Err(e) if Self::is_conflict(&e) => {
                let l = self.api.get(&name).await.map_err(Self::unavailable)?;
                match holder(&l) {
                    Some(h) if h == self.identity => Err(CoordError::Unavailable("concurrent update".into())),
                    other => Err(CoordError::Lost(other.unwrap_or_default().to_string())),
                }
            }
            Err(e) => Err(Self::unavailable(e)),
        }
    }

    async fn release(&self, lease: &str) -> Result<(), CoordError> {
        let name = self.name(lease);
        let Some(mut l) = self.api.get_opt(&name).await.map_err(Self::unavailable)? else { return Ok(()) };
        if holder(&l) != Some(self.identity.as_str()) {
            return Ok(());
        }
        // As client-go does: empty holder, so a standby takes it on its next attempt.
        let spec = l.spec.get_or_insert_with(Default::default);
        spec.holder_identity = None;
        spec.renew_time = None;
        spec.acquire_time = None;
        match self.api.replace(&name, &PostParams::default(), &l).await {
            Ok(_) => Ok(()),
            Err(e) if Self::is_conflict(&e) => Ok(()),
            Err(e) => Err(Self::unavailable(e)),
        }
    }

    async fn leader(&self, lease: &str) -> Result<Option<LeaderInfo>, CoordError> {
        let name = self.name(lease);
        let Some(l) = self.api.get_opt(&name).await.map_err(Self::unavailable)? else { return Ok(None) };
        Ok(holder(&l).map(|h| LeaderInfo {
            holder: h.to_string(),
            address: l.metadata.annotations.as_ref().and_then(|a| a.get(A_ADDRESS).cloned()),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_round_trips_through_annotations() {
        let s = LeaseState {
            epoch: Some(DateTime::parse_from_rfc3339("2026-12-16T22:05:00Z").unwrap().with_timezone(&Utc)),
            next_in_floor: 1427,
            next_out_ceiling: 7782,
        };
        let mut a = BTreeMap::new();
        put_state(&mut a, &s);
        let l = Lease { metadata: ObjectMeta { annotations: Some(a), ..Default::default() }, spec: None };
        assert_eq!(state_of(&l), Some(s));
    }
}
