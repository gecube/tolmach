//! Postgres [`OrderStore`]: orders survive a failover, and `(owner, client_id)` is unique in
//! the database, so two replicas cannot both place the same client request.
//!
//! Tables (created on connect, under an advisory lock so replicas starting together do not
//! race): `tolmach_order` (one row per order), `tolmach_cancel` (cancel request id → order) and
//! `tolmach_execution` (every execution report applied to an order, as received, for audit).
//! A report with an ExecID the order already has (a venue's replay after a failover or a
//! reconnect) is a repeat: it changes nothing and is not stored again.
//!
//! TLS: [`PgOrderStore::connect_tls`] verifies the server against a given CA (CloudNativePG
//! keeps it in the `<cluster>-ca` secret) or the public web roots; add `sslmode=require` to the
//! URL to refuse a plain connection. [`PgOrderStore::connect`] connects without TLS.

use async_trait::async_trait;
use deadpool_postgres::{Config, GenericClient, Pool, Runtime};
use rust_decimal::Decimal;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio_postgres::{NoTls, Row};
use tolmach_engine::store::{Applied, Inserted, OrderRecord, OrderStore, StoreError, exec_key};
use tolmach_model::order::{Execution, NewOrder, OrderStatus};
use tolmach_model::{Symbol, VenueId};

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS tolmach_order (
    cl_ord_id      text PRIMARY KEY,
    owner          text NOT NULL,
    client_id      text NOT NULL,
    venue          text NOT NULL,
    symbol         text NOT NULL,
    side           text NOT NULL,
    qty            numeric NOT NULL,
    ord_type       text NOT NULL,
    price          numeric,
    tif            text NOT NULL,
    account        text,
    status         text NOT NULL,
    venue_order_id text,
    cum_qty        numeric NOT NULL DEFAULT 0,
    avg_px         numeric,
    text           text,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (owner, client_id)
);
CREATE INDEX IF NOT EXISTS tolmach_order_open ON tolmach_order (venue)
    WHERE status IN ('pending_new', 'new', 'partially_filled', 'pending_cancel');
CREATE TABLE IF NOT EXISTS tolmach_cancel (
    cl_ord_id      text PRIMARY KEY,
    orig_cl_ord_id text NOT NULL REFERENCES tolmach_order (cl_ord_id),
    created_at     timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS tolmach_execution (
    id          bigserial PRIMARY KEY,
    cl_ord_id   text NOT NULL,
    status      text NOT NULL,
    payload     jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS tolmach_execution_order ON tolmach_execution (cl_ord_id);
"#;

const COLS: &str = "cl_ord_id, owner, client_id, venue, symbol, side, qty, ord_type, price, tif, account, \
                    status, venue_order_id, cum_qty, avg_px, text, updated_at";

pub struct PgOrderStore {
    pool: Pool,
}

fn err(e: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(e.to_string())
}

/// Serde name of a unit enum (`pending_new`, `buy`, `gtc`…).
fn name<T: Serialize>(v: &T) -> String {
    serde_json::to_value(v).ok().and_then(|v| v.as_str().map(str::to_string)).unwrap_or_default()
}

fn parse<T: DeserializeOwned>(s: &str) -> Result<T, StoreError> {
    serde_json::from_value(serde_json::Value::String(s.to_string())).map_err(err)
}

fn record(r: &Row) -> Result<OrderRecord, StoreError> {
    Ok(OrderRecord {
        owner: r.get("owner"),
        client_id: r.get("client_id"),
        order: NewOrder {
            venue: VenueId::new(r.get::<_, String>("venue")),
            cl_ord_id: r.get("cl_ord_id"),
            symbol: Symbol::new(r.get::<_, String>("symbol")),
            side: parse(r.get("side"))?,
            qty: r.get("qty"),
            ord_type: parse(r.get("ord_type"))?,
            price: r.get("price"),
            tif: parse(r.get("tif"))?,
            account: r.get("account"),
        },
        status: parse(r.get("status"))?,
        venue_order_id: r.get("venue_order_id"),
        cum_qty: r.get("cum_qty"),
        avg_px: r.get("avg_px"),
        text: r.get("text"),
        updated_at: r.get("updated_at"),
    })
}

impl PgOrderStore {
    /// Connects without TLS with a libpq-style URL (`postgres://user:pass@host:5432/db`) and
    /// creates the tables if needed.
    pub async fn connect(url: &str) -> Result<Self, StoreError> {
        let cfg = Config { url: Some(url.to_string()), ..Default::default() };
        let pool = cfg.create_pool(Some(Runtime::Tokio1), NoTls).map_err(err)?;
        Self::init(pool).await
    }

    /// Connects over TLS. `ca_pem`: the CA that signed the server certificate; `None` trusts
    /// the public web roots. Hostname verification is on.
    pub async fn connect_tls(url: &str, ca_pem: Option<&[u8]>) -> Result<Self, StoreError> {
        use rustls::pki_types::CertificateDer;
        use rustls::pki_types::pem::PemObject;
        let mut roots = rustls::RootCertStore::empty();
        match ca_pem {
            Some(pem) => {
                for cert in CertificateDer::pem_slice_iter(pem) {
                    roots.add(cert.map_err(err)?).map_err(err)?;
                }
                if roots.is_empty() {
                    return Err(err("no certificate in the CA file"));
                }
            }
            None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
        }
        let tls = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(err)?
        .with_root_certificates(roots)
        .with_no_client_auth();
        let cfg = Config { url: Some(url.to_string()), ..Default::default() };
        let pool =
            cfg.create_pool(Some(Runtime::Tokio1), tokio_postgres_rustls::MakeRustlsConnect::new(tls)).map_err(err)?;
        Self::init(pool).await
    }

    async fn init(pool: Pool) -> Result<Self, StoreError> {
        let mut c = pool.get().await.map_err(err)?;
        let tx = c.transaction().await.map_err(err)?;
        tx.execute("SELECT pg_advisory_xact_lock(hashtext('tolmach_schema'))", &[]).await.map_err(err)?;
        tx.batch_execute(SCHEMA).await.map_err(err)?;
        tx.commit().await.map_err(err)?;
        Ok(Self { pool })
    }

    async fn resolve(c: &impl GenericClient, id: &str) -> Result<Option<String>, StoreError> {
        let r = c
            .query_opt(
                "SELECT cl_ord_id FROM tolmach_order WHERE cl_ord_id = $1 \
                 UNION ALL SELECT orig_cl_ord_id FROM tolmach_cancel WHERE cl_ord_id = $1 LIMIT 1",
                &[&id],
            )
            .await
            .map_err(err)?;
        Ok(r.map(|r| r.get(0)))
    }

    async fn load_for_update(c: &impl GenericClient, id: &str) -> Result<OrderRecord, StoreError> {
        let r = c
            .query_one(&format!("SELECT {COLS} FROM tolmach_order WHERE cl_ord_id = $1 FOR UPDATE"), &[&id])
            .await
            .map_err(err)?;
        record(&r)
    }

    async fn save(c: &impl GenericClient, rec: &OrderRecord) -> Result<(), StoreError> {
        c.execute(
            "UPDATE tolmach_order SET status = $2, venue_order_id = $3, cum_qty = $4, avg_px = $5, text = $6, \
             updated_at = now() WHERE cl_ord_id = $1",
            &[&rec.order.cl_ord_id, &name(&rec.status), &rec.venue_order_id, &rec.cum_qty, &rec.avg_px, &rec.text],
        )
        .await
        .map_err(err)?;
        Ok(())
    }
}

#[async_trait]
impl OrderStore for PgOrderStore {
    async fn insert(&self, rec: &OrderRecord) -> Result<Inserted, StoreError> {
        let c = self.pool.get().await.map_err(err)?;
        let o = &rec.order;
        let n = c
            .execute(
                "INSERT INTO tolmach_order (cl_ord_id, owner, client_id, venue, symbol, side, qty, ord_type, price, tif, \
                 account, status, cum_qty) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) \
                 ON CONFLICT (owner, client_id) DO NOTHING",
                &[
                    &o.cl_ord_id,
                    &rec.owner,
                    &rec.client_id,
                    &o.venue.as_str(),
                    &o.symbol.as_str(),
                    &name(&o.side),
                    &o.qty,
                    &name(&o.ord_type),
                    &o.price,
                    &name(&o.tif),
                    &o.account,
                    &name(&rec.status),
                    &rec.cum_qty,
                ],
            )
            .await
            .map_err(err)?;
        if n == 1 {
            return Ok(Inserted::New);
        }
        let existing =
            self.by_client(&rec.owner, &rec.client_id).await?.ok_or_else(|| err("conflict without a row"))?;
        Ok(Inserted::Existing(Box::new(existing)))
    }

    async fn add_cancel(&self, cancel_id: &str, orig: &str) -> Result<(), StoreError> {
        let c = self.pool.get().await.map_err(err)?;
        c.execute(
            "INSERT INTO tolmach_cancel (cl_ord_id, orig_cl_ord_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            &[&cancel_id, &orig],
        )
        .await
        .map_err(err)?;
        Ok(())
    }

    async fn apply(&self, e: &Execution) -> Result<Option<Applied>, StoreError> {
        let mut c = self.pool.get().await.map_err(err)?;
        let tx = c.transaction().await.map_err(err)?;
        let mut id = Self::resolve(&tx, &e.cl_ord_id).await?;
        if id.is_none()
            && let Some(orig) = &e.orig_cl_ord_id
        {
            id = Self::resolve(&tx, orig).await?;
        }
        let Some(id) = id else { return Ok(None) };
        // The order's row lock orders appliers of one order: the check below cannot race.
        let mut rec = Self::load_for_update(&tx, &id).await?;
        if let Some(x) = exec_key(e) {
            let seen = tx
                .query_opt(
                    "SELECT 1 FROM tolmach_execution WHERE cl_ord_id = $1 AND payload->>'exec_id' = $2 LIMIT 1",
                    &[&id, &x],
                )
                .await
                .map_err(err)?;
            if seen.is_some() {
                tx.commit().await.map_err(err)?;
                return Ok(Some(Applied { record: rec, repeat: true }));
            }
        }
        if rec.apply(e) {
            Self::save(&tx, &rec).await?;
        }
        let payload = serde_json::to_value(e).map_err(err)?;
        tx.execute(
            "INSERT INTO tolmach_execution (cl_ord_id, status, payload) VALUES ($1, $2, $3)",
            &[&id, &name(&e.status), &payload],
        )
        .await
        .map_err(err)?;
        tx.commit().await.map_err(err)?;
        Ok(Some(Applied { record: rec, repeat: false }))
    }

    async fn mark(&self, id: &str, status: OrderStatus, text: Option<&str>) -> Result<Option<OrderRecord>, StoreError> {
        let mut c = self.pool.get().await.map_err(err)?;
        let tx = c.transaction().await.map_err(err)?;
        let Some(id) = Self::resolve(&tx, id).await? else { return Ok(None) };
        let mut rec = Self::load_for_update(&tx, &id).await?;
        if !rec.status.is_terminal() {
            rec.status = status;
            rec.text = text.map(str::to_string);
            Self::save(&tx, &rec).await?;
        }
        tx.commit().await.map_err(err)?;
        Ok(Some(rec))
    }

    async fn by_client(&self, owner: &str, client_id: &str) -> Result<Option<OrderRecord>, StoreError> {
        let c = self.pool.get().await.map_err(err)?;
        let r = c
            .query_opt(
                &format!("SELECT {COLS} FROM tolmach_order WHERE owner = $1 AND client_id = $2"),
                &[&owner, &client_id],
            )
            .await
            .map_err(err)?;
        r.as_ref().map(record).transpose()
    }

    async fn by_cl_ord_id(&self, id: &str) -> Result<Option<OrderRecord>, StoreError> {
        let c = self.pool.get().await.map_err(err)?;
        let Some(id) = Self::resolve(&c, id).await? else { return Ok(None) };
        let r = c
            .query_one(&format!("SELECT {COLS} FROM tolmach_order WHERE cl_ord_id = $1"), &[&id])
            .await
            .map_err(err)?;
        record(&r).map(Some)
    }

    async fn list(&self, owner: &str) -> Result<Vec<OrderRecord>, StoreError> {
        let c = self.pool.get().await.map_err(err)?;
        let rows = c
            .query(
                &format!("SELECT {COLS} FROM tolmach_order WHERE owner = $1 ORDER BY created_at, cl_ord_id"),
                &[&owner],
            )
            .await
            .map_err(err)?;
        rows.iter().map(record).collect()
    }

    async fn list_all(&self) -> Result<Vec<OrderRecord>, StoreError> {
        let c = self.pool.get().await.map_err(err)?;
        let rows = c
            .query(&format!("SELECT {COLS} FROM tolmach_order ORDER BY created_at, cl_ord_id"), &[])
            .await
            .map_err(err)?;
        rows.iter().map(record).collect()
    }

    async fn open(&self, venue: &str) -> Result<Vec<OrderRecord>, StoreError> {
        let c = self.pool.get().await.map_err(err)?;
        let rows = c
            .query(
                &format!(
                    "SELECT {COLS} FROM tolmach_order WHERE venue = $1 \
                     AND status IN ('pending_new', 'new', 'partially_filled', 'pending_cancel')"
                ),
                &[&venue],
            )
            .await
            .map_err(err)?;
        rows.iter().map(record).collect()
    }
}

/// Keeps `Decimal` in the public signature of this crate's dependencies honest.
#[doc(hidden)]
pub fn _decimal_is_numeric(_: Decimal) {}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs against `TOLMACH_TEST_PG_DSN` (e.g. a throwaway container); skipped without it.
    #[tokio::test]
    async fn postgres_store_conforms() {
        let Ok(dsn) = std::env::var("TOLMACH_TEST_PG_DSN") else {
            eprintln!("TOLMACH_TEST_PG_DSN not set: skipping the Postgres store test");
            return;
        };
        let store = PgOrderStore::connect(&dsn).await.expect("connect");
        // Two connects in a row must not trip over the schema.
        PgOrderStore::connect(&dsn).await.expect("second connect");
        let prefix =
            format!("t{}-", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos());
        tolmach_engine::store::conformance::run(&store, &prefix).await;
    }

    /// Runs against `TOLMACH_TEST_PG_TLS_DSN` (with `sslmode=require`) and the CA in
    /// `TOLMACH_TEST_PG_TLS_CA`; skipped without them.
    #[tokio::test]
    async fn postgres_store_over_tls() {
        let (Ok(dsn), Ok(ca)) = (std::env::var("TOLMACH_TEST_PG_TLS_DSN"), std::env::var("TOLMACH_TEST_PG_TLS_CA"))
        else {
            eprintln!("TOLMACH_TEST_PG_TLS_DSN/CA not set: skipping the TLS test");
            return;
        };
        let pem = std::fs::read(ca).unwrap();
        let store = PgOrderStore::connect_tls(&dsn, Some(&pem)).await.expect("TLS connect with the right CA");
        let prefix =
            format!("tls{}-", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos());
        tolmach_engine::store::conformance::run(&store, &prefix).await;
        // The web roots do not know a private CA: the handshake must fail.
        assert!(PgOrderStore::connect_tls(&dsn, None).await.is_err(), "unknown CA must be refused");
        // And a plain client must be refused by sslmode=require.
        assert!(PgOrderStore::connect(&dsn).await.is_err(), "no TLS with sslmode=require must fail");
    }

    /// A venue replays an execution report after a failover (same ExecID), and the new
    /// leader's router gets it again. Two routers share the store, as two replicas share the
    /// database: the client must get the fill once. Runs against `TOLMACH_TEST_PG_DSN`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replayed_fill_is_published_once() {
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::sync::{broadcast, mpsc, watch};
        use tolmach_engine::{OrderRouter, Placed, ReplicaRole, SessionStatus};
        use tolmach_model::order::{OrdType, OrderEvent, Side, TimeInForce};

        let Ok(dsn) = std::env::var("TOLMACH_TEST_PG_DSN") else {
            eprintln!("TOLMACH_TEST_PG_DSN not set: skipping the replayed fill test");
            return;
        };
        let store: Arc<dyn OrderStore> = Arc::new(PgOrderStore::connect(&dsn).await.expect("connect"));
        let owner = format!(
            "r{}-alice",
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        );
        let ready = SessionStatus {
            session: "test-oe".into(),
            venue: "test".into(),
            role: ReplicaRole::Leader,
            state: "ready".into(),
            leader: None,
            leader_address: None,
            last_error: None,
            next_in: 0,
            next_out: 0,
            ready_since: None,
            quotes: 0,
        };
        let mut routers = Vec::new();
        let mut events = Vec::new();
        let mut keep = Vec::new();
        for node in ["a", "b"] {
            let router = OrderRouter::new(store.clone(), node);
            let (tx, rx) = mpsc::channel(16);
            let (etx, _) = broadcast::channel(16);
            let (stx, srx) = watch::channel(ready.clone());
            router.attach("test", tx, etx.subscribe(), srx, None);
            keep.push((rx, stx));
            routers.push(router);
            events.push(etx);
        }
        let mut subs = [routers[0].subscribe(), routers[1].subscribe()];
        let order = NewOrder {
            venue: VenueId::new("test"),
            cl_ord_id: String::new(),
            symbol: Symbol::new("EUR/USD"),
            side: Side::Buy,
            qty: Decimal::new(1000, 0),
            ord_type: OrdType::Market,
            price: None,
            tif: TimeInForce::Ioc,
            account: None,
        };
        let Placed::Sent { cl_ord_id } = routers[0].place(&owner, "c1", order).await.unwrap() else { panic!() };
        let fill = Execution {
            venue: VenueId::new("test"),
            cl_ord_id: cl_ord_id.clone(),
            orig_cl_ord_id: None,
            order_id: Some("OID-1".into()),
            exec_id: Some("EXEC-7".into()),
            status: OrderStatus::Filled,
            symbol: None,
            side: None,
            last_qty: Some(Decimal::new(1000, 0)),
            last_px: Some(Decimal::new(11, 1)),
            cum_qty: Some(Decimal::new(1000, 0)),
            leaves_qty: Some(Decimal::ZERO),
            avg_px: Some(Decimal::new(11, 1)),
            text: None,
            transact_time: None,
            settl_date: None,
            trade_date: None,
        };
        // a's session delivers the fill; after the failover b's session gets the replay.
        events[0].send(OrderEvent::Execution(fill.clone())).unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        events[1].send(OrderEvent::Execution(fill)).unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut published = Vec::new();
        for rx in subs.iter_mut() {
            while let Ok(u) = rx.try_recv() {
                let v: serde_json::Value = serde_json::from_slice(&u.json).unwrap();
                if v["type"] == "execution" && u.owner == owner {
                    published.push(v["exec_id"].as_str().unwrap().to_string());
                }
            }
        }
        let rec = store.by_client(&owner, "c1").await.unwrap().unwrap();
        assert_eq!((rec.status, rec.cum_qty), (OrderStatus::Filled, Decimal::new(1000, 0)));
        assert_eq!(published, ["EXEC-7"], "the client got the same fill {} times", published.len());
    }
}
