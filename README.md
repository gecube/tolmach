# tolmach

FIX connectivity for trading platforms, in Rust.

*Tolmach* (Russian *толмач*) is an interpreter. tolmach speaks each venue's FIX dialect
on one side and a single, venue-neutral model on the other: quotes, books, orders,
executions. It is a set of building blocks and a ready gateway made from them.

> **Status: early (0.2).** The architecture is settled and tested against live venues; APIs
> will still change.

```sh
cargo add tolmach                          # the building blocks
docker run ghcr.io/gecube/tolmach:0.3.0    # the gateway (linux/amd64, linux/arm64)
```

## What is inside

| Crate | What it gives you |
|---|---|
| `tolmach` | One dependency for the building blocks below (re-exports; features `lmax`, `binance`, `deribit`). |
| `tolmach-fix` | FIX tag=value codec. Zero-copy messages, streaming framer with resync, length-prefixed data fields. Tolerant where venues differ (zero-padded BodyLength, any SendingTime precision), strict where it matters (BodyLength and CheckSum). |
| `tolmach-session` | The FIX session layer as a **sans-IO state machine**: logon/logout, heartbeats, test requests, gap detection, ResendRequest/GapFill, sequence resets, trading schedules with daily breaks. No sockets, no clock: every venue quirk and every production incident becomes a deterministic unit test. |
| `tolmach-model` | Venue-neutral types: `Quote`, an L2 `Book`, `NewOrder`/`Execution`, an `OrderTracker`. |
| `tolmach-venue` | The plugin contract: a venue supplies session parts (config, hooks, schedule) and adapters for market data and order entry. |
| `tolmach-venue-binance`, `tolmach-venue-lmax`, `tolmach-venue-deribit` | Venue plugins. Your own venue is a crate implementing `Venue`, in or out of this tree. |
| `tolmach-engine` | Runtime: session drivers with reconnect and schedules, a quote fan-out hub, replica coordination with fencing. |
| `tolmach-coord-k8s` | Leader election on Kubernetes Leases; session state rides along, so quotes need no database. |
| `tolmach-store-pg` | Postgres order store: orders survive failover, idempotency enforced by the database. |
| `tolmach-server` | The `tolmach` gateway: FIX sessions in, normalised quotes out over WebSocket to many clients. |

## Quick start

```sh
cargo install tolmach-server                    # or: cargo build --release -p tolmach-server
cp examples/tolmach.example.toml tolmach.toml   # fill in your venue accounts
tolmach check -c tolmach.toml  # parse, load credentials, build sessions
tolmach serve -c tolmach.toml
```

Then open <http://localhost:8080/> for a live quote table, or from a terminal:

```sh
tolmach watch ws://localhost:8080/ws            # every quote, with latency
tolmach watch ws://localhost:8080/ws --seconds 30 --quiet   # latency summary
```

The page above is served by the gateway itself and needs `auth.mode = "none"`. To show a
gateway that uses tokens, run a read-only view in front of it: it subscribes with its own
token, keeps the latest quote per instrument and serves the same page, so browsers never see
the token and cannot send anything upstream. Its feed bar adds `upstream`, live or down.

```sh
tolmach view wss://gateway:8080/ws --token-file view.token --ca-file ca.crt --listen 0.0.0.0:8081
```

The bundled venues have free test environments: the
[Binance Spot testnet](https://testnet.binance.vision/) (register an Ed25519 public key), the
LMAX Global demo (ask LMAX to enable FIX on a demo account) and the
[Deribit testnet](https://test.deribit.com/) (an API key; market data only in tolmach).

## WebSocket protocol

```jsonc
// client → server
{"op":"subscribe","keys":["lmax:EUR/USD","binance:BTC/USDT"]}   // "*": everything the token may see
{"op":"unsubscribe","keys":["binance:BTC/USDT"]}
{"op":"list"}
{"op":"ping","id":1}
{"op":"place","client_id":"c1","venue":"binance","symbol":"BTC/USDT","side":"buy",
 "qty":"0.001","type":"limit","price":"30000","tif":"gtc"}
{"op":"cancel","client_id":"c1"}
{"op":"orders"}                                                 // own orders, plus those see_orders grants

// server → client: the latest quote at once, then every update as it is decoded
{"type":"quote","venue":"lmax","symbol":"EUR/USD","bid":"1.06767","bid_size":"150",
 "ask":"1.06772","ask_size":"300","tradable":true,
 "venue_time":"2026-12-17T04:34:33.957000Z","recv_time":"2026-12-17T04:34:34.686120Z","seq":42}
{"type":"status","feed":{"session":"lmax-md","venue":"lmax","state":"live","role":"leader"}}
{"type":"ack","op":"place","client_id":"c1","cl_ord_id":"00000w7wnga8cdmo","duplicate":false}
{"type":"execution","client_id":"c1","status":"filled","symbol":"BTC/USDT","last_px":"45095",
 "avg_px":"45095","cum_qty":"0.0003","order_id":"5345599",...}
// another owner's order, to a token whose see_orders allows it
{"type":"order_feed","owner":"uat","venue":"binance","update":{"type":"execution",...}}
```

No polling and no batching timer: an update is pushed the moment it is decoded. Each update
is serialised once and the same bytes go to every subscriber. A client that cannot keep up
skips to the newest quote per instrument instead of slowing anyone else down.

Any operation may carry the caller's W3C trace context as optional `"traceparent"` (and
`"tracestate"`) fields; the gateway's span of that operation then continues the caller's trace.

## Traces

`tolmach serve` exports a span per client operation (`ws place`, `ws cancel`, `ws subscribe`,
...; not `ping`) over OTLP when an endpoint is set, and a `forward place` span when a standby
sends an order on to the leader (the leader's span joins the same trace). The standard
variables apply:

| variable | |
|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | collector base URL, HTTP/protobuf, e.g. `http://otel-collector:4318` (gRPC is not supported) |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | full traces URL, instead of the base |
| `OTEL_SERVICE_NAME` | default `tolmach` |
| `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_TRACES_SAMPLER` | as in other SDKs |
| `OTEL_SDK_DISABLED=true`, `OTEL_TRACES_EXPORTER=none` | export off |

Without an endpoint nothing is exported. Quotes themselves are not traced: they are counted in
`/metrics`. Build without the default `otlp` feature to leave the OpenTelemetry crates out.

## Tokens and entitlements

```toml
[auth]
mode = "tokens"            # "none": anyone reads everything, nobody trades

[[auth.token]]
name = "desk"              # also the order owner
sha256 = "9f2c…"           # from `tolmach token new`; or file = "/var/run/secrets/…"
allow = ["lmax:*", "binance:BTC/USDT"]
orders = ["binance"]       # venues this token may trade on
see_orders = []            # other owners whose orders it may read; "*" = all
```

Clients send `Authorization: Bearer <token>`; browsers, which cannot set headers on a
WebSocket, offer the subprotocols `tolmach.v1, bearer.<token>`. Only hashes live in the
config. Subscriptions outside a token's `allow` list come back as `denied`.

**Whose orders a token sees.** A token's name is the owner of the orders it places, so names
must be unique. A token places, cancels, lists and hears about its own orders only: two
clients on one venue login (say, two environments of one application) never see each other's
orders. `see_orders` grants reading more, never acting:

```toml
[[auth.token]]
name = "ops"
sha256 = "…"
see_orders = ["*"]         # every owner's orders, and executions that match no order
```

`{"op":"orders"}` then lists those owners' orders too, each with its `owner`, and their
updates arrive as `{"type":"order_feed","owner":…,"venue":…,"update":{…}}`. An execution report
for a ClOrdID the gateway does not know (an order placed before it took the session over) goes
to `*` tokens only, as an update of type `unknown_execution` with the empty owner, and is
counted in `tolmach_orders_unknown_executions_total`.

**Changing tokens without a restart.** Tokens may also live in their own file:

```toml
[auth]
mode = "tokens"
tokens_file = "/etc/tolmach/tokens/tokens.toml"   # [[token]] entries, same fields
reload_seconds = 5                                 # default
```

The gateway re-reads that file, and every token `file`, while it runs. A valid change applies
within `reload_seconds`, without restarting anything and without touching a venue session. A
change that does not parse or validate is refused whole: the previous tokens stay in force,
`tolmach_auth_reload_failures_total` counts it and `tolmach_auth_in_sync` drops to 0 until the
file is fixed. Connections whose token was removed, or whose rights changed, are closed with
WebSocket code 4001; the client reconnects and gets the new rights (or a 401). Connections whose
token is unchanged stay. `/v1/status` shows the reload `generation`. In Kubernetes, mount the
file from a ConfigMap as a directory (not `subPath`, which never updates), and give that
ConfigMap a fixed name, so editing it does not roll the pods.

## TLS

```toml
[server.tls]
cert_file = "/var/run/secrets/tolmach-tls/tls.crt"   # re-read on change (cert-manager rotation)
key_file  = "/var/run/secrets/tolmach-tls/tls.key"
ca_file   = "/var/run/secrets/tolmach-tls/ca.crt"    # replicas trust each other by it
peer_name = "tolmach.<namespace>.svc"                 # replicas dial pod IPs, verify this name
```

With TLS the gateway serves HTTPS and WSS only; standbys relay and forward over TLS too. The
CLI takes `--ca-file` for a private CA: `tolmach watch wss://… --ca-file ca.crt`.

## Orders

The gateway issues ClOrdIDs (16 characters, fit for every bundled venue), so clients sharing a
venue session never collide. `client_id` is the client's idempotency key: placing the same one
twice returns the existing order instead of sending a second. Executions go only to the token
that placed the order, and to tokens whose `see_orders` names its owner.

```sh
tolmach order --token-file desk.token place --client-id c1 --venue binance \
  --symbol BTC/USDT --side buy --qty 0.001 --type limit --price 30000
tolmach order --token-file desk.token cancel --client-id c1
tolmach order --token-file desk.token list
```

An order the venue does not answer within `orders.ack_timeout_seconds` (default 10), an
unanswered cancel, or an order the venue says it does not know, is **in doubt**: its owner gets
`{"type":"in_doubt","client_id":…,"cl_ord_id":…,"status":…,"text":…}`, the gateway asks the
venue for the order's status, and `tolmach_orders_in_doubt_total` counts it. The state is left
as it was rather than guessed, so a fill that arrives late still applies. A person or the
client decides what an order in doubt means.

With two replicas, a client may send orders to either one: the replica that leads the venue's
order session places them, the other forwards them there and relays the executions back. With
`orders.store = "postgres"` orders survive a failover, and the new leader reconciles: it asks
the venue for the status of every open order (where the venue supports OrderStatusRequest).

Tested live: limit, cancel and market fill on the Binance Spot testnet; limit, venue reject
(`OUTSIDE_ALLOWED_PRICE_RANGE`) and cancel on the LMAX demo; and in a kind cluster, orders
placed through the standby, the leader stopped, the Binance order cancelled by the new leader
from Postgres, and the LMAX order reconciled — LMAX had cancelled it on the old session's
Logout, and the new leader learnt that from the venue.

## Venue quirks handled

| Venue | Quirk | Where |
|---|---|---|
| Binance | Logon signed with Ed25519 over `A|Sender|Target|Seq|SendingTime`; API key in 553; MessageHandling (25035) required | `BinanceHooks` |
| Binance | ResendRequest not supported: gaps are accepted, the next book update supersedes | `GapPolicy::Accept` |
| Binance | Zero-padded BodyLength (`9=0000113`), microsecond timestamps, custom tags | codec, adapter |
| Binance | News (35=B) announces maintenance: reconnect before being cut off | `SessionHooks::inspect` |
| Binance | SenderCompID `^[a-zA-Z0-9-_]{1,8}$`, unique across the account's sessions, blocked for 2×HeartBtInt after an unclean end: `auto` ids per replica and session | `sender_comp_id` |
| Binance | No AvgPx on executions: computed from CumQuoteQty (25017) | `BinanceOrders` |
| Binance | No OrderStatusRequest over FIX: open orders reconciled through signed REST `GET /api/v3/order` (option `rest_url`) | `BinanceRest` |
| LMAX | 553/554 logon, ResetSeqNumFlag=Y on every logon | `LmaxHooks` |
| LMAX | Numeric instruments (SecurityID + SecurityIDSource 8); the 17 majors built in; quantities in contracts; no SecurityListRequest | adapter |
| LMAX | Limit prices far from the market are refused (`OUTSIDE_ALLOWED_PRICE_RANGE`) | passed through as `rejected` |
| LMAX | Open orders are cancelled when the session logs out (demo); OrderStatusRequest refuses OrderID (37); its answer carries LMAX's ClOrdID in 11 and ours in 41 | reconciliation, `status_request` |
| Deribit | Logon signed: RawData (96) `<ms timestamp>.<base64 nonce>` with a strictly increasing timestamp, Password (554) `base64(sha256(RawData ++ client_secret))`, Client ID in 553; TargetCompID `DERIBITSERVER` | `DeribitHooks` |
| Deribit | Only two subscriptions: full refreshes of 1, 10 or 20 levels, or incremental over the whole book (option `incremental`); instrument names as Deribit's own (`BTC-PERPETUAL`), spot `BTC/USDC` as `BTC_USDC` | adapter |
| Deribit | MDEntryDate (272) is a full UTCTimestamp, not a date | adapter |
| any | Venue restarts sequence numbers at a daily break **without** ResetSeqNumFlag | `Schedule::resetting_at_break` |
| any | Venue asks for a resend right after Logon; messages sent before the answer are swallowed by our own GapFill | settle window + `PeerResendRequest` re-subscribe |

## High availability without a database

Run two replicas. Per FIX session, replicas elect one leader through a Kubernetes Lease
(only one may log on: venues allow one session per CompID pair). The standby relays the
leader's quotes, so clients may connect to either replica.

* **Hang or crash** of the leader: it stops renewing; the standby takes over when the lease
  expires (10 s by default) and logs on in well under a second.
* **Planned handover** (rolling update, SIGTERM): the leader logs out and releases the lease;
  the standby is live within about 1.5 s.
* **Fencing**: a leader that cannot renew steps down and says Logout *before* its lease runs
  out, and never writes to the venue after its own deadline. No split brain.
* **Sequence numbers** survive a failover as *watermarks* stored with the lease — a lagging
  `next_in` floor and a leading `next_out` ceiling — so the lease is written every few
  seconds, not on every message. Details in [ARCHITECTURE.md](ARCHITECTURE.md).
* **Orders** live in Postgres when configured (TLS with CA verification supported); replicas
  forward order requests to the leader of the venue's order session over an internal,
  token-authenticated WebSocket.
* **Hot-hot market data** where the venue allows concurrent sessions (Binance): every replica
  keeps its own session (`ha = "auto"` picks it), so losing a replica costs no gap at all.

Metrics at `/metrics` include `tolmach_wire_latency_seconds` (venue time to decode, per
session) and `tolmach_fanout_latency_seconds` (decode to WebSocket write) histograms.

Manifests: [`deploy/kubernetes`](deploy/kubernetes) (with a throwaway Postgres for demos;
use an operator such as CloudNativePG in production).

## Performance

Fan-out benchmark, one laptop running the server *and* all clients (14 cores, release build,
real WebSocket connections): `cargo run --release -p tolmach-server --example fanout_bench`.

| clients | quotes/s | messages/s to clients | delivered | p50 | p99 |
|---|---|---|---|---|---|
| 100 | 5,000 | 500 k | 100 % | 0.85 ms | 6 ms |
| 1,000 | 200 | 200 k | 100 % | 9.7 ms | 48 ms |
| 1,000 | 2,000 | 2 M | 100 % | ~20 ms | ~90 ms |
| 5,000 | 100 | 500 k | 100 % | 35 ms | 105 ms |

## Writing a venue plugin

```rust
use tolmach_venue::*;

struct MyVenue;

impl Venue for MyVenue {
    fn id(&self) -> &'static str { "myvenue" }

    fn session(&self, s: &SessionSettings) -> Result<SessionParts, VenueError> {
        let mut config = SessionConfig::new("FIX.4.4", &s.sender_comp_id, &s.target_comp_id);
        config.reset_on_logon = true;                     // data quirks
        Ok(SessionParts {
            config,
            hooks: std::sync::Arc::new(MyHooks),          // code quirks: header, logon auth
            schedule: Schedule::fx_week(),                // trading hours, resets
            capabilities: Capabilities { concurrent_sessions: false, resend: true },
        })
    }

    fn market_data(&self, s: &SessionSettings) -> Result<Box<dyn MarketDataAdapter>, VenueError> {
        todo!("symbols in, MarketDataRequest out; W/X/Y in, MdEvent out")
    }
}
```

Plugins can live outside this repository. A gateway build with your own venues is one line:

```rust
fn main() -> anyhow::Result<()> {
    tolmach_server::cli::main(|registry| {
        registry.register(std::sync::Arc::new(MyVenue));
    })
}
```

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
