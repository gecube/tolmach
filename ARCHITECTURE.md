# Architecture

```text
                 ┌────────────── tolmach-server (binary `tolmach`) ───────────────┐
 WebSocket  ◀────┤  ws: subscribe/unsubscribe, snapshot+stream, conflation        │
 clients         │  relay: standby replicas re-serve the leader's feed            │
                 │  /healthz /readyz /metrics /v1/status /v1/quotes               │
                 └───────────────┬───────────────────────────────┬────────────────┘
                                 │ Hub (one topic per venue:symbol)
                 ┌───────────────┴──────── tolmach-engine ───────┴────────────────┐
                 │ SessionDriver ×N: lease → schedule → connect → logon → run     │
                 │ Coordinator: LocalCoordinator | MemoryCluster | K8sLeases      │
                 └───────┬───────────────────────────────┬────────────────────────┘
                         │ bytes, ticks, commands        │ Message / OutMsg
      ┌──────────────────┴─────────┐      ┌──────────────┴───────────────────────┐
      │ tolmach-session (sans-IO)  │◀────▶│ venue plugins (tolmach-venue trait)   │
      │ Session, Schedule          │hooks │ SessionParts, MarketDataAdapter,      │
      └──────────────┬─────────────┘      │ OrderAdapter → tolmach-model types    │
                     │                    └───────────────────────────────────────┘
      ┌──────────────┴─────────────┐
      │ tolmach-fix: Decoder,      │
      │ Message, OutMsg, encode    │
      └────────────────────────────┘
```

Rule of thumb: nothing above `tolmach-venue` knows a FIX dialect, nothing below it knows the
platform.

## Codec (`tolmach-fix`)

* `Decoder` frames a byte stream. It accepts zero-padded BodyLength, verifies BodyLength
  against the CheckSum position and the CheckSum itself, and resynchronises on the next
  `8=FIX` after garbage or a bad message. Length-prefixed data fields (95/96, 93/89, …) are
  read by length, so they may contain SOH.
* `Message` is one `Bytes` buffer plus field offsets: cloning and fan-out are free, and the
  raw bytes are always available for logging. `Display` masks credential tags.
* `Message::groups(count_tag, delimiter)` splits repeating groups that sit at the end of a
  message (market data, executions). Nested groups are left to the adapter.
* `OutMsg` is what plugins build; the session adds the standard header.

## Session (`tolmach-session`)

`Session` is a pure state machine. Inputs: `on_connected`, `on_message`, `on_tick`,
`send_app`, `logout`, `on_disconnected`, each with the current time. Outputs: bytes to send,
application messages to deliver, events, and "disconnect". The driver owns the socket and
the clock. Consequences:

* every behaviour is a unit test, including replays of real incidents;
* the same session runs over TCP, TLS, a test harness or a simulator.

Behaviour worth knowing:

* **Ready gate.** Application messages queue until the session is *ready*: logged on, no
  inbound gap outstanding, and the peer has spoken since Logon (or a configurable settle
  window passed). A venue that expects a lower MsgSeqNum from us asks for a resend right
  after its Logon; anything we sent before answering would fall inside our own GapFill and
  be silently ignored by the venue. With the gate, subscriptions and orders go out after the
  GapFill. Without a settle window, a session that keeps its numbers across Logons sends a
  TestRequest as soon as it is logged on, so the peer speaks within one round trip (its
  ResendRequest, or the Heartbeat answering the TestRequest); a peer that stays silent makes
  it ready after one heartbeat interval. Sessions that reset on Logon have no such resend
  and are ready at the peer's Logon.
* **Resend policy.** Answers ResendRequest with one SequenceReset-GapFill for the whole
  range; application messages are never replayed (a stale order must not reach a venue
  twice). If the range covered application messages, the session reports them in
  `PeerResendRequest { lost_app_seqs }`; the driver re-issues market data subscriptions.
* **Gap policy.** `RequestResend` (standard: hold later messages, ask, drain in order) or
  `Accept` (venues without resend support: jump and carry on).
* **Out-ceiling.** The driver may cap outbound MsgSeqNum; messages at the cap wait until it
  is raised. This is what makes watermark-based failover safe (below).
* **A Logon refused for a MsgSeqNum too low.** When the venue answers our Logon with a Logout
  (or a Reject) whose text names the number it expects ("MsgSeqNum too low, expecting 4321
  but received 1"), the session takes that number as `next_out`, so the next Logon goes out
  at it. It never lowers `next_out`, and does nothing under `reset_on_logon`. This heals a
  cold start (no lease state, or a lease from another epoch) and a CompID another client used
  in between; `next_in` stays where it was and the venue gap-fills it.

### Schedules and silent resets

`Schedule` knows a venue's weekly window, daily breaks (in the venue's time zone, DST-aware)
and whether sequence numbers restart after a break. `Schedule::epoch(t)` is the start of the
FIX session that `t` belongs to. The driver stores the epoch with the sequence numbers and
resets to 1 when it changes.

Some venues restart their sequence numbers at the daily break without sending
ResetSeqNumFlag. A client whose schedule lacks the break keeps its old `next_in`, and every
Logon after the break fails with "MsgSeqNum too low" — indefinitely, since nothing ever
moves the epoch. Model the break and the reset happens on time.

## Venue plugins (`tolmach-venue`)

A plugin implements `Venue`:

* `session(settings) -> SessionParts`: `SessionConfig` (begin string, reset/gap policy,
  settle window, precision), `SessionHooks` (header fields, logon decoration, admin message
  inspection), `Schedule`, `Capabilities` (concurrent sessions allowed? resend supported?);
* `market_data(settings) -> MarketDataAdapter`: canonical symbols to MarketDataRequest,
  W/X/Y to `MdEvent`;
* `orders(settings) -> OrderAdapter`: `NewOrder`/`CancelOrder` to FIX, ExecutionReport and
  CancelReject to `OrderEvent`.

Credentials reach plugins as `Secret`s loaded from files or environment variables; `Debug`
never prints them. Plugins can live outside this repository: a plugin for a venue whose
specification is under NDA belongs in a private crate that depends on tolmach.

## Gateway runtime (`tolmach-engine`)

`SessionDriver` runs one session forever:

1. **Standby** until the coordinator grants the lease (followers learn the leader's address).
2. **Leader term**: restore sequence numbers from the lease state if the epoch matches,
   persist a ceiling before sending anything, start the renew loop.
3. Wait while the venue is closed; reset numbers when the epoch moves, and log on in the new
   FIX session only once the lease carries its epoch (a successor reading the old epoch would
   start at 1 behind the venue); connect (Nagle off,
   rustls with post-quantum key exchange); log on; subscribe (queued behind the ready gate).
4. Run: decode → session → adapter → hub. Tick every 100 ms for timers and housekeeping.
5. On disconnect: back off exponentially. If not ready for too long while the venue is open,
   hand the lease over — the other replica may have the working network path. Before the
   next Logon, persist a ceiling above `next_out` if a refused Logon moved it past the old one
   (the Logon itself is not held by the out-ceiling).

### Replicas per session: lease or independent

Every session runs in one of two modes (`ha` in its configuration):

* `lease`: one replica holds the session, the other stands by and relays quotes. Required for
  order sessions and for venues that allow one logon per CompID (LMAX, most FX venues).
* `independent`: every replica keeps its own session, each publishes to its own clients;
  nothing to take over, so no gap. Only for market data on venues that allow concurrent
  sessions (Binance, with a per-replica SenderCompID). `auto` picks this whenever allowed.

### Coordination and fencing

`Coordinator` grants a lease per session. `K8sLeases` implements it on
`coordination.k8s.io/v1` Leases with client-go semantics: expiry judged on the observer's
clock (no clock-skew assumptions), every write a compare-and-swap on `resourceVersion`.

* The renew loop renews every 2 s (lease 10 s). It refuses to renew if the session loop has
  not made progress for 5 s: a hung leader lets its lease lapse.
* The leader keeps a local deadline: lease start + duration − margin. Every write to the venue
  checks it. If renewals fail and the deadline is near, the leader steps down and sends
  Logout while the lease is still its own.
* A standby takes over only after seeing the Lease unchanged for the full duration, which is
  always later than the old leader's deadline.

### Sequence numbers as watermarks

Persisting exact sequence numbers would mean a write per message. Instead the lease carries:

* `next_in_floor`, which may lag. Expecting a lower number than the venue sends is harmless:
  we ask for a resend and the venue gap-fills, or replays (PossDup) what the old leader already
  processed. A replayed execution report has an ExecID the order already has: the store
  applies it once and the router does not publish it again.
* `next_out_ceiling`, which leads. The leader persists `next_out + block` before it may send
  beyond the previous ceiling (the session's out-ceiling enforces it). A successor starts at
  the ceiling; the venue sees a higher number than it expected, asks us for a resend, and we
  gap-fill.

So a lease write every couple of seconds is enough, and quote sessions need no database.

### What does need a database

Orders. Idempotent placement across failover (a client's request id → our ClOrdID → venue
state), and reconciliation after a GapFill covered orders, need durable order state. The
`OrderTracker` in `tolmach-model` is the in-memory core; a durable store (Postgres) wraps it.

## Orders (`OrderRouter`)

* The router issues ClOrdIDs: 16 characters of `[0-9a-z]` from milliseconds and a counter.
* `(owner, client_id)` is the idempotency key; a repeat returns the existing order.
* An order is handed to a venue session only if this replica is that session's ready leader.
  A command never waits in a queue: a queued order could reach the venue minutes later, after
  a failover, which is worse than a clear refusal. When a leader term ends the replica says it
  is a follower at once (not after its next acquire attempt, which may wait for the
  coordinator's timeout), and commands still in the driver's channel when a connection or a
  term ends are refused ("session not ready").
* Executions, cancel rejects and venue rejects are matched back by ClOrdID (or OrigClOrdID for
  cancels) and published to the owner only.
* State lives in an `OrderStore`: `MemoryOrderStore` for one process, `PgOrderStore`
  (`tolmach-store-pg`) when orders must survive restarts and failovers. The store enforces
  `(owner, client_id)` uniqueness itself, so racing replicas cannot both place a request.
  Execution reports are applied monotonically (filled quantity never goes down, a final state
  stays final) and every report is kept in `tolmach_execution` for audit. A report with an
  ExecID the order already has (a venue's replay after a failover) is a repeat
  (`Applied::repeat`): not applied, not stored and not published again. ExecID 0 and empty,
  which venues use on status answers, are never repeats.
* A standby replica forwards order requests to the leader of the venue's order session
  (`WsForwarder`): one WebSocket per order session, authenticated with the relay token, which
  must be `internal` (it may act `on_behalf_of` an owner and receive the order feed). The
  leader feeds back only updates it produced itself, per venue, so two replicas leading
  different sessions cannot loop updates between them.
* Reconciliation: when a replica becomes the ready leader of an order session, it sends an
  OrderStatusRequest for every open order in the store. This matters: the LMAX demo cancels open
  orders when a session logs out, so after a handover the store said "new" while the venue had
  cancelled — the status request corrected it. Venues without OrderStatusRequest over FIX
  provide a `Reconciler` instead: Binance queries its signed REST endpoint (`rest_url`).

## TLS

The listener serves HTTPS/WSS with a certificate it re-reads when the files change (cert-manager
rotation needs no restart). Replicas reach each other by pod IP, which no certificate names, so
they verify the certificate against `peer_name` — the Service name the certificate is issued
for — and trust `ca_file`. Plain HTTP is not served when TLS is on.

## Authentication

Bearer tokens, compared by SHA-256; the config holds hashes or paths to Secret files. Each token
carries instrument patterns (`*`, `venue:*`, `venue:SYMBOL`, `*:SYMBOL`), the venues it may
trade on, and whether it is `internal` (replica-to-replica only). Browsers present the token as a WebSocket subprotocol (`bearer.<token>`) next to
`tolmach.v1`, which the server selects. Standby replicas use `server.relay_token_file` when they
relay from the leader.

## Fan-out (`Hub` and the WebSocket front)

* One topic per `venue:symbol`: latest update + `tokio::sync::broadcast`. Publishing is
  O(1); the JSON is produced once per update and shared by reference.
* A client subscription first gets the latest value, then the stream.
* A client that lags beyond the channel capacity gets `Lagged`, skips to the latest value
  for that instrument and carries on (counted in `tolmach_ws_conflated_total`).
* The client task writes every update that is already waiting and flushes once per burst:
  one syscall per burst under load, immediate flush when idle.
* Standby replicas subscribe to the leader like any client and republish, keeping the
  leader's decode timestamp so clients measure the real path. A standby's feed is live when
  the leader's own feed is (it mirrors the leader's status messages), not merely when its
  WebSocket to the leader is up.

## Testing

* Codec, session, schedule: unit tests, including replays of production incidents with
  neutral identifiers.
* Plugins: captures from the live test venues (Binance testnet, LMAX demo) and the documented
  Binance logon signature, byte for byte.
* Engine: drivers against a scripted FIX acceptor over TCP — single replica, crash failover,
  and a leader partitioned from the coordinator (it must log out before the standby logs on).
* Gateway: live runs against the venues; failover in a local kind cluster (SIGSTOP, SIGTERM);
  a fan-out benchmark with real WebSocket clients.

## Roadmap

* Cancel-on-disconnect policy per venue made explicit in configuration.
* Make-before-break reconnect on venue maintenance notices.
* Short-lived signed tokens (JWT/PASETO) next to static tokens; mTLS.
* gRPC/Connect API next to WebSocket.
* More venues.
