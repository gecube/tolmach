# Changelog

## 0.5.0 — 2026-12-22

- **A replica that loses its lease stops taking orders at once.** When a leader term ended
  (the fence ran out, the lease went to another replica) the status still said leader and
  ready until the next acquire attempt returned, which with the API server unreachable lasts
  as long as the client's timeout. Meanwhile the router acked orders into the channel of a
  driver with no session, and if the replica stayed a standby they were never sent and never
  refused. The status now says follower as soon as the term ends, and commands left in the
  channel when a connection or a term ends are refused ("session not ready").
- **An order sent right after Logon is no longer skipped by the venue.** On a venue that keeps
  sequence numbers across Logons, when ours were ahead of what it expected (after every
  failover, or a reconnect that lost a message in flight) the venue answered our Logon and
  asked for a resend one message later. Without a settle window the session was ready at the
  venue's Logon, so an order or status request sent in between got a number inside our GapFill
  and the venue skipped it: acked, never booked, never rejected. Such a session now sends a
  TestRequest when it is logged on and becomes ready on the venue's next message (or after one
  heartbeat interval). Sessions that reset on Logon (LMAX, Binance, Deribit by default) are
  unchanged.
- **A replayed execution report reaches the client once.** A successor starts from the lease's
  `next_in_floor`, which lags by up to one renewal, and asks the venue for a resend; a venue
  that resends execution reports delivered again what the old leader had processed, and the
  router published each of them to the client a second time (the same fill twice, or a stale
  `new` after `filled`). The order store now recognises a report by its ExecID (except `0` and
  empty, used on status answers) and the router does not publish a repeat. Postgres checks it
  under the order's row lock and no longer stores the repeat in `tolmach_execution`.
- **A successor after the daily break no longer starts behind the venue.** At a break that
  restarts sequence numbers the leader reset its numbers and logged on at 1 even when the
  renewal writing the new epoch into the lease had not succeeded. If it then died, its
  successor read the old epoch, started at 1 as well and was refused "MsgSeqNum too low"; the
  0.2.4 recovery healed that only on venues that name the number they expect, and the
  successor asked for a resend of the whole new session. The leader now waits for the new
  epoch to be persisted before its first Logon in it.
- **A standby's relayed feed is live only when the leader's is.** The relay marked the feed
  live as soon as its WebSocket to the leader was up and ignored the leader's own status
  messages, so while the leader's venue session was down (backoff, a closed schedule) clients
  of the standby saw the feed live with quotes that did not move. The relay now mirrors the
  leader's status for the session.
- **Library.** Breaking for custom `OrderStore` implementations: `OrderStore::apply` returns
  `Option<Applied>` (`Applied { record, repeat }`) instead of `Option<OrderRecord>`, and must
  flag a report whose ExecID (`store::exec_key`) the order already has as a repeat without
  applying it. The conformance suite (`store::conformance`) checks it.

## 0.4.1 — 2026-12-22

- **A standby follows a new leader at once.** When the leader went away during a rollout, a
  standby could dial it once more (the lease still named it) and wait out the 10 s connect
  timeout before dialling the new leader, so its clients got no quotes for those 10 s. The dial
  now gives up as soon as the lease names another leader.
- **The connect timeout covers TLS and the WebSocket upgrade**, not only TCP: a peer that accepts
  the connection and never answers no longer holds a relay or a forwarded order forever.

## 0.4.0 — 2026-12-22

- **Metrics to alert on without reading logs.** `/metrics` gains:
  - `tolmach_session_scheduled`: 1 while the venue's schedule holds a session open, so an alert
    on a session that is not ready can skip the daily break and the weekend;
  - per session, counters of Logons accepted and refused, MsgSeqNum too low, session Rejects,
    gaps, sequence resets by the schedule and rejected subscriptions, and
    `tolmach_session_disconnects_total` with a `reason` (`schedule`, `logout`, `connection`, …);
  - per instrument, `tolmach_instrument_quotes_total` and
    `tolmach_instrument_last_quote_timestamp_seconds`, so one quiet instrument shows;
  - per client token, connections open, opened and closed;
  - `tolmach_build_info{version}`.

  Every family now has HELP and TYPE once and keeps its samples together. With more than one
  session the samples used to interleave, which strict parsers refuse. The README lists the
  metrics and example alerts.
- **Library.** Breaking: `AppState`'s `wire_latency` becomes `session_metrics`. `DriverHandle`
  carries the session's `counters` and `schedule`; new `Hub::instrument_stats`. The reason labels
  are `tolmach_engine::metrics::DISCONNECT_REASONS`.

## 0.3.1 — 2026-12-21

- **A reverted token edit is back in sync.** When a refused `tokens_file` edit was undone to
  exactly the tokens in force (a `git revert`, say), `tolmach_auth_in_sync` and `/v1/status`
  stayed at "out of sync" until the next real change. They now return to in sync.
- **`tolmach check` validates tokens**, `tokens_file` included, as `serve` would load them: a
  duplicate or empty name, a bad hash or an unreadable token file now fails the check instead
  of the start.

## 0.3.0 — 2026-12-21

- **Whose orders a token sees, set per token.** A token still places, cancels and lists only
  its own orders and hears only their updates. New `see_orders = ["owner", …]` or `["*"]` lets
  a token also read other owners' orders: `{"op":"orders"}` lists them, each with its `owner`,
  and their updates arrive as `{"type":"order_feed","owner":…,"venue":…,"update":…}`. Read only:
  cancelling stays with the owner. Every listed order now carries `owner`.
- **Tokens change without a restart.** New `auth.tokens_file` (`[[token]]` entries) and
  `auth.reload_seconds` (default 5). The gateway re-reads that file and every token `file` while
  it runs. A valid change applies without touching venue sessions. An invalid one is refused
  whole and the previous tokens stay. Connections whose token was removed or whose rights
  changed are closed with code 4001, and the others stay. New metrics:
  `tolmach_auth_reloads_total`, `tolmach_auth_reload_failures_total`, `tolmach_auth_in_sync`,
  `tolmach_ws_revoked_total`. `/v1/status` gains `auth.generation`, `auth.tokens` and
  `auth.in_sync`.
- **Execution reports for unknown orders are no longer silent.** They are counted
  (`tolmach_orders_unknown_executions_total`) and delivered to `see_orders = ["*"]` tokens as
  `unknown_execution` updates under the empty owner, and to nobody else.
- **Token names must be unique** (the name is the order owner). A config with two tokens of one
  name, or an empty name, is now refused.
- **Orders in doubt instead of stuck or wrongly final.**
  - An order the venue has not answered within `orders.ack_timeout_seconds` (default 10) is
    flagged: its owner gets an `in_doubt` update, `tolmach_orders_in_doubt_total` counts it,
    and the gateway asks the venue for its status.
  - The same happens to an unanswered cancel, and to a cancel refused because the venue does
    not know the order (CxlRejReason 1, now carried as `reason` and `order_unknown`).
  - A plugin can report the same with the new `OrderEvent::InDoubt`, for a venue's "order
    unknown" answer to a status request.
  - The order's state is never guessed, so a late fill still applies.
- **A final report ends the order even if it reports less filled.** Some venues send CumQty=0
  on the cancel or expiry that follows a partial fill. The order used to stay PartiallyFilled
  forever. The filled quantity still never goes down.
- **ClOrdIDs a venue accepts.** New `Venue::cl_ord_id_format` (`ClOrdIdFormat { max_len,
  uppercase }`, default 16 lower-case characters, as before). Down to 11 characters: 2 naming
  the replica and 9 of strictly increasing time, unique within a burst and good until 2038.
- **Execution reports:**
  - an ack's LastQty=0 and LastPx=0 read as no fill (`None`);
  - SettlDate (64) and TradeDate (75) are read into `Execution::settl_date` and `trade_date`,
    and shown in updates;
  - an OrdStatus the model has no state for is logged instead of dropped silently;
  - new `util::cancel_reject`, used by the Binance and LMAX plugins.
- API: `OrderStore::list_all`, `OrderRouter::all_orders`, `unknown_executions`, `in_doubt`,
  `set_ack_timeout` and `set_cl_ord_id_format`; `tolmach_server::auth::LiveAuth`;
  `ws::AppState::auth` is an `Arc<LiveAuth>`. `Execution` and `CancelReject` gained fields.

## 0.2.5 — 2026-12-19

- **Traces over OTLP.** `tolmach serve` exports a span per client operation (`ws place`,
  `ws cancel`, `ws subscribe`, ...) and per order a standby forwards to the leader, over OTLP
  HTTP/protobuf, when `OTEL_EXPORTER_OTLP_ENDPOINT` (or `..._TRACES_ENDPOINT`) is set. The
  standard `OTEL_*` variables apply; nothing is exported without an endpoint. Operations may
  carry the caller's W3C `traceparent`/`tracestate`, and a forwarded order carries it on to the
  leader. Feature `otlp`, on by default. New: `tolmach_server::telemetry`.

## 0.2.4 — 2026-12-18

- **A Logon refused for a MsgSeqNum too low heals itself.** When the venue's Logout (or
  Reject) answering our Logon says "MsgSeqNum too low, expecting N", the session takes N as
  its next outbound number, and the driver persists an out-ceiling above it before it logs on
  again. A cold start against a venue that keeps its numbers (no lease state, a lease from
  another epoch, or a CompID another client used) no longer loops on refused Logons. Never
  lowers `next_out`; not applied under `reset_on_logon`. New: `tolmach_session::expected_seq_num`.

## 0.2.3 — 2026-12-17

- **Deribit** venue plugin (`tolmach-venue-deribit`, feature `deribit`, registered in the
  gateway): market data over FIX 4.4 from `fix-test.deribit.com` and `fix.deribit.com`. Logon
  signed with the API key's Client ID and secret; full refreshes of 1, 10 or 20 levels, or the
  whole book incrementally (option `incremental`). No order entry yet.

## 0.2.2 — 2026-12-17

- **Live page: what is stale and what is only quiet.** A row turns grey when no feed of its
  venue is live, or the page lost the gateway (or `tolmach view` lost its upstream): those
  prices may be out of date. A new `age` column shows the time since the last update, which
  alone marks nothing, since a book-ticker feed is silent while the top of book holds (up to
  46 s between updates on a Binance testnet pair). Bid and ask both show ▲/▼ for the direction
  of their last change; a price the venue marks not tradable is shown in italics.

## 0.2.1 — 2026-12-17

- **`tolmach view`**: a read-only web client of a running gateway. It subscribes with a token,
  keeps the latest quote per instrument and status per feed, and serves the live page to
  browsers (snapshot, then every update; a slow browser skips to the latest). The token stays
  on the view's side and no operation is forwarded. The page shows the upstream connection as
  the feed `upstream`; the view reconnects with backoff (0.5 s doubling to 30 s).

## 0.2.0 — 2026-12-17

- **Book levels in quotes.** `Quote` carries `bids` and `asks` (best first) when a venue sends
  depth; `Level` gains `min_size` (MinQty, 110), `quote_ref` (QuoteEntryID, 299) and a per-level
  `tradable` (QuoteCondition `B`). The WebSocket protocol adds `bids`/`asks` arrays; the flat
  `bid`/`ask` fields stay. Relays between replicas carry the levels unchanged.
- The `subscribed` reply echoes the subscribe's `req_id`, so a client can match the reply to
  its request (all-or-none subscriptions on the client side).
- Breaking: `Level` is no longer `Copy`; `util::quote_from_book` takes the depth to publish.
- Also in this release (after 0.1.0's tag): TLS listener and TLS between replicas, sessions that
  can be configured but disabled.

## 0.1.0 — 2026-12-17

First release. Early: the architecture is settled and tested against live venues; APIs will
still change.

- **Codec** (`tolmach-fix`): zero-copy messages, streaming framer with resync, length-prefixed
  data fields, tolerant of venue dialects (zero-padded BodyLength, any timestamp precision).
- **Session** (`tolmach-session`): sans-IO FIX session — logon/logout, heartbeats, test
  requests, gap detection and fill, resend answered with GapFill, a ready gate and settle
  window for application messages, out-ceiling for safe failover; trading schedules with
  daily breaks and silent sequence resets, DST-aware.
- **Model** (`tolmach-model`): quotes, L2 books, orders, executions, an order tracker.
- **Venues**: Binance Spot (Ed25519 logon, book ticker and depth, orders, REST reconciliation,
  per-replica SenderCompIDs) and LMAX Global (17 major pairs built in, orders, status
  requests). The plugin contract (`tolmach-venue`) lets private venues live out of tree.
- **Runtime** (`tolmach-engine`): session drivers with reconnect and schedules, a quote hub
  with per-client conflation, leases with fencing and sequence watermarks, order routing with
  idempotency, forwarding and reconciliation, latency histograms.
- **Kubernetes** (`tolmach-coord-k8s`): leader election on Leases, state in annotations.
- **Orders in Postgres** (`tolmach-store-pg`): survive failover, optional TLS.
- **Gateway** (`tolmach-server`, binary `tolmach`): WebSocket quotes and orders for many
  clients, bearer tokens with entitlements, relays between replicas, hot-hot market data
  where venues allow it, `/metrics`, a CLI (`serve`, `check`, `watch`, `order`, `token`).
