# hermit

A real-time indexer for bridge transactions on Solana. It decodes bridge
activity straight from Solana data, in both directions (sends out of Solana,
redeems and solver fills into it). Each transfer is persisted from on-chain
data alone, enriched afterwards with its counterpart leg and final status from
watched EVM logs, falling back to protocol APIs, and streamed live to clients
over WebSocket.

The product is moving from a Wormhole transfer indexer to a protocol-agnostic
core with one adapter per bridge protocol. The Wormhole Token Bridge is decoded
by default; the Wormhole NFT Bridge is decoded when its program is configured
(`SOLANA_NFT_BRIDGE_PROGRAM`, opt-in), Wormhole NTT outbound releases and
inbound receives for the manager programs in `SOLANA_NTT_PROGRAMS` (opt-in),
Circle CCTP V2 inbound completions when both `SOLANA_CCTP_*` programs are
configured, deBridge DLN
orders from the fixed `DlnSource` and `DlnDestination` programs, and Mayan
Swift V2 source orders and destination fills from its fixed program.

Full details (implementation notes, read path, reliability, config, metrics,
roadmap, benchmarks): [docs/REFERENCE.md](docs/REFERENCE.md).

## Status

| Area | State |
| --- | --- |
| Wormhole Token Bridge | Outbound sends indexed chain-first and start `Pending` (Solana data alone; EVM logs and WormholeScan enrich). Inbound redeems decoded from the posted VAA account and stored as `Completed` |
| Wormhole NFT Bridge (opt-in) | `transfer_native`/`transfer_wrapped` sends and `complete_native`/`complete_wrapped` redeems decoded when `SOLANA_NFT_BRIDGE_PROGRAM` is set; admin and metadata instructions rejected. Outbound NFT rows stay `Pending`: no watched EVM event confirms the NFT side |
| Wormhole NTT (opt-in) | `release_wormhole_outbound` and `receive_wormhole_message` decoded when the manager program is in `SOLANA_NTT_PROGRAMS`. Outbound is paired with the core bridge `PostMessage` for the message identity; inbound is decoded from the posted VAA account with the same identity, so both legs converge. `transfer_burn`/`transfer_lock` alone, admin calls and `redeem`/`release_inbound_*` alone are rejected. An inbound row is `Completed` when the same tx also carries `release_inbound_mint`/`release_inbound_unlock`, and `Pending` when the release is in a separate tx, which is not indexed |
| deBridge DLN | `createOrder`/`createOrderWithNonce` on the fixed `DlnSource` and `fulfillOrder` on the fixed `DlnDestination`. Both read the 32-byte order id from the `CreatedOrderId`/`Fulfilled` event, so a fill completes its source row when both are indexed; a fill seen alone is stored `Completed`. Cancel, claim and unlock are not indexed |
| Mayan Swift V2 | Source-side `init_order` and destination-side `fulfill` on the fixed `mayan34…` program. The source order hash and amount come from the `OrderInitialized` event; a fill reads the order hash, source chain and amount from the `[b"STATE_DEST", hash]` state account, which the fetch step preloads. Both legs share the order hash, so a fill completes its source row; a fill seen alone is stored `Completed`. The state account layout is unofficial (recovered from mainnet). `settle`, `cancel`, `register_order` and other instructions are not indexed; the legacy V1 program is not covered |
| EVM logs | Core Bridge `LogMessagePublished` and Token Bridge `TransferRedeemed` watched on Ethereum, Base, Arbitrum and Avalanche with a persisted cursor per chain; fills source and destination tx hashes without WormholeScan. A bad chain row or RPC URL is skipped and logged, leaving the other chains watching |
| Detection | Chain-first for Wormhole transfers. WormholeScan never gates persistence for decoded transfers, and is not called when a non-Wormhole adapter rejects the tx as unsupported |
| Domain model | Generalised: `bridge_transfers` keyed by `(protocol, message_key)`, with `direction`, `via`, raw + resolved chains, `NUMERIC(78,0)` amounts. Wormhole fields in `wormhole_messages` |
| Chains | DB-backed registry, refreshed every `CHAIN_REGISTRY_REFRESH_SECS`. Unknown chains stored as unresolved |
| Enrichment | `EnrichmentProvider` trait; background worker re-enriches open rows and backfills missing inbound origin txs |
| Ingestion | Always on, supervised. One `logsSubscribe` and checkpoint per configured program ID, connects staggered by `INGEST_CONNECT_STAGGER_MS` (default 500) and capped by `INGEST_MAX_WS_CONNECTIONS` when set (capped-out programs stay covered by the reconciliation poll). Reconnect rewind with jittered backoff, watchdog, concurrent backfill bounded by `INGEST_BACKFILL_MAX` and `INGEST_BACKFILL_MAX_AGE_SECS` (6 h), periodic reconciliation poll |
| Read path | `/analyse` with memory cache, Postgres, single-flight, stale-while-revalidate |
| CI | `fmt --check`, `clippy -D warnings`, `cargo test` on every PR and `main` |
| Deploy | Two systemd units (`bridge-api`, `bridge-stream`) on EC2, Postgres on RDS, Caddy for TLS |

## Principles

1. **The chain is the source of truth.** Detection and decoding come from Solana
   data (Helius), never from an explorer. WormholeScan and other protocol APIs
   are enrichment only, and are cross-checked against the on-chain message.
2. **Protocol-agnostic core, per-protocol adapters.** Each adapter declares its
   program IDs, and classifies/decodes a Solana tx into a bridge event or
   rejects it with a reason.
3. **Composition is real.** One transfer can carry an outer protocol and an
   underlying rail. It is indexed once, the router is recorded as `via`.
4. **Direction matters.** Solana-outbound and Solana-inbound are both indexed.
5. **Unknown is not an error.** An unrecognised chain ID is stored as
   `unresolved(protocol, id)`, never dropped.

### Protocol coverage

| Protocol | State |
| --- | --- |
| Wormhole Token Bridge | Sends and redeems indexed |
| Wormhole NFT Bridge | Sends and redeems indexed when `SOLANA_NFT_BRIDGE_PROGRAM` is set |
| Wormhole NTT (opt-in) | Outbound releases and inbound receives indexed for the manager programs in `SOLANA_NTT_PROGRAMS`; an inbound row is `Completed` when the same tx carries `release_inbound_*`, `Pending` when the release is a separate tx (Phase A, A4) |
| Circle CCTP V2 | Inbound completions indexed when both `SOLANA_CCTP_*` programs are set |
| deBridge DLN | Source orders (`createOrder`/`createOrderWithNonce`) and destination fills (`fulfillOrder`) indexed; cancel, claim and unlock are not |
| Mayan Swift V2 | Source orders (`init_order`) and destination fills (`fulfill`) indexed; settle, cancel and register\_order are not, the state account layout is unofficial, and the legacy V1 program is not covered |
| LayerZero/Stargate, Allbridge, Hyperlane, CCIP, Across | Candidates, ordered by DefiLlama Solana bridge volume |

## Architecture

```mermaid
flowchart LR
    SOL["Solana logsSubscribe, one per program ID"] --> ING[Ingester]
    ING -->|XADD| STREAM[(Redis Stream)]
    STREAM --> WK[Workers]
    WK --> FETCH["Fetch tx and adapter accounts: Helius"]
    FETCH --> ROUTE["Route by program ID"]
    ROUTE --> ADP["Protocol adapters: classify and decode, pure"]
    ADP -->|rejected| DROP["Counted by reason, acked"]
    ADP --> COMP["Compose: one transfer per message identity, via recorded"]
    COMP --> CHR["Chain registry: resolve or unresolved"]
    CHR --> DB[(Postgres: Pending)]
    DB --> BCAST[Broadcast channel]
    BCAST --> WSX["WS clients"]
    DB --> ENR["Tx hashes: EVM logs first, WormholeScan fallback"]
    EVM["EVM log watcher: eth_getLogs, one cursor per chain"] --> DB
    ENR -->|"destination tx, status"| DB
    WK -->|"infra failure"| DLQ[(Dead-letter stream)]
```

Enrichment runs after the transfer is stored; a failed or empty enrichment
never blocks persistence. Redis Streams (consumer groups + `XAUTOCLAIM`) give
at-least-once delivery without a second infrastructure dependency; Postgres
upserts make persistence idempotent. Workers claim a small batch
(`CONSUMER_READ_COUNT`, 4) and analyse at most `CONSUMER_CONCURRENCY` (2) at a
time, so entries are not claimed long before they can run; recovery waits
`WORKER_RECLAIM_IDLE_MS` (15 min) before reclaiming, well above the worst case
a message can spend waiting on the Helius limiter plus analysis.

## Project structure

```text
hermit/
├── .github/workflows/ci.yml
├── deploy/Caddyfile            # TLS reverse proxy
├── migrations/                 # sqlx migrations, embedded at compile time
├── docs/                       # REFERENCE.md and per-experiment notes
├── scripts/                    # bench_list.sh, capture_fixtures.sh, capture_evm_fixtures.sh, probe_evm_*.sh
├── src/
│   ├── main.rs, lib.rs, config.rs, state.rs, error.rs, shutdown.rs
│   ├── bin/                    # replay, reconcile, seed_transfers
│   ├── domain/                 # types only, no IO
│   ├── vaa/                    # pure VAA decoding
│   ├── normaliser/             # provider JSON -> domain (pure)
│   ├── clients/                # Helius, WormholeScan, rate limiter
│   ├── chain_adapters/         # token symbol/decimals per chain, known-token table
│   ├── protocols/              # BridgeAdapter, registry, compose, Wormhole (Portal/NFT/NTT)/CCTP/deBridge/Mayan adapters
│   ├── chains/                 # DB-backed chain registry
│   ├── enrichment/             # providers + background re-enrichment
│   ├── evm/                    # Ethereum log watcher, cursor, tx-hash lookup
│   ├── ingestion/              # WS listener, backfill, checkpoint gate
│   ├── redis/                  # producer, consumer group, recovery
│   ├── services/               # analyser, detect, read-through, reconcile, transfers
│   ├── db/
│   ├── handler/                # HTTP and WS handlers
│   └── routes/                 # v1, v2
├── tests/                      # unit, fixture, golden, Postgres-backed tests
└── Cargo.toml, docker-compose.yml, dockerfile
```

The full annotated tree is in [docs/REFERENCE.md](docs/REFERENCE.md#project-structure-full).

## API

```
GET /api/v1/transactions/analyse?transaction_hash=<hash>&chain=solana
GET /api/v2/transactions/analyse?transaction_hash=<hash>&chain=solana
GET /api/v2/transfers          # keyset-paginated list, filters
GET /api/v2/transfers/live     # server-owned recent-frames ring (Redis)
WS  /api/v1/transactions/stream
GET /health
```

`chain` is the source chain; Solana is the only supported source today.
Every `/api/v2` transfer also carries `protocol_name`, a human-facing product
name derived from `(protocol, program)` (`Portal`, `Portal NFT`, `NTT`, `CCTP`,
`deBridge`, `Mayan`); `protocol` and `program` are unchanged. Unknown combinations
fall back to the raw protocol string. Stored rows also carry `first_seen_at` and
`updated_at` as epoch milliseconds — when the indexer first stored the row and
the last write to it — with the same names as the live feed. Names: see the
[reference](docs/REFERENCE.md#protocol-display-names).
Errors, list parameters and live-feed behaviour: see the
[reference](docs/REFERENCE.md#api-details). CORS is origin-allowlisted via
`ALLOWED_ORIGINS`; nothing is permitted by default.

Public API requests are rate-limited in-process per client: `API_RATE_LIMIT_RPS`
(default 10) sustained requests per second with `API_RATE_LIMIT_BURST` (default
20\). Over the limit answers `429` with a `Retry-After` header and the usual JSON
error shape (`RATE_LIMITED`). `/health` and the metrics listener are exempt. The
client is the peer IP; `X-Forwarded-For` is ignored unless
`API_TRUST_FORWARDED_FOR=1` is set behind a proxy that overwrites the header.
Each replica enforces its own budget.

## Database indexes

`bridge_transfers.transaction_id` and `transactions.timestamp` are indexed for
the hash lookup and the reconciliation poll. On a large existing database, create
them with `CREATE INDEX CONCURRENTLY` before deploying; the migration then
skips them.

## Running locally

Requires Postgres 18 and Redis.

```bash
cp .env.example .env   # fill in RPC URLs and the bridge program address
cargo run
```

Migrations run on startup. Other tools:

```bash
cargo run --bin replay -- --limit 200                              # compare status with WormholeScan
cargo run --bin reconcile -- --window-hours 2 --precision-sample 20  # stream recall and precision
```

HTTPS with Caddy, metrics, health and every config variable:
[reference](docs/REFERENCE.md#operations).

## Testing

```bash
cargo test
```

Pure decode and adapter tests need no network or Docker. Postgres-backed tests
(`persistence_idempotency`, `list_transfers`, `bridge_transfers_schema`,
`chain_registry_db`) use testcontainers and need Docker, or set
`TEST_DATABASE_URL`. Capture new fixtures with `scripts/capture_fixtures.sh`.
Per-file coverage: [reference](docs/REFERENCE.md#testing-detail).

## Roadmap at a glance

| Phase | Goal | State |
| --- | --- | --- |
| 0 | Foundation: CI, decode tests, fixtures | Done except tagging `v0` |
| 1 / A | Protocol-agnostic core, Wormhole only (A1 to A10) | Done except A4 (all Wormhole programs) and A6 (composition end-to-end test) |
| 1 (rest) | Replay tool, decode bench | 1f criterion bench open |
| 2 | Deploy pipeline and roles | Roles, health, Caddy done. CD, hostnames, hardening, metrics dashboards open |
| 3 | Scale the API | 3b, 3c, 3e, 3f, 3g, perf-1, perf-2 done. 3a, 3d open |
| 4 | WebSocket stream recall/precision | 4a to 4g done |
| B+ | One protocol per phase | deBridge DLN source and destination done; Mayan Swift V2 source and destination done; the other protocols open |
| E | EVM coverage (separate checklist) | E0 to E3 done; E4 open |

Each checkpoint: branch, tests/fixtures, benchmark, Results row, PR, tag, deploy,
re-run on EC2. The full checklist is in the [reference](docs/REFERENCE.md#roadmap);
EVM coverage is in [Phase E](docs/REFERENCE.md#phase-e-evm-coverage-separate-checklist).

## Known gaps

* **NTT:** only the manager program IDs listed in `SOLANA_NTT_PROGRAMS` are seen, so a deployment whose transceiver is a separate program is missed until that ID is configured; a custom transceiver without the standard `0x9945FF10` message prefix is rejected as not a transfer; `release_inbound_mint`/`release_inbound_unlock` are only seen when they share the receive's tx, so a release in a later tx is not tracked and that inbound row stays `Pending` with both tx hashes NULL.
* **Mayan:** the legacy V1 program is not covered; `settle` and `cancel` (and `register_order`) are not indexed, so a cancelled order keeps the row its source order produced; `fulfill` is decoded only while its `[b"STATE_DEST", hash]` state account is still open, so an old fill whose state account has closed is rejected as unsupported and is not backfilled; the state-account layout is unofficial (recovered from mainnet, as Swift V2 has no published IDL).
* **Allbridge:** no standalone Solana bridge; its flows are CCTP and LayerZero OFT.
* **CCTP:** inbound completions only (no sends, no EVM adapters); a send is rejected as unsupported without a WormholeScan lookup. Stellar (domain 27) needs a StrKey decoding arm; domains 22, 25, 29, 31 and 37 are unmapped and stored unresolved.
* **deBridge:** `cancel`, `claim` and `unlock` (for example `cancelOrder`, `sendOrderCancel`, `sendUnlock`, `sendBatchUnlock`) are not indexed, so a cancelled or unlocked order keeps the row its create or fill produced; DLN chains this registry lacks (Linea, NEAR, TRON and others) are stored unresolved; with no DLN enrichment an unfilled source order stays `Pending` and a fill seen first keeps `source_tx_hash` NULL until the source leg arrives.
* **Formatted amounts (CCTP, deBridge, Mayan):** `amount_formatted` and the symbol come from a hand-maintained table of known tokens (`src/chain_adapters/known_tokens.rs`, USDC and USDT on the main chains). A token outside the table keeps its raw `amount` and gets no formatted amount, because decimals are never guessed. Mayan fills are never formatted: a fill's amount is the amount out while its token is the source-chain token, so the two can have different decimals. Rows stored before this change need the one-off backfill in the PR notes.
* **Explorer URLs:** not set for HyperEVM, Monad or Arc.
* **List filter:** `GET /api/v2/transfers` has no `program` filter, so `protocol=wormhole` cannot separate Portal, Portal NFT and NTT rows; filter on the returned `program` field instead.
* **Rate limits:** per instance; set `API_TRUST_FORWARDED_FOR=1` behind Caddy or all clients share one bucket.
* **Protocol filter:** the 400 message in `src/services/transfers.rs` is hand-listed (`wormhole`, `cctp`, `debridge`, `mayan`) and must be updated when a protocol is added.
* **Test name:** `migration_seeds_the_ten_known_chains` is stale (it now covers more chains).

## Headline numbers

`R-hit` (warm cache, 769 signatures, 50 connections), `m7i-flex.large` server,
`c7i.xlarge` generator:

| Version | Change | req/s | p99 |
| --- | --- | ---: | ---: |
| v0 | baseline (generator-bound) | 36.5k | ~33 ms |
| 4ffb783 | re-baseline | 77.3k | ~1.05 ms |
| 03bbb0d (3b) | pre-serialized v1 body | 132.1k | ~0.59 ms |
| perf-1 | mimalloc | 139.3k | ~0.57 ms |
| perf-2 | single-`Arc` AppState | 156.8k | ~0.50 ms |

Stream (24 h, clean window): recall 100% (389/389), lag p99 2 s, precision 20/20.
List endpoint (3g): 1.2k to 1.6k req/s, p99 under 100 ms on all workloads.
Methodology and every run: [reference](docs/REFERENCE.md#benchmarks).

## Out of scope

Ingesting bridge transactions that happen only on other chains. Other chains
appear as counterparties through the chain registry and enrichment providers,
never as ingestion targets.
