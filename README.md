<p align="center">
  <img src=".github/assets/dsolver-logo.png" alt="DSolver Simulator logo" width="180">
</p>

<h1 align="center">DSolver Simulator</h1>

<p align="center">
  DeFi swap simulation using live Tycho state.
</p>

<p align="center">
  <a href="https://github.com/dewiz-xyz/dsolver-simulator/actions/workflows/ci.yml">
    <img src="https://github.com/dewiz-xyz/dsolver-simulator/actions/workflows/ci.yml/badge.svg" alt="CI status">
  </a>
  <a href="LICENSE">
    <img src="https://img.shields.io/github/license/dewiz-xyz/dsolver-simulator" alt="MIT license">
  </a>
  <a href="https://github.com/dewiz-xyz/dsolver-simulator/stargazers">
    <img src="https://img.shields.io/github/stars/dewiz-xyz/dsolver-simulator?logo=github" alt="GitHub stars">
  </a>
  <a href="https://github.com/dewiz-xyz/dsolver-simulator/network/members">
    <img src="https://img.shields.io/github/forks/dewiz-xyz/dsolver-simulator?logo=github" alt="GitHub forks">
  </a>
  <a href="https://github.com/dewiz-xyz/dsolver-simulator/issues">
    <img src="https://img.shields.io/github/issues/dewiz-xyz/dsolver-simulator?logo=github" alt="GitHub issues">
  </a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Toolchain-1.95.0-000000?logo=rust" alt="Rust toolchain 1.95.0">
  <img src="https://img.shields.io/badge/Axum-0.7-111827" alt="Axum 0.7">
  <img src="https://img.shields.io/badge/Chains-Ethereum%20%7C%20Base-2563eb" alt="Supported chains: Ethereum and Base">
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="#api-surface">API</a> ·
  <a href="#verification">Verification</a> ·
  <a href="#docs-map">Docs</a>
</p>

DSolver Simulator subscribes to the internal Tycho broadcaster, maintains pool state in memory,
and exposes HTTP endpoints for quotes and readiness. It uses `tycho-simulation` for pricing.
`/simulate` reports usable quotes, partial coverage, warmup states, and request failures.
The local analyzer records readiness, latency, and request evidence.

`POST /encode` has been removed and returns `404 Not Found`. Consumers generate settlement
calldata themselves. The workspace retains the agreed `tycho-execution = "=0.525.0"` pin,
but the simulator and broadcaster no longer build it. The private fork and vendored patch
have been removed.

## At A Glance

| Category | Details |
| --- | --- |
| Language | Rust 2021 |
| Runtime | Axum + Tokio |
| Binary | `dsolver-simulator-service` |
| Endpoints | `GET /status`, `GET /ready`, `POST /simulate` |
| Supported chains | Defined in `simulator-manifest.toml` |
| Required inputs | `CHAIN_ID`, `TYCHO_BROADCASTER_URL`, Redis connection settings; the broadcaster also requires `TYCHO_API_KEY` |
| Common optional inputs | `RPC_URL`, `ENABLE_VM_POOLS`, `ENABLE_RFQ_POOLS`, `HOST`, `PORT` |
| License | MIT |

## Tycho 0.525.0 broadcasting

This branch preserves the current replay bootstrap API and enables 12 hosted on-chain feeds on Base and 21 on Ethereum. Balancer V2 and V3 are disabled. The Ethereum broadcaster subscribes to the three VM systems selected in the manifest.

With `ENABLE_RFQ_POOLS=true`, Base broadcasts Bebop, Native, and Metric. Ethereum broadcasts those providers plus Hashflow and eight Titan propAMMs: FermiSwap, Kipseli, Bebop, TaurusFi, Tempest, Goliath, Stelaxis, and ElZorro. Metric uses the direct feed. Its books and Titan’s named venues use the `prop_amm` partition. Direct Native, Hashflow and Bebop use `rfq`. See the [partition rollout](docs/state_history.md#book-partition-rollout) for the reader and writer deployment sequence.

Set `CHAIN_ID=8453` or `1`, and supply `BEBOP_KEY`, `NATIVE_API_KEY`, and `METRIC_API_KEY`. Ethereum also requires `HASHFLOW_USER` and `HASHFLOW_KEY`. Titan's public stream needs no API key. The optional `RFQ_MIN_TVL_USD` defaults to 100 USD for direct book providers.

To verify a Base Bebop key before a rollout, supply the raw token through
`BEBOP_KEY` in a trusted shell and run the following from the repository root.
The test uses the checked-in Base token list URL, opens the authenticated pricing
stream and checks the serialized RFQ book for credential leakage. It needs no
Redis server or other provider keys and submits no trades.

```sh
cargo test --locked -p runtime --lib live_base_bebop_publishes_books_without_credentials -- --ignored
```

Consumers must use the matching Tycho 0.525.0 state format and bootstrap fresh snapshots during rollout. Titan snapshots and deltas preserve quote expiry; receiving or replaying a book does not renew it. Downstream consumers own routing and settlement encoding. See [upgrade scope and compatibility](docs/tycho-simulation-upgrade-research.md) for the complete source list and verification results.

## Quick Start

```bash
cp .env.example .env
scripts/start_server.sh --repo . --chain-id 1
scripts/wait_ready.sh --url http://localhost:3000/ready --expect-chain-id 1
```

Use the explicit `-p ... --bin ...` form for local runs and builds so it's always clear which
workspace binary you're targeting.

For manual service runs, start `dsolver-tycho-broadcaster-service` first on the port used by
`TYCHO_BROADCASTER_URL`, then start `dsolver-simulator-service`.

Required runtime inputs:

- `TYCHO_API_KEY` for the broadcaster's Tycho access; the simulator does not use it
- `CHAIN_ID` for chain selection from `simulator-manifest.toml`
- `TYCHO_BROADCASTER_URL` pointing at the active broadcaster HTTP base URL, for example `http://127.0.0.1:3001`
- `BROADCASTER_REDIS_URL` and `BROADCASTER_REDIS_STREAM_KEY` for the Redis stream that carries broadcaster deltas after each HTTP snapshot replay boundary

Common optional inputs:

- `RPC_URL` to enable on-chain helpers that need JSON-RPC access, such as ERC4626 deposits
- `ENABLE_VM_POOLS` to enable the standalone simulator’s shared database backend (VM pools on Ethereum, Uniswap V4 on Base)
- `ENABLE_RFQ_POOLS` to enable or disable RFQ pool feeds (defaults to `false`)
- `BEBOP_KEY` as Bebop's single Bearer credential, plus `HASHFLOW_USER`, `HASHFLOW_KEY`, `LIQUORICE_USER`, and `LIQUORICE_KEY`, only when `ENABLE_RFQ_POOLS=true` for chains that enable those RFQ providers
- `HOST` and `PORT` to change the bind address
- `BROADCASTER_TOKEN_MIN_QUALITY` to tune the broadcaster's startup Tycho token quality floor
- `BROADCASTER_SNAPSHOT_MAX_PAYLOAD_BYTES` to cap serialized HTTP snapshot payloads
- `BROADCASTER_SNAPSHOT_SESSION_TTL_SECS` to set how long an unattached snapshot session can wait before cleanup
- `BROADCASTER_REDIS_BLOCK_MS`, `BROADCASTER_REDIS_READ_COUNT`, and `BROADCASTER_REDIS_APPEND_RETRY_WINDOW_MS` to tune Redis stream reads and append retries
- `BROADCASTER_REDIS_MAXLEN` caps retained Redis entries (default `5000`) and forces simulators to rebootstrap if replay data is trimmed before catch-up
- `TOKEN_SNAPSHOT_TIMEOUT_MS` for the simulator's startup load of the full broadcaster token snapshot
- `TOKEN_REFRESH_TIMEOUT_MS` for RFQ provider token bootstrap and later single-token lookup misses
- timeout and stream-health knobs from `crates/runtime/src/config/mod.rs`

`crates/runtime/src/config/mod.rs` is the authoritative source for runtime defaults. `.env.example`
is an example setup, not the source of truth for every default.

### Protocol identities

Use canonical Tycho protocol names in `simulator-manifest.toml`, such as `uniswap_v3` or
`vm:curve`. Validation trims surrounding whitespace and requires an exact match. For example,
`Uniswap-V3` and the protocol type name `uniswap_v3_pool` fail validation. The resolved configuration
uses `ProtocolKind`, as do decoder registration, applied state tracking, and routing policies.

Tycho messages, JSON payloads, and retained snapshots keep their protocol strings. Snapshot
reassembly preserves exact upstream keys so differently named streams stay distinct and recovery
waits for all required streams. Historical pool selectors also match the stored component name
exactly, including noncanonical names. External metadata and request hints retain their existing
parsing rules.

Base Uniswap V4 consumes the native wire partition and stores its state in the VM store with
the shared database. Using `ProtocolKind` preserves that split.

## Runtime Continuity Contract

The simulator bootstraps local state from the active broadcaster's HTTP snapshot session, then replays Redis Stream deltas after the snapshot replay boundary returned by that session. Redis is the delta transport, not the full-state bootstrap store.

The shared `broadcaster-replay-client` crate owns that bootstrap and Redis replay contract, so simulator and external consumers use the same checkpoint, gap detection, and recovery rules.

Optional broadcaster state history persists full-state checkpoints, token snapshots, and ordered deltas for historical replay and analysis. See [docs/state_history.md](docs/state_history.md) for the segment model, PostgreSQL schema, S3 objects, Rust reader API, environment variables, status fields, and retention contract.

The separate Historical Pool Quote API reconstructs retained Base state for one exact component and token direction. It uses an HTTP-only Rust CLI and has no direct broadcaster, Redis, primary database, or state-history write path. Client users should start with [docs/historical_pool_quote_client.md](docs/historical_pool_quote_client.md); maintainers can use [docs/historical_pool_quote_api.md](docs/historical_pool_quote_api.md) for the service, API, limits, image, and operator workflow.

Broadcaster deployments use four modes:

- `Passive` warms upstream/cache state, but does not append Redis deltas or serve snapshot sessions.
- `Active` is the only Redis writer and the only snapshot-session authority for an environment and chain.
- `Retired` rejects appends and snapshot sessions after it has been replaced.
- `Unhealthy` fails closed until it recovers or is replaced.

Redis append and snapshot-session creation are fenced so stale writers cannot publish after promotion. A same-process reconnect keeps the writer generation and publishes a private full-replacement recovery transaction through the existing Redis stream. Consumers expose that replacement only after its commit, then apply ordered catch-up entries. Invalid, incomplete, or trimmed recovery data fails closed and falls back to a fresh HTTP bootstrap. Each simulator uses its own `XREAD` position; the design does not use Redis consumer groups or per-deployment stream keys.

### Tycho discontinuities on Ethereum and Base

The raw client keeps the same subscription state when the next block follows the last accepted block. It spreads retry snapshot requests over at most five seconds. A discontinuous snapshot on an active, bootstrapped writer triggers an in-process rebuild. On Ethereum, a complete native block that skips a height and breaks the parent link can trigger the rebuild even if the extractor tracks no pools. Explicit reverts and partial blocks do not trigger this extra check.

The writer discards the triggering message and retires the entire old Tycho runtime before starting a fresh builder. It keeps its Redis generation and independent RFQ feeds. New snapshot sessions and raw heartbeats wait for the replacement. For staggered subscriptions, the broadcaster checks each intervening height and parent hash before taking full snapshots at the highest starting block. All configured protocols must supply fresh state and agree on a complete height and hash confirmed by a fresh RPC observation. Redis publishes the fenced replacement and its ordered catch-up entries. The commit wakes the exporter and starts a separate deadline for snapshot installation and readiness. The exporter verifies the Redis replay boundary under the writer lock, so a concurrent lease renewal cannot supply a cached pre-gap position. Admission stays closed until the installed snapshot covers that commit and the writer is ready. A second gap during recovery, loss of writer authority, or an expired budget ends the process.

| Chain | Gap to Redis commit | Commit to readiness | Start event | Ready event |
|---|---:|---:|---|---|
| Ethereum | 30 s | 30 s | `tycho_ethereum_resync_started` | `tycho_ethereum_resync_committed` |
| Base | 20 s | 30 s | `tycho_base_resync_started` | `tycho_base_resync_committed` |

Measure from the WebSocket error to the ready event on the same task. The `gap_to_ready_ms` metric starts later, when the broadcaster rejects the gap. Use `gap_to_commit_ms` and `commit_to_ready_ms` to separate the two phases. Track consumer freshness and the first completed solve separately. Normal contiguous reconnects have no resync event.

## API Surface

- `POST /simulate` returns per-pool quotes across the requested amounts plus `meta` describing quote completeness, failures, and readiness-adjacent request outcomes.
- `GET /status` is a liveness endpoint that always reports the current state with HTTP `200`.
- `GET /ready` uses HTTP `200` or `503` for native traffic readiness and includes the same backend detail.

Detailed integration docs:

- [docs/simulate_example.md](docs/simulate_example.md) for `/simulate` request and response shape

## Quote Outcome Semantics

`/simulate` uses a structured response contract. Clients should not treat HTTP `200 OK` as quote success on its own.

`QuoteStatus` is the top-level request state:

- `ready`
- `warming_up`
- `token_missing`
- `no_liquidity`
- `invalid_request`
- `internal_error`

`QuoteResultQuality` describes result completeness:

- `complete`
- `partial`
- `no_results`
- `request_level_failure`

`meta.partial_kind` appears only when `result_quality=partial`:

- `amount_ladders`
- `pool_coverage`
- `mixed`

Summary matrix:

| Situation | `meta.status` | `meta.result_quality` | Usable For Quoting |
| --- | --- | --- | --- |
| Usable quotes with full coverage | `ready` | `complete` | yes |
| Usable quotes with partial requested-amount coverage or incomplete pool coverage | `ready` | `partial` | yes |
| No usable quote because liquidity is absent or exhausted | `no_liquidity` | `no_results` | no |
| Request completed with valid payload but request-level failure details | `ready` or `internal_error` | `request_level_failure` | no |
| Warm-up, token coverage, or request validation problem | `warming_up`, `token_missing`, or `invalid_request` | `request_level_failure` | no |

`/simulate` results are usable for quoting when:

- `meta.status=ready`
- `meta.result_quality=complete` or `meta.result_quality=partial`

`meta.failures` is the request-level failure summary. It captures timeouts, cancellations, token coverage problems, no-pools reasons, and request-relevant simulation failures.

`meta.pool_results` is the per-pool outcome summary. It captures pool-local outcomes such as `partial_output`, `zero_output`, `timed_out`, `simulator_error`, and `internal_error`.

For partial results, emitted pool rows keep the original request order and request length in `amounts_out`. Requested amounts that fail are serialized in place as `"0"`, and the matching `gas_used` entries are `0`.

Treat `"0"` in `amounts_out` as "this requested amount did not produce a usable quote for that pool," not as a real quote. `data[]` only contains pools that produced at least one positive output across the requested amounts. Fully-zero rows are filtered out of `data[]` and stay visible only through `meta.failures` and `meta.pool_results`.

`data[]` order is deterministic, but it is not a best-to-worst ranking. Clients should rely on requested-amount alignment within each row and evaluate returned pools explicitly instead of inferring meaning from `data[0]`.

`meta.vm_unavailable=true` means VM pools were skipped because VM state was not ready. When usable native quotes still exist, that typically surfaces as a `ready + partial` response rather than a hard non-ready status.

## Readiness And Timeouts

`GET /status` is the liveness view and always returns `200 OK`. `GET /ready` is the readiness source of truth:

- `200 OK` from `/ready` with `status="ready"` when native traffic can be served
- `503 Service Unavailable` from `/ready` while native readiness is not ready
- `backends.native.status="ready"` when the broadcaster subscription is live, bootstrap is complete, and the applied native head matches the observed chain head
- `backends.native.status="warming_up"` while initial native state is still loading
- `backends.native.status="stale"` when the applied complete head cannot be confirmed against a fresh independent RPC observation

`backends.vm.status` is one of:

- `disabled`
- `warming_up`
- `rebuilding`
- `stale`
- `ready`

`backends.rfq.status` is one of `disabled`, `warming_up`, `stale`, or `ready`. Native and VM backend status use `block_number`; RFQ backend status uses `update_timestamp` for the current Tycho RFQ update cursor.

Each broadcaster and simulator observes `eth_getBlockByNumber("latest", false)` through its required
`RPC_URL`, verifying that the endpoint matches `CHAIN_ID`. Native and VM state each need a complete
block number and hash for their own configured protocols. Their availability remains separate:
a stale VM backend is skipped by native-only quoting. On Base, Uniswap V4 uses the VM/shared-database
state store even though its wire protocol is native.

Native and VM entries in `/status` and `/ready` include `observation_age_ms` after the first
successful RPC observation. It measures elapsed time from that observation's request start,
including request duration, and comes from the same observation snapshot as `chain_head_agreement`.
The age keeps increasing after RPC failures or expiry. It is omitted before the first successful
observation and for RFQ, and does not measure Tycho update age or how far state lags the chain.

A successful RPC observation may justify serving for at most 5 seconds on Base or 15 seconds on
Ethereum. These limits are not a grace period for state that disagrees with the observed head:
a fresh observation of a different block number or hash closes affected availability immediately.
An RPC error leaves the previous observation usable only until its age limit expires. Tycho
status-only messages leave installed state unchanged, even when they report delayed or stale
feed progress. Requests spanning a freshness change cannot return affected results after recovery.
RPC uncertainty alone does not restart the broadcaster. The `ChainHeadRpcOutageSeconds` metric
reports continuous observation failure, and the companion `solver-iac` alarm alerts after more
than five minutes.

The per-chain manifest keeps the clocks separate:

| Setting | Base | Ethereum | What it bounds |
| --- | ---: | ---: | --- |
| `chain_head_poll_interval_ms` | 500 ms | 1,000 ms | Time between independent RPC observations |
| `chain_head_rpc_request_timeout_ms` | 2,000 ms | 2,000 ms | Maximum duration of each chain head JSON-RPC request |
| `chain_head_observation_max_age_secs` | 5 s | 15 s | How long a successful observation may justify serving |
| `tycho_initial_bootstrap_timeout_secs` | 300 s | 900 s | Tycho construction through the first complete state for all configured chain backends |
| `tycho_head_mismatch_recovery_timeout_secs` | 60 s | 60 s | Recovery of an established feed after confirmed divergence or incomplete state |
| `stream_initialization_timeout_secs` | 10 s | 25 s | Individual native replay snapshot requests, incomplete replay recovery, and the first RFQ update |

The bootstrap deadline starts immediately before constructing the raw Tycho feed. It does not cover
preceding application initialization such as token loading or Redis setup. An established feed keeps
its existing Tycho stream during the separate 60-second recovery window; there is no second
client. Matching heads end the recovery incident. An expired recovery window with fresh divergence
evidence, a bootstrap timeout, or a terminal feed failure follows the existing bounded process shutdown. `/deployment-ready`
remains separate from serving readiness so ordinary recovery does not revoke deployment admission.

Custom manifests must supply these timing settings, including `chain_head_rpc_request_timeout_ms`.
`stream_initialization_timeout_secs` replaces the old `native_progress_lease_secs` name; it no longer defines serving freshness or raw-feed lifetime.
Production V2 `solve-base` uses its own Tycho path and is outside this behavior.

Timeout behavior differs by endpoint:

- `/simulate` request-guard timeouts return `200 OK` with a contract-valid payload whose `meta.status=ready`, `meta.result_quality=request_level_failure`, and `meta.failures` includes a `timeout`
- `/simulate` router-boundary timeouts also return `200 OK` with `result_quality=request_level_failure`
- `/status` and `/ready` are not wrapped in the router timeout layer

If you are integrating against `/simulate`, inspect `meta` on every successful HTTP response.

## Deployments

Production task definitions pin immutable git SHA image tags, so pushing an image is inert. The force redeploy steps only cycle tasks on the SHA already pinned. Go live by bumping `imageTag` in the solver-iac stack YAML and manually dispatching that stack there. The staging push flow still exists, but it deploys into a fully dark environment.

## Verification

The minimum supported Rust version is 1.95.0. Local development, CI, and container builders
use that version with matching Clippy and rustfmt.
Builds and tests use the committed `Cargo.lock`:

```bash
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace
cargo build --locked -p apps --release \
  --bin dsolver-simulator-service \
  --bin dsolver-tycho-broadcaster-service \
  --bin state-history-migrate
cargo build --locked -p historical-quote-service --release
cargo build --locked -p dsolver-history --release
scripts/verify_state_history.sh --repo .
```

Linux CI uses `cargo nextest run --locked --workspace` and runs doctests separately with
`cargo test --locked --workspace --doc`. For local nextest parity, use `--test-threads 16`.
Run the pinned amount/gas fixture with
`cargo test --locked -p runtime --test simulation_baseline -- --ignored` and the disposable
Redis handoff check with `scripts/verify_broadcaster_handoff_redis.sh --repo .`.
Keep `UPDATE_SIM_BASELINE` and `UPDATE_WIRE_FIXTURES` unset during verification.

The workspace compiler policy denies unused code and unfulfilled lint expectations. Clippy
adds structural guardrails configured in `clippy.toml`: cognitive complexity 25, function
length 100 lines, nesting depth 5, type complexity 250, and 7 arguments per function.
These are review prompts, not a measure of overall code quality. Clippy's cognitive score
is approximate and skips test functions; distinct behavioral assertions still need review.
Exceptions must use a narrow `#[expect(..., reason = "...")]` with a concrete explanation.
Ordinary builds enforce compiler lints; run Clippy to enforce the complexity limits.

Local analysis harness:

```bash
cargo run --locked -p apps --bin sim-analysis -- --chain-id 1 --stop
cargo run --locked -p apps --bin sim-analysis -- --chain-id 8453 --stop
```

When `TYCHO_BROADCASTER_URL` points at local loopback, the analyzer uses the repo lifecycle
helper to start Redis, the broadcaster, then the simulator. Non-local broadcaster or Redis URLs
are treated as externally managed. To verify the Redis replay path while services are running:

```bash
scripts/verify_broadcaster_redis.sh --repo .
```

To run the live mainnet VM wire e2e, point at an already running mainnet
broadcaster plus Redis and enable the explicit live-test gate:

```bash
DSOLVER_LIVE_MAINNET_VM_E2E=1 \
TYCHO_BROADCASTER_URL=http://127.0.0.1:3001 \
BROADCASTER_REDIS_URL=redis://127.0.0.1:6379 \
cargo test --locked --release -p runtime mainnet_vm_liquidity_survives_snapshot_and_redis_delta_wire \
  -- --ignored --nocapture --test-threads=1
```

The test first decodes the snapshot and checks Curve and Maverick V2 quotes. It then allows
up to 20 minutes for live Redis deltas that produce non-zero quotes for both protocols.
Snapshot initialization adds time before that deadline starts.

Container builds:

```bash
docker build -f Dockerfile.simulator-service -t dsolver-simulator-service .
docker build -f Dockerfile.broadcaster-service -t dsolver-tycho-broadcaster-service .
docker build -f Dockerfile.historical-quote-service -t historical-quote-service:test .
```

Useful helpers:

- `scripts/start_server.sh` to start the local broadcaster plus simulator stack with repo-local PID and log files
- `scripts/wait_ready.sh` to poll `/ready` and enforce chain, native, VM, and RFQ readiness expectations; native readiness remains the default gate
- `scripts/verify_broadcaster_redis.sh` to check the broadcaster replay boundary, available Redis stream history, and simulator catch-up status
- `scripts/stop_server.sh` to stop services started by the repo helper
- `cargo run -p apps --bin sim-analysis -- ...` to generate a JSON and markdown local behavior report

The analyzer is intentionally reporting-first. It exercises representative `/simulate` flows, plus latency and light stress probes, then writes artifacts under `logs/simulation-reports/`, including simulator and broadcaster log excerpts, so reviewers can inspect anomalies, compare against previous local runs, and decide what matters instead of relying on a rigid pass or fail harness.

## Docs Map

- [docs/simulate_example.md](docs/simulate_example.md): `/simulate` API examples and integration notes
- [docs/quote_service.md](docs/quote_service.md): maintainer deep dive for quote lifecycle, classification, observability, and integrations
- [docs/historical_pool_quote_client.md](docs/historical_pool_quote_client.md): client guide for historical Base pool quotes through `dsolver-history`
- [docs/historical_pool_quote_api.md](docs/historical_pool_quote_api.md): service architecture, HTTP API, limits, and operator workflow
- [STRESS_TEST_README.md](STRESS_TEST_README.md): local simulation analysis workflow and report artifacts
- [skills/historical-pool-quote-cli/SKILL.md](skills/historical-pool-quote-cli/SKILL.md): repo-local workflow for requesting and interpreting historical pool quotes
- `skills/simulation-service-analysis/SKILL.md`: repo-local analysis skill

## License

This project is licensed under the [MIT License](LICENSE).
