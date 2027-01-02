# Repository Guidelines

## Project Shape

`mkt_signal` is a multi-binary Rust trading system for market data, funding-rate arbitrage, intra-exchange arbitrage, cross-exchange arbitrage, market making, account monitoring, order execution, persistence, and visualization.

Use `/mnt/Data/fanghz/project/mkt_signal` for development, commits, release builds and local verification. Other local clones are mirrors.

The crate is both a library and a binary collection. Primary code lives under `src/`; scripts and deployment wrappers live under `scripts/`, `xarb_scripts/`, `intra_scripts/`, `cross_scripts/`, and `mm_scripts/`.

Important modules:

- `src/connection/`: websocket connection helpers and exchange-specific market-data/user streams.
- `src/parser/`: exchange message parsers.
- `src/funding_rate/`: FR/XARB signal logic and decision routing.
- `src/pre_trade/`: exposure, risk checks, auto repay, and query/orphan handling before execution.
- `src/trade_engine/`: order dispatch, query routing, REST helpers, websocket execution clients, and query parsers.
- `src/portfolio_margin/`: portfolio/unified account streams and account-monitor plumbing.
- `src/strategy/`: order-update handling and strategy state.
- `src/persist_manager/`: order/trade persistence.
- `src/factor_pub/`, `src/depth_pub/`, `src/kline_pub/`, `src/spread_pbs/`: market-data and factor pipelines.
- `src/viz/`, `src/fr_signal_dashboard/`, `src/rolling_metrics/`: dashboards and monitoring helpers.

Key binaries are listed explicitly in `Cargo.toml` because `autobins = false`. Common ones include `trade_engine`, `pre_trade`, `trade_signal`, `gate_account_monitor`, `binance_account_monitor`, `okex_account_monitor`, `bitget_account_monitor`, `bybit_account_monitor`, `dat_pbs`, `spread_pbs`, `depth_pub`, `kline_pub`, `trade_flow_feature_pub`, `fusion_factor_pub`, `model_pub`, `persist_manager`, `viz_server`, and `fr_signal_dashboard`.

## Build And Test

Use focused checks while iterating:

```bash
cargo fmt --check
cargo check --bin trade_engine
cargo check --bin gate_account_monitor
cargo test <test_name>
cargo test --lib <module>::tests::<test_name>
```

Use release builds before deployment or live smoke tests:

```bash
cargo build --release --bin trade_engine
cargo build --release --bin pre_trade
cargo build --release --bin gate_account_monitor
cargo build --release
```

Run `cargo fmt` before committing Rust changes. Run targeted tests for the touched behavior; broaden to `cargo test` when changing shared routing, parsers, IPC message formats, or strategy state.

## Runtime Layout

Deployed environments normally live in `$HOME/<env-name>` and include:

- `env.sh` with credentials, `IPC_NAMESPACE`, venues, account mode, and optional core bindings.
- `config/` copied or generated from this repo.
- binary symlinks or copied release binaries.
- start/stop scripts copied from this repo.

Most runtime wrappers source `env.sh` automatically from the environment directory. Do not hard-code credentials or account-specific values in repo files.

## RapidX / LTP API Documentation

Use the LiquidityTech LTP API reference as the authoritative external contract:
https://apidocliquidity.readme.io/reference/get-account-list. For an
agent-readable documentation index and OpenAPI links, use
https://apidocliquidity.readme.io/llms.txt; appending `.md` to a documentation
page URL returns its Markdown representation.

`GET /api/v1/tradeAccount/list` requires a primary-user or sub-user LTP API key
with `READ` permission. RapidX sub-portfolio API keys cannot call this endpoint,
so an authorization failure there alone does not prove that a sub-portfolio key
is invalid for its supported trading endpoints.

Current production SSH hosts are only `jp-meta-elvpn` (Japan) and `sg` / `ubuntu@47.131.162.78` (Singapore). Do not use retired aliases such as `jp2`.

After deploying, migrating, or retiring a live env on `jp-meta-elvpn` or `sg`, update the living ops docs when they change: `docs/core_allocation.md` (CPU pins) and `docs/jp-meta-elvpn_ip_binding.md` (`local_ips` / ENI source IPs).

Common FR scripts:

```bash
scripts/start_trade_engine.sh
scripts/stop_trade_engine.sh
scripts/start_account_monitor.sh
scripts/stop_account_monitor.sh
scripts/start_fr_pre_trade.sh
scripts/stop_fr_pre_trade.sh
scripts/start_fr_signal.sh
scripts/stop_fr_signal.sh
```

Mode-specific wrappers:

- `xarb_scripts/`: cross-exchange funding arb support.
- `intra_scripts/`: same-exchange spot/futures arb support.
- `cross_scripts/`: cross-exchange deployment/runtime wrappers.
- `mm_scripts/`: manual/multi-exchange market-maker wrappers.

Use the environment-local scripts when operating a live env, for example:

```bash
cd ~/gate_fr_arb01
./scripts/stop_trade_engine.sh
./scripts/stop_account_monitor.sh
```

Always start and stop env processes through these env-local scripts
(`~/` `<env>` `/scripts/*.sh`, `~/` `<env>` `/intra_scripts/*.sh`), never through
raw `pmdaemon`/`pm2` subcommands. The scripts wrap the supervisor with the
correct env.sh, cwd, process name, and startup semantics (e.g. exec-pre-trade
cancels open orders on startup; cta_special pre_trade must start before
cta_special_signal because `signal_pubs/trade_signal` is created with
`.create()` by pre_trade). Direct `pmdaemon stop`/`restart` can desync the
registry from the real process state (marks stopped while the pid stays
alive, or reports a start that never spawned).

## Known Exec Deployment: el01

The following is a historical snapshot verified on 2026-08-10 UTC. It proves that the environment existed at that time, but it is not a statement that the same processes, binaries, ports, or configuration are still live. Re-check the remote host before any operation. The original full deployment invocation was not found; the available evidence starts with a post-deployment audit.

- Connect with `ssh cta_exec`. The local SSH config resolves this alias to the `el01` target through `el01-jump`; keep raw endpoints and all credentials out of this repository.
- Remote environment: `/home/el01/binance_exec_trade01`.
- Venue and instance: Binance Futures, instance `01`.
- Deployment entry point: `scripts/deploy_exec.sh --env-name binance_exec_trade01 --venue binance-futures`.
- Remote orchestration (modeled on JP Meta): `scripts/publish-exec.sh`, `scripts/start-exec.sh`, and `scripts/stop-exec.sh` with required `--env-name` and default host `cta_exec`. Publish never starts or stops processes and never rewrites `env.sh`. Start never starts `trade_signal`.
- Independent collector/read configuration: `config/exec.toml`; do not add this source to `config/persist.toml`.
- The standard Exec runtime consists of `exec-pre-trade`, `trade_signal`, `trade_engine`, `account_monitor`, `persist_manager`, and `viz_server`, with the matching `spread_pbs` venue deployment.
- Instance `01` defaults to viz port `10041` and config port `18161`. `deploy_exec.sh` copies/builds the runtime but deliberately does not start processes.
- At the 2026-08-10 audit, `persist_manager` had neither `PERSIST_SYNC_SOURCE_ID` nor `PERSIST_SYNC_BIND`, opened no TCP listener, and therefore did not expose its gRPC sync service. Do not assume that remains true without checking `env.sh`, the process environment, and listeners.
- `order_export` was not permanently deployed. A release binary was temporarily uploaded, used to read `/home/el01/binance_exec_trade01/data/persist_manager`, and removed after the files were copied back and SHA-256 checked.
- The one-time export remains under `data/order_exports/binance_exec_trade01/20260810T031235Z/` (normally Git-ignored): `uniform_orders.parquet`, `order_updates_unmatched.parquet`, `trade_updates_unmatched.parquet`, and `order_queue_positions.parquet`.
- Export snapshot: `uniform_orders` had 1,141 rows covering 568 unique orders; unmatched order updates had 761 rows, unmatched trade updates had 49 rows, and queue positions had 0 rows. All unmatched order IDs were represented in `uniform_orders`; the unmatched tables are append-only audit history from restart/late/duplicate dispatch paths, not evidence of order-level loss.
- Commit `72a4aff9` (`Trim hedge fields from exec order exports`) added Exec environment-name support and removes the six `signal_hedge_*` columns from Exec exports; the resulting `uniform_orders` file has 28 columns while retaining the same 1,141 rows.

Never copy passwords, API keys, or values from the remote `env.sh` into this file, chat, commits, or command output.

## Exec persist_manager Maintenance

Before replacing or restarting any Exec `persist_manager`, or when Exec WAL
files fill a disk, follow `docs/exec_persist_manager_restart.md`: stop
`trade_engine`, cancel all open orders, let `exec-pre-trade` record the tail,
stop it, then restart `persist_manager`. Never restart `persist_manager` alone
while the account is trading. Add each run to that document's execution log.

## Exec Delisting And Forced Close

Native Exec deployments normally own one configured market. Native OKX unified
Execs and RapidX Binance/OKX linear Execs also own that exchange's USDT cash market:
bare targets such as `BTC`
mean spot, while `BTCUSDT` / `BTCUSDC` mean perpetuals. Cash and perpetual
strategy indexes, rules and position ledgers remain venue-scoped; FIFO is
computed per market before aggregation. `binance-coin-futures` accepts only USD
coin-margined perpetuals. Never automatically add COIN-M to a native USD-M Exec. Keep separate
environment directories, namespaces, Redis prefixes, persistence stores and
Viz/Config listeners for each market. Exec Viz requires an explicit configured
venue and uses independently maintained USD-M and COIN-M frontends. Shared
Portfolio Margin collateral/risk remains account-wide, but order/position streams
and trade/query submission must stay within the deployment's owned markets.
Native OKX cash uses cross SPOT with base-quantity targets and the existing
`okex-margin` venue scope; borrowing follows the account's auto-loan setting.
Do not run another strategy against the same account's cash inventory.

Manager is the sole owner of venue order-rule refresh for Exec and publishes one
complete current cache every 60 seconds. `exec-pre-trade` hot-reloads that cache
and must not independently poll the venue for the same rules. Only venue-active
symbol statuses are tradable. Once a complete loaded snapshot omits a symbol or
marks it inactive, no strategy may create a new order for that symbol.

Do not discard exchange-owned futures fills because their client order ID is not
numeric. Recognize only documented forced-close identities such as liquidation,
ADL, delisting settlement, and contract delivery. Persist each factual fill as
both unmatched exchange evidence and a `uniform_orders` fill with an
`exchange_forced_close:<reason>` attribution prefix plus exchange order/trade
identifiers. Do not assign it to a CTA strategy without factual strategy
identity. Reconcile BatchExec's position ledger to the
exchange account position for an untradable symbol; never create an offsetting
`SYSTEM_POSITION_CLOSE` loop that cannot be submitted. Liquidation penalties and
other balance adjustments are account-ledger events and must not be invented as
fill fees.

Keep one current internal Manager/Exec cache and IPC contract. Never add parallel
`v1`/`v2` formats, version-suffixed Redis keys, versioned internal API paths,
duplicate versioned types, compatibility branches, or a schema-version field.
Venue-owned external paths such as Binance `/fapi/v1/...` retain the names the
venue requires and are not internal contract versions.

## Crypto Exec Strategy Clock

For crypto Exec environments on `jp-meta-elvpn` (jp-meta), set
`export EXEC_STRATEGY_CLOCK_MS=20` in the environment's `env.sh`. On el01
(`cta_exec`), set `export EXEC_STRATEGY_CLOCK_MS=200`. Apply these host
defaults when provisioning or deploying an Exec environment. Use the
environment-local start script and verify the effective interval in the
`pre_trade strategy clock interval_ms=` startup log. The setting controls
periodic strategy and orphan checks and is read once at startup.

## Crypto Market SID Map And Storage Layers

`tardis_agg_1s_daily/tardis_1s_{SYMBOL}_sids_1_6_{YYYYMMDD}.h5` is a local synthesis export, not exchange official data and not a Tardis official product. The official inputs are Tardis raw `trades` and `incremental_book_L2` (and optionally `quotes`). Do not call these HDF files official.

SID is an export-time join key only. ClickHouse tables are venue-native and must not use `_1` / `_6` column suffixes. Wide HDF columns such as `bid0p_1` are assembled later by joining the venue tables below.

```text
SID_MARKETS = {
    0: {"exchange": "okex-swap"},
    1: {"exchange": "binance-futures"},
    2: {"exchange": "bybit-spot"},
    3: {"exchange": "bitget"},
    4: {"exchange": "gate-io"},
    5: {"exchange": "okex"},
    6: {"exchange": "binance"},
    7: {"exchange": "bybit"},
    8: {"exchange": "bitget-futures"},
    9: {"exchange": "gate-io-futures"},
}
```

- ClickHouse source of truth: one table family per venue, base names `bid0p`, `bid0v`, `ask0p`, `ask0v`, `buy_high`, `sell_low`, `open`, `high`, `low`, `close`, `volume`, `turnover`, `midp`.
- HDF export is a separate step. It joins SID venues into the historical wide layout; it is not the replay target.
- One default replay writes all of: 1s backtest bars (`backtest_{venue}_1s`), ylabel, 5s/10s/1m trade baseline, 5s orderbook (`{venue}_5s_depth`), and hourly notional KLL (`trade_notional_kll_{venue}_hourly`). Do not also persist 10s/1m depth tables; those books are the same last snapshot as 5s. Large/medium/small columns live on the trade baseline tables; they stay 0 until `order_size.enabled=true` and the previous natural month's KLL rows are complete.
- `start_date` and `end_date` are required. Missing Tardis files before the first available day of a symbol are skipped. After that day, every date through `end_date` must have the required files; a hole in the middle or at the end is an error.
- Crypto universe for this replay set is 2020-01-01 through 2026-06-30, 42 USDT symbols. A name that was not listed yet has no files; that leading gap is skipped. After listing, coverage on NFS is contiguous through 2026-06-30. 2020 futures has files for 25 of the 42 (BTC ETH BCH XRP LTC TRX ETC LINK XLM ADA DASH ZEC ATOM BNB ALGO DOGE DOT CRV SOL UNI AVAX FIL AAVE NEAR BEL). The other 17 start later (CHZ 2021-01 through BICO 2023-09). Spot for this 42-set starts 2021-01-01 on NFS; there are no 2020 spot files.
- Binance futures uses `config/tardis_replay.toml` (`tardis_exchange` defaults to `binance-futures`). Binance spot uses `config/tardis_replay_binance_spot.toml` with `venue = "binance-margin"` and `tardis_exchange = "binance"` so files and ClickHouse tables follow SID 6 (`backtest_binance_1s`, `binance_5s_depth`).
- Factor frequency is 10s. Trade baseline is stored at 5s, 10s, and 1m (`60s` table name). Orderbook is stored as `{venue}_5s_depth` only.
- Ylabel is its own ClickHouse table, not a column suffix on the market table. Benchmarks are `twap`, `vwap`, `midp`. Horizons are 5s, 10s, 30s, 1m, 5m. The 5s row `ts=t` stores the closed bucket `[t-5s, t)`.

## Domestic Futures Post-Market Pipeline (moved out)

The Tonglian domestic-futures replay and export pipeline (`cn_futures_l2`:
RocksDB, 1s / 1min / ylabel / HFQ parquet) and the continuous-session trimmer
(`cn_futures_trim`) moved to the post-market repository `market_replay`
(GitHub `fangwater/market_replay`, local `/home/fanghaizhou/market_replay`) on
2026-11-14. Do not restore them here; production runs and their rules
(PostgreSQL multipliers only, no inline maps, panic on missing product) are
documented there. The former root binary `tonglian_baseline_replay` stays
retired.

Logic shared between live trading and the post-market pipeline lives in that
repository's IO-free crate `cn_futures_core` (MDL frame parser, sessions,
universe, snapshot-to-trade state machine, 1-minute aggregation).
`cn_futures_pbs` depends on it by `git` + pinned `rev`; private-repo fetches use
`[net] git-fetch-with-cli = true` in `.cargo/config.toml`. Never re-implement
those rules locally. To take a core change: land and push it in
`market_replay` (with its equivalence checks), bump `rev`, then run
`cargo test -p cn_futures_pbs` here. For simultaneous local edits use a
temporary `[patch."ssh://git@github.com/fangwater/market_replay.git"]` path
override and remove it before committing.

The current table is an undated 88-product snapshot. Replay configs must retain a separately validated bounded date range; do not infer full historical applicability from the table. Snapshot-construction provenance lives in `../preprocess/database/domestic_future_product_multipliers.sql` and is not a runtime source.

## CME And US-Stock Post-Market Pipelines (moved out)

The CME TAS / LL2 / Raw LL2 replay and export crate (`cme_tas_replay`), the six
LSEG US-stock replay crates (`usstock_replay`, `usstock_lseg_mbp_replay`,
`usstock_lseg_raw_replay`, `usstock_lseg_rawll2_replay`,
`usstock_nasdaq_baseline`, `usstock_aggregate_baseline`) and their configs,
scripts and docs moved to the post-market repository `market_replay`
(GitHub `fangwater/market_replay`, local `/home/fanghaizhou/market_replay`) on
2026-11-15. Run and maintain them there; their rules (keep the three LSEG
source products separate, data contracts in `../preprocess/data_format/lseg/`)
are documented there. `cme_roll_metadata` lives in that repository's shared
`crates/core` and is pinned here by `git` + `rev`, like `cn_futures_core`.

The offline factor replays `cn_features_1min_hfq`, `cme_features_1min_hfq` and
`usstock_features_1min_hfq` stay in this crate because they reuse the live
factor formulas in `src/factor_pub`.

## IPC And Config

Processes communicate primarily through iceoryx2 shared-memory IPC, with some Redis-backed configuration/state and RocksDB persistence.

`config/iceoryx2.toml` is often required in the runtime current working directory. Start scripts may copy it into deployed envs if missing.

Key config files:

- `config/mkt_cfg.yaml`: market-data and connection config.
- `config/depth_cfg.yaml`, `config/kline_cfg.yaml`, `config/trade_flow_feature_pub.yaml`: data publishers.
- `config/fusion_factor_pub.toml`, `config/model_pub.toml`, `config/pairmm_resample.yaml`: factor/model pipelines.
- `config/viz.toml`: visualization server.

Prefer existing config loaders and Redis sync/print scripts over ad hoc parsing.

## Crypto CTA Signal Configuration

Use the existing editable CTA 配置中心 (`web/cta_factor_config/index.html`)
for Manager’s “信号配置” links. Keep the original controls and save workflow
connected to the active strategy, with account-scoped permissions and
audited, validated writes. Never substitute a standalone read-only status
page, including during zero-share verification. Show signal status within
the editor. Check that saved values reach the intended worker.
Use descriptive Perp profile names (Top6, S41 or S41 with its symbol subset).
Keep one Perp implementation and one editor. Isolate each profile's account,
authorization, configuration, publication and position history. Never assign
a retired publisher's history to a new profile.

## CTA Hourly Factor Warm-Up

### Domestic Futures CTA

`cta-cn-futures` uses the domestic futures market gRPC service for startup
history. Read the product's published `baseline_data_1min_hfq` generation and
construct hourly bars using the strategy's domestic session aggregation.
Use native contract minutes, trading sessions, and monthly size thresholds for
the handoff to live ZMQ. Use the environment-local preflight to verify that all
enabled rules are ready and the factual position ledger is preserved before
replacing the worker. Live readiness requires matching the first complete ZMQ
minute to the finalized gRPC minute, then consuming the subsequent buffered ZMQ
minutes in order. See [Domestic futures CTA](docs/cta_cn_futures.md#数据接续).

### Crypto CTA

The Tardis archive and Kafka continuity requirements in this section apply to
crypto CTA. Whenever a crypto CTA deployment, factor-list change, or replay
includes `1h` factors, build and validate native hourly warm-up inputs locally
from the matching venue's Tardis history before publishing the change. Kline is
a valid input format. Construct historical hourly bars from Tardis trades and
add Tardis `incremental_book_L2` when the factor, BBO-based NQ, or spread
requires it. This applies to every crypto venue, including Binance and OKX, and
covers each hourly formula, NQ dependency, and both legs of an hourly spread.
The hourly inputs are synthesized locally from Tardis raw data.

Do not substitute exchange REST Klines, Kafka retention plus future live
accumulation, another venue's history, or precomputed factor scores for this
warm-up. Preserve the live formula windows, normalization, rank windows, raw
quantity units and factual previous-month size classification. Build enough
history to validate the requested factors with the real engine; investigate
unready or null-valued outputs rather than weakening readiness gates.

Before stopping the current crypto worker, validate the archive's market/symbol
coverage, SHA-256 hashes, closed-hour bounds and continuity through the first
retained Kafka source hour. Missing files or an uncovered interval must block
the replacement, with the current live generation and position ledgers retained.
Preserve already-warm ordinary minute normalization/rank windows when
restarting a shared worker. A minute checkpoint may continue only this
worker's factual live state with matching definitions and size thresholds;
it is never a substitute for Tardis hourly inputs.

### All CTA Workers

Historical warm-up must not publish past targets, reconstruct historical
positions or enable a disabled strategy. Keep an explicit deployment receipt
of per-market inputs, per-frequency readiness and preserved live state.

## Exchange-Specific Notes

Gate futures decimal contract sizes require `X-Gate-Size-Decimal: 1` on affected REST and WS paths. Without it, decimal positions/orders can be reported or interpreted as integer-compatible sizes. Keep this in mind for Gate futures order placement, position snapshots, user streams, account monitors, and flatten scripts.

Gate order queries over WS have a transport `req_id` that is not the same thing as the business `client_query_id`. Query responses must map through the in-flight query table and publish outcomes under the original `client_query_id`; otherwise `pre_trade` orphan/query handling will time out.

For other exchanges, check the local query path before assuming the same behavior. REST query paths usually publish using the original request context; websocket query paths need explicit id correlation.

## Live Trading Safety

This repo controls real orders. Treat these operations as live-risk unless the user explicitly says it is a sandbox:

- starting or stopping PM2 processes,
- deploying binaries into `$HOME/<env-name>`,
- canceling orders,
- flattening futures/spot exposure,
- changing leverage/account mode,
- running scripts with `--execute`.

Before live-impact commands, state the target env, exchange, symbol scope, and whether the command only observes or mutates state. Prefer dry-runs first when scripts support them.

Never revert user or operator changes in environment directories unless explicitly asked. If repo and env copies differ, inspect both and explain which one you are modifying.

For FR exposure alignment, exclude BNB by default, including BNB fee and interest
liabilities. Do not submit a BNB hedge or trade unless the user explicitly asks
for that BNB action; a general request to clear exposure does not include it.

For FR exposure alignment (平敞口 / 补敞口 / 仓位对齐), preserve spot inventory
and prefer adjusting the futures leg. A factual net long normally requires a
futures SELL; a factual net short normally requires a futures BUY, sized from
fresh spot equity plus futures base quantity. Alignment is not a request to
liquidate both legs or to minimize gross holdings. Do not buy or sell spot for
alignment unless the user explicitly authorizes that spot action. If futures
cannot safely execute, report the concrete blocker instead of silently switching
to spot. Follow the user's taker chunk size and interval, verify each order's
actual fill and refreshed net position before the next order, and never submit
a replacement while an earlier order's outcome is unknown.

Before stopping an incident environment, preserve its relevant runtime logs.
Env-local stop wrappers may delete supervisor registrations and their log files;
persisted order records do not retain every local pre-trade rejection or queue
decision. Continue to use the required env-local wrappers after preserving the
evidence.

## CTP Execution Location Restriction

CTP must not run on the current development machine or on any intranet machine.
This applies to `ctp-trader`, `ctp-md`, `ctp-md-probe`, and other CTP clients,
probes, tests, and benchmarks, including production, simulation, read-only,
synthetic-SDK, and offline SDK execution. Do not initialize or load the CTP SDK,
connect to CTP fronts, or probe their TCP ports from these machines. Do not
bypass this restriction through SSH, jump hosts, proxies, or tunnels to another
intranet machine.

Code editing, static review, formatting, and compilation without executing CTP
code are allowed here. Do not run CTP binaries, `cargo run`, CTP tests or smoke
scripts, SDK-version queries, or mixed test/benchmark suites that execute CTP
code on these machines.

The user designated `sh_dev` (`ssh sh_dev`) as the external CTP deployment and
execution environment on 2026-11-13. Use this host for CTP deployment and
authorized runtime validation. Build artifacts locally in the maintained
`arbmm` worktree, then publish the exact artifacts with checksum verification;
do not compile them on `sh_dev`. Keep the raw SSH endpoint and credentials out
of repository files. Host designation does not imply an already running CTP
deployment.

The current development machine and all intranet machines remain prohibited
CTP execution locations. Existing credentials, configuration files, historical
test instructions, and permission to implement or build CTP do not authorize
execution on a prohibited machine. This restriction takes precedence over
generic build/test and runtime examples elsewhere in the repository.

## Coding Conventions

- Hard requirement: directly remove code that no longer serves a purpose. Delete
  obsolete parameters, fields, functions, branches, and superseded implementations,
  updating their callers in the same change. Do not retain unused code by renaming
  it with an underscore, adding `allow(dead_code)` / `allow(unused)`, or leaving
  empty compatibility wrappers. Preserve only code required by current behavior
  or an actual interface contract; tests must cover the retained behavior.
- Keep changes scoped to the touched exchange/path/strategy.
- Reuse existing parsers, signing helpers, connection wrappers, query mappings, and IPC message types.
- Add concise context to errors with `anyhow::Context`.
- Do not panic on network, exchange, or malformed-message errors in long-running services.
- Preserve microsecond timestamp conventions.
- Keep exchange-specific quirks local to the relevant exchange module when possible.
- For Python operational scripts, keep dry-run behavior and explicit `--execute` semantics intact.

## Ops Docs

Living inventories (no date in the filename). Update them in the same change as the deploy:

- `docs/core_allocation.md`: isolated-core bindings on `jp-meta-elvpn` and `sg`.
- `docs/jp-meta-elvpn_ip_binding.md`: private/public IPv4 to strategy env on `jp-meta-elvpn`. Update whenever `trade_engine.toml local_ips` change, an EIP is assigned, or an env that owns a source IP is added or retired.
- `docs/public_api_cache.md`: host-local Nginx shared-cache policy, endpoint allowlists, TTLs, and deployment state for exchange public REST APIs. Review and update it before adding a venue or public endpoint, and never route private or mutating APIs through this cache.

Do not create a new dated copy. Edit the living file and bump its `最后更新` line.

## Git Hygiene

### Production Branch

`arbmm` is the only production branch. All production builds, publishes, starts,
stops, and deployments must run from an up-to-date `arbmm` worktree. Never
deploy from `main` or another branch. Before any production operation, verify
that `git branch --show-current` returns `arbmm` and that it is synchronized
with `origin/arbmm`. `main` may receive merges for integration, but it is not a
production deployment source.

Build production Rust binaries in the actively maintained local worktree
`/mnt/Data/fanghz/project/mkt_signal`. Never run Cargo builds on a production host.
After a successful local release build, upload the exact artifacts with `scp`
to explicit temporary paths on the target host, verify SHA-256 checksums, and
atomically install them into the environment directory before restarting any
process. Production hosts such as `jp-meta-elvpn` and `sg` only run published
artifacts. If a deploy wrapper normally builds locally, use its publish-only or
`--skip-build` path after the locally built artifacts have been uploaded; do not
fall back to compiling on the remote host.

Check worktree state before editing:

```bash
git status --short
git diff --stat
```

There may be unrelated local changes. Do not revert or include them in commits unless the user asks. Stage exact files for the task, then verify with:

```bash
git diff --cached --stat
git status --short
```

Use clear commit messages that describe behavior, for example `Fix Gate query correlation and decimal sizing`.
