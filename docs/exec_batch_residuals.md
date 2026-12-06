# Exec batch residual settlement and warning limits

Last updated 2026-12-06 UTC.

Batch completion uses the complete target minus allocated-position gap. An idle
batch without children or orphan orders can settle as target reached, target
notional tolerance, or below the exchange lot minimum. Release unsent reservations
without changing factual positions, targets, order limits or fees. Keep execution
and query reconciliation active while any child, orphan or batch order identity
still lacks terminal evidence, including a fully accounted fill awaiting its final
acknowledgement. Zero displayed live/pending quantity alone is insufficient proof
that an order can be discarded. The existing idle-settlement fix is `cc742676`.

A sub-minimum unallocated remainder can coexist with a live/cancelling batch.
Such a batch must keep its scheduler awake. Its next-batch deadline therefore
cannot also suppress repeated warnings: using `next_batch_at_us != i64::MAX`
logs once on every check, observed around 48 times/second on el01 trade07.

An idle quantity or notional remainder settles quietly. The minimum-quantity
warning for a remainder alongside a working batch has independent per-strategy
in-memory state. Emit its first warning, then at most one summary per 60 seconds with a `suppressed`
count. New targets and changing retry deadlines cannot bypass this budget.
A backwards clock change reanchors the interval. The log budget never changes
completion reasons, reservations, retries, quantities, trading parameters or
terminal-order reconciliation. Other strategies retain independent warnings.

Validation: 86 BatchExec tests and all 1,578 runnable mkt_signal library tests
passed, with 3 existing ignored tests. New regression coverage exercises a 50 Hz
reconciliation loop, summary counts, independent strategies and clock changes;
existing tests retain unknown-order safeguards and verify idle dust settlement,
full target gaps, target transitions and eventual orphan terminal fills.

The el01 incident affects `/home/el01/binance_exec_trade07` (dzy_group0807), native
Binance USD-M. Manager's separate monitor residual calculation is fixed in
`crypto_cta_manager` commit `556b596`. Full release/backup/verification evidence
is recorded independently in that project's `docs/el01_dzy_btc_monitor_20261115.md`.
Only explicitly selected environments receive this replacement; other deployed
accounts and venues retain their existing artifacts.

## Binance USD-M minimum notional

Native Binance USD-M exempts a pure account-level reduce-only child from the
minimum notional. Batch sizing, maker levels, requotes and taker fallback use
the same exemption. Exec merges undersized levels first and applies the
exemption to the final combined child. Immediately before submission, it checks
the actual quantity and reduce-only flag against the venue rules. The quantity step and
minimum quantity still apply. An opening child or an unlocked order crossing
zero must meet the ordinary minimum notional. A parked residual is reconsidered
when the target, account reduction capacity, venue rules or executable price changes.

## Crypto Exec strategy clock

Set `export EXEC_STRATEGY_CLOCK_MS=20` in each jp-meta Exec environment's
`env.sh` and `export EXEC_STRATEGY_CLOCK_MS=200` on el01. The binary falls back
to 200 ms when the setting is absent.
The crypto Exec process reads the positive integer once at startup and logs
the effective interval. Increasing it reduces periodic scans and can delay
timer-driven submissions, requotes and order watchdog checks until the next
tick. Incoming execution reports continue through the IPC loop independently.

## Batch rejects and rate limits

BatchExec retries a rejected post-only level immediately when the Exec account
has order capacity. It preserves live siblings. Each strategy/symbol logs its
first post-only reject and, on further rejects, one summary per 60 seconds
with the suppressed count. Other open failures keep their individual warnings.

BatchExec checks the shared 10-second and one-minute windows before planning
a submission and before creating each child. A full window parks submission
until the next available slot. A new target or reject cannot cancel that wait.
Changes to the configured limits trigger a fresh check. Fills, cancellations,
reconciliation and watchdogs continue during the wait.

For a symbol blocked by Manager market rules, an outstanding target gap emits
a warning when the block begins. Refreshing the same blocked demand keeps it
quiet. A settled allocation can stay parked without an outstanding-gap warning.
