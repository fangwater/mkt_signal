# Restoring a domestic account trade prefix

`cn_trade_prefix_import` restores reviewed account fills dated before the first execution snapshot into `cn_trade_updates` at their original microsecond receipt keys. It uses the Exec trade codec and order identity functions. The strategy ledger, order lifecycle and live order interfaces are outside the import.

Build with `cargo build --release -p persist_manager --features trade-prefix --bin cn_trade_prefix_import`. The tool uses RocksDB and the native record codec without a trading SDK.

The private manifest pins the canonical database path, SHA-256 of the database's IDENTITY file and the successor cut in microseconds. Each fill must be a verified, terminal, single-fill order. Match the original exchange callback to the terminal order report by exchange, exchange system ID, symbol, trading day and order reference. Preserve the original session, reference, padded trade ID, receipt time, side, open/close effect, price and lots. Match the commission to the final settlement receipt. Preserve the log, receipt digests and reconciliation results alongside the manifest. Do not infer a strategy from an order reference.

During an authorized maintenance window, drain the trader and its persister and take a closed backup. Rehearse on an independent copy with its own manifest path. The read-only command on a closed store gives an existing-log digest.

```sh
cn_trade_prefix_import --manifest manifest.json --database /absolute/data/persist_manager
```

To apply, add `--apply-digest DIGEST --backup /absolute/new-checkpoint`. The tool opens the pinned database exclusively, rejects conflicting keys, duplicate trade or order identities and unexpected pre-migration rows, creates a RocksDB checkpoint, and writes the missing rows in a single synchronous batch. Run the read-only command again. The original digest must match and the missing count must be zero. Restore the previous services, verify synchronization, and compare source-scoped FIFO to observed broker positions by contract, side and today's/previous days' lots. Historical imports require readers with append-only cursors to reload the restored prefix.
