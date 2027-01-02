# Exec persist_manager 停机重启流程

最后更新：2027-01-02

适用：更换或重启任何 Exec 账户的 `persist_manager`，以及类似的 RocksDB 维护
（WAL 堆积、改 RocksDB 参数、离线修库）。**不要在交易运行时单独重启
`persist_manager`**：事件通道只给新订阅者补发最近 128 条，WAL 重放期间超出的
事件会丢，造成成交漏记。

## 背景：WAL 为什么会堆积

- 一个 RocksDB 的所有列族共用 WAL。只要有一个写入很少的列族没有落盘，它之后的
  全部 WAL 都不能删除，即使其他列族早已落盘。
- 2027-01-02 el01 因此堆积 26.6 GB WAL（27 个账户，最早到 2026-12-06），根分区
  用到 90%。
- `e0106769` 起 `persist_manager` 设置 `max_total_wal_size = 256 MB`
  （`ROCKSDB_MAX_TOTAL_WAL_BYTES`）。超过后自动落盘并回收。国内期货存储参数不变。
- Manager 的冷热数据搬运只处理 Manager 自己的信号库，**不处理** Exec 的
  `persist_manager`。Exec 订单历史是 NAV 重算的数据源，不能直接截断或删除。
- Manager 冷归档要求约 11 GB 可用空间（10 GiB 加余量），低于该值会停止归档，
  磁盘会满得更快。

检查各账户 WAL：

```bash
ssh cta_exec 'cd ~; for d in *_exec_*/data/persist_manager; do
  printf "%s " "${d%%/*}"; find "$d" -maxdepth 1 -name "[0-9]*.log" -printf "%s\n" |
  awk "{s+=\$1} END {print NR, int(s/1e6) \"MB\"}"; done | sort -k3 -rn'
```

## 原则

1. 先停 `trade_engine`，不是先停 `exec-pre-trade`。订单、成交记录由
   `exec-pre-trade` 发布给 `persist_manager`，两者必须活到撤单和尾部成交记录完成。
2. `stop_exec_pre_trade.sh` 不撤单；只有 `start_exec_pre_trade.sh` 启动时撤单。
   停机期间必须显式撤单，并向交易所确认挂单为 0。
3. 只用环境目录内的 `scripts/*.sh` 启停，不直接使用 `pmdaemon stop/restart`。
4. 先做一个小账户，验收后再推广。影响线上，执行前须经操作员确认。
5. `account_monitor`、Viz、Config 不停。

## 步骤

准备：在与 `origin/arbmm` 同步的 `arbmm` 上构建，上传后核对 SHA-256：

```bash
cargo test -p persist_manager --features runtime --lib --bins
cargo build --release -p persist_manager --features runtime --bin persist_manager
```

测试必须带 `--features runtime`，否则会显示通过但实际运行 0 个测试。

在 el01 上，`export PATH=$HOME/.local/bin:$PATH`，并停掉 `cta_monitor`
（`~/crypto_cta_manager/stop_monitor.sh`）。然后在账户目录中依次：

| # | 操作 | 通过条件 |
|---|---|---|
| 1 | 预检：四个进程、Viz `/snapshot`、磁盘、WAL；备份旧程序 | `position_ready`，无未分配持仓 |
| 2 | 等待 `live_order_qty` 全为 0 的时刻（最多 60 秒） | 尽量减少撤单 |
| 3 | `scripts/stop_exec_trade_engine.sh` | 进程退出，不再有新单送出 |
| 4 | 撤掉本市场全部挂单，并重新查询交易所 | 挂单为 0 |
| 5 | 等 `exec-pre-trade` 记录尾部回报 | 账户持仓连续 10 秒不变，在途为 0 |
| 6 | `scripts/stop_exec_pre_trade.sh` | 进程退出，再查挂单仍为 0 |
| 7 | `scripts/stop_exec_persist_manager.sh` | 进程退出 |
| 8 | 同目录写临时文件，再原子替换 `persist_manager` | SHA-256 一致 |
| 9 | `scripts/start_exec_persist_manager.sh` | RocksDB `LOG` 出现 `recovery_finished` 和 `DB pointer` |
| 10 | `scripts/start_exec_trade_engine.sh` | 进程在线，等 3 秒 |
| 11 | `scripts/start_exec_pre_trade.sh --venue <venue> --config-reload-ms 30000` | 新快照且 `position_ready` |
| 12 | 验收后恢复 `cta_monitor`（`start_monitor.sh`） | 见下 |

撤单命令（先 `source ./env.sh`）：

- OKX：`python3 scripts/okx_swap_open_orders.py --fetch-all --max-pages 0 --cancel`
- Binance STANDARD U 本位：`scripts/binance_cancel_all_std_um_ws_orders.py`
- Binance 统一账户：`scripts/binance_cancel_all_unified_open_orders.py`
- RapidX：按 `start_exec_pre_trade.sh` 中该后端的启动撤单路径，单独确认后再做

Binance 脚本的参数以各自 `--help` 为准，执行前先只查询、不撤单。

## 验收

- 停机前后账户持仓一致，没有未分配持仓。
- 新订单写入 WAL，`persist_manager` 日志没有错误。
- 新 `OPTIONS-*` 中 `max_total_wal_size=268435456`，WAL 总量不再超过约 256 MB。
- `cta_monitor --once --dry-run`（先 `ulimit -n 65536`）没有该账户的新问题。

## 异常处理

- 任何一步失败，都要按 `persist_manager` → `trade_engine` → `exec-pre-trade` 的
  顺序恢复，不要让账户停在半路。脚本应放在服务器后台运行，避免 SSH 断开。
- 新程序起不来：换回备份的旧程序再启动，库格式没有变化。
- `exec-pre-trade` 可能因启动撤单遇到已成交订单（Binance `-2011`）而退出，且不会
  自动拉起，直接重跑启动脚本。
- 使用 Paced 的账户：停 `trade_engine` 后，`exec-pre-trade` 仍可能生成没有送出的
  本地母单记录（`data/paced_orders`）。在途一直不归零时，先向交易所逐笔确认订单
  不存在，再继续停机。
- 停机前后持仓对不上：不要继续推广，先用交易所成交补录。

## 执行记录

| 日期 | 账户 | 停机 | WAL 前 → 后 | 重放 | 结果 |
|---|---|---|---|---|---|
| 2027-01-02 | `okex_exec_dzy06_17` | 75 秒 | 305 MB → 0 | 约 4 秒 | 持仓不变，通过 |
