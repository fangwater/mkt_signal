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

## 脚本

`scripts/exec_persist_manager_restart.py` 在 Exec 主机上执行下面全部步骤，每次一个
账户。默认只空跑（查询挂单、验证订单查询），加 `--execute` 才会停机：

```bash
python3 exec_persist_manager_restart.py --env-name <env> --binary <新程序> \
  --sha256 <校验值> --work <备份和日志目录>
```

支持原生 OKX 永续、Binance STANDARD U 本位和 RapidX Binance 永续。RapidX 撤单覆盖整个组合，
组合里有现货或杠杆挂单时脚本会拒绝执行。未决母单只有在证明
成交为 0 时才自动填写；有成交、仍挂着或查询不明时，恢复 `persist_manager` 和
`trade_engine` 后以 `MANUAL CHECK` 退出，**此时该账户的 `exec-pre-trade` 是停的，
必须立即人工处理**。长时间执行请用 `setsid nohup` 放后台，并一直盯到出现 `DONE`。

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
| 6a | 检查 `data/paced_orders/*/*.json` 中 `final_lots` 为 `null` 的记录（见下节） | 全部核实并填写，否则第 11 步必然失败 |
| 7 | `scripts/stop_exec_persist_manager.sh` | 进程退出 |
| 8 | 同目录写临时文件，再原子替换 `persist_manager` | SHA-256 一致 |
| 9 | `scripts/start_exec_persist_manager.sh` | RocksDB `LOG` 出现 `recovery_finished` 和 `DB pointer` |
| 10 | `scripts/start_exec_trade_engine.sh` | 进程在线，等 3 秒 |
| 11 | `scripts/start_exec_pre_trade.sh --venue <venue> --config-reload-ms 30000` | 新快照且 `position_ready` |
| 12 | 验收后恢复 `cta_monitor`（`start_monitor.sh`） | 见下 |

撤单命令（先 `source ./env.sh`）：

- OKX：`python3 scripts/okx_swap_open_orders.py --inst-type SWAP --quote-ccy USDT --fetch-all --max-pages 0 --cancel`
  （与启动撤单范围一致；管理现货的账户还要用 `--inst-type SPOT` 再查一次）
- Binance STANDARD U 本位：`scripts/binance_cancel_all_std_um_ws_orders.py`
- Binance 统一账户：`scripts/binance_cancel_all_unified_open_orders.py`
- RapidX：`./rapidx_open_orders --exchange binance`，加 `--execute` 才撤单；会撤掉整个组合的
  现货、杠杆和永续挂单，先确认没有别的程序或人工挂单

Binance 脚本的参数以各自 `--help` 为准，执行前先只查询、不撤单。

## Paced 未决母单

停 `trade_engine` 后，`exec-pre-trade` 仍会生成没有送出的母单记录。停进程时如果有
一条还没收尾（`final_lots: null`），启动会报 `unresolved shared order ...` 并退出，
**重试没有用**。处理方法：

1. `exec-pre-trade` 必须已停止，交易所挂单为 0。
2. 用记录中的 `id` 作为客户订单号，逐条向交易所查询。
3. 订单不存在（OKX `51603`、RapidX `401018`），且记录写于 `trade_engine` 停止之后：成交为 0。
   订单存在：按实际成交换算手数。查询失败或结果不明时停下，不要填写。
4. 备份原文件，只改 `final_lots` 一个字段，写临时文件后原子替换。

有成交的情况另见 `docs/rapidx_integration.md` 的说明。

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
- 停机前后持仓对不上：不要继续推广，先用交易所成交补录。

## 执行记录

| 日期 | 账户 | 停机 | WAL 前 → 后 | 重放 | 结果 |
|---|---|---|---|---|---|
| 2027-01-02 | `okex_exec_dzy06_17` | 75 秒 | 305 MB → 0 | 约 4 秒 | 持仓不变，通过 |
| 2027-01-02 | `okex_exec_lixiaowen_25` | 76 秒 | 326 MB → 0 | 约 4 秒 | 持仓不变，通过 |
| 2027-01-02 | `okex_exec_ddu01_19` | 76 秒 | 490 MB → 0 | 约 5 秒 | 持仓不变，通过 |
| 2027-01-02 | `okex_exec_bnhyugbv_24` | 73 秒 | 1308 MB → 0 | 约 9 秒 | 持仓不变，通过 |
| 2027-01-02 | `okex_exec_lxy03_18` | 约 13 分钟 | 1433 MB → 0 | 约 10 秒 | 一条未决 Paced 母单导致启动失败；查实 `51603` 后填 0，恢复，持仓不变 |
| 2027-01-02 | `binance_exec_trade01` | 68 秒 | 361 MB → 0 | 约 5 秒 | 首个 Binance 账户，持仓不变，通过 |
| 2027-01-02 | `binance_exec_fxhb_bk_27` | 67 秒 | 253 MB → 0 | 约 3 秒 | 通过 |
| 2027-01-02 | `binance_exec_dzy202412_22` | 70 秒 | 429 MB → 0 | 约 5 秒 | 通过 |
| 2027-01-02 | `binance_exec_701_pan_20` | 41 秒 | 436 MB → 0 | 约 4 秒 | 通过 |
| 2027-01-02 | `binance_exec_pan_zy_group27_21` | 43 秒 | 466 MB → 0 | 约 6 秒 | 通过 |
| 2027-01-02 | `binance_exec_trade03` | 44 秒 | 504 MB → 0 | 约 5 秒 | 通过 |
| 2027-01-02 | `binance_exec_trade14` | 73 秒 | 582 MB → 0 | 约 7 秒 | 通过 |
| 2027-01-02 | `binance_exec_cta2024_902_15` | 73 秒 | 644 MB → 0 | 约 6 秒 | 通过 |
| 2027-01-02 | `binance_exec_trade04` | 50 秒 | 751 MB → 0 | 约 7 秒 | 通过 |
| 2027-01-02 | `binance_exec_trade02` | 76 秒 | 769 MB → 0 | 约 7 秒 | 通过 |
| 2027-01-02 | `binance_exec_trade13` | 71 秒 | 837 MB → 0 | 约 6 秒 | 通过 |
| 2027-01-02 | `binance_exec_fxhb_min_26` | 70 秒 | 922 MB → 0 | 约 8 秒 | 通过 |
| 2027-01-02 | `binance_exec_dzy_cta_alpha_16` | 76 秒 | 1012 MB → 0 | 约 10 秒 | 通过 |
| 2027-01-02 | `binance_exec_xy_lxy21_05` | 74 秒 | 1124 MB → 0 | 约 10 秒 | 通过 |
| 2027-01-02 | `binance_exec_trade09` | 73 秒 | 1288 MB → 0 | 约 9 秒 | 通过 |
| 2027-01-02 | `binance_exec_trade06` | 73 秒 | 1601 MB → 0 | 约 10 秒 | 通过 |
| 2027-01-02 | `binance_exec_trade08` | 79 秒 | 1727 MB → 0 | 约 13 秒 | 通过 |
| 2027-01-02 | `binance_exec_trade11` | 64 秒 | 1786 MB → 0 | 约 13 秒 | 通过 |
| 2027-01-02 | `binance_exec_trade10` | 74 秒 | 1798 MB → 0 | 约 12 秒 | 通过 |
| 2027-01-02 | `binance_exec_trade12` | 76 秒 | 1927 MB → 0 | 约 12 秒 | 通过 |
| 2027-01-02 | `binance_exec_trade07` | 86 秒 | 3523 MB → 0 | 约 22 秒 | 通过 |
| 2027-01-02 | `binance_exec_lgq_rx04_23` | 82 秒 | 215 MB → 0 | 约 3 秒 | 首个 RapidX 账户，只换 `persist_manager`，持仓不变，通过 |

重启后 Viz 快照可能重新列出 Exec 之前未显示的历史零头（701_pan_20、pan_zy_group27_21、
trade03 出现过）。与交易所持仓和 Manager 账本一致、且没有新委托，就不是漏记。

### 漏记成交的补录

`binance_exec_pan_zy_group27_21` 的 1000PEPEUSDT 在 Manager 账本里比交易所多 41285：2026-12-06
21:55:14 UTC 的两笔卖出（订单 64947978006 / 64947978010，数量 19000 / 22285）只进了
`trade_updates_unmatched`，没有进 `uniform_orders`。2027-01-02 按上面的顺序停机 67 秒，在
`persist_manager` 停止后用 `native_fill_import` 补录：先在副本上演练，再 dry-run（新增 2）、
`--apply --backup`、重复 dry-run（新增 0）。补录后交易所、Exec 和 Manager 的数量一致。
重启后核对账本时，如果差异不随时间消失，先查 `trade_updates_unmatched`，再对照交易所成交。
