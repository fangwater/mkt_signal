#!/usr/bin/env python3
"""国内期货 CTA 操作脚本：平仓、上线、改因子、改品种合成、立即重算、新增品种。

三个实例，按类型分为时序（time-series）和截面（cross-sectional），用 --instance 选择（默认 time-series/01）：
  time-series/01      cn-futures-time-series-01，创元实盘时序 CTA，http://127.0.0.1:19401，下面的全部命令
  time-series/02      cn-futures-time-series-02，时序 CTA（新因子库，推送 paper02），
                      http://127.0.0.1:19403，命令同 time-series/01，例如 ctl -i time-series/02 status
  cross-sectional/01  cn-futures-cross-sectional-01，截面组合（化工/黑色/有色/油脂/硅/全商品，45 个商品，推送 paper01），
                      http://127.0.0.1:19402，支持 list / show / status / online / flatten / roster，例如
        ctl -i cross-sectional/01 list
        ctl -i cross-sectional/01 flatten SA            # SA 在所有组合的目标为 0（仍参加中位数）
                      每个组合满仓的名义金额是配置里的 notional_per_product，没有逐品种手数可改。
公网面板 http://<云端>/cta-cn-futures/<类型>/<编号>/，与此处名称一致。

所有操作都通过 worker 的控制接口（默认 http://127.0.0.1:19401）完成，本脚本不直接改任何文件。
只依赖 Python 3.9+ 标准库。完整操作手册：`ctl manual`（写在本脚本里，无需其他文件）。

前置条件
  - worker（PM2 进程 cn-futures-time-series-01）正在运行。
  - 写入凭据默认读取 <部署根目录>/<实例>/data/config-access-token（查询类命令不需要 token）；
    部署根目录是 10.61.10.32 的 /mnt/data/fanghaizhou，可用环境变量 CN_CTA_ROOT 指定。
  - 接口地址已写死为 http://127.0.0.1:19401（只监听本机），所以要在部署 worker 的机器（10.61.10.32）上运行。
  - 可用 --url / --token-file 或环境变量 CN_CTA_URL / CN_CTA_TOKEN_FILE 指向其他实例。

基本规则（执行前请先了解）
  - v3（默认）：每个品种只有一个仓位。各因子按自己的频段计算，每根 1min bar 收盘时
    对所有在交易频段的因子方向等权平均，按合成阈值决定方向，持有"品种手数"。
  - 没有信号的仓位一律为 0：下线的品种、关闭或删除的频段，持仓按 0 平掉。
  - 手动操作立即推送给 Manager；非交易时段提交的，Exec 在下一个开盘时执行
    （有夜盘的品种 21:00，其余 9:00）。在开盘前再次修改，以最后一次为准。
  - 会改动仓位的命令执行前会列出影响并要求确认；加 -y 跳过确认（非交互环境必须加）。
  - --dry-run：只校验，不做任何修改。--no-recompute：只保存，不立即重算。

命令一览                                                      是否可能触发交易
  list                          品种列表、在线状态、品种仓位        否
  show 品种                      单个品种的各频段因子与品种合成       否
  status [品种]                  实时状态与推送给 Manager 的目标      否
  roster 品种...                 只交易这些品种，其余全部下线平仓      是
  flatten 品种...                下线并按 0 平仓（因子配置保留）       是
  online 品种...                 上线（从空仓开始，按当前信号建仓）    是
  factors 品种 频段 --rules 文件   替换该频段的因子规则并立即重算        是
  factors 品种 频段 --disable|--enable|--remove   关闭 / 启用 / 删除频段   是
                                （v3 下关闭或删除的频段因子不再参与平均，品种仓位随之重新评估）
  aggregate 品种 [--lots N|auto] [--algorithm v3|mean|per_frequency] [阈值...]   是
  recompute [品种...] [--freq 频段]   立即重算最后一根已收盘 bar         是
  add 品种 [频段 --rules 文件]     新增本实例没有的品种（下线状态）      否（上线后才交易）
  config get [文件]              导出整份配置                       否
  config put 文件                整份覆盖配置（缺少的品种会下线平仓）  是
  manager [--sync]               Manager 自动绑定状态 / 立即对齐       否
  manual                        打印完整操作手册                    否

常用示例（ctl 指本脚本：交付目录里的 ./ctl，或 python3 cta_cn_futures_ctl.py）
  ctl list
  ctl show RB
  ctl roster V FU RB JM J HC SF SM FG ZN PB NI SN AO SS LC   # 只交易这些品种
  ctl flatten FU                                           # FU 下线平仓
  ctl online FU                                            # FU 重新上线
  ctl factors RB 1h --rules rb_1h.json --dry-run           # 先校验
  ctl factors RB 1h --rules rb_1h.json                     # 再保存并重算
  ctl factors RB 5min --disable                            # 关闭 5min 频段（其因子不再参与平均）
  ctl aggregate AP --lots 2                                # 品种手数 2 手
  ctl aggregate RB --open-long 0.6 --close-long -0.1       # 调合成阈值
  ctl recompute RB                                         # 立即重算 RB
  ctl add SC 1h --rules sc_1h.json && ctl online SC        # 新增品种，预热后上线

因子规则文件（--rules，传 - 表示从标准输入读取）是 JSON 数组：
  [{"factor":"baseline_075","sign":1,"NQ":"0.20/0.80"},
   {"factor":"baseline_075","sign":1,"NQ":"0.50/0.50","id":"baseline_075_breakout"}]
  factor 因子名；sign 方向 1 或 -1；NQ 填 "关"、"0.50" 或 "0.20/0.80"；
  同一个因子出现多次时，每条必须填不同的 id。

输出与退出码
  成功时打印每个品种的结果：品种仓位（实际推送的目标），以及各频段自身结果（仅参考）。
  频段结果：已重算 / 已按 0 清仓 / 预热中（等下一根 bar）/ 未交易 / 未变化。
  失败时打印问题清单、原因和该接口的正确示例，什么都不会被修改。
  退出码：0 成功；1 请求被拒绝、部分品种失败或已取消；2 命令参数错误。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

DEFAULT_URL = "http://127.0.0.1:19401"
# The workers run on 10.61.10.32 under /mnt/data/fanghaizhou, not in the user's home.
PRODUCTION_ROOT = Path("/mnt/data/fanghaizhou")
DEPLOY_ROOT = Path(
    os.environ.get("CN_CTA_ROOT")
    or (PRODUCTION_ROOT if (PRODUCTION_ROOT / "cn-futures-time-series-01").is_dir() else Path.home())
)
DEFAULT_TOKEN = DEPLOY_ROOT / "cn-futures-time-series-01" / "data" / "config-access-token"
# Named like the public panel paths /cta-cn-futures/<kind>/<NN>/.
INSTANCES = {
    "time-series/01": {"url": DEFAULT_URL, "dir": "cn-futures-time-series-01", "linear": False},
    "time-series/02": {"url": "http://127.0.0.1:19403", "dir": "cn-futures-time-series-02", "linear": False},
    "cross-sectional/01": {"url": "http://127.0.0.1:19402", "dir": "cn-futures-cross-sectional-01", "linear": True},
}
# A delivered copy may carry the instances' access tokens here, for a user who
# cannot read the token files; the repository copy keeps it empty (never commit
# a token). An explicit --token-file or CN_CTA_TOKEN_FILE still takes precedence.
EMBEDDED_TOKENS: dict[str, str] = {}
FREQUENCIES = ("1h", "1min", "5min", "15min", "day")
RESULTS = {
    "recomputed": "已重算",
    "zeroed": "已按 0 清仓",
    "warming": "预热中",
    "disabled": "未交易",
    "unchanged": "未变化",
}

MANUAL = """\
cn-futures-time-series-01 操作手册
==========================

下文 ctl 指本脚本：交付目录里的 `./ctl`（或 `python3 cta_cn_futures_ctl.py`）。
实例：10.61.10.32 的 /mnt/data/fanghaizhou/cn-futures-time-series-01，PM2 进程 cn-futures-time-series-01，接口 http://127.0.0.1:19401。


一、基本规则
------------
1. 一个品种一个仓位（v3，默认）
   - 各因子仍按自己配置的频段计算：1h 因子用小时 bar，15min 因子用 15 分钟 bar。
   - 每根实时 1min bar 收盘时，以及任一频段决策、有人手动操作时，把该品种所有在交易频段
     的因子方向（-1 / 0 / 1）等权平均，再按"品种合成阈值"决定方向：
       均值 > 开多阈值（默认 0.5）开多；均值 < 开空阈值（默认 -0.5）开空；
       持多且均值 < 平多阈值（默认 -0.2）平多；持空且均值 > 平空阈值（默认 0.2）平空；先平再开。
   - 持仓 = 方向 × 品种手数。品种手数默认取各频段配置中的最大手数（AP、LC 为 2，其余 1），
     可用 `ctl aggregate 品种 --lots N` 单独设定。
   - Manager 里每个品种只有一个成员 <组>-summary，例如 cn-futures-01-rb-summary。
   - 想让某品种恢复"每个频段各自持仓"，用 `ctl aggregate 品种 --algorithm per_frequency`。

2. 没有信号的仓位一律为 0
   - 下线的品种按 0 平掉全部持仓；v3 下关闭或删除的频段，其因子不再参与平均。
   - 被清零的记录先归档到 data/products/<品种>/archive/ 再写成空仓；重新上线从空仓开始。

3. 生效时间
   - 手动操作立即推送给 Manager，不等行情。
   - 非交易时段提交的，Exec 在下一个开盘时执行：有夜盘的品种 21:00，其余 9:00。
   - 开盘前再次修改，以最后一次为准。
   - bar 收盘时的自动决策仍只在行情 live 时发生。

4. Manager 绑定自动完成
   - 正在交易的品种会自动在 Manager 里加好 <组>-summary 成员；新组自动生成推送 token
     （存到 data/manager-tokens/，已有 token 的组不会重新生成）。
   - 不再使用、并且 Exec 与 Manager 中都已归零的旧成员，会被自动停止并删除；
     组里始终保留至少一个正在使用的成员。
   - 某成员在本地有仓位但 Manager 里还没绑定时，该组的推送会等待绑定完成，避免误平仓。


二、命令详解
------------
所有会改动仓位的命令：先列出影响并要求确认，-y 跳过确认；--dry-run 只校验；
--no-recompute 只保存不立即重算；--json 输出接口原始 JSON（可写在命令前或命令后）。

查看
  ctl list                  全部品种：交易所、在线/下线、状态、品种仓位
  ctl show RB               RB 的品种合成、各频段（启用/关闭、算法、规则）
  ctl status                全部品种的实时状态、推送给 Manager 的目标、推送错误
  ctl status V              单个品种
  ctl manager               Manager 自动绑定状态（state 为 ok 表示正常）

设定交易品种
  ctl roster V FU RB --dry-run     先看：哪些保持、哪些上线、哪些下线平仓
  ctl roster V FU RB               只交易这些品种；其余全部下线并按 0 平仓
  ctl flatten FU                   FU 下线并平仓（因子配置保留）
  ctl online FU                    FU 上线：从空仓开始，立即按当前信号建仓

改因子（只影响指定的频段，其他频段不变；保存后立即重算并推送）
  ctl factors RB 1h --rules rb_1h.json --dry-run     先校验
  ctl factors RB 1h --rules rb_1h.json               保存（给了规则即启用该频段）
  ctl factors RB 5min --disable                      关闭频段（规则保留）
  ctl factors RB 5min --enable                       重新启用
  ctl factors RB 5min --remove                       删除频段（规则不保留）
  cat rules.json | ctl factors RB 15min --rules -    从标准输入读规则

改品种合成
  ctl aggregate AP --lots 2                          品种手数 2 手
  ctl aggregate AP --lots auto                       恢复为各频段配置的最大手数
  ctl aggregate RB --open-long 0.6 --open-short -0.6 --close-long -0.1 --close-short 0.1
  ctl aggregate RB --algorithm per_frequency         改回每个频段各自持仓（v3 为默认）

立即重算（以最后一根已收盘 bar 为准，从该 bar 决策前的仓位重新算，重复执行结果不变）
  ctl recompute                    全部品种
  ctl recompute RB V --freq 1h     指定品种和频段

新增品种（本实例没有的品种）
  ctl add SC 1h --rules sc_1h.json  确认品种有效、主力合约服务能返回该品种后，
                                    写配置、启动并预热；新品种处于下线状态
  ctl status SC                    等 phase 不再是 warming
  ctl online SC                    上线后自动在 Manager 建组、成员和 token
  注意：Manager 每个账户最多 64 个组、128 个成员。

整份配置
  ctl config get whole.json        导出（格式与 put 相同）
  ctl config put whole.json --dry-run
  ctl config put whole.json        覆盖：文件里没有的品种下线平仓、没有的频段删除，
                                   确认前会列出将被下线的品种


三、因子规则文件
----------------
JSON 数组，每条一个因子：
  [{"factor":"baseline_075","sign":1,"NQ":"0.20/0.80"},
   {"factor":"baseline_075","sign":1,"NQ":"0.50/0.50","id":"baseline_075_breakout"}]
  factor  因子名
  sign    方向：1 或 -1
  NQ      "关"、"0.50" 或 "0.20/0.80"（两个数都在 0 到 1 之间）
  id      同一个因子出现多次时，每条必须填不同的 id（字母、数字、下划线）
频段其他参数（lots_per_rule、position_algorithm、entry、exits、combination）不在规则文件里，
保持原值；v3 下频段自己的 lots_per_rule 和 combination 不参与交易。


四、输出与错误
--------------
成功时：
  FU: 下线，品种仓位 0 手（fu2701，v3 1 手/方向）
       1min: 已按 0 清仓，未交易，本频段目标（仅参考） SHFE:fu2701=0
  "品种仓位"是实际推送给 Manager 的目标；"本频段目标"是该频段单独计算的结果，只作参考。
  频段结果：已重算 / 已按 0 清仓 / 预热中（等下一根 bar）/ 未交易 / 未变化。

失败时（什么都不会被修改）：
  失败（HTTP 400）
    invalid request; nothing was changed
    - AP 5min: rule baseline_105 has sign 2; use -1 or 1
  请求格式不对时还会打印"原因"（具体字段或行列）和该接口的"正确示例"。
  401：token 缺失或错误；404：品种或接口不存在；某个品种执行失败时显示"失败 - 原因"，
  其他品种照常执行。

退出码：0 成功；1 请求被拒绝、部分品种失败或已取消；2 命令参数错误。


五、故障排查
------------
  推送错误 waiting for Manager to bind [...]
      成员还没在 Manager 绑定；执行 `ctl manager` 看错误，`ctl manager --sync` 立即对齐。
  ctl manager 显示登录失败
      检查实例配置 publication.manager_login 指向的文件：路径、权限 0600、账户密码。
  新增品种报 dominant contract unavailable
      主力合约服务（127.0.0.1:18313）没有返回该品种，先确认主力服务。
  品种一直 warming
      历史数据预热中，或 Market Replay / gRPC 不可用；`ctl status 品种` 看错误。
  重算显示"预热中"
      该频段还没有一根因子全部就绪的已收盘 bar，等下一根 bar。
  下线后 Exec 仍有持仓
      非交易时段推送的 0 在开盘后执行；查看 Manager 计划与 Exec 日志。
  cannot reach http://127.0.0.1:19401
      worker 没有运行：`pm2 status cn-futures-time-series-01`，日志 `pm2 logs cn-futures-time-series-01`。


六、运维要点（部署 worker 新版本时）
-----------------------------------
  1. 时间：交易时段内或 17:00 以后；收盘后到 17:00 之间 --preflight 会失败
     （历史数据要等 Market Replay 的日终任务）。
  2. 备份：cta-cn-futures 二进制、config/、data/、env.sh 一起备份；
     回滚时三者一起恢复（新版本写过的记录旧版本读不了）。
  3. 配置：config/cta_cn_futures.json 的 publication.manager_login 指向 Manager 登录文件，
     缺少它自动绑定关闭，新成员不会绑定，相关组会一直等待、不推送。
  4. 步骤：pm2 stop cn-futures-time-series-01 → 换二进制 → source env.sh →
     ./cta-cn-futures --config config/cta_cn_futures.json --check → 同样加 --preflight →
     pm2 start cn-futures-time-series-01 → `ctl manager`（state ok）→ `ctl list` / `ctl status` 核对。
  5. 接口：本脚本调用 http://127.0.0.1:19401/api/...；`curl 127.0.0.1:19401/api` 列出全部接口和示例。
"""


class ApiError(Exception):
    def __init__(self, status: int, body):
        super().__init__(status)
        self.status = status
        self.body = body


class Client:
    def __init__(self, url: str, token_file: Path, embedded: str = ""):
        self.url = url.rstrip("/")
        self.token_file = token_file
        self.embedded = embedded

    def _token(self) -> str:
        if self.embedded:
            return self.embedded
        try:
            return self.token_file.read_text().strip()
        except OSError as error:
            sys.exit(f"cannot read access token {self.token_file}: {error}")

    def call(self, method: str, path: str, body=None):
        headers = {"Content-Type": "application/json"}
        if method != "GET":
            headers["Authorization"] = "Bearer " + self._token()
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(self.url + path, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=180) as response:
                raw = response.read()
        except urllib.error.HTTPError as error:
            raw = error.read()
            try:
                parsed = json.loads(raw or b"null")
            except ValueError:
                parsed = raw.decode(errors="replace")
            raise ApiError(error.code, parsed) from None
        except urllib.error.URLError as error:
            sys.exit(f"cannot reach {self.url}: {error.reason}")
        return json.loads(raw or b"null")

    def get(self, path: str):
        return self.call("GET", path)

    def post(self, path: str, body=None):
        return self.call("POST", path, {} if body is None else body)


def report_error(error: ApiError) -> int:
    body = error.body
    print(f"失败（HTTP {error.status}）", file=sys.stderr)
    if not isinstance(body, dict):
        if error.status == 404:
            print("  品种或接口不存在（用 `list` 查看本实例的品种）", file=sys.stderr)
        elif body:
            print("  " + str(body), file=sys.stderr)
        return 1
    if body.get("error"):
        print("  " + str(body["error"]), file=sys.stderr)
    for violation in body.get("violations") or []:
        where = violation.get("product", "")
        if violation.get("frequency"):
            where += " " + violation["frequency"]
        print(f"  - {where}: {violation.get('reason')}", file=sys.stderr)
    if body.get("detail"):
        print("  原因: " + str(body["detail"]), file=sys.stderr)
    if body.get("hint"):
        print("  提示: " + str(body["hint"]), file=sys.stderr)
    if body.get("expected"):
        print("  正确示例:", file=sys.stderr)
        print(json.dumps(body["expected"], ensure_ascii=False, indent=2), file=sys.stderr)
    return 1


def targets_text(targets) -> str:
    return ", ".join(f"{contract}={lots}" for contract, lots in (targets or {}).items()) or "无"


def outcome_text(outcome) -> str:
    if isinstance(outcome, dict):
        return "错误: " + str(outcome.get("error", outcome))
    return RESULTS.get(outcome, str(outcome))


def print_products(reply, raw: bool, only=None) -> int:
    """Prints the products acted on (others only when they failed)."""
    if raw:
        print(json.dumps(reply, ensure_ascii=False, indent=2))
    failed = False
    for symbol, row in sorted((reply or {}).get("products", {}).items()):
        if raw:
            failed |= "error" in row
            continue
        if "error" in row:
            failed = True
            print(f"{symbol}: 失败 - {row['error']}")
            continue
        if only is not None and symbol not in only:
            continue
        if row.get("created"):
            print(f"{symbol}: 已创建（{'在线' if row.get('enabled') else '下线'}），{row.get('state', '')}")
            continue
        state = "在线" if row.get("enabled") else "下线"
        summary = row.get("summary")
        line = f"{symbol}: {state}"
        if summary:
            line += f"，品种仓位 {summary['target_lots']} 手（{summary.get('contract') or '-'}，v3 {summary['lots']} 手/方向）"
        print(line)
        for frequency in FREQUENCIES:
            info = (row.get("frequencies") or {}).get(frequency)
            if not info:
                continue
            if frequency == "day":
                print(f"      day: {outcome_text(info.get('result'))}，{day_text(info)}")
                continue
            note = "（仅参考）" if summary else ""
            print(
                f"    {frequency:>5}: {outcome_text(info.get('result'))}，"
                f"{'交易中' if info.get('trading') else '未交易'}，本频段目标{note} {targets_text(info.get('target'))}"
            )
    manager = (reply or {}).get("manager")
    if manager and not raw:
        line = f"Manager 绑定: {manager.get('state')}"
        if manager.get("added"):
            line += f"，新增 {json.dumps(manager['added'], ensure_ascii=False)}"
        if manager.get("retired"):
            line += f"，清理 {json.dumps(manager['retired'], ensure_ascii=False)}"
        if manager.get("error"):
            line += f"，错误 {manager['error']}"
        print(line)
    return 1 if failed else 0


def confirm(question: str, yes: bool) -> None:
    if yes:
        return
    if not sys.stdin.isatty():
        sys.exit(question + "（非交互模式请加 -y）")
    if input(question + " [y/N] ").strip().lower() not in ("y", "yes"):
        sys.exit("已取消")


def load_json(path: str):
    text = sys.stdin.read() if path == "-" else Path(path).read_text()
    try:
        return json.loads(text)
    except ValueError as error:
        sys.exit(f"{path} 不是合法 JSON: {error}")


def symbols(values) -> list[str]:
    return [value.strip().upper() for value in values]


def cmd_list(client: Client, args) -> int:
    index = client.get("/api/products")
    state = client.get("/state")
    reports = {state.get("symbol"): state, **(state.get("products") or {})}
    if args.json:
        print(json.dumps({"products": index["products"], "state": state}, ensure_ascii=False, indent=2))
        return 0
    print(f"{index['name']}  共 {len(index['products'])} 个品种")
    for product in index["products"]:
        report = reports.get(product["symbol"]) or {}
        summary = report.get("summary") or {}
        position = f"{summary['target_lots']:+d} 手 {summary.get('contract') or ''}" if summary else "按频段"
        print(
            f"  {product['symbol']:<3} {product['exchange']:<5} {'在线' if product['enabled'] else '下线'}  "
            f"{report.get('phase', '-'):<12} {position}"
        )
    return 0


def day_text(day: dict) -> str:
    """日频：动量投票（如有）与新库日频规则各自的仓位。"""
    parts = []
    if day.get("factor"):
        vote = day.get("vote") or {}
        parts.append(f"{day['factor']} 截至 {vote.get('signal_day')} 投票 {vote.get('position')}")
    outcome = ((day.get("rule_state") or {}).get("outcome")) or {}
    for rule in outcome.get("rules") or []:
        name = rule.get("id") or rule.get("factor")
        quantile = rule.get("quantile")
        parts.append(
            f"{name} 截至 {outcome.get('signal_day')} 仓位 {rule.get('position'):+d}"
            f"（分位 {'-' if quantile is None else f'{quantile:.3f}'}）"
        )
    if day.get("rules") and day.get("rule_positions") is None:
        parts.append("下一交易日生效" if outcome else "日频规则未就绪")
    errors = [e for e in (day.get("error"), (day.get("rule_state") or {}).get("error")) if e]
    return "，".join(parts or ["无日频信号"]) + "".join(f"，错误 {e}" for e in errors)


def cmd_show(client: Client, args) -> int:
    detail = client.get(f"/api/products/{args.symbol.upper()}")
    if args.json:
        print(json.dumps(detail, ensure_ascii=False, indent=2))
        return 0
    aggregate = detail.get("aggregate") or {}
    print(f"{detail['symbol']} {detail['exchange']}  {'在线' if detail['enabled'] else '下线'}  组 {detail['strategy_group']}")
    print(
        f"  品种合成: {aggregate.get('algorithm', 'v3')}，手数 {detail['product_lots']}"
        f"{'' if aggregate.get('lots') else '（自动）'}，阈值 {json.dumps(aggregate.get('combination') or 'default')}"
    )
    for frequency in FREQUENCIES:
        spec = detail["frequencies"].get(frequency)
        configured = frequency in detail["configured"]
        if not configured:
            print(f"  {frequency:>5}: 未配置")
            continue
        print(
            f"  {frequency:>5}: {'启用' if spec['enabled'] else '关闭'}，{spec.get('position_algorithm', 'v3 日频投票')}，"
            f"{len(spec['rules'])} 条规则"
        )
        for rule in spec["rules"]:
            print(f"         {json.dumps(rule, ensure_ascii=False)}")
        if frequency == "1min" and detail.get("option_votes"):
            votes = detail["option_votes"]
            print(f"         另有期权因子同权投票: {', '.join(votes['factors'])}（来自 {votes['url']}）")
    return 0


def cmd_status(client: Client, args) -> int:
    path = f"/products/{args.symbol.lower()}/state" if args.symbol else "/state"
    state = client.get(path)
    if args.json:
        print(json.dumps(state, ensure_ascii=False, indent=2))
        return 0
    reports = [state] if args.symbol else [state, *(state.get("products") or {}).values()]
    for report in reports:
        summary = report.get("summary") or {}
        publication = report.get("manager_publication") or {}
        print(
            f"{report.get('symbol')}: {report.get('phase')}，live={report.get('live_ready')}"
            + (f"，品种仓位 {summary.get('target_lots')} 手 {summary.get('contract')}" if summary else "")
            + (f"，错误 {report['error']}" if report.get("error") else "")
        )
        day = (report.get("frequencies") or {}).get("day")
        if day:
            print(f"    day {day_text(day)}")
        for member, position in (report.get("strategies") or {}).items():
            print(f"    推送 {member}: {targets_text(position.get('targets'))}")
        if publication.get("error"):
            print(f"    Manager 推送: {publication['error']}")
    return 0


def cmd_switch(client: Client, args, enabled: bool) -> int:
    products = symbols(args.symbols)
    if not args.dry_run:
        action = "上线（从空仓开始，按当前信号建仓）" if enabled else "下线并按 0 平掉全部持仓"
        confirm(f"{', '.join(products)}: {action}，确认？", args.yes)
    reply = client.post(
        "/api/products/switch",
        {"products": {symbol: enabled for symbol in products}, "recompute": not args.no_recompute,
         "dry_run": args.dry_run},
    )
    if args.dry_run:
        print("校验通过，未做任何修改")
        return 0
    return print_products(reply, args.json, set(products))


def cmd_roster(client: Client, args) -> int:
    wanted = set(symbols(args.symbols))
    products = {row["symbol"]: row["enabled"] for row in client.get("/api/products")["products"]}
    unknown = sorted(wanted - set(products))
    if unknown:
        print(f"本实例没有这些品种: {', '.join(unknown)}（先用 `add` 创建）", file=sys.stderr)
        return 1
    turn_on = sorted(symbol for symbol in wanted if not products[symbol])
    turn_off = sorted(symbol for symbol, on in products.items() if on and symbol not in wanted)
    keep = sorted(symbol for symbol in wanted if products[symbol])
    print(f"交易列表 {len(wanted)} 个: {', '.join(sorted(wanted))}")
    print(f"  保持在线 {len(keep)} 个: {', '.join(keep) or '无'}")
    print(f"  上线 {len(turn_on)} 个（从空仓开始建仓）: {', '.join(turn_on) or '无'}")
    print(f"  下线并按 0 平仓 {len(turn_off)} 个: {', '.join(turn_off) or '无'}")
    if not turn_on and not turn_off:
        print("交易列表已经是这样，无需修改")
        return 0
    changes = {symbol: True for symbol in turn_on} | {symbol: False for symbol in turn_off}
    if not args.dry_run:
        confirm("按上面的列表执行，确认？", args.yes)
    reply = client.post(
        "/api/products/switch",
        {"products": changes, "recompute": not args.no_recompute, "dry_run": args.dry_run},
    )
    if args.dry_run:
        print("校验通过，未做任何修改")
        return 0
    return print_products(reply, args.json, set(changes))


def frequency_spec(client: Client, symbol: str, frequency: str, args) -> dict:
    detail = client.get(f"/api/products/{symbol}")
    spec = dict(detail["frequencies"][frequency])
    if args.rules:
        rules = load_json(args.rules)
        if not isinstance(rules, list):
            sys.exit("--rules 需要 JSON 数组")
        spec["rules"] = rules
    if args.enable:
        spec["enabled"] = True
    if args.disable:
        spec["enabled"] = False
    if args.lots is not None:
        spec["lots_per_rule"] = args.lots
    if args.algorithm:
        spec["position_algorithm"] = args.algorithm
    if args.enable and args.disable:
        sys.exit("--enable 和 --disable 不能同时使用")
    if not args.rules and not (args.enable or args.disable or args.lots or args.algorithm):
        sys.exit("没有要修改的内容：用 --rules / --enable / --disable / --lots / --algorithm")
    if args.rules and not args.disable:
        spec["enabled"] = True if spec["rules"] else False
    return spec


def cmd_factors(client: Client, args) -> int:
    symbol = args.symbol.upper()
    if args.frequency not in FREQUENCIES:
        sys.exit(f"频段只能是 {', '.join(FREQUENCIES)}")
    spec = None if args.remove else frequency_spec(client, symbol, args.frequency, args)
    if not args.dry_run:
        what = "删除（持仓按 0 平掉）" if args.remove else f"替换为 {len(spec['rules'])} 条规则，{'启用' if spec['enabled'] else '关闭'}"
        confirm(f"{symbol} {args.frequency}: {what}，保存后立即重算并推送，确认？", args.yes)
    reply = client.post(
        f"/api/products/{symbol}/factors",
        {"frequencies": {args.frequency: spec}, "recompute": not args.no_recompute, "dry_run": args.dry_run},
    )
    if args.dry_run:
        print("校验通过，未做任何修改")
        return 0
    return print_products(reply, args.json, {symbol})


def cmd_aggregate(client: Client, args) -> int:
    symbol = args.symbol.upper()
    if args.algorithm is None and args.lots is None and all(
        getattr(args, key) is None for key in ("open_long", "open_short", "close_long", "close_short")
    ):
        sys.exit("没有要修改的内容：用 --algorithm / --lots / --open-long / --open-short / --close-long / --close-short")
    if args.lots not in (None, "auto") and not args.lots.isdigit():
        sys.exit("--lots 填正整数或 auto")
    detail = client.get(f"/api/products/{symbol}")
    aggregate = dict(detail.get("aggregate") or {})
    combination = dict(
        aggregate.get("combination") or {"open_long": 0.5, "open_short": -0.5, "close_long": -0.2, "close_short": 0.2}
    )
    if args.algorithm:
        aggregate["algorithm"] = args.algorithm
    if args.lots == "auto":
        aggregate.pop("lots", None)
    elif args.lots is not None:
        aggregate["lots"] = int(args.lots)
    for key in ("open_long", "open_short", "close_long", "close_short"):
        value = getattr(args, key)
        if value is not None:
            combination[key] = value
    aggregate["combination"] = combination
    aggregate.setdefault("algorithm", "v3")
    if not args.dry_run:
        confirm(f"{symbol} 品种合成改为 {json.dumps(aggregate, ensure_ascii=False)}，立即重算并推送，确认？", args.yes)
    reply = client.post(
        f"/api/products/{symbol}/factors",
        {"frequencies": {}, "aggregate": aggregate, "recompute": not args.no_recompute, "dry_run": args.dry_run},
    )
    if args.dry_run:
        print("校验通过，未做任何修改")
        return 0
    return print_products(reply, args.json, {symbol})


def cmd_recompute(client: Client, args) -> int:
    body = {}
    if args.symbols:
        body["products"] = symbols(args.symbols)
    if args.freq:
        body["frequencies"] = args.freq
    if not args.yes:
        confirm(f"立即重算 {', '.join(body.get('products', ['全部品种']))}（新目标会立即推送），确认？", args.yes)
    return print_products(client.post("/api/recompute", body), args.json)


def cmd_add(client: Client, args) -> int:
    symbol = args.symbol.upper()
    existing = {row["symbol"] for row in client.get("/api/products")["products"]}
    if symbol in existing:
        print(f"{symbol} 已在本实例中；修改因子请用 `factors {symbol} 频段 --rules 文件`", file=sys.stderr)
        return 1
    frequencies = {}
    if args.frequency:
        if args.frequency not in FREQUENCIES or not args.rules:
            sys.exit("add SYMBOL FREQ --rules FILE：频段需为 1h/1min/5min/15min/day，并提供规则")
        rules = load_json(args.rules)
        frequencies[args.frequency] = {"enabled": bool(rules), "rules": rules}
    reply = client.post(
        f"/api/products/{symbol}/factors",
        {"frequencies": frequencies, "recompute": False, "dry_run": args.dry_run},
    )
    if args.dry_run:
        print("校验通过，未做任何修改")
        return 0
    code = print_products(reply, args.json, {symbol})
    if code == 0 and not args.json:
        print(f"{symbol} 以下线状态创建；预热完成、确认因子后执行 `online {symbol}` 上线。")
    return code


def cmd_config(client: Client, args) -> int:
    if args.action == "get":
        text = json.dumps(client.get("/api/config"), ensure_ascii=False, indent=2) + "\n"
        if args.file:
            Path(args.file).write_text(text)
            print(f"已写入 {args.file}")
        else:
            sys.stdout.write(text)
        return 0
    if not args.file:
        sys.exit("config put FILE")
    body = load_json(args.file)
    if not isinstance(body, dict) or "products" not in body:
        sys.exit("文件需要 {\"products\": {...}}，可先用 `config get FILE` 导出再修改")
    body["dry_run"] = args.dry_run
    body.setdefault("recompute", not args.no_recompute)
    if not args.dry_run:
        current = {symbol for symbol, spec in client.get("/api/config")["products"].items() if spec.get("enabled")}
        wanted = {symbol for symbol, spec in body["products"].items() if spec.get("enabled")}
        off = sorted(current - wanted)
        confirm(
            "整份覆盖配置"
            + (f"；以下品种将下线并按 0 平仓: {', '.join(off)}" if off else "")
            + "，确认？",
            args.yes,
        )
    reply = client.post("/api/config", body)
    if args.dry_run:
        print("校验通过，未做任何修改")
        return 0
    return print_products(reply, args.json)


def cmd_manual(client: Client, args) -> int:
    sys.stdout.write(MANUAL)
    return 0


def cmd_manager(client: Client, args) -> int:
    reply = client.post("/api/manager/sync") if args.sync else client.get("/api/manager")
    print(json.dumps(reply, ensure_ascii=False, indent=2))
    return 0 if reply.get("state") in ("ok", "pending", "disabled") else 1


# ---------------------------------------------------------------- instance 02
# The cross-sectional instance: per-portfolio positions sized by notional; a
# product's target is the sum over the portfolios holding it. Its only panel
# setting is each product's switch.


def linear_rows(client: Client):
    index = client.get("/api/products")
    state = client.get("/state")
    return index, state, state.get("products") or {}


def linear_line(symbol: str, row: dict, enabled: bool) -> str:
    lots = row.get("net_lots")
    parts = "  ".join(
        f"{held.get('label', name)} {held.get('units', 0):+.2f}={held.get('lots', 0):+d}手"
        for name, held in (row.get("portfolios") or {}).items()
    )
    return (
        f"  {symbol:<3} {'在线' if enabled else '下线'}  "
        f"目标 {'-' if lots is None else format(lots, '+d')} 手 {row.get('contract') or ''}  {parts}"
    )


def linear_list(client: Client, args) -> int:
    index, state, rows = linear_rows(client)
    if args.json:
        print(json.dumps({"products": index["products"], "state": state}, ensure_ascii=False, indent=2))
        return 0
    print(f"{index['name']}  共 {len(index['products'])} 个品种，信号日 {state.get('signal_day')}（用于下一交易日）")
    for product in index["products"]:
        print(linear_line(product["symbol"], rows.get(product["symbol"]) or {}, product["enabled"]))
    return 0


def linear_show(client: Client, args) -> int:
    symbol = args.symbol.upper()
    detail = client.get(f"/api/products/{symbol}")
    if args.json:
        print(json.dumps(detail, ensure_ascii=False, indent=2))
        return 0
    print(f"{detail['exchange']} {symbol}  {'在线' if detail['enabled'] else '下线'}  {detail.get('position_text')}")
    status = detail.get("factor_status") or {}
    columns = status.get("columns") or []
    for values in status.get("rows") or []:
        cells = dict(zip(columns, values))
        print(
            f"  {cells.get('组合')} {cells.get('因子')}  因子值 {cells.get('因子值')}  中位数 {cells.get('组合中位数')}  "
            f"当前信号 {cells.get('当前信号')}  近5日 {cells.get('近5日信号')}  "
            f"仓位 {cells.get('仓位')}  目标手数 {cells.get('目标手数')}"
        )
    return 0


def linear_status(client: Client, args) -> int:
    state = client.get("/state")
    if args.json:
        print(json.dumps(state, ensure_ascii=False, indent=2))
        return 0
    print(
        f"{state.get('name')}  就绪 {state.get('ready')}  信号日 {state.get('signal_day')}"
        + (f"  错误 {state['error']}" if state.get("error") else "")
        + (f"  配置错误 {state['config_error']}" if state.get("config_error") else "")
        + (f"  等待数据 {json.dumps(state['waiting_for'], ensure_ascii=False)}" if state.get("waiting_for") else "")
    )
    rows = state.get("products") or {}
    wanted = [args.symbol.upper()] if args.symbol else sorted(rows)
    for symbol in wanted:
        if symbol not in rows:
            print(f"本实例没有品种 {symbol}", file=sys.stderr)
            return 1
        print(linear_line(symbol, rows[symbol], rows[symbol].get("enabled", True)))
    return 0


def linear_write(client: Client, args, changes: dict[str, dict], question: str) -> int:
    if args.dry_run:
        for symbol, change in changes.items():
            print(f"  {symbol}: {json.dumps(change, ensure_ascii=False)}")
        print("未做任何修改（--dry-run）")
        return 0
    confirm(question, args.yes)
    for symbol, change in changes.items():
        detail = client.post("/api/config", {"symbol": symbol, **change})
        print(f"  {symbol}: {detail.get('position_text')}")
    return 0


def linear_switch(client: Client, args, enabled: bool) -> int:
    products = symbols(args.symbols)
    action = "上线（按当前仓位恢复目标）" if enabled else "下线，目标为 0（仍参加截面中位数）"
    return linear_write(
        client, args, {symbol: {"enabled": enabled} for symbol in products}, f"{', '.join(products)}: {action}，确认？"
    )


def linear_roster(client: Client, args) -> int:
    wanted = set(symbols(args.symbols))
    products = {row["symbol"]: row["enabled"] for row in client.get("/api/products")["products"]}
    unknown = sorted(wanted - set(products))
    if unknown:
        print(f"本实例没有这些品种: {', '.join(unknown)}", file=sys.stderr)
        return 1
    changes = {symbol: {"enabled": True} for symbol in sorted(wanted) if not products[symbol]}
    changes |= {symbol: {"enabled": False} for symbol, on in sorted(products.items()) if on and symbol not in wanted}
    if not changes:
        print("交易列表已经是这样，无需修改")
        return 0
    return linear_write(client, args, changes, "按上面的列表执行，确认？")


def linear_aggregate(client: Client, args) -> int:
    sys.exit("截面组合按名义金额折手（配置 notional_per_product），没有逐品种的手数或合成参数可改")


LINEAR_HANDLERS = {
    "list": linear_list,
    "show": linear_show,
    "status": linear_status,
    "online": lambda c, a: linear_switch(c, a, True),
    "flatten": lambda c, a: linear_switch(c, a, False),
    "roster": linear_roster,
    "aggregate": linear_aggregate,
}


def main() -> int:
    parser = argparse.ArgumentParser(
        prog="cta_cn_futures_ctl.py",
        description="cn-futures-time-series-01 操作脚本（下方为简要说明，完整手册见 `manual` 命令）",
        epilog=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "-i", "--instance", choices=sorted(INSTANCES),
        default=os.environ.get("CN_CTA_INSTANCE", "time-series/01"),
        help="实例：time-series/01 创元时序（默认）、time-series/02 推送 paper02、cross-sectional/01 黑色截面",
    )
    parser.add_argument("--url", default=os.environ.get("CN_CTA_URL"), help="实例接口地址（默认按 --instance）")
    parser.add_argument(
        "--token-file",
        type=Path,
        default=None,
        help=f"访问 token 文件（默认读取 {DEFAULT_TOKEN}）",
    )
    parser.add_argument("--json", action="store_true", help="输出接口原始 JSON")
    sub = parser.add_subparsers(dest="command", required=True, metavar="命令")

    def command(name: str, text: str, examples: str):
        p = sub.add_parser(
            name, help=text, description=text, epilog="示例:\n" + examples,
            formatter_class=argparse.RawDescriptionHelpFormatter,
        )
        # Also accepted after the command: `status RB --json`.
        p.add_argument("--json", action="store_true", default=argparse.SUPPRESS, help="输出接口原始 JSON")
        return p

    def writes(p, recompute=True):
        p.add_argument("-y", "--yes", action="store_true", help="不再询问确认（非交互环境必须加）")
        p.add_argument("--dry-run", action="store_true", help="只校验，不做任何修改")
        if recompute:
            p.add_argument("--no-recompute", action="store_true", help="只保存，不立即重算（等下一根 bar）")

    command("list", "品种列表、在线状态与品种仓位", "  ctl list")
    p = command("show", "单个品种的各频段因子与品种合成", "  ctl show RB")
    p.add_argument("symbol", metavar="品种")
    p = command("status", "实时状态与推送给 Manager 的目标；不填品种显示全部", "  ctl status\n  ctl status V")
    p.add_argument("symbol", nargs="?", metavar="品种")
    p = command(
        "roster",
        "只交易列出的品种：未上线的上线（从空仓开始），其余全部下线并按 0 平仓",
        "  ctl roster V FU RB --dry-run   # 先看会上线、下线哪些品种\n  ctl roster V FU RB",
    )
    p.add_argument("symbols", nargs="+", metavar="品种")
    writes(p)
    p = command("flatten", "下线并按 0 平掉全部持仓（因子配置保留，可随时 online）", "  ctl flatten FU\n  ctl flatten FU V -y")
    p.add_argument("symbols", nargs="+", metavar="品种")
    writes(p)
    p = command("online", "上线：从空仓开始，并立即按当前信号建仓", "  ctl online FU")
    p.add_argument("symbols", nargs="+", metavar="品种")
    writes(p)
    p = command(
        "factors",
        "修改一个频段：替换因子规则、关闭/启用或删除该频段；保存后立即重算并推送",
        "  ctl factors RB 1h --rules rb_1h.json --dry-run\n  ctl factors RB 1h --rules rb_1h.json\n"
        "  ctl factors RB 5min --disable\n  ctl factors RB 5min --remove\n"
        "  cat rules.json | ctl factors RB 15min --rules -",
    )
    p.add_argument("symbol", metavar="品种")
    p.add_argument("frequency", metavar="频段", help="1h / 1min / 5min / 15min / day")
    p.add_argument("--rules", metavar="文件", help="因子规则 JSON 数组文件，- 表示从标准输入读取；给了规则即启用该频段")
    p.add_argument(
        "--remove", action="store_true",
        help="删除该频段（规则不保留）；v3 下其因子不再参与品种仓位，按频段模式下该频段按 0 平仓",
    )
    p.add_argument("--enable", action="store_true", help="启用该频段")
    p.add_argument(
        "--disable", action="store_true",
        help="关闭该频段（规则保留）；v3 下其因子不再参与品种仓位，按频段模式下该频段按 0 平仓",
    )
    p.add_argument("--lots", type=int, help="该频段的 lots_per_rule（仅按频段模式生效；v3 用品种手数）")
    p.add_argument("--algorithm", choices=("v0", "v1", "v2"), help="该频段的 position_algorithm")
    writes(p)
    p = command(
        "aggregate",
        "修改品种合成：合成方式、品种手数、合成开平阈值（作用于全部因子方向的平均值）",
        "  ctl aggregate AP --lots 2\n  ctl aggregate AP --lots auto     # 取各频段配置的最大手数\n"
        "  ctl aggregate RB --open-long 0.6 --open-short -0.6\n  ctl aggregate RB --algorithm per_frequency",
    )
    p.add_argument("symbol", metavar="品种")
    p.add_argument("--algorithm", choices=("v3", "mean", "per_frequency"), help="v3（默认，品种一个仓位，均值过开平阈值）、mean（目标 = 均值×手数四舍五入，不过阈值）或 per_frequency（每个频段各自持仓）")
    p.add_argument("--lots", help="品种手数（正整数），或 auto")
    for key, text in (
        ("open_long", "均值高于此值开多（默认 0.5）"),
        ("open_short", "均值低于此值开空（默认 -0.5）"),
        ("close_long", "持多且均值低于此值平多（默认 -0.2）"),
        ("close_short", "持空且均值高于此值平空（默认 0.2）"),
    ):
        p.add_argument("--" + key.replace("_", "-"), dest=key, type=float, help=text)
    writes(p)
    p = command(
        "recompute",
        "立即重算最后一根已收盘 bar 并推送（重复执行结果不变）；不填品种表示全部",
        "  ctl recompute RB\n  ctl recompute RB V --freq 1h\n  ctl recompute -y",
    )
    p.add_argument("symbols", nargs="*", metavar="品种")
    p.add_argument("--freq", action="append", choices=FREQUENCIES, help="只重算这些频段，可重复")
    p.add_argument("-y", "--yes", action="store_true", help="不再询问确认")
    p = command(
        "add",
        "新增本实例没有的品种：写配置、启动并预热，处于下线状态；确认后用 online 上线",
        "  ctl add SC 1h --rules sc_1h.json\n  ctl online SC",
    )
    p.add_argument("symbol", metavar="品种")
    p.add_argument("frequency", nargs="?", metavar="频段")
    p.add_argument("--rules", metavar="文件", help="该频段的因子规则 JSON 数组")
    p.add_argument("--dry-run", action="store_true", help="只校验，不做任何修改")
    p = command(
        "config",
        "导出 / 整份覆盖配置（put 时缺少的品种下线平仓、缺少的频段删除）",
        "  ctl config get whole.json\n  ctl config put whole.json --dry-run\n  ctl config put whole.json",
    )
    p.add_argument("action", choices=("get", "put"), help="get 导出，put 覆盖")
    p.add_argument("file", nargs="?", metavar="文件")
    writes(p)
    p = command("manager", "Manager 自动绑定状态；--sync 立即对齐", "  ctl manager\n  ctl manager --sync")
    p.add_argument("--sync", action="store_true", help="立即对齐 Manager")
    command("manual", "打印完整操作手册", "  ctl manual | less")

    args = parser.parse_args()
    instance = INSTANCES[args.instance]
    explicit = args.token_file or os.environ.get("CN_CTA_TOKEN_FILE")
    token_file = Path(explicit) if explicit else DEPLOY_ROOT / instance["dir"] / "data" / "config-access-token"
    client = Client(
        args.url or instance["url"], token_file, "" if explicit else EMBEDDED_TOKENS.get(args.instance, "")
    )
    if instance["linear"] and args.command != "manual":
        handler = LINEAR_HANDLERS.get(args.command)
        if handler is None:
            print(
                f"实例 02 不支持 {args.command}：只有 {' / '.join(LINEAR_HANDLERS)}（因子固定，没有频段和重算）",
                file=sys.stderr,
            )
            return 2
        try:
            return handler(client, args)
        except ApiError as error:
            return report_error(error)
    handlers = {
        "list": cmd_list,
        "show": cmd_show,
        "status": cmd_status,
        "roster": cmd_roster,
        "flatten": lambda c, a: cmd_switch(c, a, False),
        "online": lambda c, a: cmd_switch(c, a, True),
        "factors": cmd_factors,
        "aggregate": cmd_aggregate,
        "recompute": cmd_recompute,
        "add": cmd_add,
        "config": cmd_config,
        "manager": cmd_manager,
        "manual": cmd_manual,
    }
    try:
        return handlers[args.command](client, args)
    except ApiError as error:
        return report_error(error)


if __name__ == "__main__":
    sys.exit(main())
