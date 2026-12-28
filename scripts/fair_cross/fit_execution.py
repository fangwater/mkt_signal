"""分所估计 GMM、KWW 和等待价值。先按日期切分，再拟合。"""
import argparse
import csv
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.optimize import least_squares

from execution_history import require
from execution_clocks import windows

H = np.array([6, 8, 50, 250, 1000, 5000])
VENUES = ("bitget", "gate")
BINS = [1.4, 3.4, 6.4]


def posterior(x, g):
    z = (x - g["center"]) / g["scale"]
    dx = z[:, None, :] - g["mean"]
    ll = np.log(g["prior"]) - .5 * (np.log(g["var"]) + dx ** 2 / g["var"]).sum(2)
    w = np.exp(ll - ll.max(axis=1, keepdims=True))
    return w / w.sum(axis=1, keepdims=True)


def retention_by_day(w, net, days):
    """固定已拟合的 GMM，仅对完整 RX 样本的状态条件均值做逐日删减。"""
    ok = np.isfinite(net)
    net, w, days = net[ok], w[ok], days[ok]
    unique, idx = np.unique(days, return_inverse=True)
    if not len(unique):
        return np.zeros(3), np.zeros(3), 0, 0
    mass, revenue = np.zeros((2, len(unique), 3))
    np.add.at(mass, idx, w)
    np.add.at(revenue, idx, w * net[:, None])
    def estimate(m, r):
        # 30 个同价差档的伪样本，缓解单个成分样本不足。
        return (r + 30 * r.sum() / m.sum()) / (m + 30)
    a, b = mass.sum(0), revenue.sum(0)
    mean = estimate(a, b)
    upper = mean.copy()
    if len(unique) > 1:
        for m, r in zip(mass, revenue):
            upper = np.maximum(upper, estimate(a - m, b - r))
    return mean, upper, int(ok.sum()), len(unique)


def fit_mix(train, session):
    # 用所有抽中版本学状态，随后只用已发生首笔成交的版本学条件分布。
    x = np.log1p(train[train[:, 1] == 1, 5:])
    mu, scale = x.mean(0), x.std(0).clip(.05)
    z = (x - mu) / scale
    groups = np.array_split(np.argsort(z @ [1., 1., -1., 1., -1.], kind="stable"), 3)
    g = dict(center=mu, scale=scale, mean=np.stack([z[j].mean(0) for j in groups]),
             prior=np.full(3, 1/3), var=np.ones((3, 5)))
    for _ in range(25):
        w = posterior(x, g)
        m = w.sum(0)
        require(min(m) > 5, "unstable mixture")
        mean = w.T @ z / m[:, None]
        var = (w.T @ (z*z) / m[:, None] - mean**2).clip(.10)
        g.update(mean=mean, var=var, prior=m / m.sum())
    f = train[train[:, 2] == 1]
    w = posterior(np.log1p(f[:, 5:]), g)
    # 三个互斥事件均以卫星首笔成交为条件。未走完 RX 路径不虚构亏损。
    y = targets(f)
    base = (y.sum(0) + .5) / (len(y) + 2)
    rates, count, parent = [], [], []
    net, optimistic, complete, dates = [], [], [], []
    days = session[train[:, 2] == 1]
    for b in range(4):
        fit = np.searchsorted(BINS, f[:, 4], side="right") == b
        prior = (y[fit].sum(0) + 60*base) / (fit.sum() + 60)
        mass = w[fit].sum(0)
        rates.append((w[fit].T @ y[fit] + 30*prior) / (mass[:, None] + 30))
        count.append(int(fit.sum()))
        parent.append(prior)
        mean, upper, n, nd = retention_by_day(w[fit], f[fit, 3], days[fit])
        net.append(mean)
        optimistic.append(upper)
        complete.append(n)
        dates.append(nd)
    return dict(**g, rates=np.array(rates), count=count, net_bp=np.array(net),
                optimistic_bp=np.array(optimistic), complete=complete, days=dates), np.array(parent)


def targets(f):
    return np.column_stack((f[:, 3] > .4, f[:, 3] <= -5., ~np.isfinite(f[:, 3]))).astype(float)


def evaluate_mix(f, g, parent):
    f = f[f[:, 2] == 1]
    w = posterior(np.log1p(f[:, 5:]), g)
    b = np.searchsorted(BINS, f[:, 4], side="right")
    pred = (g["rates"][b] * w[:, :, None]).sum(1)
    y = targets(f)
    base = parent[b]
    # 不完整路径只影响完整概率权重，不能当作零收益或尾损样本。
    matched = w * (1 - g["rates"][b, :, 2])
    denom = matched.sum(1)
    supported = (np.array(g["days"])[b] >= 5) & (denom > 1e-8)
    upper = (g["optimistic_bp"][b] * matched).sum(1) / denom.clip(1e-8)
    veto = supported & (upper < 0)
    resolved = f[veto & np.isfinite(f[:, 3]), 3]
    return dict(n=len(f), observed=y.mean(0), predicted=pred.mean(0),
                brier_by_edge=((base-y)**2).mean(0), brier_gmm=((pred-y)**2).mean(0),
                supported=int(supported.sum()), veto=int(veto.sum()), complete_veto=len(resolved),
                mean_net_veto_bp=float(resolved.mean()) if len(resolved) else None,
                profitable_veto=int((resolved > 0).sum()), losing_veto=int((resolved < 0).sum()))


def design(f):
    s = f.side.to_numpy()
    return np.column_stack([np.ones(len(s)), np.arcsinh(s*(f.g - f.b30)), np.log1p(f.w),
                            np.log1p(f.wb), s*f.ib, s*f.ig, np.log1p(f.age_bn), np.log1p(f.age_v),
                            np.log1p(f.cover), np.log1p(f.queue)])


def holding(train, valid):
    x = train[train["first"]]
    gap = (x.g - x.b30).to_numpy()
    def stats(h):
        y = (x.g - x["y"+str(h)]).to_numpy()
        mask = np.isfinite(y)
        return (gap[mask]@gap[mask])/mask.sum(), (gap[mask]@y[mask])/(gap[mask]@gap[mask])
    xx, xy = np.array([stats(h) for h in H]).T
    def loss(p):
        return np.sqrt(xx) * (-np.expm1(-(H / p[0]) ** p[1]) - xy)
    fit = least_squares(loss, [3000., .5], bounds=([.1, .01], [1e6, 1.]), x_scale="jac")
    require(fit.success, "KWW fit")
    tau, beta = fit.x
    r = -np.expm1(-(5000 / tau)**beta)
    def value(f):
        t = f[f.marked > 0]
        # 归档静态对照的目标剔除当时的手续费机会成本，盘中按实际费率重算。
        y = 1.e4*t.delta.to_numpy()/t.marked.to_numpy()
        base = (t.side*(t.g-t.b30)*r+t.now-t.edge).to_numpy()
        return design(t), t.marked.to_numpy(), base, y
    z, w, cost, y = value(train)
    gram = (z.T*w) @ z
    penalty = .02*np.diag(gram).clip(1e-8)
    penalty[0] = 0
    target = np.column_stack([y-cost, np.maximum(-y-5., 0.)])
    coef = np.linalg.solve(gram+np.diag(penalty), (z.T*w) @ target)
    model = dict(tau_ms=tau, beta=beta, mean=coef[:, 0], tail=coef[:, 1])
    z, w, cost, y = value(valid)
    m, tail = (z@coef).T
    mse = lambda yhat: np.average((yhat-y)**2, weights=w)
    v = valid[valid["first"]]
    ok = v.y5000.notna()
    gap, realized = (v.g-v.b30)[ok], (v.g-v.y5000)[ok]
    return model, dict(n=len(y), response_5s=r, tau_ms=tau, beta=beta,
                       gap_n=int(ok.sum()), gap_unchanged_mse=(realized**2).mean(),
                       gap_kww_mse=((realized-gap*r)**2).mean(),
                       cost_mse=mse(cost), mean_mse=mse(cost+m),
                       value_mse=mse(cost+m-np.maximum(tail, 0)))


def save(path, data):
    path.write_text(json.dumps(data, default=lambda x: x.tolist(), allow_nan=False, indent=2)+"\n")


def run(args):
    inventory = args.archive / "data/fair-inventory-value/panel"
    with (args.archive / "research/fair-inventory-value/coverage.csv").open() as handle:
        hashes = {r["day"]: r["sha"] for r in csv.DictReader(handle)}
    dates = sorted(d for d in hashes if args.start <= d <= args.end)
    require(dates and dates[0] < args.split <= dates[-1], "empty train or validation")
    clocks = json.loads(args.clocks.read_text())
    train, valid = ([d for d in dates if d < args.split], [d for d in dates if d >= args.split])
    def load(days):
        batch, panels, session = [], [], []
        for d in days:
            file = inventory / (d+".parquet")
            with file.open("rb") as handle:
                require(hashlib.file_digest(handle, "sha256").hexdigest() == hashes[d], "inventory digest")
            batch.append(pd.read_parquet(file, columns=["v", "w", "wb", "ib", "ig", "age_bn",
                "age_v", "queue", "cover", "first", "g", "b30", "side", "marked", "delta", "now",
                "edge"] + ["y"+str(h) for h in H]))
            panels.append(np.load(args.panel / (d+".npy"), allow_pickle=False))
            session.append(np.full(len(panels[-1]), len(batch), dtype="i4"))
        return pd.concat(batch, ignore_index=True), np.concatenate(panels), np.concatenate(session)
    t, g, session = load(train)
    v, h, _ = load(valid)
    config = dict(train_end=train[-1], bitget={}, gate={})
    report = dict(train=train, validation=valid, outcomes=["cover", "tail", "incomplete"])
    for venue, name in enumerate(VENUES):
        # 交易所事件差是代理。它只选策略预测窗，不改回放样本的撮合时钟。
        selected = windows(clocks["actions"], name)
        h_ms = selected["horizon_ms"]
        require(h_ms is not None, "insufficient order clock observations")
        mask = g[:, 0] == venue
        mix, parent = fit_mix(g[mask], session[mask])
        price, result = holding(t[t.v == venue], v[v.v == venue])
        config[name] = dict(horizon_ms=h_ms, gmm=mix, holding=price)
        report[name] = dict(gmm=evaluate_mix(h[h[:, 0] == venue], mix, parent),
                            holding=result, **selected)
    args.output.mkdir(parents=True,exist_ok=True)
    save(args.output/"execution-models.json", config)
    save(args.output/"validation.json", report)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for arg in ("archive","panel","clocks","output"):
        cli.add_argument(arg, type=Path)
    cli.add_argument("--start", default="2026-08-03")
    cli.add_argument("--split", default="2026-09-01")
    cli.add_argument("--end", default="2026-09-30")
    run(cli.parse_args())
