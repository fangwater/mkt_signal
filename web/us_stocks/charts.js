'use strict';

const byId = id => document.getElementById(id);
const mode = document.body.dataset.view;
const chartEl = byId('chart');
const chart = typeof echarts !== 'undefined' && chartEl ? echarts.init(chartEl) : null;

const usd = new Intl.NumberFormat('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
const price = new Intl.NumberFormat('en-US', {maximumFractionDigits: 4});
const intFmt = new Intl.NumberFormat('en-US');

const number = (value, format = usd) => value == null ? '—' : format.format(value);
const signedUsd = value => value == null ? '—' : (value > 0 ? '+' : '') + usd.format(value);
const shares = value => value == null ? '—' : value > 0 ? '+' + intFmt.format(value) : value < 0 ? '-' + intFmt.format(Math.abs(value)) : '0';
const utc = us => new Date(Number(us) / 1000).toISOString().slice(0, 19).replace('T', ' ');
const clockUtc = () => new Date().toISOString().slice(11, 19);

const colors = {
  ink: '#18202c',
  muted: '#6b7280',
  grid: '#e2e5ea',
  gridStrong: '#c5ccd6',
  paper: '#fbfaf7',
  buy: '#15803d',
  buyFill: '#f0fdf4',
  sell: '#b91c1c',
  sellFill: '#fee2e2',
  nav: '#1d4ed8',
  ref: '#9ca3af',
};

const VALID_DAYS = new Set(['1', '7', '30']);
const query = new URLSearchParams(window.location.search);
let currentDays = VALID_DAYS.has(query.get('days')) ? query.get('days') : '1';
let initialInstrument = query.get('instrument') || '';
let catalogLoaded = false;
let requested = 0;
let activeRequest = null;
let lastKlineBars = [];

if (chart && chartEl) {
  new ResizeObserver(() => chart.resize()).observe(chartEl);
}

function setSystemState(text, tone = '') {
  const dot = byId('state-dot');
  const label = byId('state-text');
  if (dot) dot.dataset.tone = tone;
  if (label) label.textContent = text;
}

function setError(text) {
  const box = byId('error');
  const textNode = byId('error-text');
  if (!box || !textNode) return;
  textNode.textContent = text || '';
  box.hidden = !text;
}

function setNotice(text) {
  const box = byId('notice');
  const textNode = byId('notice-text');
  if (!box || !textNode) return;
  textNode.textContent = text || '';
  box.hidden = !text;
}

function setEmpty(text) {
  const node = byId('chart-empty');
  if (!node) return;
  node.textContent = text || '';
  node.hidden = !text;
  if (text && chart) chart.clear();
}

function syncDayButtons() {
  const group = byId('days');
  if (!group) return;
  for (const btn of group.querySelectorAll('button[data-days]')) {
    const active = btn.dataset.days === currentDays;
    btn.classList.toggle('is-active', active);
    btn.setAttribute('aria-pressed', active ? 'true' : 'false');
  }
}

async function json(path, signal) {
  const response = await fetch(path, {cache: 'no-store', signal});
  if (!response.ok) {
    const detail = await response.json().catch(() => ({}));
    throw new Error(detail.error || '读取失败（HTTP ' + response.status + '）');
  }
  return response.json();
}

function baseAxes(times, amountFormatter) {
  const compact = chartEl && chartEl.clientWidth > 0 && chartEl.clientWidth < 540;
  return {
    animation: false,
    backgroundColor: '#ffffff',
    color: [colors.nav],
    textStyle: {
      color: colors.ink,
      fontFamily: '"JetBrains Mono", "SFMono-Regular", Menlo, Consolas, monospace',
      fontSize: 11,
    },
    grid: {
      left: compact ? 64 : 84,
      right: compact ? 14 : 22,
      top: 26,
      bottom: 58,
    },
    xAxis: {
      type: 'category',
      data: times.map(String),
      axisLine: {lineStyle: {color: colors.gridStrong}},
      axisTick: {lineStyle: {color: colors.gridStrong}},
      axisLabel: {
        color: colors.muted,
        fontSize: 11,
        hideOverlap: true,
        formatter: value => utc(value).slice(5, 16),
      },
    },
    yAxis: {
      type: 'value',
      name: 'USD',
      nameTextStyle: {color: colors.muted, fontSize: 11, padding: [0, 0, 0, -24]},
      scale: true,
      splitLine: {lineStyle: {color: colors.grid}},
      axisLabel: {color: colors.muted, fontSize: 11, formatter: amountFormatter},
    },
    dataZoom: [
      {type: 'inside', filterMode: 'none'},
      {
        type: 'slider',
        height: 20,
        bottom: 8,
        showDetail: false,
        borderColor: colors.grid,
        backgroundColor: colors.paper,
        fillerColor: 'rgba(24, 32, 44, 0.10)',
        handleStyle: {color: '#ffffff', borderColor: colors.ink},
        moveHandleStyle: {color: colors.gridStrong},
      },
    ],
  };
}

function focusBar(barEndUs) {
  if (!chart || !lastKlineBars.length) return;
  const idx = lastKlineBars.findIndex(bar => bar.bar_end_us === barEndUs);
  if (idx < 0) return;

  const total = lastKlineBars.length;
  const span = Math.min(total, Math.max(40, Math.round(total * 0.18)));
  const half = Math.floor(span / 2);
  let start = Math.max(0, idx - half);
  let end = Math.min(total - 1, start + span - 1);
  if (end - start + 1 < span) {
    start = Math.max(0, end - span + 1);
  }

  chart.dispatchAction({type: 'dataZoom', startValue: start, endValue: end});
  chart.dispatchAction({type: 'showTip', seriesIndex: 0, dataIndex: idx});
}

function buildTargetCell(row, target) {
  const cell = row.insertCell();
  cell.className = 'quantity';
  const wrap = document.createElement('span');
  wrap.className = 'qty-wrap';

  if (target == null) {
    cell.dataset.sign = 'none';
    const tag = document.createElement('span');
    tag.className = 'qty-tag qty-tag--none';
    tag.textContent = '无目标';
    wrap.append(tag);
  } else if (target === 0) {
    cell.dataset.sign = 'flat';
    const num = document.createElement('span');
    num.textContent = '0';
    const tag = document.createElement('span');
    tag.className = 'qty-tag qty-tag--flat';
    tag.textContent = '空仓';
    wrap.append(num, tag);
  } else {
    cell.dataset.sign = target > 0 ? 'long' : 'short';
    wrap.textContent = shares(target);
  }

  cell.append(wrap);
  return cell;
}

function showSignals(signals) {
  const tbody = byId('signals');
  const countEl = byId('signals-count');
  const list = Array.isArray(signals) ? signals : [];
  let buyCount = 0;
  let sellCount = 0;
  for (const s of list) {
    if (s.delta_shares > 0) buyCount += 1;
    else sellCount += 1;
  }

  if (countEl) {
    countEl.textContent = list.length
      ? '共 ' + list.length + ' 条（B ' + buyCount + ' / S ' + sellCount + '）'
      : '0 条';
  }

  if (!list.length) {
    const row = document.createElement('tr');
    const cell = row.insertCell();
    cell.colSpan = 5;
    cell.className = 'empty';
    cell.textContent = '该区间没有仓位变动';
    tbody.replaceChildren(row);
    return {buyCount, sellCount};
  }

  const rows = [...list].reverse().map(signal => {
    const row = document.createElement('tr');
    row.className = 'row-clickable';
    row.tabIndex = 0;
    const buy = signal.delta_shares > 0;

    const timeCell = row.insertCell();
    timeCell.className = 'mono';
    timeCell.textContent = utc(signal.bar_end_us);

    const dirCell = row.insertCell();
    const pill = document.createElement('span');
    pill.className = 'dir-pill ' + (buy ? 'dir-pill--buy' : 'dir-pill--sell');
    pill.textContent = buy ? 'B · 买入' : 'S · 卖出';
    dirCell.append(pill);

    const deltaCell = row.insertCell();
    deltaCell.className = 'quantity';
    deltaCell.dataset.sign = buy ? 'long' : 'short';
    deltaCell.textContent = shares(signal.delta_shares);

    buildTargetCell(row, signal.target_shares);

    const closeCell = row.insertCell();
    closeCell.className = 'quantity';
    closeCell.textContent = number(signal.signal_close, price);

    const activate = () => {
      for (const prev of tbody.querySelectorAll('tr.is-selected')) {
        prev.classList.remove('is-selected');
      }
      row.classList.add('is-selected');
      focusBar(signal.bar_end_us);
    };

    row.addEventListener('click', activate);
    row.addEventListener('keydown', event => {
      if (event.key === 'Enter' || event.key === ' ') {
        event.preventDefault();
        activate();
      }
    });

    return row;
  });

  tbody.replaceChildren(...rows);
  return {buyCount, sellCount};
}

function showKline(view) {
  const bars = Array.isArray(view.bars) ? view.bars : [];
  const signals = Array.isArray(view.signals) ? view.signals : [];
  lastKlineBars = bars;

  const {buyCount, sellCount} = showSignals(signals);
  const instrument = byId('instrument')?.value || '';
  const summaryEl = byId('kline-summary');
  const metaEl = byId('view-meta');

  if (!bars.length) {
    if (summaryEl) summaryEl.textContent = instrument + ' · 0 根 K 线';
    if (metaEl) metaEl.textContent = instrument + ' · 近 ' + currentDays + ' 天无已收盘 K 线';
    setEmpty('该区间没有已收盘的 1 分钟 K 线');
    setSystemState('已同步 · 无 K 线', '');
    return;
  }

  const first = bars[0];
  const last = bars.at(-1);
  if (summaryEl) {
    summaryEl.textContent = instrument + ' · 最新收 ' + number(last.close, price) + ' · ' + intFmt.format(bars.length) + ' 根 K 线';
  }
  if (metaEl) {
    metaEl.textContent = utc(first.bar_end_us).slice(5, 16) + ' — ' + utc(last.bar_end_us).slice(5, 16) + ' UTC · B ' + buyCount + ' / S ' + sellCount;
  }

  setEmpty('');
  if (!chart) {
    setError('离线图表库未加载');
    setSystemState('图表库异常', 'bad');
    return;
  }

  const times = bars.map(bar => bar.bar_end_us);
  const positions = new Map(signals.map(signal => [signal.bar_end_us, signal]));

  const marker = buy => {
    const label = buy ? 'B' : 'S';
    const color = buy ? colors.buy : colors.sell;
    return {
      name: label,
      type: 'scatter',
      z: 8,
      symbolSize: 18,
      itemStyle: {
        color,
        borderColor: '#ffffff',
        borderWidth: 1.5,
      },
      label: {
        show: true,
        formatter: label,
        color: '#ffffff',
        fontSize: 10,
        fontWeight: 700,
      },
      data: bars.flatMap(bar => {
        const signal = positions.get(bar.bar_end_us);
        if (!signal || (signal.delta_shares > 0) !== buy) return [];
        const gap = Math.max((bar.high - bar.low) * 0.35, bar.close * 0.0002);
        return [[String(bar.bar_end_us), buy ? bar.low - gap : bar.high + gap]];
      }),
    };
  };

  chart.setOption({
    ...baseAxes(times, price.format),
    tooltip: {
      trigger: 'axis',
      axisPointer: {
        type: 'cross',
        lineStyle: {color: colors.gridStrong},
        crossStyle: {color: colors.gridStrong},
      },
      renderMode: 'richText',
      confine: true,
      backgroundColor: 'rgba(255, 255, 255, 0.96)',
      borderColor: colors.gridStrong,
      borderWidth: 1,
      textStyle: {color: colors.ink, fontSize: 12},
      formatter: params => {
        const candle = params.find(item => item.seriesType === 'candlestick') || params[0];
        const bar = bars[candle?.dataIndex];
        if (!bar) return '';
        const signal = positions.get(bar.bar_end_us);
        const lines = [
          utc(bar.bar_end_us) + ' UTC',
          '开 ' + number(bar.open, price) + '   收 ' + number(bar.close, price),
          '高 ' + number(bar.high, price) + '   低 ' + number(bar.low, price),
        ];
        if (signal) {
          const targetLabel = signal.target_shares === 0 ? '0（空仓）' : shares(signal.target_shares);
          lines.push(
            (signal.delta_shares > 0 ? 'B · 买入 ' : 'S · 卖出 ') +
            shares(signal.delta_shares) + ' 股，目标 ' + targetLabel
          );
        }
        return lines.join('\n');
      },
    },
    series: [
      {
        name: 'K 线',
        type: 'candlestick',
        data: bars.map(bar => [bar.open, bar.close, bar.low, bar.high]),
        itemStyle: {
          color: colors.buyFill,
          color0: colors.sellFill,
          borderColor: colors.buy,
          borderColor0: colors.sell,
        },
      },
      marker(true),
      marker(false),
    ],
  }, true);

  setSystemState('已同步 · ' + clockUtc() + ' UTC', 'good');
}

function showNav(view) {
  const points = Array.isArray(view.points) ? view.points : [];
  const pending = Array.isArray(view.pending_instruments) ? view.pending_instruments : [];
  const missingOpen = Array.isArray(view.missing_open_marks) ? view.missing_open_marks : [];
  const latest = points.at(-1);

  byId('initial').textContent = number(view.initial_equity_usd);
  byId('nav').textContent = number(latest?.nav_usd);
  byId('pnl').textContent = signedUsd(latest?.pnl_usd);
  byId('fees').textContent = number(latest?.fees_usd);

  const navCard = byId('nav-card');
  const navSub = byId('nav-sub');
  const pnlCard = byId('pnl-card');
  if (pnlCard) {
    pnlCard.dataset.tone = latest?.pnl_usd > 0 ? 'good' : latest?.pnl_usd < 0 ? 'bad' : '';
  }
  if (navCard && navSub) {
    if (latest?.missing_marks?.length) {
      navCard.dataset.tone = 'warn';
      navSub.textContent = '最新分钟缺少估值价';
    } else {
      navCard.dataset.tone = '';
      navSub.textContent = latest ? '截至 ' + utc(latest.bar_end_us).slice(5, 16) + ' UTC' : 'USD · 最新分钟';
    }
  }

  const notices = [];
  if (pending.length) notices.push('待理论成交：' + pending.join('、'));
  if (latest?.missing_marks?.length) notices.push('最新分钟缺少估值价：' + latest.missing_marks.join('、'));
  setNotice(notices.join('。'));

  const metaEl = byId('view-meta');
  const gapsEl = byId('nav-gaps');

  if (!points.length) {
    if (metaEl) metaEl.textContent = '近 ' + currentDays + ' 天无理论净值序列';
    if (gapsEl) gapsEl.textContent = '';
    setEmpty(missingOpen.length
      ? '缺少起始估值价：' + missingOpen.join('、')
      : '该区间没有已收盘的 1 分钟 K 线');
    setSystemState(missingOpen.length || pending.length ? '估值数据待补齐' : '已同步 · 无净值', missingOpen.length || pending.length ? 'warn' : '');
    return;
  }

  const gapCount = points.filter(point => point.nav_usd == null || (point.missing_marks && point.missing_marks.length > 0)).length;
  const validCount = points.filter(point => point.nav_usd != null).length;

  if (metaEl) {
    metaEl.textContent = utc(points[0].bar_end_us).slice(5, 16) + ' — ' + utc(latest.bar_end_us).slice(5, 16) + ' UTC · ' + intFmt.format(points.length) + ' 分钟';
  }
  if (gapsEl) {
    gapsEl.textContent = gapCount ? '缺价空点 ' + gapCount + ' 处（断线显示）' : '区间连续估值 · 无缺价空点';
  }

  setEmpty('');
  if (!chart) {
    setError('离线图表库未加载');
    setSystemState('图表库异常', 'bad');
    return;
  }

  const markLine = Number.isFinite(view.initial_equity_usd)
    ? {
        silent: true,
        symbol: ['none', 'none'],
        lineStyle: {type: 'dashed', color: colors.ref, width: 1},
        label: {
          show: true,
          position: 'insideEndTop',
          formatter: '起始 ' + usd.format(view.initial_equity_usd),
          color: colors.muted,
          fontSize: 10.5,
        },
        data: [{yAxis: view.initial_equity_usd}],
      }
    : undefined;

  chart.setOption({
    ...baseAxes(points.map(point => point.bar_end_us), usd.format),
    tooltip: {
      trigger: 'axis',
      axisPointer: {type: 'line', lineStyle: {color: colors.gridStrong}},
      renderMode: 'richText',
      confine: true,
      backgroundColor: 'rgba(255, 255, 255, 0.96)',
      borderColor: colors.gridStrong,
      borderWidth: 1,
      textStyle: {color: colors.ink, fontSize: 12},
      formatter: params => {
        const point = points[params[0]?.dataIndex];
        if (!point) return '';
        return [
          utc(point.bar_end_us) + ' UTC',
          '理论净值 ' + number(point.nav_usd),
          '区间盈亏 ' + signedUsd(point.pnl_usd),
          '估算费用 ' + number(point.fees_usd),
          point.missing_marks?.length && '缺价 ' + point.missing_marks.join('、'),
        ].filter(Boolean).join('\n');
      },
    },
    series: [
      {
        name: '理论净值',
        type: 'line',
        showSymbol: validCount <= 1,
        symbolSize: 6,
        connectNulls: false,
        lineStyle: {width: 2, color: colors.nav},
        itemStyle: {color: colors.nav},
        markLine,
        data: points.map(point => point.nav_usd),
      },
    ],
  }, true);

  if (notices.length || gapCount > 0) {
    setSystemState('已同步 · 含估值提示', 'warn');
  } else {
    setSystemState('已同步 · ' + clockUtc() + ' UTC', 'good');
  }
}

async function refresh() {
  const selection = ++requested;
  if (activeRequest) activeRequest.abort();
  activeRequest = new AbortController();

  const refreshBtn = byId('refresh-btn');
  if (refreshBtn) refreshBtn.disabled = true;

  const params = new URLSearchParams({days: currentDays});
  if (mode === 'kline') {
    const instrument = byId('instrument')?.value || '';
    if (!instrument) {
      if (refreshBtn) refreshBtn.disabled = false;
      setEmpty('暂无可用合约');
      setSystemState('无可用合约', 'warn');
      return;
    }
    params.set('instrument', instrument);
  }

  setError('');
  setNotice('');
  setSystemState('读取中', '');
  setEmpty('正在读取' + (mode === 'kline' ? ' K 线' : '理论净值'));

  try {
    const view = await json('./api/' + mode + '?' + params, activeRequest.signal);
    if (selection !== requested) return;
    if (mode === 'kline') showKline(view);
    else showNav(view);
  } catch (error) {
    if (selection !== requested || error?.name === 'AbortError') return;
    setEmpty('暂时无法加载图表');
    setError(error?.message || '读取失败');
    setSystemState('读取失败', 'bad');
  } finally {
    if (selection === requested && refreshBtn) {
      refreshBtn.disabled = false;
    }
  }
}

async function start() {
  const refreshBtn = byId('refresh-btn');
  if (refreshBtn) refreshBtn.disabled = true;
  setError('');
  setNotice('');
  setSystemState('读取中', '');
  syncDayButtons();

  try {
    const catalog = await json('./api/instruments');
    catalogLoaded = true;
    byId('strategy').textContent = catalog.strategy_name || 'us-stocks-01';

    if (mode === 'kline') {
      const select = byId('instrument');
      const instruments = Array.isArray(catalog.instruments) ? catalog.instruments : [];
      select.replaceChildren(...instruments.map(inst => new Option(inst, inst)));
      select.disabled = instruments.length === 0;
      if (initialInstrument && instruments.includes(initialInstrument)) {
        select.value = initialInstrument;
      }
      if (!instruments.length) {
        if (refreshBtn) refreshBtn.disabled = false;
        byId('view-meta').textContent = '暂无已配置合约';
        setEmpty('暂无可用合约');
        showSignals([]);
        setSystemState('无可用合约', 'warn');
        return;
      }
    }

    await refresh();
  } catch (error) {
    if (refreshBtn) refreshBtn.disabled = false;
    setEmpty('暂时无法加载图表');
    setError(error?.message || '合约目录读取失败');
    setSystemState('读取失败', 'bad');
  }
}

function bindEvents() {
  const daysGroup = byId('days');
  if (daysGroup) {
    daysGroup.addEventListener('click', event => {
      const btn = event.target.closest('button[data-days]');
      if (!btn || btn.dataset.days === currentDays) return;
      currentDays = btn.dataset.days;
      syncDayButtons();
      if (catalogLoaded) refresh();
      else start();
    });
  }

  const instrumentSelect = byId('instrument');
  if (instrumentSelect) {
    instrumentSelect.addEventListener('change', () => {
      if (catalogLoaded) refresh();
    });
  }

  const triggerReload = () => {
    if (catalogLoaded) refresh();
    else start();
  };

  byId('refresh-btn')?.addEventListener('click', triggerReload);
  byId('retry-btn')?.addEventListener('click', triggerReload);
}

bindEvents();
start();
