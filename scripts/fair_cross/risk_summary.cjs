'use strict';
// Cold adapter only. Load the existing research guard, never an exchange client.
const fs = require('node:fs');
const path = require('node:path');
const readline = require('node:readline');
const venues = ['Gate', 'Bitget', 'Binance'];

function summarize({frame, units, receivable}, risk) {
  if (!risk.valid) return {valid: false, ts: frame?.now};
  const netLots = new Map(), marks = new Map();
  let aligned = true;
  const accounts = venues.map(name => {
    const a = frame.accounts[name], v = risk.venues[name];
    for (const [symbol, book] of Object.entries(a.books)) {
      if (!book.pos) continue;
      // Without a common mark we cannot infer residual delta from venue-specific notionals.
      if (marks.has(symbol) && marks.get(symbol) !== book.lotValue) aligned = false;
      marks.set(symbol, book.lotValue);
      netLots.set(symbol, (netLots.get(symbol) || 0) + book.pos);
    }
    return {name, ts: a.ts, book_ts: a.bookTs, valid_until: a.validUntil, equity: a.equity,
      gross: v.gross, leverage: v.leverage, limit: v.limit, ratio: v.ratio, no_mm: v.ratio === Infinity,
      native_ratio: a.mm > 0 ? v.native : null,
      threshold: v.threshold, free: v.free, danger: v.danger, halt: risk.halt.includes(name)};
  });
  const residual = aligned ? [...netLots].reduce((s, [k, q]) => s + Math.abs(q) * marks.get(k), 0) : null;
  const flow = risk.state.flow;
  // Never infer the settled receivable from a proposed route or suggested transfer.
  const pending = flow?.phase === 'DEBITED' && receivable?.id === flow.id &&
    receivable.verified === true && Number.isFinite(receivable.net) &&
    receivable.net > 0 && receivable.net <= flow.debit ? receivable.net : null;
  const transfer = flow && {from: flow.from, to: flow.to, phase: flow.phase, debit: flow.debit,
    credit: flow.phase === 'SETTLED' ? flow.credited : pending};
  return {valid: true, ts: frame.now, units, accounts, residual, gross: risk.gross, cap: risk.grossCap,
    lock: risk.lock, forced: risk.forced, transfer};
}

async function main() {
  const [folder, mode, dest] = process.argv.slice(2);
  if (!folder || !['--demo','--stream'].includes(mode) || (mode === '--stream' && !dest))
    throw Error('risk_summary.cjs MARGIN_DIR --demo | --stream SNAPSHOT_FILE < frames.jsonl');
  const guard = require(path.resolve(folder, 'guard.js'));
  if (mode === '--demo') {
    const examples = require(path.resolve(folder, 'examples.js'));
    for (const {frame, result} of examples.walk(guard, examples.make())) {
      // The synthetic fixture stipulates a verified fee of 0.0001 on sim.
      const receivable = {id:'sim', verified:true, net:0.0258};
      console.log(JSON.stringify(summarize({frame, units:1, receivable}, result.risk)));
    }
    return;
  }
  let state = null;
  const publish = obj => {
    const tmp = dest + '.' + process.pid + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(obj), {mode:0o600, flag:'wx'});
    fs.renameSync(tmp, dest);
  };
  for await (const line of readline.createInterface({input:process.stdin, crlfDelay:Infinity})) {
    if (!line.trim()) continue;
    try {
      const row = JSON.parse(line);
      const {risk} = guard.check(row.frame, undefined, state);
      state = risk.state;
      publish(summarize(row, risk));
    } catch (e) {
      publish({valid:false});
      throw e;
    }
  }
}
module.exports = {summarize};
if (require.main === module) main().catch(e => { console.error(e.message); process.exitCode = 1; });
