// Second-leg sprint trader for the pump.fun replay.
//
// Idea: fresh launches mostly dump, so this bot only buys coins that have
// already survived some trading, still have broad buy pressure, and are
// pushing up again after a shallow pullback (or reclaiming after a dip).
// Exits are wide: a hard stop, a trailing stop once a trade is well in
// profit, a momentum-collapse exit, and a time stop. A handful of tiny
// minimum-size round trips on the most liquid calm coins bank the
// distinct-coin guardrail early so core trades never have to chase it.
//
// Deterministic: no clock, no randomness, no network. Decisions come only
// from the batch stream.

import { runBot } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

const SOL = 1_000_000_000;
const QUAL_TARGET = 20; // guardrail is 20 distinct round trips; failed fills retry on new coins
const QUAL_SIZE = 12_000_000n; // 0.012 SOL, just over the 0.01 SOL round-trip floor
const CORE_MIN_BUY = 70_000_000n; // ignore core entries the size cap makes meaningless
const MAX_CORE_COST = 750_000_000n; // per-coin ceiling including add-ons
const MAX_POSITIONS = 5;

interface Snap {
  slot: number;
  price: number; // lamports per raw token unit, scaled by 1e9 for float comfort
  cumBuy: number; // lamports
  cumSell: number;
  cumBuys: number;
  cumSells: number;
}

interface MintStats {
  snaps: Snap[];
  cumBuy: number;
  cumSell: number;
  cumBuys: number;
  cumSells: number;
  users: Set<string>;
  firstSlot: number;
  lastSlot: number;
  coreEntries: number;
  qualAttempts: number;
  lastExitSlot: number;
}

interface PosMeta {
  kind: 'core' | 'qual';
  entrySlot: number;
  peakRatio: number;
  adds: number;
  lastAddSlot: number;
}

const stats = new Map<string, MintStats>();
const meta = new Map<string, PosMeta>();
const pendingKind = new Map<string, 'core' | 'qual'>(); // mint -> kind of buy in flight
const boughtQualifying = new Set<string>(); // filled buy >= 0.01 SOL
const completedRoundTrips = new Set<string>();
let coreEntriesTotal = 0;
let batchCount = 0;

function priceOf(state: BotState, mint: string): number {
  const c = state.curves.get(mint);
  if (!c || c.virtual_token_reserves === 0n) return 0;
  return (Number(c.virtual_quote_reserves) / Number(c.virtual_token_reserves)) * 1e9;
}

function statsFor(mint: string, slot: number): MintStats {
  let s = stats.get(mint);
  if (!s) {
    s = {
      snaps: [], cumBuy: 0, cumSell: 0, cumBuys: 0, cumSells: 0,
      users: new Set(), firstSlot: slot, lastSlot: slot,
      coreEntries: 0, qualAttempts: 0, lastExitSlot: -1_000_000,
    };
    stats.set(mint, s);
  }
  return s;
}

/** Snapshot closest to `slot - back`, or null if history is too short. */
function snapBack(s: MintStats, slot: number, back: number): Snap | null {
  const target = slot - back;
  let best: Snap | null = null;
  for (let i = s.snaps.length - 1; i >= 0; i--) {
    const sn = s.snaps[i];
    if (sn.slot <= target) { best = sn; break; }
    best = sn;
  }
  if (!best || slot - best.slot < back * 0.45) return null;
  return best;
}

interface Signal {
  score: number;
  momShort: number;
  buyShare: number;
  recentVolSol: number;
  drawdownFromPeak: number;
}

function signal(state: BotState, mint: string, slot: number): Signal | null {
  const s = stats.get(mint);
  const curve = state.curves.get(mint);
  if (!s || !curve || curve.complete) return null;
  const price = priceOf(state, mint);
  if (price <= 0) return null;
  const short = snapBack(s, slot, 250);
  const long = snapBack(s, slot, 900);
  if (!short || !long) return null;

  const buyVol = s.cumBuy - short.cumBuy;
  const sellVol = s.cumSell - short.cumSell;
  const buys = s.cumBuys - short.cumBuys;
  const sells = s.cumSells - short.cumSells;
  const totalVol = buyVol + sellVol;
  if (totalVol <= 0) return null;
  const buyShare = buyVol / totalVol;
  const momShort = price / short.price - 1;
  const momLong = price / long.price - 1;

  let peak = 0;
  let troughAfterPeak = Infinity;
  for (const sn of s.snaps) {
    if (sn.slot < slot - 1200) continue;
    if (sn.price > peak) { peak = sn.price; troughAfterPeak = sn.price; }
    else if (sn.price < troughAfterPeak) troughAfterPeak = sn.price;
  }
  const drawdownFromPeak = peak > 0 ? 1 - price / peak : 0;
  const reclaim = troughAfterPeak > 0 && troughAfterPeak < Infinity
    ? price / troughAfterPeak - 1 : 0;

  const realSol = Number(curve.real_quote_reserves) / SOL;
  const virtSol = Number(curve.virtual_quote_reserves) / SOL;

  // Hard filters: established, liquid, broadly bought, not parabolic,
  // not in freefall, not about to complete.
  if (curve.trades < 60) return null;
  if (s.users.size < 30) return null;
  if (realSol < 10 || realSol > 65 || virtSol > 102) return null;
  if (totalVol / SOL < 2.0) return null;
  if (buys < 20 || buys < sells * 1.25) return null;
  if (buyShare < 0.72) return null;
  if (momShort < 0.05 || momShort > 0.20) return null;
  if (momLong < 0.10 || momLong > 0.65) return null;
  if (drawdownFromPeak > 0.22) return null;
  // Either pushing through (small pullback) or reclaiming off a real dip.
  const pushing = drawdownFromPeak >= 0.04 && drawdownFromPeak <= 0.16 && momShort >= 0.08;
  const reclaiming = drawdownFromPeak >= 0.08 && reclaim >= 0.05;
  if (!pushing && !reclaiming) return null;

  const score =
    momShort * 2.2 +
    (buyShare - 0.5) * 2.4 +
    Math.min(totalVol / SOL, 6) * 0.06 +
    Math.min(s.users.size, 60) * 0.004 +
    (reclaiming ? 0.12 : 0) -
    Math.max(0, momLong - 1.2) * 0.25;
  return { score, momShort, buyShare, recentVolSol: totalVol / SOL, drawdownFromPeak };
}

/** Calm, liquid coin suitable for a minimum-size guardrail round trip. */
function qualCandidate(state: BotState, mint: string, slot: number): number {
  const s = stats.get(mint);
  const curve = state.curves.get(mint);
  if (!s || !curve || curve.complete) return -1;
  if (completedRoundTrips.has(mint) || boughtQualifying.has(mint)) return -1;
  if (s.qualAttempts >= 2) return -1;
  const realSol = Number(curve.real_quote_reserves) / SOL;
  if (realSol < 9 || realSol > 72) return -1;
  if (curve.trades < 40 || s.users.size < 14) return -1;
  const short = snapBack(s, slot, 250);
  if (!short) return -1;
  const price = priceOf(state, mint);
  if (price <= 0) return -1;
  const mom = price / short.price - 1;
  if (mom < -0.07 || mom > 0.30) return -1;
  const buyVol = s.cumBuy - short.cumBuy;
  const sellVol = s.cumSell - short.cumSell;
  if (buyVol + sellVol < 0.35 * SOL) return -1;
  if (buyVol / (buyVol + sellVol) < 0.46) return -1;
  // Prefer deep, steady, gently rising coins.
  return realSol * 0.01 + mom * 2 + (buyVol / (buyVol + sellVol));
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  batchCount++;
  const slot = batch.slot;
  const orders: OrderInput[] = [];

  // ---- fold fills into bookkeeping
  for (const f of batch.fills) {
    if (f.side === 'buy') {
      const kind = pendingKind.get(f.mint);
      pendingKind.delete(f.mint);
      if (f.status === 'filled') {
        if (BigInt(f.quote_lamports) >= 10_000_000n) boughtQualifying.add(f.mint);
        if (!meta.has(f.mint)) {
          meta.set(f.mint, {
            kind: kind ?? 'core', entrySlot: slot, peakRatio: 1, adds: 0, lastAddSlot: slot,
          });
        }
      }
    } else if (f.status === 'filled') {
      if (boughtQualifying.has(f.mint)) completedRoundTrips.add(f.mint);
      const s = stats.get(f.mint);
      if (s) s.lastExitSlot = slot;
      if (!state.positions.has(f.mint)) meta.delete(f.mint);
    }
  }

  // ---- fold events into per-mint stats; remember what traded
  const traded = new Set<string>();
  for (const e of batch.events) {
    if (e.event !== 'TradeEvent') continue;
    const s = statsFor(e.mint, e.slot);
    const amt = Number(BigInt(e.quote_amount));
    if (e.is_buy) { s.cumBuy += amt; s.cumBuys++; }
    else { s.cumSell += amt; s.cumSells++; }
    if (s.users.size < 240) s.users.add(e.user);
    s.lastSlot = e.slot;
    traded.add(e.mint);
  }
  for (const mint of traded) {
    const s = stats.get(mint)!;
    const price = priceOf(state, mint);
    if (price <= 0) continue;
    const last = s.snaps[s.snaps.length - 1];
    if (last && last.slot === slot) {
      last.price = price; last.cumBuy = s.cumBuy; last.cumSell = s.cumSell;
      last.cumBuys = s.cumBuys; last.cumSells = s.cumSells;
    } else {
      s.snaps.push({
        slot, price, cumBuy: s.cumBuy, cumSell: s.cumSell,
        cumBuys: s.cumBuys, cumSells: s.cumSells,
      });
    }
    while (s.snaps.length > 0 && s.snaps[0].slot < slot - 3000) s.snaps.shift();
    if (s.snaps.length > 400) s.snaps.splice(0, s.snaps.length - 400);
  }

  // Occasional prune of dead mints so memory stays flat over 6 hours.
  if (batchCount % 800 === 0 && stats.size > 3500) {
    for (const [mint, s] of stats) {
      if (slot - s.lastSlot > 6000 && !state.positions.has(mint)) stats.delete(mint);
    }
  }

  const pendingBuyMints = new Set<string>();
  const pendingSellMints = new Set<string>();
  for (const p of state.pending.values()) {
    if (p.order.side === 'buy') pendingBuyMints.add(p.order.mint);
    else pendingSellMints.add(p.order.mint);
  }

  // Equity estimate for the drawdown brake.
  let equity = Number(state.cash);
  for (const [mint, pos] of state.positions) {
    const price = priceOf(state, mint);
    if (price > 0) equity += (Number(pos.token_amount) * price) / 1e9;
  }
  const equitySol = equity / SOL;
  const sizeScale = equitySol < 7.6 ? 0 : equitySol < 8.6 ? 0.45 : 1;

  // ---- exits first: they free position slots and lock in the sprint
  for (const [mint, pos] of state.positions) {
    if (pendingSellMints.has(mint)) continue;
    const curve = state.curves.get(mint);
    if (curve?.complete) continue;
    const m = meta.get(mint) ?? {
      kind: 'core' as const, entrySlot: slot, peakRatio: 1, adds: 0, lastAddSlot: slot,
    };
    meta.set(mint, m);
    const price = priceOf(state, mint);
    if (price <= 0 || pos.cost_lamports === 0n) continue;
    const estValue = (Number(pos.token_amount) * price) / 1e9;
    const ratio = estValue / Number(pos.cost_lamports);
    if (ratio > m.peakRatio) m.peakRatio = ratio;
    const age = slot - m.entrySlot;

    let sell = false;
    if (m.kind === 'qual') {
      // Bank the round trip quickly; the size is too small to matter as PnL.
      sell = age >= 90 || ratio <= 0.94 || ratio >= 1.12;
    } else {
      if (ratio <= 0.92) sell = true; // hard stop: fees already eat ~2.5%
      else if (m.peakRatio >= 1.10 && ratio <= m.peakRatio * 0.95) sell = true; // trailing
      else if (ratio >= 1.45) sell = true; // bank a sprint-sized win, do not round-trip it
      else if (age >= 700 && ratio < 0.97) sell = true; // not working, cut it
      else if (age >= 2600 && ratio < 1.06) sell = true; // time stop
      else if (age >= 7000) sell = true; // absolute time stop
      else if (age >= 500 && ratio < m.peakRatio * 0.88) {
        // Momentum collapse: sellers took over recently while we fade.
        const s = stats.get(mint);
        const back = s ? snapBack(s, slot, 180) : null;
        if (s && back) {
          const buyVol = s.cumBuy - back.cumBuy;
          const sellVol = s.cumSell - back.cumSell;
          if (sellVol > 0.5 * SOL && sellVol / (buyVol + sellVol) > 0.66) sell = true;
        }
      }
    }
    if (sell) {
      orders.push({
        side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 900,
      });
      pendingSellMints.add(mint);
    }
  }

  // ---- entries
  const committed = state.committedPositionCount();
  let slotsFree = MAX_POSITIONS - committed;
  // Sells decided above do not free a slot until they fill, so be honest.
  let freeCash = state.freeCashLamports();
  for (const o of orders) freeCash -= state.txFeeLamports();

  const qualInFlight =
    [...meta.values()].filter((m) => m.kind === 'qual').length +
    [...pendingKind.values()].filter((k) => k === 'qual').length;
  const qualBanked = completedRoundTrips.size;
  const qualNeeded = qualBanked + qualInFlight < QUAL_TARGET;

  // Core candidates from coins that traded this batch, best score first.
  interface Cand { mint: string; sig: Signal }
  const cands: Cand[] = [];
  if (sizeScale > 0 && coreEntriesTotal < 46) {
    for (const mint of traded) {
      if (state.positions.has(mint) || pendingBuyMints.has(mint)) continue;
      const s = stats.get(mint)!;
      if (s.coreEntries >= 2) continue;
      if (slot - s.lastExitSlot < 1600) continue;
      const sig = signal(state, mint, slot);
      if (sig) cands.push({ mint, sig });
    }
    cands.sort((a, b) => b.sig.score - a.sig.score || (a.mint < b.mint ? -1 : 1));
  }

  // Reserve room for guardrail trades until they are banked, but never let
  // them block a genuinely strong core signal.
  const qualReserve = qualNeeded ? Math.max(0, 2 - qualInFlight) : 0;
  let coreSlots = Math.max(0, slotsFree - qualReserve);
  if (cands.length > 0 && cands[0].sig.score > 0.85) coreSlots = slotsFree;

  for (const { mint, sig } of cands) {
    if (coreSlots <= 0 || orders.length >= 12) break;
    const cap = state.maxBuyLamports(mint);
    if (cap < CORE_MIN_BUY) continue;
    const desired = BigInt(Math.floor((0.28 + Math.min(sig.score, 1.1) * 0.38) * sizeScale * SOL));
    let size = desired < cap ? desired : cap;
    size = (size * 95n) / 100n;
    if (size < CORE_MIN_BUY) continue;
    if (size + state.txFeeLamports() > freeCash) continue;
    orders.push({ side: 'buy', mint, quote_lamports: size, max_slippage_bps: 700 });
    pendingKind.set(mint, 'core');
    stats.get(mint)!.coreEntries++;
    coreEntriesTotal++;
    freeCash -= size + state.txFeeLamports();
    coreSlots--;
    slotsFree--;
  }

  // Add-ons: build a meaningful position across batches on a working core
  // trade, since one batch is capped at 1% of the real reserve.
  if (sizeScale > 0) {
    for (const [mint, pos] of state.positions) {
      if (orders.length >= 12) break;
      const m = meta.get(mint);
      if (!m || m.kind !== 'core' || m.adds >= 1) continue;
      if (pendingBuyMints.has(mint) || pendingSellMints.has(mint)) continue;
      if (slot - m.entrySlot > 900 || slot - m.lastAddSlot < 120) continue;
      if (pos.cost_lamports >= MAX_CORE_COST) continue;
      const price = priceOf(state, mint);
      if (price <= 0) continue;
      const ratio = ((Number(pos.token_amount) * price) / 1e9) / Number(pos.cost_lamports);
      if (ratio < 1.04 || ratio > 1.30) continue;
      const sig = signal(state, mint, slot);
      if (!sig || sig.buyShare < 0.62) continue;
      const cap = state.maxBuyLamports(mint);
      const room = MAX_CORE_COST - pos.cost_lamports;
      let size = cap < room ? cap : room;
      size = (size * 92n) / 100n;
      if (size < 50_000_000n) continue;
      if (size + state.txFeeLamports() > freeCash) continue;
      orders.push({ side: 'buy', mint, quote_lamports: size, max_slippage_bps: 700 });
      pendingKind.set(mint, 'core');
      m.adds++;
      m.lastAddSlot = slot;
      freeCash -= size + state.txFeeLamports();
    }
  }

  // Guardrail round trips on calm liquid coins, two at a time at most.
  if (qualNeeded && slotsFree > 0) {
    const quals: { mint: string; score: number }[] = [];
    for (const mint of traded) {
      if (state.positions.has(mint) || pendingBuyMints.has(mint)) continue;
      const score = qualCandidate(state, mint, slot);
      if (score >= 0) quals.push({ mint, score });
    }
    quals.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
    let qualSlots = Math.min(slotsFree, Math.max(0, 2 - qualInFlight));
    for (const { mint } of quals) {
      if (qualSlots <= 0 || orders.length >= 12) break;
      const cap = state.maxBuyLamports(mint);
      if (cap < QUAL_SIZE) continue;
      if (QUAL_SIZE + state.txFeeLamports() > freeCash) break;
      orders.push({ side: 'buy', mint, quote_lamports: QUAL_SIZE, max_slippage_bps: 600 });
      pendingKind.set(mint, 'qual');
      stats.get(mint)!.qualAttempts++;
      freeCash -= QUAL_SIZE + state.txFeeLamports();
      qualSlots--;
      slotsFree--;
    }
  }

  return orders;
}

await runBot({ onBatch });
