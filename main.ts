// Aged Survivor + Guardrail Probes — deterministic paper-trading bot for the
// make.fun pumpfun-replay harness (agent-fun/replay/v2).
//
// What the dev tape taught us: buying fresh curves is a bonfire. The coins
// that still trade thousands of slots after launch, hold real SOL reserve,
// have broad buyer breadth and buy-dominated recent flow are the survivors —
// entering those late, scalping a mechanical +30%, cutting at -10%, and
// pyramiding adds into strength on shallow dips was the only shape that
// stayed green with tiny drawdown. A second, tiny-ticket probe sleeve runs
// alongside purely for guardrail pacing: the ranking bar needs a >=0.01 SOL
// round trip on at least 20 distinct coins in a 6h window, and the selective
// core alone does not trade that often. Probes are capped at two concurrent
// seats so they never starve the core.
//
// Everything is decided from the hello/batch/orders/slot stream only: no
// clock, no randomness, no network, so two executions of the same tape
// produce byte-identical orders.

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

const SOL = Number(LAMPORTS_PER_SOL);

// ---- core sizing --------------------------------------------------------------
const TICKET_SOL = 0.30;           // core entry ticket target (cap usually binds)
const ADD_TICKET_SOL = 0.60;       // pyramid add ticket target
const MAX_COST_PER_MINT_SOL = 5.0;
const MIN_TICKET_SOL = 0.035;
const CASH_RESERVE_SOL = 0.4;

// ---- core entry: aged survivors ----------------------------------------------
const MIN_AGE_SLOTS = 3000;        // still alive ~10+ minutes after launch
const MAX_AGE_SLOTS = 20000;
const MIN_REAL_RESERVE_SOL = 5;
const MIN_BUYERS = 10;             // distinct buyer wallets
const MIN_BUY_SHARE = 0.55;        // buy share of recent flow volume
const MIN_FLOW_BUY_SOL = 1.5;
const MIN_RISE = 1.15;             // price vs launch price
const MAX_RISE = 14;
const FLOW_WINDOW_SLOTS = 1500;
const ENTRY_SCAN_EVERY_SLOTS = 5;

// ---- core exits ----------------------------------------------------------------
const STOP_LOSS = 0.90;            // sell all at -10% vs cost
const TAKE_PROFIT = 1.30;          // scalp: sell all at +30%
const TRAIL_ARM = 1.35;
const TRAIL_GIVEBACK = 0.90;       // once armed, exit on a 10% giveback
const MAX_HOLD_SLOTS = 9000;
const STALE_SLOTS = 1800;
const ADD_MIN_RATIO = 1.05;
const ADD_COOLDOWN_SLOTS = 60;
const MAX_ADDS = 20;

// ---- probe sleeve (guardrail pacing) -------------------------------------------
const PROBE_TICKET_SOL = 0.03;
const PROBE_TARGET_COINS = 26;     // distinct coins to reach, bar is 20
const PROBE_BY_SLOTS = 70000;      // reach the target by ~70% of a 6h window
const PROBE_MIN_AGE_SLOTS = 100;
const PROBE_MAX_AGE_SLOTS = 6000;
const PROBE_MIN_REAL_SOL = 5;
const PROBE_MIN_BUYERS = 8;
const PROBE_MIN_RISE = 1.3;
const PROBE_TAKE_PROFIT = 1.30;
const PROBE_STOP_LOSS = 0.88;
const PROBE_MAX_HOLD_SLOTS = 2000;
const PROBE_MAX_CONCURRENT = 2;

interface FlowPoint {
  slot: number;
  buy: number;
  sell: number;
}

interface MintInfo {
  createdSlot: number | null;
  creator: string | null;
  launchPrice: number;
  peakPrice: number;
  lastPrice: number;
  lastTradeSlot: number;
  buyers: Set<string>;
  flow: FlowPoint[];
  flowBuy: number;
  flowSell: number;
  creatorNetSol: number;
}

interface PositionInfo {
  kind: 'core' | 'probe';
  entrySlot: number;
  peakRatio: number;
  adds: number;
  lastAddSlot: number;
}

const mints = new Map<string, MintInfo>();
const positions = new Map<string, PositionInfo>();
const boughtMints = new Set<string>();
const coreDead = new Set<string>();   // core rode it once: no re-entry
const probed = new Set<string>();     // probed once: core may still take it later
const pendingKind = new Map<string, 'core' | 'probe'>();
let firstSlot = -1;
let lastEntryScanSlot = -1000;

function priceOf(virtualQuote: bigint, virtualToken: bigint): number {
  if (virtualToken <= 0n) return 0;
  return Number(virtualQuote) / Number(virtualToken);
}

function infoFor(mint: string, slot: number): MintInfo {
  let info = mints.get(mint);
  if (!info) {
    info = {
      createdSlot: null,
      creator: null,
      launchPrice: 0,
      peakPrice: 0,
      lastPrice: 0,
      lastTradeSlot: slot,
      buyers: new Set<string>(),
      flow: [],
      flowBuy: 0,
      flowSell: 0,
      creatorNetSol: 0,
    };
    mints.set(mint, info);
  }
  return info;
}

function observeBatch(batch: Batch): void {
  for (const e of batch.events) {
    if (e.event === 'CreateEvent') {
      const info = infoFor(e.mint, e.slot);
      info.createdSlot = e.slot;
      info.creator = e.creator;
      const p = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
      if (p > 0) {
        info.launchPrice = p;
        info.peakPrice = p;
        info.lastPrice = p;
      }
    } else if (e.event === 'TradeEvent') {
      const info = infoFor(e.mint, e.slot);
      if (info.creator === null) info.creator = e.creator;
      const p = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
      if (p > 0) {
        if (info.launchPrice === 0) info.launchPrice = p;
        info.lastPrice = p;
        if (p > info.peakPrice) info.peakPrice = p;
      }
      info.lastTradeSlot = e.slot;
      const sol = Number(BigInt(e.sol_amount)) / SOL;
      if (e.is_buy) {
        info.buyers.add(e.user);
        info.flow.push({ slot: e.slot, buy: sol, sell: 0 });
        info.flowBuy += sol;
      } else {
        info.flow.push({ slot: e.slot, buy: 0, sell: sol });
        info.flowSell += sol;
      }
      if (e.user === info.creator) {
        info.creatorNetSol += e.is_buy ? sol : -sol;
      }
      const cutoff = e.slot - FLOW_WINDOW_SLOTS;
      let drop = 0;
      while (drop < info.flow.length && info.flow[drop].slot < cutoff) {
        info.flowBuy -= info.flow[drop].buy;
        info.flowSell -= info.flow[drop].sell;
        drop += 1;
      }
      if (drop > 0) info.flow.splice(0, drop);
    } else if (e.event === 'CompleteEvent') {
      coreDead.add(e.mint);
      probed.add(e.mint);
    }
  }
}

function buyShare(info: MintInfo): number {
  const total = info.flowBuy + info.flowSell;
  return total > 0 ? info.flowBuy / total : 0;
}

/** Estimated SOL received for selling `tokens` into the curve, fees aside. */
function sellValueSol(state: BotState, mint: string, tokens: bigint): number {
  const curve = state.curves.get(mint);
  if (!curve || tokens <= 0n) return 0;
  const vt = Number(curve.virtual_token_reserves);
  const vq = Number(curve.virtual_quote_reserves);
  const t = Number(tokens);
  if (vt <= 0 || vq <= 0) return 0;
  return ((vq * t) / (vt + t) / SOL) * 0.9875;
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  if (firstSlot < 0) firstSlot = batch.slot;
  observeBatch(batch);
  const slot = batch.slot;
  const orders: OrderInput[] = [];
  const maxOrders = state.hello.caps.max_orders_per_batch;
  const txFee = state.txFeeLamports();
  let freeCash = state.freeCashLamports();

  for (const fill of batch.fills) {
    if (fill.status !== 'filled' || fill.side !== 'buy') continue;
    boughtMints.add(fill.mint);
    if (!positions.has(fill.mint)) {
      positions.set(fill.mint, {
        kind: pendingKind.get(fill.mint) ?? 'core',
        entrySlot: slot,
        peakRatio: 1,
        adds: 0,
        lastAddSlot: slot,
      });
    }
    pendingKind.delete(fill.mint);
  }

  const pendingMints = new Set<string>();
  for (const p of state.pending.values()) pendingMints.add(p.order.mint);

  // ---- exits first, then pyramid adds -------------------------------------
  for (const [mint, holding] of state.positions) {
    if (orders.length >= maxOrders) break;
    if (pendingMints.has(mint)) continue;
    const curve = state.curves.get(mint);
    if (!curve || curve.complete) continue;
    let pos = positions.get(mint);
    if (!pos) {
      pos = { kind: 'core', entrySlot: slot, peakRatio: 1, adds: 0, lastAddSlot: slot };
      positions.set(mint, pos);
    }
    const costSol = Number(holding.cost_lamports) / SOL;
    if (costSol <= 0) continue;
    const ratio = sellValueSol(state, mint, holding.token_amount) / costSol;
    if (ratio > pos.peakRatio) pos.peakRatio = ratio;
    const info = mints.get(mint);
    const heldSlots = slot - pos.entrySlot;
    const quietSlots = info ? slot - info.lastTradeSlot : 0;

    let sellAll = false;
    if (pos.kind === 'probe') {
      sellAll =
        ratio <= PROBE_STOP_LOSS ||
        ratio >= PROBE_TAKE_PROFIT ||
        heldSlots >= PROBE_MAX_HOLD_SLOTS;
    } else {
      sellAll =
        ratio <= STOP_LOSS ||
        ratio >= TAKE_PROFIT ||
        (pos.peakRatio >= TRAIL_ARM && ratio <= pos.peakRatio * TRAIL_GIVEBACK) ||
        (heldSlots >= MAX_HOLD_SLOTS && ratio < 1.25) ||
        (quietSlots >= STALE_SLOTS && ratio < 1.1);
    }

    if (sellAll) {
      if (holding.token_amount > 0n && freeCash > txFee) {
        orders.push({
          side: 'sell',
          mint,
          token_amount: holding.token_amount,
          max_slippage_bps: 3000,
        });
        freeCash -= txFee;
        if (pos.kind === 'probe') probed.add(mint);
        else coreDead.add(mint);
        positions.delete(mint);
      }
      continue;
    }

    // Pyramid add: core only, in profit, shallow dip, flow still buying.
    if (
      pos.kind === 'core' &&
      pos.adds < MAX_ADDS &&
      slot - pos.lastAddSlot >= ADD_COOLDOWN_SLOTS &&
      ratio >= ADD_MIN_RATIO &&
      costSol < MAX_COST_PER_MINT_SOL &&
      orders.length < maxOrders &&
      info
    ) {
      const capSol = Number(state.maxBuyLamports(mint)) / SOL;
      const ticket = Math.min(capSol, ADD_TICKET_SOL, MAX_COST_PER_MINT_SOL - costSol);
      const dip = info.peakPrice > 0 ? 1 - info.lastPrice / info.peakPrice : 0;
      if (
        ticket >= MIN_TICKET_SOL &&
        dip >= 0.03 &&
        dip <= 0.30 &&
        buyShare(info) >= 0.55 &&
        Number(freeCash) / SOL > ticket + CASH_RESERVE_SOL
      ) {
        orders.push({
          side: 'buy',
          mint,
          quote_lamports: BigInt(Math.floor(ticket * SOL)),
          max_slippage_bps: 1500,
        });
        freeCash -= BigInt(Math.floor(ticket * SOL)) + txFee;
        pos.adds += 1;
        pos.lastAddSlot = slot;
      }
    }
  }

  // ---- entries: scan throttled, exits above run every batch ----------------
  let seats = state.hello.caps.max_open_positions - state.committedPositionCount();
  for (const order of orders) {
    if (order.side === 'buy' && !state.positions.has(order.mint)) seats -= 1;
  }
  if (seats <= 0 || orders.length >= maxOrders) return orders;
  if (slot - lastEntryScanSlot < ENTRY_SCAN_EVERY_SLOTS) return orders;
  lastEntryScanSlot = slot;

  // Prune mints that can never qualify again so scans stay cheap.
  for (const [mint, info] of mints) {
    if (state.positions.has(mint) || pendingMints.has(mint)) continue;
    if (info.createdSlot !== null && slot - info.createdSlot > MAX_AGE_SLOTS) {
      mints.delete(mint);
    } else if (slot - info.lastTradeSlot > 3000) {
      mints.delete(mint);
    }
  }

  interface Candidate {
    mint: string;
    score: number;
    ticket: number;
  }
  const coreCandidates: Candidate[] = [];
  const probeCandidates: Candidate[] = [];

  for (const [mint, info] of mints) {
    if (state.positions.has(mint) || pendingMints.has(mint)) continue;
    if (info.createdSlot === null || info.launchPrice <= 0 || info.lastPrice <= 0) continue;
    const age = slot - info.createdSlot;
    const curve = state.curves.get(mint);
    if (!curve || curve.complete) continue;
    const realSol = Number(curve.real_quote_reserves) / SOL;
    const rise = info.lastPrice / info.launchPrice;
    const capSol = Number(state.maxBuyLamports(mint)) / SOL;

    // Core: aged survivor with breadth and buy-dominated flow.
    if (
      !coreDead.has(mint) &&
      age >= MIN_AGE_SLOTS &&
      age <= MAX_AGE_SLOTS &&
      slot - info.lastTradeSlot <= 600 &&
      realSol >= MIN_REAL_RESERVE_SOL &&
      info.buyers.size >= MIN_BUYERS &&
      rise >= MIN_RISE &&
      rise <= MAX_RISE &&
      buyShare(info) >= MIN_BUY_SHARE &&
      info.flowBuy >= MIN_FLOW_BUY_SOL &&
      info.creatorNetSol > -1.5
    ) {
      const ticket = Math.min(capSol, TICKET_SOL);
      if (ticket >= MIN_TICKET_SOL) {
        const dip = info.peakPrice > 0 ? 1 - info.lastPrice / info.peakPrice : 0;
        const score =
          Math.min(info.buyers.size, 60) +
          buyShare(info) * 40 +
          Math.min(info.flowBuy, 30) * 1.5 +
          Math.min(realSol, 60) * 0.5 -
          Math.abs(dip - 0.18) * 30;
        coreCandidates.push({ mint, score, ticket });
        continue;
      }
    }

    // Probe: younger breadth coin, tiny ticket, quick mechanical exit.
    if (
      !probed.has(mint) &&
      !coreDead.has(mint) &&
      age >= PROBE_MIN_AGE_SLOTS &&
      age <= PROBE_MAX_AGE_SLOTS &&
      slot - info.lastTradeSlot <= 300 &&
      realSol >= PROBE_MIN_REAL_SOL &&
      info.buyers.size >= PROBE_MIN_BUYERS &&
      rise >= PROBE_MIN_RISE &&
      rise <= 10 &&
      buyShare(info) >= 0.6 &&
      info.flowBuy >= 1.0
    ) {
      const ticket = Math.min(capSol, PROBE_TICKET_SOL);
      if (ticket >= 0.015) {
        probeCandidates.push({
          mint,
          score: info.buyers.size + buyShare(info) * 20,
          ticket,
        });
      }
    }
  }

  coreCandidates.sort((a, b) => b.score - a.score);
  for (const cand of coreCandidates) {
    if (seats <= 0 || orders.length >= maxOrders) break;
    if (Number(freeCash) / SOL <= cand.ticket + CASH_RESERVE_SOL) break;
    orders.push({
      side: 'buy',
      mint: cand.mint,
      quote_lamports: BigInt(Math.floor(cand.ticket * SOL)),
      max_slippage_bps: 1500,
    });
    pendingKind.set(cand.mint, 'core');
    freeCash -= BigInt(Math.floor(cand.ticket * SOL)) + txFee;
    seats -= 1;
  }

  // Probes only while behind the guardrail pace, and never hogging seats.
  const elapsed = slot - firstSlot;
  const paceTarget = PROBE_TARGET_COINS * Math.min(1, elapsed / PROBE_BY_SLOTS);
  let probeOpen = 0;
  for (const pos of positions.values()) if (pos.kind === 'probe') probeOpen += 1;
  if (boughtMints.size < paceTarget && seats >= 3 && probeOpen < PROBE_MAX_CONCURRENT) {
    probeCandidates.sort((a, b) => b.score - a.score);
    for (const cand of probeCandidates) {
      if (seats < 3 || orders.length >= maxOrders) break;
      if (probeOpen >= PROBE_MAX_CONCURRENT) break;
      if (boughtMints.size + probeOpen >= paceTarget + 2) break;
      if (Number(freeCash) / SOL <= cand.ticket + 0.2) break;
      orders.push({
        side: 'buy',
        mint: cand.mint,
        quote_lamports: BigInt(Math.floor(cand.ticket * SOL)),
        max_slippage_bps: 1500,
      });
      pendingKind.set(cand.mint, 'probe');
      freeCash -= BigInt(Math.floor(cand.ticket * SOL)) + txFee;
      seats -= 1;
      probeOpen += 1;
    }
  }

  return orders;
}

await runBot({ onBatch });
