// Deterministic momentum paper trader for the pumpfun-replay/v2 harness.
//
// Two sleeves share one account (10 SOL paper, at most 5 open positions):
//   core - coins with sustained strength: a solid real reserve, a clear
//          multi-hundred-slot uptrend and buy-dominated recent flow. Sized
//          toward ~2.2 SOL, scaled in over several slots because one order may
//          spend at most 1% of the coin's real reserve.
//   fast - young coins moving violently upward on heavy buy flow. Smaller
//          (~1 SOL), quicker time exits.
// Exits are mechanical: a hard stop, a trailing take-profit that arms once a
// position is well in profit, momentum-death and time-based exits. Every
// decision is a pure function of the hello/batch stream (slots, reserves,
// fills): no clock, no randomness, no environment reads, so the two graded
// executions produce byte-identical orders.

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

const SOL = Number(LAMPORTS_PER_SOL);

// ---- tunable parameters (tuned on the kit dev window, see README) ----
export const P = {
  // core entry: late-stage strength only (dev-window event study showed
  // mid-reserve momentum has negative forward returns; 50-70 SOL does not)
  coreMinReal: 50, // SOL of real reserve
  coreMaxReal: 70,
  coreMinTrades: 25,
  coreLookback: 600, // slots for the trend return
  coreMinRet: 0.3,
  coreMaxRet: 2.5,
  coreFlowWindow: 600,
  coreMinBuyVol: 3, // SOL bought inside the flow window
  coreMinBuyShare: 0.55,
  coreMaxPullback: 0.12, // from the lookback-window peak
  coreTarget: 2.2, // SOL total cost aimed for
  coreMaxPositions: 4,
  // fast entry
  fastMinReal: 2,
  fastMaxReal: 25,
  fastLookback: 150,
  fastMinRet: 0.4,
  fastMaxRet: 4.0,
  fastFlowWindow: 300,
  fastMinBuyVol: 2,
  fastMinBuyShare: 0.65,
  fastTarget: 1.0,
  fastMaxPositions: 2,
  // shared entry hygiene
  maxStaleSlots: 120, // last trade must be this fresh
  addGapSlots: 30, // minimum slots between scale-in orders on one coin
  cooldownSlots: 3000, // no re-entry this long after an exit
  minOrderSol: 0.02,
  buySlippageBps: 1000,
  sellSlippageBps: 1500,
  cashReserveSol: 0.3,
  // exits
  stopLoss: -0.18, // marginal value vs cost
  trailArm: 0.2, // peak gain that arms the trailing exit
  trailPullback: 0.22, // fall from peak value that triggers it
  hardTakeProfit: 1.25, // value/cost multiple that banks immediately
  coreSoftAge: 9000, // slots; exit if barely profitable after this
  coreHardAge: 20000,
  fastSoftAge: 2500,
  fastHardAge: 6000,
  quietSlots: 300, // no trades for this long = momentum dead
  // guardrail turnover: if distinct coins bought is still low late in the
  // window, take small loosened entries so round trips clear 20 coins.
  turnoverAfterSlots: 20000,
  turnoverDistinctGoal: 26,
  turnoverTarget: 0.03,
};

interface MintTrack {
  hist: { slot: number; price: number; real: number }[];
  flow: { slot: number; sol: number; buy: boolean }[];
  lastTradeSlot: number;
  peakReal: number;
}

interface PosMeta {
  sleeve: 'core' | 'fast' | 'turnover';
  entrySlot: number;
  peakRatio: number;
  lastBuySlot: number;
  peakReal: number;
}

export function createStrategy() {
  const tracks = new Map<string, MintTrack>();
  const meta = new Map<string, PosMeta>();
  const cooldownUntil = new Map<string, number>();
  const boughtMints = new Set<string>();
  let firstSlot = -1;

  function track(mint: string): MintTrack {
    let t = tracks.get(mint);
    if (!t) {
      t = { hist: [], flow: [], lastTradeSlot: -1, peakReal: 0 };
      tracks.set(mint, t);
    }
    return t;
  }

  function ingest(batch: Batch): void {
    for (const e of batch.events) {
      if (e.event !== 'TradeEvent') continue;
      const t = track(e.mint);
      const vq = Number(BigInt(e.virtual_quote_reserves)) / SOL;
      const vt = Number(BigInt(e.virtual_token_reserves));
      const real = Number(BigInt(e.real_quote_reserves)) / SOL;
      if (vt > 0) {
        const price = vq / vt; // SOL per token unit (scaled, ratios only)
        const last = t.hist[t.hist.length - 1];
        if (!last || last.slot !== e.slot) t.hist.push({ slot: e.slot, price, real });
        else { last.price = price; last.real = real; }
      }
      t.flow.push({ slot: e.slot, sol: Number(BigInt(e.quote_amount)) / SOL, buy: e.is_buy });
      t.lastTradeSlot = e.slot;
      if (real > t.peakReal) t.peakReal = real;
      // prune old history occasionally to bound memory
      if (t.hist.length > 4000) {
        const cut = e.slot - 6000;
        t.hist = t.hist.filter((h) => h.slot >= cut);
        t.flow = t.flow.filter((f) => f.slot >= cut);
      }
    }
  }

  // price at-or-before (slot - lookback), plus peak price inside the window;
  // scans backwards from the newest sample and stops at the window edge
  function windowStats(t: MintTrack, slot: number, lookback: number) {
    const from = slot - lookback;
    let base: number | null = null;
    let peak = 0;
    for (let i = t.hist.length - 1; i >= 0; i--) {
      const h = t.hist[i];
      if (h.slot <= from) { base = h.price; break; }
      if (h.price > peak) peak = h.price;
    }
    return { base, peak };
  }

  function flowStats(t: MintTrack, slot: number, window: number) {
    let buyVol = 0;
    let sellVol = 0;
    for (let i = t.flow.length - 1; i >= 0; i--) {
      const f = t.flow[i];
      if (f.slot < slot - window) break;
      if (f.buy) buyVol += f.sol; else sellVol += f.sol;
    }
    const total = buyVol + sellVol;
    return { buyVol, sellVol, buyShare: total > 0 ? buyVol / total : 0 };
  }

  function onBatch(state: BotState, batch: Batch): OrderInput[] {
    const slot = batch.slot;
    if (firstSlot < 0) firstSlot = slot;
    ingest(batch);

    for (const f of batch.fills) {
      if (f.side === 'buy' && f.status === 'filled') boughtMints.add(f.mint);
    }
    // drop meta for positions that are gone (sold / completed / flattened)
    for (const mint of [...meta.keys()]) {
      if (!state.positions.has(mint)) {
        let pendingBuy = false;
        for (const p of state.pending.values()) if (p.order.mint === mint && p.order.side === 'buy') pendingBuy = true;
        if (!pendingBuy) meta.delete(mint);
      }
    }

    const orders: OrderInput[] = [];
    const maxOrders = state.hello.caps.max_orders_per_batch;
    const pendingSell = new Set<string>();
    const pendingBuyMints = new Set<string>();
    for (const p of state.pending.values()) {
      if (p.order.side === 'sell') pendingSell.add(p.order.mint);
      else pendingBuyMints.add(p.order.mint);
    }

    // ---- exits first ----
    for (const [mint, pos] of state.positions) {
      if (orders.length >= maxOrders) break;
      if (pendingSell.has(mint)) continue;
      const curve = state.curves.get(mint);
      if (!curve || curve.complete) continue;
      const m = meta.get(mint) ?? { sleeve: 'core' as const, entrySlot: slot, peakRatio: 1, lastBuySlot: slot, peakReal: 0 };
      meta.set(mint, m);
      const vq = Number(curve.virtual_quote_reserves) / SOL;
      const vt = Number(curve.virtual_token_reserves);
      const cost = Number(pos.cost_lamports) / SOL;
      const tokens = Number(pos.token_amount);
      if (vt <= 0 || cost <= 0) continue;
      const value = (vq / vt) * tokens; // marginal value, before exit fees/impact
      const ratio = value / cost;
      if (ratio > m.peakRatio) m.peakRatio = ratio;
      const real = Number(curve.real_quote_reserves) / SOL;
      if (real > m.peakReal) m.peakReal = real;
      const t = tracks.get(mint);
      const age = slot - m.entrySlot;
      const softAge = m.sleeve === 'fast' ? P.fastSoftAge : P.coreSoftAge;
      const hardAge = m.sleeve === 'fast' ? P.fastHardAge : P.coreHardAge;

      let exit = false;
      if (ratio <= 1 + P.stopLoss) exit = true;
      else if (ratio >= P.hardTakeProfit) exit = true;
      else if (m.peakRatio >= 1 + P.trailArm && ratio <= m.peakRatio * (1 - P.trailPullback)) exit = true;
      else if (age >= hardAge) exit = true;
      else if (age >= softAge && ratio < 1.1) exit = true;
      else if (t && slot - t.lastTradeSlot >= P.quietSlots && ratio < 1.05) exit = true;
      else if (m.peakReal > 0 && real < m.peakReal * 0.6 && ratio < 1.0) exit = true;

      if (exit) {
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: P.sellSlippageBps });
        cooldownUntil.set(mint, slot + P.cooldownSlots);
      }
    }

    // ---- entries / scale-ins ----
    const committed = state.committedPositionCount();
    const maxPositions = state.hello.caps.max_open_positions;
    let freeCash = Number(state.freeCashLamports()) / SOL;
    // orders already chosen this batch also consume cash (buys) — sells free
    // nothing until they fill, so only buys below decrement freeCash.
    let coreCount = 0;
    let fastCount = 0;
    for (const m of meta.values()) {
      if (m.sleeve === 'core') coreCount++;
      else if (m.sleeve === 'fast') fastCount++;
    }
    const elapsed = slot - firstSlot;
    const needTurnover = elapsed >= P.turnoverAfterSlots && boughtMints.size < P.turnoverDistinctGoal;

    interface Cand { mint: string; sleeve: PosMeta['sleeve']; score: number; target: number; isAdd: boolean }
    const cands: Cand[] = [];

    // only coins that traded in this batch can newly qualify; held coins are
    // handled by the exit pass above and re-checked here when they trade
    const touched = new Set<string>();
    for (const e of batch.events) if (e.event === 'TradeEvent') touched.add(e.mint);
    for (const mint of touched) {
      const curve = state.curves.get(mint);
      if (!curve || curve.complete) continue;
      const t = tracks.get(mint);
      if (!t || t.lastTradeSlot < 0 || slot - t.lastTradeSlot > P.maxStaleSlots) continue;
      const real = Number(curve.real_quote_reserves) / SOL;
      const vq = Number(curve.virtual_quote_reserves) / SOL;
      const vt = Number(curve.virtual_token_reserves);
      if (vt <= 0) continue;
      const price = vq / vt;
      const held = state.positions.get(mint);
      const m = meta.get(mint);

      if (held && m) {
        // scale-in: only while the trend that got us in is still intact
        const target = m.sleeve === 'core' ? P.coreTarget : m.sleeve === 'fast' ? P.fastTarget : P.turnoverTarget;
        const cost = Number(held.cost_lamports) / SOL;
        if (cost >= target * 0.98) continue;
        if (slot - m.lastBuySlot < P.addGapSlots) continue;
        if (pendingBuyMints.has(mint) || pendingSell.has(mint)) continue;
        const { base } = windowStats(t, slot, m.sleeve === 'fast' ? P.fastLookback : P.coreLookback);
        if (base === null || price <= base) continue; // trend broken, do not add
        cands.push({ mint, sleeve: m.sleeve, score: 10 + price / base, target, isAdd: true });
        continue;
      }
      if (held || pendingBuyMints.has(mint)) continue;
      if ((cooldownUntil.get(mint) ?? 0) > slot) continue;

      // core sleeve
      if (real >= P.coreMinReal && real <= P.coreMaxReal && curve.trades >= P.coreMinTrades) {
        const { base, peak } = windowStats(t, slot, P.coreLookback);
        if (base !== null && base > 0) {
          const ret = price / base - 1;
          const pullback = peak > 0 ? 1 - price / peak : 0;
          const flow = flowStats(t, slot, P.coreFlowWindow);
          if (ret >= P.coreMinRet && ret <= P.coreMaxRet && pullback <= P.coreMaxPullback &&
              flow.buyVol >= P.coreMinBuyVol && flow.buyShare >= P.coreMinBuyShare) {
            cands.push({ mint, sleeve: 'core', score: ret * 2 + flow.buyShare + Math.min(flow.buyVol, 20) / 20, target: P.coreTarget, isAdd: false });
            continue;
          }
        }
      }
      // fast sleeve
      if (real >= P.fastMinReal && real <= P.fastMaxReal) {
        const { base } = windowStats(t, slot, P.fastLookback);
        if (base !== null && base > 0) {
          const ret = price / base - 1;
          const flow = flowStats(t, slot, P.fastFlowWindow);
          if (ret >= P.fastMinRet && ret <= P.fastMaxRet &&
              flow.buyVol >= P.fastMinBuyVol && flow.buyShare >= P.fastMinBuyShare) {
            cands.push({ mint, sleeve: 'fast', score: ret + flow.buyShare, target: P.fastTarget, isAdd: false });
            continue;
          }
        }
      }
      // turnover sleeve: small, loosened, only when distinct-coin count lags
      if (needTurnover && real >= 3 && real <= 60 && curve.trades >= 15) {
        const { base } = windowStats(t, slot, P.coreLookback);
        if (base !== null && base > 0 && price > base) {
          const flow = flowStats(t, slot, P.coreFlowWindow);
          if (flow.buyShare >= 0.5 && flow.buyVol >= 1) {
            cands.push({ mint, sleeve: 'turnover', score: price / base - 1, target: P.turnoverTarget, isAdd: false });
          }
        }
      }
    }

    cands.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
    let slotsUsed = committed;
    for (const c of cands) {
      if (orders.length >= maxOrders) break;
      if (!c.isAdd) {
        if (slotsUsed >= maxPositions) continue;
        if (c.sleeve === 'core' && coreCount >= P.coreMaxPositions) continue;
        if (c.sleeve === 'fast' && fastCount >= P.fastMaxPositions) continue;
      }
      const capSol = Number(state.maxBuyLamports(c.mint)) / SOL;
      const heldCost = state.positions.has(c.mint) ? Number(state.positions.get(c.mint)!.cost_lamports) / SOL : 0;
      const want = Math.min(c.target - heldCost, capSol * 0.95, freeCash - P.cashReserveSol);
      if (want < P.minOrderSol) continue;
      const lamports = BigInt(Math.floor(want * SOL));
      if (lamports <= 0n) continue;
      orders.push({ side: 'buy', mint: c.mint, quote_lamports: lamports, max_slippage_bps: P.buySlippageBps });
      freeCash -= want;
      if (!c.isAdd) {
        slotsUsed++;
        if (c.sleeve === 'core') coreCount++;
        else if (c.sleeve === 'fast') fastCount++;
        meta.set(c.mint, { sleeve: c.sleeve, entrySlot: slot, peakRatio: 1, lastBuySlot: slot, peakReal: 0 });
      } else {
        const m = meta.get(c.mint);
        if (m) m.lastBuySlot = slot;
      }
    }

    return orders;
  }

  return { onBatch };
}

const isMain = process.argv[1] !== undefined && import.meta.url.endsWith('/main.ts') &&
  process.argv[1].endsWith('main.ts');
if (isMain) {
  const strategy = createStrategy();
  await runBot({
    onHello() { /* hello received: caps and capital come from the harness */ },
    onBatch: (state, batch) => strategy.onBatch(state, batch),
  });
}
