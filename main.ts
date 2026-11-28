// Steady Scalp — a paper-trading bot for the pump.fun bonding-curve replay.
//
// Idea: the ranking is hourly Sharpe, not raw PnL, so the bot optimises for small,
// steady, repeatable gains and hard-capped losses. It scalps short momentum bursts
// on maturing curves: it buys only when the recent tape shows broad, accelerating
// buy pressure with the price still near its window high, sizes every position the
// same small amount, and exits on a tight take-profit, a tight stop-loss, a trailing
// stop once ahead, a fade in flow, a big seller, or a short time limit — whichever
// comes first. Most capital stays in cash, so hourly equity moves stay small and
// smooth, and no single coin can dominate the run.
//
// Everything here is a pure function of the batches the harness sends: no clock,
// no environment reads, no randomness, and iteration only over insertion-ordered
// maps fed by the batch stream, so two executions produce byte-identical replies.

import {
  LAMPORTS_PER_SOL,
  runBot,
  type Batch,
  type BotState,
  type OrderInput,
  type Pubkey,
} from './vendor/makefun-bot.ts';

// ---------------------------------------------------------------- parameters

const SOL = 1_000_000_000; // lamports per SOL, as a plain number for arithmetic

const PARAMS = {
  // Entry: the tape window is the last WINDOW_TRADES trades on the curve.
  windowTrades: 40,
  // Net SOL bought (buys minus sells) over the window, in SOL.
  minNetSol: 0.4,
  minBuyTrades: 5,
  minBuyers: 4,
  // Price rise over the window: at least this, at most this (skip parabolas).
  minPriceUp: 0.04,
  maxPriceUp: 0.6,
  // Price now must be at least this share of the window high (momentum intact).
  nearHigh: 0.97,
  // Largest single buyer's share of the window's buy SOL.
  maxBuyerShare: 0.5,
  // Real SOL reserve at decision time, in SOL.
  minRealSol: 3,
  maxRealSol: 100,
  // Slots since the CreateEvent before an entry is allowed.
  minAgeSlots: 240,
  // Sizing: SOL per position; smallest single buy worth paying the tx fee for.
  stakeSol: 0.1,
  minBuySol: 0.02,
  // Exits, as fractions of cost / peak value.
  takeProfit: 0.12,
  stopLoss: 0.07,
  trailArm: 0.06,
  trailDrop: 0.04,
  // Slots a position may be held before it is sold regardless.
  maxHoldSlots: 1500,
  // Fade exit: net SOL over the last FADE_TRADES trades at or below this.
  fadeTrades: 12,
  fadeNetSol: -0.25,
  // Exit at once when any single recorded sell is at least this big (SOL).
  bigSellSol: 0.8,
  // After an exit, ignore the coin for this many slots; at most this many
  // entries per coin over the whole run.
  cooldownSlots: 300,
  maxEntriesPerCoin: 2,
  // Slippage tolerance, bps.
  buySlippageBps: 1500,
  sellSlippageBps: 10_000,
} as const;

// ---------------------------------------------------------------- per-curve tape

interface TapeTrade {
  slot: number;
  price: number; // SOL per token, from post-trade virtual reserves
  buy: boolean;
  sol: number; // SOL size of the trade
  user: string;
}

interface CurveTape {
  createdSlot: number | null;
  complete: boolean;
  trades: TapeTrade[];
  entries: number;
  lastExitSlot: number;
  lastBuyAttemptSlot: number;
}

interface HeldInfo {
  entrySlot: number;
  peakValueSol: number; // best liquidation value seen, in SOL
  trailArmed: boolean;
  exitSentSlot: number; // slot of the last sell sent for this position
}

const tapes = new Map<Pubkey, CurveTape>();
const held = new Map<Pubkey, HeldInfo>();

function tapeOf(mint: Pubkey): CurveTape {
  let t = tapes.get(mint);
  if (t === undefined) {
    t = {
      createdSlot: null,
      complete: false,
      trades: [],
      entries: 0,
      lastExitSlot: -1_000_000_000,
      lastBuyAttemptSlot: -1_000_000_000,
    };
    tapes.set(mint, t);
  }
  return t;
}

/** Price in SOL per token from virtual reserves (both as bigint lamports). */
function priceOf(virtualQuote: bigint, virtualToken: bigint): number {
  if (virtualToken === 0n) return 0;
  return Number(virtualQuote) / Number(virtualToken);
}

/** Net SOL flow and buyer stats over the last `n` trades of a tape. */
function windowStats(t: CurveTape, n: number): {
  netSol: number;
  buySol: number;
  buys: number;
  buyers: Set<string>;
  topBuyerSol: number;
  priceStart: number;
  priceHigh: number;
} {
  const trades = t.trades.slice(-n);
  let netSol = 0;
  let buySol = 0;
  let buys = 0;
  const buyers = new Set<string>();
  const perBuyer = new Map<string, number>();
  let priceStart = 0;
  let priceHigh = 0;
  for (let i = 0; i < trades.length; i++) {
    const tr = trades[i]!;
    if (i === 0) priceStart = tr.price;
    if (tr.price > priceHigh) priceHigh = tr.price;
    if (tr.buy) {
      buys++;
      buySol += tr.sol;
      netSol += tr.sol;
      buyers.add(tr.user);
      perBuyer.set(tr.user, (perBuyer.get(tr.user) ?? 0) + tr.sol);
    } else {
      netSol -= tr.sol;
    }
  }
  let topBuyerSol = 0;
  for (const v of perBuyer.values()) if (v > topBuyerSol) topBuyerSol = v;
  return { netSol, buySol, buys, buyers, topBuyerSol, priceStart, priceHigh };
}

// ---------------------------------------------------------------- the bot

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    const p = PARAMS;
    const orders: OrderInput[] = [];
    const txFee = Number(state.txFeeLamports());
    let free = Number(state.freeCashLamports());
    let slots = state.hello.caps.max_open_positions - state.committedPositionCount();
    const maxOrders = state.hello.caps.max_orders_per_batch;

    // Fold this batch's events into the tapes first.
    for (const e of batch.events) {
      const t = tapeOf(e.mint);
      if (e.event === 'CreateEvent') {
        t.createdSlot = e.slot;
        t.trades.push({
          slot: e.slot,
          price: priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves)),
          buy: true,
          sol: 0,
          user: e.creator,
        });
      } else if (e.event === 'TradeEvent') {
        t.trades.push({
          slot: e.slot,
          price: priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves)),
          buy: e.is_buy,
          sol: Number(BigInt(e.sol_amount)) / SOL,
          user: e.user,
        });
        if (t.trades.length > p.windowTrades + 20) {
          t.trades.splice(0, t.trades.length - (p.windowTrades + 20));
        }
      } else {
        t.complete = true;
      }
    }

    // Drop tapes of completed curves we hold nothing in.
    for (const e of batch.events) {
      if (e.event === 'CompleteEvent' && !state.positions.has(e.mint)) {
        tapes.delete(e.mint);
        held.delete(e.mint);
      }
    }

    // ---- Exits first: every held position is re-priced and checked. ----
    for (const [mint, pos] of state.positions) {
      const curve = state.curves.get(mint);
      if (curve === undefined) continue;
      const info = held.get(mint);
      if (info === undefined) continue; // position we did not open (should not happen)
      const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
      if (price <= 0) continue;
      const valueSol = (Number(pos.token_amount) * price) / SOL;
      const costSol = Number(pos.cost_lamports) / SOL;
      if (costSol <= 0) continue;
      if (valueSol > info.peakValueSol) info.peakValueSol = valueSol;
      if (valueSol >= costSol * (1 + p.trailArm)) info.trailArmed = true;

      const t = tapes.get(mint);
      let fade = false;
      let bigSell = false;
      if (t !== undefined) {
        const recent = windowStats(t, p.fadeTrades);
        if (recent.netSol <= p.fadeNetSol) fade = true;
        const last = t.trades.slice(-6);
        for (const tr of last) {
          if (!tr.buy && tr.sol >= p.bigSellSol) bigSell = true;
        }
      }

      const takeProfit = valueSol >= costSol * (1 + p.takeProfit);
      const stopLoss = valueSol <= costSol * (1 - p.stopLoss);
      const trailing = info.trailArmed && valueSol <= info.peakValueSol * (1 - p.trailDrop);
      const stale = batch.slot - info.entrySlot > p.maxHoldSlots;
      // A sell already sent for this position is still resolving: wait for its
      // fill before sending another, so a failed sell can be retried instead
      // of stranding the position.
      if (batch.slot - info.exitSentSlot < 10) continue;
      if (takeProfit || stopLoss || trailing || stale || fade || bigSell) {
        if (orders.length >= maxOrders) break;
        orders.push({
          side: 'sell',
          mint,
          token_amount: pos.token_amount,
          max_slippage_bps: p.sellSlippageBps,
        });
        info.exitSentSlot = batch.slot;
        const tape = tapeOf(mint);
        tape.lastExitSlot = batch.slot;
      }
    }

    // ---- Entries: only curves that had an event in this batch. ----
    const seenThisBatch = new Set<Pubkey>();
    for (const e of batch.events) {
      if (e.event === 'CompleteEvent') continue;
      const mint = e.mint;
      if (seenThisBatch.has(mint)) continue;
      seenThisBatch.add(mint);
      if (orders.length >= maxOrders || slots <= 0) break;
      if (state.positions.has(mint)) continue;
      // state.pending is keyed by client_id, so scan its values for a buy
      // already in flight on this mint.
      let buyPending = false;
      for (const po of state.pending.values()) {
        if (po.order.side === 'buy' && po.order.mint === mint) {
          buyPending = true;
          break;
        }
      }
      if (buyPending) continue;
      const t = tapes.get(mint);
      if (t === undefined || t.complete || t.createdSlot === null) continue;
      if (t.entries >= p.maxEntriesPerCoin) continue;
      if (batch.slot - t.lastExitSlot < p.cooldownSlots) continue;
      if (batch.slot - t.lastBuyAttemptSlot < 60) continue;
      if (batch.slot - t.createdSlot < p.minAgeSlots) continue;
      if (t.trades.length < p.windowTrades) continue;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      const realSol = Number(curve.real_quote_reserves) / SOL;
      if (realSol < p.minRealSol || realSol > p.maxRealSol) continue;

      const w = windowStats(t, p.windowTrades);
      const priceNow = t.trades[t.trades.length - 1]!.price;
      if (w.priceStart <= 0 || priceNow <= 0) continue;
      const priceUp = priceNow / w.priceStart - 1;
      if (w.netSol < p.minNetSol) continue;
      if (w.buys < p.minBuyTrades) continue;
      if (w.buyers.size < p.minBuyers) continue;
      if (priceUp < p.minPriceUp || priceUp > p.maxPriceUp) continue;
      if (priceNow < w.priceHigh * p.nearHigh) continue;
      if (w.buySol > 0 && w.topBuyerSol / w.buySol > p.maxBuyerShare) continue;

      const capLamports = state.maxBuyLamports(mint);
      const stakeLamports = BigInt(Math.round(p.stakeSol * SOL));
      const amount = capLamports < stakeLamports ? capLamports : stakeLamports;
      const minBuyLamports = BigInt(Math.round(p.minBuySol * SOL));
      if (amount < minBuyLamports) continue;
      if (free < Number(amount) + txFee) continue;

      orders.push({
        side: 'buy',
        mint,
        quote_lamports: amount,
        max_slippage_bps: p.buySlippageBps,
      });
      t.entries++;
      t.lastBuyAttemptSlot = batch.slot;
      free -= Number(amount) + txFee;
      slots -= 1;
      // Record the position optimistically; the fill corrects it via state.positions.
      held.set(mint, { entrySlot: batch.slot, peakValueSol: 0, trailArmed: false, exitSentSlot: -1_000_000_000 });
    }

    // ---- Housekeeping: drop held records whose position is gone. ----
    for (const mint of [...held.keys()]) {
      if (state.positions.has(mint)) continue;
      let buyPending = false;
      for (const po of state.pending.values()) {
        if (po.order.side === 'buy' && po.order.mint === mint) {
          buyPending = true;
          break;
        }
      }
      if (buyPending) continue;
      // The buy never filled, or the harness closed it: forget it.
      const t = tapes.get(mint);
      if (t !== undefined && batch.slot - t.lastBuyAttemptSlot > 120) held.delete(mint);
    }

    return orders;
  },
});
