// Steady Scalp v2 — a paper-trading bot for the pump.fun bonding-curve replay.
//
// The ranking is hourly Sharpe, not raw PnL, so the bot optimises for steady,
// repeatable gains with hard-capped losses. Two entry families, both found by
// studying the dev window's tapes offline:
//
//   Breakout: a curve whose real SOL reserve first crosses 20 SOL has survived
//     the launch chaos and gathered real attention; survivors tend to run on
//     toward completion. Buy the cross with a normal stake.
//
//   Launch: a very young curve (under ~2 minutes old) whose creator bought
//     little and where several unrelated wallets are already buying is a
//     genuine launch, not a bundled dump. Buy it small; the per-reply size cap
//     keeps the stake tiny on young curves anyway.
//
// Exits are the same for both: a quick small take-profit, a tight stop-loss,
// a short time limit, and an instant exit when the creator sells after entry
// or a single big seller hits — both are dump signals on young curves. The
// dev data, replayed with the harness's 2-slot fill latency, shows riding
// winners gives its gains back before the trailing stop can bank them, while
// the first small move is the one most often kept. Most capital stays in
// cash, so hourly equity moves stay small and smooth, and no single coin
// can dominate the run.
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
  // Breakout entry: real SOL reserve crossing this (SOL) for the first time.
  // Set very high to disable the breakout family (test: launch-only).
  breakoutRealSol: 1e9,
  breakoutStakeSol: 0.12,
  // Launch entry: age at most this many slots, creator buys at most this
  // much SOL in total, at least this many distinct non-creator buyers.
  launchMaxAgeSlots: 120,
  launchMaxCreatorBuySol: 2,
  launchMinBuyers: 3,
  launchStakeSol: 0.05,
  // Smallest single buy worth paying the tx fee for.
  minBuySol: 0.01,
  // Exits, as fractions of cost / peak value. Quick, small take-profit and
  // stop-loss with a short hold: under the harness's 2-slot fill latency the
  // dev data shows riding winners gives its gains back, while banking the
  // first small move and cutting fast loses least per trade.
  takeProfit: 0.08,
  stopLoss: 0.05,
  trailArm: 10,
  trailDrop: 0.04,
  // Slots a position may be held before it is sold regardless.
  maxHoldSlots: 300,
  // After an exit, ignore the coin for this many slots; at most this many
  // entries per coin over the whole run.
  cooldownSlots: 300,
  maxEntriesPerCoin: 2,
  // Exit when the creator dumps after entry, or a single big seller hits.
  bigSellSol: 0.5,
  buySlippageBps: 1500,
  sellSlippageBps: 10_000,
} as const;

// ---------------------------------------------------------------- per-curve tape

interface CurveTape {
  createdSlot: number | null;
  creator: string | null;
  complete: boolean;
  /** Real SOL reserve at the latest known trade. */
  realSol: number;
  /** Whether the breakout entry already fired on this curve. */
  breakoutFired: boolean;
  /** Creator's total buys (SOL) since creation. */
  creatorBuySol: number;
  /** Distinct non-creator buyers seen. */
  buyers: Set<string>;
  /** Whether the launch entry already fired on this curve. */
  launchFired: boolean;
  /** Whether the creator has ever sold (a rug signal). */
  creatorSold: boolean;
  /** Slot of the latest creator sell, if any. */
  lastCreatorSellSlot: number;
  /** Slot of the latest single sell of at least bigSellSol SOL, if any. */
  lastBigSellSlot: number;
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
      creator: null,
      complete: false,
      realSol: 0,
      breakoutFired: false,
      creatorBuySol: 0,
      buyers: new Set<string>(),
      launchFired: false,
      creatorSold: false,
      lastCreatorSellSlot: -1_000_000_000,
      lastBigSellSlot: -1_000_000_000,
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

function buyPendingOn(state: BotState, mint: Pubkey): boolean {
  for (const po of state.pending.values()) {
    if (po.order.side === 'buy' && po.order.mint === mint) return true;
  }
  return false;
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
        t.creator = e.creator;
      } else if (e.event === 'TradeEvent') {
        const sol = Number(BigInt(e.sol_amount)) / SOL;
        t.realSol = Number(BigInt(e.real_quote_reserves)) / SOL;
        if (e.is_buy) {
          if (e.user === t.creator) t.creatorBuySol += sol;
          else t.buyers.add(e.user);
        } else {
          if (e.user === t.creator) {
            t.creatorSold = true;
            t.lastCreatorSellSlot = e.slot;
          }
          if (sol >= p.bigSellSol) t.lastBigSellSlot = e.slot;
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
      if (info === undefined) continue; // a position this bot did not open
      const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
      if (price <= 0) continue;
      const valueSol = (Number(pos.token_amount) * price) / SOL;
      const costSol = Number(pos.cost_lamports) / SOL;
      if (costSol <= 0) continue;
      if (valueSol > info.peakValueSol) info.peakValueSol = valueSol;
      if (valueSol >= costSol * (1 + p.trailArm)) info.trailArmed = true;

      const takeProfit = valueSol >= costSol * (1 + p.takeProfit);
      const stopLoss = valueSol <= costSol * (1 - p.stopLoss);
      const trailing = info.trailArmed && valueSol <= info.peakValueSol * (1 - p.trailDrop);
      const stale = batch.slot - info.entrySlot > p.maxHoldSlots;
      const tape = tapes.get(mint);
      const creatorDumped =
        tape !== undefined && tape.lastCreatorSellSlot >= info.entrySlot;
      const bigSell =
        tape !== undefined && tape.lastBigSellSlot >= info.entrySlot;
      // A sell already sent for this position is still resolving: wait for its
      // fill before sending another, so a failed sell can be retried instead
      // of stranding the position.
      if (batch.slot - info.exitSentSlot < 10) continue;
      if (takeProfit || stopLoss || trailing || stale || creatorDumped || bigSell) {
        if (orders.length >= maxOrders) break;
        orders.push({
          side: 'sell',
          mint,
          token_amount: pos.token_amount,
          max_slippage_bps: p.sellSlippageBps,
        });
        info.exitSentSlot = batch.slot;
        if (tape !== undefined) tape.lastExitSlot = batch.slot;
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
      if (buyPendingOn(state, mint)) continue;
      const t = tapes.get(mint);
      if (t === undefined || t.complete || t.createdSlot === null) continue;
      if (t.entries >= p.maxEntriesPerCoin) continue;
      if (batch.slot - t.lastExitSlot < p.cooldownSlots) continue;
      if (batch.slot - t.lastBuyAttemptSlot < 60) continue;

      // Family 1 — breakout: real SOL first crossing the threshold.
      let stakeSol = 0;
      if (!t.breakoutFired && t.realSol >= p.breakoutRealSol) {
        t.breakoutFired = true;
        stakeSol = p.breakoutStakeSol;
      } else if (
        !t.launchFired &&
        !t.creatorSold &&
        batch.slot - t.createdSlot <= p.launchMaxAgeSlots &&
        t.creatorBuySol <= p.launchMaxCreatorBuySol &&
        t.buyers.size >= p.launchMinBuyers &&
        e.event === 'TradeEvent' &&
        e.is_buy
      ) {
        // Family 2 — launch: young, creator bought little, several real buyers.
        t.launchFired = true;
        stakeSol = p.launchStakeSol;
      }
      if (stakeSol <= 0) continue;

      const capLamports = state.maxBuyLamports(mint);
      const stakeLamports = BigInt(Math.round(stakeSol * SOL));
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
      if (buyPendingOn(state, mint)) continue;
      // The buy never filled, or the harness closed it: forget it.
      const t = tapes.get(mint);
      if (t !== undefined && batch.slot - t.lastBuyAttemptSlot > 120) held.delete(mint);
    }

    return orders;
  },
});
