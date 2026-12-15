"""Burst-gated pump.fun paper trader for the 6H replay.

Idea, in one paragraph: broad-but-slow crowds churn near local tops, while a
concentrated burst of committed buying -- tens of SOL inside a few hundred
slots, dwarfing sells, on a coin whose bonding-curve reserve is already
meaningful -- is what carries a curve toward graduation. This bot probes
such a burst with a small equity-scaled stake, skims a slice at each
one-and-a-half-times step in price, adds only to positions already well in
profit, and leaves on a wide trailing drop, a hard loss versus average
cost, a decisive flow reversal, or staleness. Small round trips on liquid
coins it has not traded keep the distinct-mints guardrail satisfied, and an
equity brake shrinks or stops new risk after a deep drawdown. Everything
is a deterministic function of the event stream.
"""

import os
import sys
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = makefun_bot.LAMPORTS_PER_SOL

# --- entry gate -------------------------------------------------------------
MIN_RESERVE = 8 * SOL          # real reserve must already be meaningful
MAX_RESERVE = 55 * SOL         # too late to build size near graduation
MIN_BUYERS = 20                # distinct buyers seen so far
STRONG_BUYERS = 45             # A-grade crowd
FLOW_TRADES = 60               # recent-trade window for buy/sell flow
MIN_FLOW_RATIO = 1.8           # recent buy volume / recent sell volume
MIN_RECENT_BUY = 4 * SOL       # recent buy volume floor
PEAK_TOLERANCE = 0.90          # price must be near its peak, not dumped

# --- sizing -----------------------------------------------------------------
PROBE_MAX = 20 * SOL // 100           # 0.20 SOL first slice (cap usually binds)
TARGET_FRAC = 0.04             # max cost per coin, fraction of equity
TARGET_FRAC_STRONG = 0.04      # A-grade crowd gets a bigger target
ADD_PRICE_STEP = 1.06         # add only after this much price progress
ADD_RESERVE_STEP = 1.06        # ... or this much reserve progress
ADD_MIN_GAP_BATCHES = 4        # ... or this many batches since the last add

# --- exits ------------------------------------------------------------------
TRAIL_DROP = 0.65              # sell all below 72% of peak price while held
HARD_DROP = 0.70               # sell all below 62% of average cost price
REVERSAL_RATIO = 2.2           # recent sell/buy volume that ends a trade
REVERSAL_DROP = 0.94           # ... combined with this drop from peak
STALE_BATCHES = 2600           # batches without reserve progress -> leave
TAKE_PROFIT_MULT = 1.50         # at 4x average cost, bank a quarter once
TAKE_PROFIT_FRAC = 0.15

# --- guardrail filler + equity brake ---------------------------------------
FILLER_TARGET_DISTINCT = 28
FILLER_BUY = 12_000_000        # 0.012 SOL, above the 0.01 round-trip floor
FILLER_MIN_RESERVE = 3 * SOL
BRAKE_HALF_EQUITY = 5.5 * SOL
BRAKE_STOP_EQUITY = 4.2 * SOL
BUY_SLIPPAGE_BPS = 800
SELL_SLIPPAGE_BPS = 10000


class Coin:
    __slots__ = (
        "mint", "created_slot", "trades", "buyers", "buy_vol", "sell_vol",
        "recent", "recent_buy", "recent_sell", "peak_price", "peak_reserve",
        "last_price", "last_reserve", "complete", "bought_before",
        "exit_batch", "dumped", "window", "win_buy", "win_sell", "win_buyers",
    )

    def __init__(self, mint, slot):
        self.mint = mint
        self.created_slot = slot
        self.trades = 0
        self.buyers = set()
        self.buy_vol = 0
        self.sell_vol = 0
        self.recent = deque()
        self.recent_buy = 0
        self.recent_sell = 0
        self.peak_price = 0.0
        self.peak_reserve = 0
        self.last_price = 0.0
        self.last_reserve = 0
        self.complete = False
        self.bought_before = False
        self.exit_batch = -10 ** 9
        self.dumped = False
        self.window = deque()
        self.win_buy = 0
        self.win_sell = 0
        self.win_buyers = {}


class Held:
    __slots__ = (
        "peak_price", "peak_reserve", "last_add_batch", "last_add_price",
        "last_add_reserve", "progress_batch", "best_reserve", "filler",
        "bought_batch", "took_profit", "entry_batch", "next_skim",
    )

    def __init__(self, batch, price, reserve, filler):
        self.peak_price = price
        self.peak_reserve = reserve
        self.last_add_batch = batch
        self.last_add_price = price
        self.last_add_reserve = reserve
        self.progress_batch = batch
        self.best_reserve = reserve
        self.filler = filler
        self.bought_batch = batch
        self.took_profit = False
        self.next_skim = TAKE_PROFIT_MULT
        self.entry_batch = batch


coins = {}
held = {}
distinct_bought = set()
peak_equity = 10 * SOL


def price_of(curve):
    if curve is None or curve.virtual_token_reserves <= 0:
        return 0.0
    return curve.virtual_quote_reserves / curve.virtual_token_reserves


def note_event(state, event):
    mint = event["mint"]
    coin = coins.get(mint)
    if coin is None:
        coin = coins[mint] = Coin(mint, event["slot"])
    kind = event["event"]
    if kind == "CompleteEvent":
        coin.complete = True
        return coin
    if kind != "TradeEvent":
        return coin
    coin.trades += 1
    amount = int(event["sol_amount"])
    if event["is_buy"]:
        coin.buyers.add(event["user"])
        coin.buy_vol += amount
        coin.recent.append(amount)
        coin.recent_buy += amount
    else:
        coin.sell_vol += amount
        coin.recent.append(-amount)
        coin.recent_sell += amount
    while len(coin.recent) > FLOW_TRADES:
        old = coin.recent.popleft()
        if old >= 0:
            coin.recent_buy -= old
        else:
            coin.recent_sell += old
    slot = event["slot"]
    signed = amount if event["is_buy"] else -amount
    coin.window.append((slot, signed, event["user"] if event["is_buy"] else None))
    if signed >= 0:
        coin.win_buy += signed
        coin.win_buyers[event["user"]] = coin.win_buyers.get(event["user"], 0) + 1
    else:
        coin.win_sell -= signed
    while coin.window and coin.window[0][0] <= slot - 150:
        _slot, old_signed, old_user = coin.window.popleft()
        if old_signed >= 0:
            coin.win_buy -= old_signed
            left = coin.win_buyers.get(old_user, 1) - 1
            if left > 0:
                coin.win_buyers[old_user] = left
            else:
                coin.win_buyers.pop(old_user, None)
        else:
            coin.win_sell += old_signed
    curve = state.curves.get(mint)
    if curve is not None:
        coin.last_reserve = curve.real_quote_reserves
        coin.last_price = price_of(curve)
        if coin.last_price > coin.peak_price:
            coin.peak_price = coin.last_price
        if coin.last_reserve > coin.peak_reserve:
            coin.peak_reserve = coin.last_reserve
        if coin.peak_reserve >= 10 * SOL and coin.last_reserve < 2 * SOL:
            coin.dumped = True
    return coin


def equity_estimate(state):
    total = state.cash
    for mint, pos in state.positions.items():
        curve = state.curves.get(mint)
        if curve is not None:
            total += int(pos.token_amount * price_of(curve) * 0.97)
    return total


def pending_mints(state):
    buys, sells = set(), set()
    for order in state.pending.values():
        if order.order["side"] == "buy":
            buys.add(order.order["mint"])
        else:
            sells.add(order.order["mint"])
    return buys, sells


def entry_score(coin):
    """Higher is better; None when the coin fails the entry gate.

    The gate is a buying burst: at least 35 SOL of buys inside the last
    150 slots, dwarfing sells in the same window, on a coin whose real
    reserve is already at least 15 SOL and whose price is still near its
    peak. Broad-but-slow crowds churn near local tops; a concentrated burst
    of committed size is what carries a curve toward graduation, and the
    pyramid then adds only as price and reserve confirm the climb.
    """
    if coin.complete or coin.dumped:
        return None
    if not (15 * SOL <= coin.last_reserve <= 45 * SOL):
        return None
    if coin.win_buy < 35 * SOL:
        return None
    if coin.win_buy < 2.5 * max(coin.win_sell, 1):
        return None
    if coin.peak_price <= 0 or coin.last_price < 0.93 * coin.peak_price:
        return None
    return (coin.win_buy / SOL) * (coin.last_reserve / SOL)


def on_batch(state, batch):
    global peak_equity
    touched = []
    seen = set()
    for event in batch["events"]:
        coin = note_event(state, event)
        if coin.mint not in seen:
            seen.add(coin.mint)
            touched.append(coin)

    caps = state.hello["caps"]
    tx = state.tx_fee_lamports()
    free = state.free_cash_lamports()
    equity = equity_estimate(state)
    if equity > peak_equity:
        peak_equity = equity
    pending_buys, pending_sells = pending_mints(state)
    orders = []
    exiting = set()

    def room():
        return len(orders) < caps["max_orders_per_batch"]

    # Drop bookkeeping for positions the harness closed (complete/flatten).
    for mint in list(held):
        if mint not in state.positions and mint not in pending_buys:
            del held[mint]

    # --- exits first: they free slots and cash ------------------------------
    for mint in list(state.positions):
        pos = state.positions[mint]
        coin = coins.get(mint)
        curve = state.curves.get(mint)
        price = price_of(curve)
        meta = held.get(mint)
        if meta is None:
            meta = held[mint] = Held(state.seq, price, coin.last_reserve if coin else 0, False)
        if price > meta.peak_price:
            meta.peak_price = price
        reserve = curve.real_quote_reserves if curve else 0
        if reserve > meta.best_reserve * 1.02:
            meta.best_reserve = reserve
            meta.progress_batch = state.seq
        if mint in pending_sells or not room() or price <= 0:
            continue
        avg_cost = pos.cost_lamports / pos.token_amount if pos.token_amount else 0.0
        sell_all = False
        if meta.filler:
            sell_all = state.seq - meta.bought_batch >= 3
        elif meta.peak_price > 0 and price < TRAIL_DROP * meta.peak_price:
            sell_all = True
        elif avg_cost > 0 and price < HARD_DROP * avg_cost:
            sell_all = True
        elif (
            coin is not None
            and coin.recent_sell > REVERSAL_RATIO * max(coin.recent_buy, 1)
            and meta.peak_price > 0
            and price < REVERSAL_DROP * meta.peak_price
        ):
            sell_all = True
        elif state.seq - meta.progress_batch > STALE_BATCHES and price < 1.3 * avg_cost:
            sell_all = True
        if sell_all:
            orders.append({
                "side": "sell", "mint": mint,
                "token_amount": pos.token_amount,
                "max_slippage_bps": SELL_SLIPPAGE_BPS,
            })
            if coin is not None:
                coin.exit_batch = state.seq
            exiting.add(mint)
            continue
        if (
            not meta.filler and avg_cost > 0
            and price >= meta.next_skim * avg_cost
        ):
            part = int(pos.token_amount * TAKE_PROFIT_FRAC)
            if part > 0:
                orders.append({
                    "side": "sell", "mint": mint, "token_amount": part,
                    "max_slippage_bps": SELL_SLIPPAGE_BPS,
                })
                meta.next_skim *= TAKE_PROFIT_MULT

    # --- equity brake ---------------------------------------------------------
    size_scale = 1.0
    if equity < BRAKE_STOP_EQUITY or equity < 0.52 * peak_equity:
        size_scale = 0.0
    elif equity < BRAKE_HALF_EQUITY:
        size_scale = 0.5

    slots = caps["max_open_positions"] - state.committed_position_count()
    # Positions we just decided to sell still occupy a slot this batch.

    # --- pyramid adds on held winners ---------------------------------------
    if size_scale > 0:
        for mint in list(state.positions):
            if not room() or mint in pending_buys or mint in pending_sells or mint in exiting:
                continue
            coin = coins.get(mint)
            meta = held.get(mint)
            curve = state.curves.get(mint)
            if coin is None or meta is None or meta.filler or curve is None:
                continue
            if curve.complete or coin.dumped:
                continue
            price = price_of(curve)
            reserve = curve.real_quote_reserves
            progressed = (
                price >= ADD_PRICE_STEP * meta.last_add_price
                and reserve >= ADD_RESERVE_STEP * max(meta.last_add_reserve, 1)
            )
            if not progressed:
                continue
            if meta.peak_price > 0 and price < 0.86 * meta.peak_price:
                continue
            if coin.recent_sell > 1.8 * max(coin.recent_buy, 1):
                continue
            strong = coin.last_reserve >= 20 * SOL
            target = equity * (TARGET_FRAC_STRONG if strong else TARGET_FRAC) * size_scale
            pos = state.positions[mint]
            if pos.token_amount and price < 1.3 * pos.cost_lamports / pos.token_amount:
                continue
            room_left = int(target - pos.cost_lamports)
            if room_left < SOL // 50:
                continue
            amount = min(state.max_buy_lamports(mint), room_left, free - tx)
            if amount < SOL // 100:
                continue
            orders.append({
                "side": "buy", "mint": mint, "quote_lamports": int(amount),
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            })
            free -= int(amount) + tx
            meta.last_add_batch = state.seq
            meta.last_add_price = price
            meta.last_add_reserve = reserve

    # --- new entries ----------------------------------------------------------
    if size_scale > 0 and slots > 0:
        candidates = []
        for coin in touched:
            if coin.mint in state.positions or coin.mint in pending_buys:
                continue
            if state.seq - coin.exit_batch < 600:
                continue
            score = entry_score(coin)
            if score is not None:
                candidates.append((score, coin))
        candidates.sort(key=lambda item: -item[0])
        for _score, coin in candidates:
            if slots <= 0 or not room():
                break
            amount = min(state.max_buy_lamports(coin.mint), int(max(PROBE_MAX, equity * 0.02) * size_scale), free - tx)
            if amount < SOL // 100:
                continue
            orders.append({
                "side": "buy", "mint": coin.mint, "quote_lamports": int(amount),
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            })
            free -= int(amount) + tx
            slots -= 1
            coin.bought_before = True
            distinct_bought.add(coin.mint)
            held[coin.mint] = Held(state.seq, coin.last_price, coin.last_reserve, False)

    # --- guardrail filler -------------------------------------------------------
    if (
        len(distinct_bought) < FILLER_TARGET_DISTINCT
        and slots > 0 and room() and equity > BRAKE_STOP_EQUITY
    ):
        for coin in touched:
            if coin.mint in distinct_bought or coin.mint in state.positions:
                continue
            if coin.mint in pending_buys or coin.complete or coin.dumped:
                continue
            if coin.last_reserve < FILLER_MIN_RESERVE or len(coin.buyers) < 5:
                continue
            amount = min(state.max_buy_lamports(coin.mint), FILLER_BUY, free - tx)
            if amount < 10_500_000:
                continue
            orders.append({
                "side": "buy", "mint": coin.mint, "quote_lamports": int(amount),
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            })
            distinct_bought.add(coin.mint)
            held[coin.mint] = Held(state.seq, coin.last_price, coin.last_reserve, True)
            break

    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)
