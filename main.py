"""Pump.fun bonding-curve bot (agent-fun/replay/v2): buy strength after a
shakeout, leave fast.

Chasing a launch in its first slots is a losing game here: orders fill two
slots after the decision, by which time a bundled launch has already run and
the dump is next. So this bot only trades coins that have survived a while
and proven real demand, in two setups:

  - Dip: age >= 150 slots, at least 6 SOL of real reserve, price 18-40%
    below its ~2500-slot high, buyers stepping back in (positive net flow
    over the last 150 slots, last trade a buy, 12+ distinct buyers).
  - Mature momentum: age >= 1000 slots, near its high, strong recent net
    inflow from several distinct wallets, price up but not vertical.

Stakes are small (0.06 SOL, still capped by the 1%-of-real-reserve rule) and
exits are quick: +22% take profit, -12% stop, a 9% trailing stop once up
8%, a 300-slot time limit, or immediately if the creator sells or flow turns
hard negative. Buy slippage is capped at 8% so a coin that runs away during
the two-slot latency is refused for free instead of chased. At most two
entries per coin, with a cooldown after each exit.

Guardrail pace: the final window is 6 hours and needs 20 round trips of at
least 0.01 SOL. If completed round trips lag the pace that implies, the bot
makes small probe round trips (0.012 SOL in, straight back out) on liquid,
well-held coins until it is back on pace.

Deterministic: pure function of the batch stream; no clock (elapsed time is
read from event timestamps), no randomness, no set iteration into orders.
"""

import os
import sys
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = makefun_bot.LAMPORTS_PER_SOL
STAKE = 60_000_000            # 0.06 SOL per position
MIN_BUY = 12_000_000          # 0.012 SOL: above the 0.01 round-trip bar
PROBE = 12_000_000
BUY_SLIP_BPS = 800
TAKE_PROFIT = 0.22
STOP_LOSS = 0.12
TRAIL_ARM = 0.08
TRAIL = 0.09
MAX_HOLD_SLOTS = 300
COOLDOWN_SLOTS = 800
MAX_ENTRIES_PER_COIN = 2
MAX_PROBES = 24


class Coin:
    __slots__ = ("create_slot", "creator", "buyers", "buy_sol", "sell_sol",
                 "dev_sold_slot", "tape", "flow", "flow_sum", "high_real", "entries",
                 "cooldown_until", "last_buy", "real")

    def __init__(self, slot, creator):
        self.create_slot = slot
        self.creator = creator
        self.buyers = set()
        self.buy_sol = 0
        self.sell_sol = 0
        self.dev_sold_slot = None
        self.tape = deque()   # (slot, real_reserves), sparse samples
        self.flow = deque()   # (slot, signed lamports) last 150 slots
        self.flow_sum = 0
        self.high_real = 0
        self.entries = 0
        self.cooldown_until = 0
        self.last_buy = False
        self.real = 0


coins = {}
held_info = {}       # mint -> [entry_slot, peak_ret, is_probe]
probe_mints = set()
bought_big = set()   # mints with a filled buy >= 0.01 SOL
round_trips = 0
probes_done = 0
first_ts = None
now_ts = None




def price_of(curve):
    return curve.virtual_quote_reserves / curve.virtual_token_reserves if curve.virtual_token_reserves else 0.0


def sell_value(curve, tokens):
    vq, vt = curve.virtual_quote_reserves, curve.virtual_token_reserves
    if not vq or not vt or not tokens:
        return 0
    gross = vq - vq * vt // (vt + tokens)
    return gross * 9875 // 10000  # after ~125 bps curve fees


def entry_signal(coin, slot):
    """Return True when a coin matches the dip or mature-momentum setup."""
    if coin.create_slot is None:
        return False
    age = slot - coin.create_slot
    if age < 150 or coin.real < 6 * SOL or len(coin.buyers) < 12 or not coin.last_buy:
        return False
    # Drawdown from the coin's high real reserve. Price on a bonding curve
    # rises monotonically with real reserve, so compare those.
    high = max(coin.high_real, coin.real)
    # price ratio ~ ((30+real)/(30+high))^2 with reserves in SOL
    ratio = ((30 + coin.real / SOL) / (30 + high / SOL)) ** 2
    dd = 1 - ratio
    flow150 = coin.flow_sum
    if 0.18 <= dd <= 0.40 and flow150 > 0:
        return True
    if age >= 1000 and dd < 0.10 and flow150 >= 1.5 * SOL and len(coin.buyers) >= 20:
        # Price up over the flow window but not vertical.
        past = None
        for s, real in coin.tape:
            if s <= slot - 150:
                past = real
            else:
                break
        if past is not None:
            up = ((30 + coin.real / SOL) / (30 + past / SOL)) ** 2 - 1
            if 0 <= up <= 0.40:
                return True
    return False


def on_batch(state, batch):
    global round_trips, probes_done, first_ts, now_ts
    slot = batch["slot"]
    touched = []
    touched_set = set()
    for e in batch["events"]:
        ts = e.get("timestamp")
        if ts is not None:
            ts = int(ts)
            if first_ts is None:
                first_ts = ts
            now_ts = ts
        mint = e["mint"]
        coin = coins.get(mint)
        if e["event"] == "CreateEvent":
            if coin is None:
                coin = Coin(slot, e.get("creator"))
                coins[mint] = coin
            continue
        if coin is None:
            coin = Coin(None, e.get("creator"))
            coins[mint] = coin
        if e["event"] != "TradeEvent":
            continue
        amt = int(e["sol_amount"])
        is_buy = bool(e["is_buy"])
        coin.real = int(e["real_quote_reserves"])
        coin.last_buy = is_buy
        if is_buy:
            coin.buy_sol += amt
            if len(coin.buyers) < 64:
                coin.buyers.add(e["user"])
        else:
            coin.sell_sol += amt
            if e["user"] == coin.creator:
                coin.dev_sold_slot = slot
        signed = amt if is_buy else -amt
        coin.flow.append((slot, signed))
        coin.flow_sum += signed
        while coin.flow and coin.flow[0][0] < slot - 150:
            coin.flow_sum -= coin.flow.popleft()[1]
        if coin.real > coin.high_real:
            coin.high_real = coin.real
        if not coin.tape or slot - coin.tape[-1][0] >= 5 or abs(coin.real - coin.tape[-1][1]) > coin.tape[-1][1] // 50 + 1:
            coin.tape.append((slot, coin.real))
            while coin.tape and coin.tape[0][0] < slot - 2600:
                coin.tape.popleft()
        if mint not in touched_set:
            touched_set.add(mint)
            touched.append(mint)

    for f in batch["fills"]:
        if f["status"] != "filled":
            continue
        if f["side"] == "buy" and int(f["quote_lamports"]) >= 10_000_000:
            bought_big.add(f["mint"])
        elif f["side"] == "sell" and f["mint"] in bought_big:
            round_trips += 1
            bought_big.discard(f["mint"])

    caps = state.hello["caps"]
    tx = state.tx_fee_lamports()
    free = state.free_cash_lamports()
    pending_buy = {p.order["mint"] for p in state.pending.values() if p.order["side"] == "buy"}
    pending_sell = {p.order["mint"] for p in state.pending.values() if p.order["side"] == "sell"}
    orders = []

    # --- exits -------------------------------------------------------------
    for mint in list(held_info):
        if mint not in state.positions and mint not in pending_buy:
            del held_info[mint]
            probe_mints.discard(mint)
    for mint, holding in state.positions.items():
        info = held_info.get(mint)
        if info is None:
            info = [slot, 0.0, mint in probe_mints]
            held_info[mint] = info
        if mint in pending_sell:
            continue
        if mint not in touched_set and slot % 20 != 0:
            continue
        curve = state.curves.get(mint)
        coin = coins.get(mint)
        if curve is None or curve.complete:
            continue
        value = sell_value(curve, holding.token_amount)
        ret = value / holding.cost_lamports - 1 if holding.cost_lamports else 0.0
        info[1] = max(info[1], ret)
        flow100 = coin.flow_sum if coin else 0
        dev_sold = coin is not None and coin.dev_sold_slot is not None and coin.dev_sold_slot >= info[0]
        if (info[2] or ret >= TAKE_PROFIT or ret <= -STOP_LOSS
                or (info[1] >= TRAIL_ARM and ret <= info[1] - TRAIL)
                or slot - info[0] >= MAX_HOLD_SLOTS or dev_sold
                or flow100 < -2 * SOL):
            orders.append({"side": "sell", "mint": mint,
                           "token_amount": holding.token_amount,
                           "max_slippage_bps": 10_000})
            if coin is not None:
                coin.cooldown_until = slot + COOLDOWN_SLOTS

    # --- entries -----------------------------------------------------------
    committed = state.committed_position_count()
    seen = set()
    for mint in touched:
        if committed >= caps["max_open_positions"] or len(orders) >= caps["max_orders_per_batch"]:
            break
        if mint in seen or mint in state.positions or mint in pending_buy or mint in pending_sell:
            continue
        seen.add(mint)
        coin = coins[mint]
        if coin.entries >= MAX_ENTRIES_PER_COIN or slot < coin.cooldown_until:
            continue
        curve = state.curves.get(mint)
        if curve is None or curve.complete:
            continue
        if not entry_signal(coin, slot):
            continue
        amount = min(STAKE, state.max_buy_lamports(mint))
        if amount < MIN_BUY or free < amount + tx:
            continue
        orders.append({"side": "buy", "mint": mint, "quote_lamports": amount,
                       "max_slippage_bps": BUY_SLIP_BPS})
        coin.entries += 1
        held_info[mint] = [slot, 0.0, False]
        free -= amount + tx
        committed += 1

    # --- guardrail pace probes ---------------------------------------------
    if first_ts is not None and now_ts is not None:
        elapsed_h = (now_ts - first_ts) / 3600
        on_pace = round_trips + len(state.positions) + len(pending_buy)
        if (elapsed_h >= 1.5 and on_pace < elapsed_h * 3.2 and probes_done < MAX_PROBES
                and committed < caps["max_open_positions"]
                and len(orders) < caps["max_orders_per_batch"]):
            for mint in touched:
                if mint in state.positions or mint in pending_buy or mint in probe_mints:
                    continue
                coin = coins[mint]
                curve = state.curves.get(mint)
                if curve is None or curve.complete or coin.create_slot is None:
                    continue
                if slot - coin.create_slot < 300 or coin.real < 8 * SOL or len(coin.buyers) < 20:
                    continue
                amount = min(PROBE, state.max_buy_lamports(mint))
                if amount < MIN_BUY or free < amount + tx:
                    continue
                orders.append({"side": "buy", "mint": mint, "quote_lamports": amount,
                               "max_slippage_bps": BUY_SLIP_BPS})
                probe_mints.add(mint)
                held_info[mint] = [slot, 0.0, True]
                probes_done += 1
                break

    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)
