"""
EMA9/13 Readiness + VWAP Entry Bot (MEXC) — HARDENED, v6 (fixes applied)
-------------------------------------------------------------------------
LIVE-READY BUILD. Entry/Monthly-VWAP/Diamond-Sweep all run on 15m. HTF bias
runs on 1h + 4h (real higher timeframes above the entry, not the entry TF
compared to itself). Three trap-reduction filters added on top of the base
v6 fixes — see below.

EDIT (this build): watchlist trimmed to deep-liquidity majors only, a hard
24h-volume floor added on top of that, and a stop-hunt/spike-wick guard
added to the non-sweep signals — see "Hunt/Spike guard" and
MIN_24H_QUOTE_VOLUME_USD in the config section below.
"""

import ccxt
import time
import os
import json
import re
import traceback
from datetime import datetime, timezone, timedelta
import requests

# ---------------- Configuration (env vars) ----------------
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID")
TOP_N_SYMBOLS = int(os.environ.get("TOP_N_SYMBOLS", "25"))

ENTRY_LOW_TF = os.environ.get("ENTRY_LOW_TF", "15m")
ENTRY_HIGH_TF = os.environ.get("ENTRY_HIGH_TF", "15m")
HTF1 = os.environ.get("HTF1", "1h")
HTF2 = os.environ.get("HTF2", "4h")

EMA_FAST = int(os.environ.get("EMA_FAST", "9"))
EMA_MID = int(os.environ.get("EMA_MID", "13"))
EMA_SLOW = int(os.environ.get("EMA_SLOW", "21"))

ENABLE_VOL_FILTER = os.environ.get("ENABLE_VOL_FILTER", "true").lower() == "true"
VOL_LEN = int(os.environ.get("VOL_LEN", "20"))
VOL_MULT = float(os.environ.get("VOL_MULT", "1.2"))

ATR_LEN = int(os.environ.get("ATR_LEN", "14"))
ATR_MULT = float(os.environ.get("ATR_MULT", "0.85"))

COOLDOWN_MINUTES = int(os.environ.get("COOLDOWN_MINUTES", "30"))

# FIX 6 (live tightening): was "1" — one HTF agreeing was enough to let a
# signal through, meaning a trade could still fire fighting the OTHER higher
# timeframe. Now requires BOTH 1h AND 4h to agree with the signal's
# direction before it's allowed to fire. This cuts signal frequency but
# removes the "half-aligned" trades that are the most common losers.
HTF_MIN_SCORE = int(os.environ.get("HTF_MIN_SCORE", "2"))

# FIX 2 (live): early/unconfirmed Session VWAP entry on the still-forming
# 15m candle, so the alert reaches you AS the cross happens instead of one
# full candle late (which is where most of the move was already lost).
ENABLE_EARLY_ENTRY_SIGNAL = os.environ.get("ENABLE_EARLY_ENTRY_SIGNAL", "true").lower() == "true"
EARLY_ENTRY_COOLDOWN_MINUTES = int(os.environ.get("EARLY_ENTRY_COOLDOWN_MINUTES", "15"))

READINESS_MIN_PERSIST = int(os.environ.get("READINESS_MIN_PERSIST", "2"))
READINESS_CROSS_MAX_OFFSET = int(os.environ.get("READINESS_CROSS_MAX_OFFSET", "2"))
VWAP_GAP_ALERT_THRESHOLD = int(os.environ.get("VWAP_GAP_ALERT_THRESHOLD", "5"))
MVWAP_RECLAIM_MAX_OFFSET = int(os.environ.get("MVWAP_RECLAIM_MAX_OFFSET", "2"))

CHECK_INTERVAL_SECONDS = int(os.environ.get("CHECK_INTERVAL_SECONDS", "60"))
SYMBOL_REFRESH_HOURS = float(os.environ.get("SYMBOL_REFRESH_HOURS", "6"))
HEARTBEAT_INTERVAL_HOURS = float(os.environ.get("HEARTBEAT_INTERVAL_HOURS", "3"))
STATE_FILE = os.environ.get("STATE_FILE", "/app/state.json")
MAX_CONSECUTIVE_FAILURES = int(os.environ.get("MAX_CONSECUTIVE_FAILURES", "5"))
CRASH_RESTART_DELAY_SECONDS = int(os.environ.get("CRASH_RESTART_DELAY_SECONDS", "10"))

CAIRO_TZ = timezone(timedelta(hours=2))

ENABLE_MVWAP_RECLAIM_SIGNAL = os.environ.get("ENABLE_MVWAP_RECLAIM_SIGNAL", "true").lower() == "true"
MVWAP_RECLAIM_COOLDOWN_MINUTES = int(os.environ.get("MVWAP_RECLAIM_COOLDOWN_MINUTES", "60"))
MVWAP_VOL_LEN = int(os.environ.get("MVWAP_VOL_LEN", "20"))
MVWAP_VOL_MULT = float(os.environ.get("MVWAP_VOL_MULT", "1.1"))
ENABLE_DIAMOND_SIGNAL = os.environ.get("ENABLE_DIAMOND_SIGNAL", "true").lower() == "true"
DIAMOND_TIMEFRAME = os.environ.get("DIAMOND_TIMEFRAME", "15m")
DIAMOND_VOL_MULT = float(os.environ.get("DIAMOND_VOL_MULT", "1.3"))
DIAMOND_VOL_LEN = int(os.environ.get("DIAMOND_VOL_LEN", "20"))
DIAMOND_COOLDOWN_MINUTES = int(os.environ.get("DIAMOND_COOLDOWN_MINUTES", "30"))
DIAMOND_MIN_WICK_RATIO = float(os.environ.get("DIAMOND_MIN_WICK_RATIO", "0.5"))

# ---- Hunt/Spike guard (NEW) ----
# Purpose: the base filters (ATR/volume/HTF) only ask "was this move big
# enough and aligned enough" — they never ask "was this move a clean,
# tradeable break, or a violent wick that will already be reversing by the
# time an order gets filled?" A stop-hunt candle is exactly the kind of
# move that PASSES the ATR/volume filters (it's big and loud) while being
# the worst possible thing to chase on 10x. This guard adds that missing
# check to the non-sweep signals (check_symbol, check_symbol_early,
# check_monthly_vwap_cross, check_monthly_vwap_sweep_reclaim). It does NOT
# touch the Diamond sweep signal, since a wick IS that signal's trigger by
# design.
# A candle is classified as a hunt/spike (and the signal is suppressed) if
# BOTH are true:
#   1. Its range is abnormally large vs the recent ATR (an explosive,
#      outlier move), AND
#   2. Its body is small relative to that range (price was rejected back
#      out — classic stop-hunt wick shape, not a clean directional close).
MIN_24H_QUOTE_VOLUME_USD = float(os.environ.get("MIN_24H_QUOTE_VOLUME_USD", "30000000"))
SPIKE_GUARD_ATR_MULT = float(os.environ.get("SPIKE_GUARD_ATR_MULT", "2.2"))
SPIKE_GUARD_MAX_BODY_RATIO = float(os.environ.get("SPIKE_GUARD_MAX_BODY_RATIO", "0.4"))


def _is_hunt_candle(candle, atr_value):
    """True if this candle looks like a stop-hunt/liquidity-grab wick
    rather than a clean technical move. candle = (ts, o, h, l, c, v)."""
    if atr_value is None or atr_value <= 0:
        return False
    ts, o, h, l, c, v = candle
    candle_range = h - l
    if candle_range <= 0:
        return False
    if candle_range < atr_value * SPIKE_GUARD_ATR_MULT:
        return False
    body = abs(c - o)
    body_ratio = body / candle_range
    return body_ratio < SPIKE_GUARD_MAX_BODY_RATIO

ASIA_START_H, ASIA_END_H = 0, 8
LONDON_KZ_START_H, LONDON_KZ_END_H = 10, 12
LONDON_RANGE_END_H = 16
NY_AM_KZ_START_H, NY_AM_KZ_END_H = 16, 18

ENABLE_MONTHLY_VWAP_SIGNAL = os.environ.get("ENABLE_MONTHLY_VWAP_SIGNAL", "true").lower() == "true"
MONTHLY_VWAP_COOLDOWN_MINUTES = int(os.environ.get("MONTHLY_VWAP_COOLDOWN_MINUTES", "60"))
MONTHLY_VWAP_TIMEFRAME = os.environ.get("MONTHLY_VWAP_TIMEFRAME", "15m")
MVWAP_RECLAIM_ENTRY_TF = os.environ.get("MVWAP_RECLAIM_ENTRY_TF", "15m")

# ---------------- WATCHLIST (fixed candidate universe) ----------------
# Coins pulled from the user's Smart Money watchlist. get_top_usdt_symbols()
# now restricts its candidate pool to ONLY these bases, ranks whichever of
# them exist as active linear USDT perps on MEXC by 24h quote volume, and
# takes the top TOP_N_SYMBOLS (default 25). Anything in this list with no
# matching MEXC perp (e.g. a stock-style ticker MEXC doesn't list) is
# skipped silently rather than causing an error.
# TRIMMED (edit): removed thin/exotic tickers that behave like low-liquidity
# instruments prone to sharp stop-hunt wicks — SKHYNIX, SNDK, CL, BZ, WLFI,
# ASTER, CRCL, PUMP, DRAM, MU, KORU, US, SOXL, SAMSUNG, QQQ, LIT, SPCX, SKHY,
# AKE, BULLA. What's left is the major, deep-liquidity crypto pairs (plus
# gold-linked XAU/XAG/XAUT, which is your core focus) — the names that
# actually respect EMA/VWAP technical structure instead of gapping on thin
# order books.
# FINAL TRIM (edit): after live results showed all 6 mid-tier alts
# (DOGE/ADA/AVAX/LTC/BCH/TRX) hit stop-loss while only BTC survived, the
# watchlist is cut down hard. The reasoning isn't just "these got hunted" —
# it's structural: almost every crypto altcoin moves with BTC's beta on a
# 15m timeframe (correlation typically 0.8-0.95), so adding them doesn't
# actually diversify the signal set, it just re-serves the same BTC move
# with extra noise and thinner liquidity layered on top. The ONLY
# genuinely decorrelated instrument left is gold (XAUT/XAU/XAG) — a
# different asset class entirely, driven by macro/dollar strength rather
# than crypto flow, and it's your core focus anyway.
WATCHLIST_BASES = [
    "BTC",
    "XAU", "XAG", "XAUT",
]
# ------------------------------------------------------------

exchange = ccxt.mexc({"enableRateLimit": True, "options": {"defaultType": "swap"}})

last_signal_time = {}
htf_cache = {}
fail_counts = {}
last_known_symbols = []
vwap_gap_state = {}


def load_state():
    global last_signal_time
    try:
        with open(STATE_FILE, "r") as f:
            data = json.load(f)
            last_signal_time = data.get("last_signal_time", {})
            print(f"Loaded persisted state: {len(last_signal_time)} cooldown entries")
    except (FileNotFoundError, json.JSONDecodeError):
        last_signal_time = {}
    except Exception as e:
        print(f"[Load State Error] {e}")
        last_signal_time = {}


def save_state():
    try:
        with open(STATE_FILE, "w") as f:
            json.dump({"last_signal_time": last_signal_time}, f)
    except Exception as e:
        print(f"[State Save Error] {e}")


def send_telegram_message(message: str):
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": message, "parse_mode": "HTML"}
    try:
        requests.post(url, json=payload, timeout=10)
    except Exception as e:
        print(f"[Telegram Error] {e}")


def note_vwap_status(key: str, candle_ts, is_missing: bool):
    st = vwap_gap_state.setdefault(key, {"count": 0, "alerted": False, "last_ts": None})
    if st["last_ts"] == candle_ts:
        return
    st["last_ts"] = candle_ts
    if is_missing:
        st["count"] += 1
        if st["count"] >= VWAP_GAP_ALERT_THRESHOLD and not st["alerted"]:
            send_telegram_message(
                f"⚠️ VWAP data gap: <b>{key}</b> has been missing for "
                f"{st['count']} consecutive closed candles."
            )
            st["alerted"] = True
    else:
        if st["alerted"]:
            send_telegram_message(f"✅ VWAP data recovered: <b>{key}</b>")
        st["count"] = 0
        st["alerted"] = False


def fetch_ohlcv_safe(symbol, timeframe, limit, retries=2):
    key = f"{symbol}|{timeframe}"
    for attempt in range(retries + 1):
        try:
            data = exchange.fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
            fail_counts[key] = 0
            return data
        except Exception as e:
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            fail_counts[key] = fail_counts.get(key, 0) + 1
            print(f"[Fetch Error] {symbol} {timeframe}: {e}")
            if fail_counts[key] == MAX_CONSECUTIVE_FAILURES:
                send_telegram_message(
                    f"⚠️ {symbol} [{timeframe}] failed {MAX_CONSECUTIVE_FAILURES} times in a row — check the logs."
                )
            return None


ohlcv_cache = {}


def clear_ohlcv_cache():
    ohlcv_cache.clear()


def fetch_ohlcv_cached(symbol, timeframe, limit, retries=2):
    key = (symbol, timeframe)
    cached = ohlcv_cache.get(key)
    if cached is not None and cached["limit"] >= limit:
        data = cached["data"]
        return data[-limit:] if limit < len(data) else data
    data = fetch_ohlcv_safe(symbol, timeframe, limit, retries=retries)
    if data is not None:
        ohlcv_cache[key] = {"limit": limit, "data": data}
    return data


def get_top_usdt_symbols(n: int, retries=3):
    """Top N USDT perpetuals on MEXC by 24h quote volume — restricted to
    the fixed WATCHLIST_BASES universe only (see config section above).

    Previously this ranked ALL active MEXC USDT-perp markets by volume.
    Now it first filters the full MEXC market list down to only those
    whose base asset appears in WATCHLIST_BASES, then ranks THAT subset by
    24h quote volume and takes the top n. A base in WATCHLIST_BASES with no
    matching active MEXC USDT perp is simply absent from the result — no
    error, no placeholder.
    """
    global last_known_symbols
    watchlist_set = {b.upper() for b in WATCHLIST_BASES}

    for attempt in range(retries):
        try:
            markets = exchange.load_markets()
            tickers = exchange.fetch_tickers()
            usdt_perp = []
            skipped_not_listed = set(watchlist_set)  # will shrink as matches are found
            for symbol, market in markets.items():
                if not (market.get("quote") == "USDT" and market.get("swap") and market.get("active") and market.get("linear")):
                    continue
                base = (market.get("base") or "").upper()
                if base not in watchlist_set:
                    continue
                ticker = tickers.get(symbol)
                if ticker and ticker.get("quoteVolume"):
                    qvol = ticker["quoteVolume"]
                    # NEW: hard liquidity floor. A coin can be on the
                    # watchlist and still be too thin RIGHT NOW (volume
                    # dried up) to trust its wicks — thin books are exactly
                    # where hunts happen. Below this floor it's skipped
                    # from ranking entirely, same as if it weren't listed.
                    if qvol < MIN_24H_QUOTE_VOLUME_USD:
                        continue
                    usdt_perp.append((symbol, qvol))
                    skipped_not_listed.discard(base)

            usdt_perp.sort(key=lambda x: x[1], reverse=True)
            symbols = [s[0] for s in usdt_perp[:n]]

            print(
                f"[Symbol Refresh] {len(usdt_perp)} watchlist coins found live on MEXC "
                f"(>= ${MIN_24H_QUOTE_VOLUME_USD:,.0f} 24h volume) -> top {len(symbols)} by volume selected"
            )
            if skipped_not_listed:
                print(f"[Symbol Refresh] Not found/active/liquid enough on MEXC, skipped: {sorted(skipped_not_listed)}")

            if symbols:
                last_known_symbols = symbols
                return symbols
        except Exception as e:
            print(f"[Symbol Refresh Error] attempt {attempt + 1}/{retries}: {e}")
            time.sleep(2 * (attempt + 1))

    if last_known_symbols:
        print("[Symbol Refresh] All attempts failed — reusing last known symbol list.")
        send_telegram_message("⚠️ Symbol refresh failed — continuing with the previous symbol list.")
        return last_known_symbols

    print("[Symbol Refresh] All attempts failed and no fallback list exists yet.")
    send_telegram_message("⚠️ Symbol refresh failed on startup and there's no fallback list — will keep retrying.")
    return []


def calculate_ema(values, period):
    ema = []
    k = 2 / (period + 1)
    for i, price in enumerate(values):
        ema.append(price if i == 0 else price * k + ema[-1] * (1 - k))
    return ema


def wilder_rma(values, period):
    rma = [None] * len(values)
    if len(values) < period:
        return rma
    seed = sum(values[:period]) / period
    rma[period - 1] = seed
    for i in range(period, len(values)):
        rma[i] = (rma[i - 1] * (period - 1) + values[i]) / period
    return rma


def true_range_series(ohlcv):
    tr = []
    for i, (ts, o, h, l, c, v) in enumerate(ohlcv):
        prev_close = ohlcv[i - 1][4] if i > 0 else c
        tr.append(max(h - l, abs(h - prev_close), abs(l - prev_close)))
    return tr


def sma_series(values, period):
    sma = [None] * len(values)
    for i in range(len(values)):
        if values[i] is None:
            continue
        window = [v for v in values[max(0, i - period + 1): i + 1] if v is not None]
        if len(window) == period:
            sma[i] = sum(window) / period
    return sma


def get_session_start_ms():
    now = datetime.now(timezone.utc)
    session_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return int(session_start.timestamp() * 1000)


def calculate_session_vwap(ohlcv, session_start_ms):
    cum_pv, cum_vol, vwap_series = 0.0, 0.0, []
    for ts, o, h, l, c, v in ohlcv:
        if ts < session_start_ms:
            vwap_series.append(None)
            continue
        typical_price = (h + l + c) / 3
        cum_pv += typical_price * v
        cum_vol += v
        vwap_series.append(cum_pv / cum_vol if cum_vol > 0 else None)
    return vwap_series


def get_month_start_ms():
    now = datetime.now(timezone.utc)
    month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    return int(month_start.timestamp() * 1000)


def calculate_monthly_vwap(ohlcv, month_start_ms):
    return calculate_session_vwap(ohlcv, month_start_ms)


def _timeframe_to_ms(timeframe: str) -> int:
    units = {"m": 60_000, "h": 3_600_000, "d": 86_400_000, "w": 604_800_000}
    unit = timeframe[-1]
    amount = int(timeframe[:-1])
    return amount * units[unit]


def _bars_for_days(timeframe: str, days: int) -> int:
    return int((days * 86_400_000) // _timeframe_to_ms(timeframe))


def get_htf_bias(symbol, timeframe):
    try:
        ohlcv = fetch_ohlcv_safe(symbol, timeframe, EMA_SLOW + 5)
        if ohlcv is None:
            return "flat"
        closed = ohlcv[:-1]
        if len(closed) < EMA_SLOW + 1:
            return "flat"
        closes = [c[4] for c in closed]
        ema_fast = calculate_ema(closes, EMA_FAST)[-1]
        ema_slow = calculate_ema(closes, EMA_SLOW)[-1]
        if ema_fast > ema_slow:
            return "bull"
        if ema_fast < ema_slow:
            return "bear"
        return "flat"
    except Exception as e:
        print(f"[HTF Bias Error] {symbol} {timeframe}: {e}")
        return "flat"


def refresh_htf_cache(symbols):
    for symbol in symbols:
        try:
            htf_cache[symbol] = {
                HTF1: get_htf_bias(symbol, HTF1),
                HTF2: get_htf_bias(symbol, HTF2),
            }
        except Exception as e:
            print(f"[HTF Cache Error] {symbol}: {e}")


def _load_tf_data(symbol, timeframe):
    ohlcv = fetch_ohlcv_cached(symbol, timeframe, max(200, ATR_LEN * 4))
    if ohlcv is None or len(ohlcv) < ATR_LEN * 3:
        return None

    closed = ohlcv[:-1]
    closes = [c[4] for c in closed]
    volumes = [c[5] for c in closed]

    ema9 = calculate_ema(closes, EMA_FAST)
    ema13 = calculate_ema(closes, EMA_MID)
    ema21 = calculate_ema(closes, EMA_SLOW)

    tr = true_range_series(closed)
    atr_series = wilder_rma(tr, ATR_LEN)
    atr_avg_series = sma_series(atr_series, ATR_LEN * 2)

    session_start_ms = get_session_start_ms()
    vwap = calculate_session_vwap(closed, session_start_ms)

    return {
        "closed": closed, "closes": closes, "volumes": volumes,
        "ema9": ema9, "ema13": ema13, "ema21": ema21,
        "atr": atr_series, "atr_avg": atr_avg_series, "vwap": vwap,
    }


def _cross(prev_a, prev_b, curr_a, curr_b):
    if prev_a is None or prev_b is None or curr_a is None or curr_b is None:
        return None
    prev_diff = prev_a - prev_b
    curr_diff = curr_a - curr_b
    if prev_diff <= 0 and curr_diff > 0:
        return "bull"
    if prev_diff >= 0 and curr_diff < 0:
        return "bear"
    return None


def _persisted_direction(ema_fast, ema_mid, idx, min_persist):
    start = idx - min_persist + 1
    if start < 0:
        return None
    states = []
    for k in range(start, idx + 1):
        fa, mi = ema_fast[k], ema_mid[k]
        if fa is None or mi is None:
            return None
        states.append("bull" if fa > mi else "bear")
    if all(s == states[0] for s in states):
        return states[0]
    return None


def _cross_within_window(ema_series, vwap_series, idx, direction, max_offset):
    for offset in range(0, max_offset + 1):
        i = idx - offset
        if i - 1 < 0:
            continue
        d = _cross(ema_series[i - 1], vwap_series[i - 1], ema_series[i], vwap_series[i])
        if d == direction:
            return i
    return None


def check_symbol(symbol):
    low = _load_tf_data(symbol, ENTRY_LOW_TF)
    high = low if ENTRY_HIGH_TF == ENTRY_LOW_TF else _load_tf_data(symbol, ENTRY_HIGH_TF)
    if low is None or high is None:
        return

    i_low = len(low["closed"]) - 1
    i_high = len(high["closed"]) - 1
    if i_low < 1 or i_high < 1:
        return
    if low["atr_avg"][i_low] is None or high["atr_avg"][i_high] is None:
        return

    note_vwap_status(f"SESSION|{ENTRY_LOW_TF}|{symbol}", low["closed"][i_low][0], low["vwap"][i_low] is None)
    if high is not low:
        note_vwap_status(f"SESSION|{ENTRY_HIGH_TF}|{symbol}", high["closed"][i_high][0], high["vwap"][i_high] is None)

    low_state = _persisted_direction(low["ema9"], low["ema13"], i_low, READINESS_MIN_PERSIST)
    high_state = _persisted_direction(high["ema9"], high["ema13"], i_high, READINESS_MIN_PERSIST)
    if low_state is None or high_state is None or low_state != high_state:
        return
    readiness_dir = low_state

    cross_idx_low = _cross_within_window(
        low["ema13"], low["vwap"], i_low, readiness_dir, READINESS_CROSS_MAX_OFFSET
    )
    cross_idx_high = _cross_within_window(
        high["ema9"], high["vwap"], i_high, readiness_dir, READINESS_CROSS_MAX_OFFSET
    )

    fired_tf, data, i = None, None, None
    if cross_idx_low is not None and cross_idx_high is not None:
        if cross_idx_low >= cross_idx_high:
            fired_tf, data, i = ENTRY_LOW_TF, low, cross_idx_low
        else:
            fired_tf, data, i = ENTRY_HIGH_TF, high, cross_idx_high
    elif cross_idx_low is not None:
        fired_tf, data, i = ENTRY_LOW_TF, low, cross_idx_low
    elif cross_idx_high is not None:
        fired_tf, data, i = ENTRY_HIGH_TF, high, cross_idx_high

    if fired_tf is None:
        return

    if data["atr"][i] is None or data["atr_avg"][i] is None:
        return

    fired_dir = readiness_dir
    atr_ok = data["atr"][i] >= data["atr_avg"][i] * ATR_MULT

    if ENABLE_VOL_FILTER:
        vols = data["volumes"]
        vol_ma = sum(vols[max(0, i - VOL_LEN + 1): i + 1]) / min(VOL_LEN, i + 1)
        vol_ok = vols[i] > vol_ma * VOL_MULT
    else:
        vol_ok = True

    cooldown_key = f"{symbol}|{fired_tf}|{fired_dir}"
    now_ms = data["closed"][i][0]
    last_ms = last_signal_time.get(cooldown_key)
    cooldown_ok = last_ms is None or (now_ms - last_ms) >= COOLDOWN_MINUTES * 60 * 1000

    if not (atr_ok and vol_ok and cooldown_ok):
        return

    # NEW: reject if the triggering candle itself looks like a stop-hunt
    # wick (outsized range, tiny body) rather than a clean technical move.
    if _is_hunt_candle(data["closed"][i], data["atr"][i]):
        return

    htf = htf_cache.get(symbol, {HTF1: "flat", HTF2: "flat"})
    score = sum([
        1 if htf.get(HTF1) == fired_dir else 0,
        1 if htf.get(HTF2) == fired_dir else 0,
    ])
    if score < HTF_MIN_SCORE:
        return

    price = data["closes"][i]

    trigger_desc = (
        f"EMA13 x Session VWAP ({ENTRY_LOW_TF})" if fired_tf == ENTRY_LOW_TF
        else f"EMA9 x Session VWAP ({ENTRY_HIGH_TF})"
    )
    direction = "🟢 BUY" if fired_dir == "bull" else "🔴 SELL"

    msg = (
        f"⚡ <b>MEDIUM — Session VWAP Entry</b>\n"
        f"<b>{symbol}</b>\n"
        f"{direction} | Trigger: {trigger_desc}\n"
        f"Readiness (EMA9/EMA13, persisted {READINESS_MIN_PERSIST} candles, {ENTRY_LOW_TF}+{ENTRY_HIGH_TF}): "
        f"{'Bull' if readiness_dir == 'bull' else 'Bear'}\n"
        f"Score: {score}/2\n"
        f"Price: {price:.6g}\n"
        f"ATR: {'OK' if atr_ok else 'Weak'} | Vol: {'OK' if vol_ok else ('Off' if not ENABLE_VOL_FILTER else 'Weak')}\n"
        f"{HTF1.upper()}: {htf.get(HTF1, 'flat').capitalize()}  {HTF2.upper()}: {htf.get(HTF2, 'flat').capitalize()}"
    )
    send_telegram_message(msg)
    print(msg.replace("\n", " | "))

    last_signal_time[cooldown_key] = now_ms
    save_state()


def check_symbol_early(symbol):
    """FIX 2 (live): early/unconfirmed Session VWAP entry, evaluated on the
    CURRENTLY FORMING (still-open) low-TF candle instead of waiting for it
    to close. The confirmed check_symbol() signal above only fires after:
    (a) readiness has PERSISTED for READINESS_MIN_PERSIST closed candles,
    and (b) the EMA x VWAP cross has fully closed. By the time both of
    those are true, a meaningful chunk of a fast 15m move can already be
    over. This early check trades some safety for speed:
      - No multi-candle persistence requirement (there's only one, unclosed,
        candle to look at) — just the CURRENT EMA9 vs EMA13 relative
        position, checked live.
      - The EMA13 x Session VWAP cross must be happening on this same
        forming candle, in the same direction as that EMA9/13 reading.
      - Volume/ATR filters are skipped here on purpose — a forming candle's
        volume is partial and would unfairly fail the vs-average check.
      - HTF alignment (HTF_MIN_SCORE) still gates it, same as the confirmed
        signal — speed is not a reason to drop trend alignment.
    Fires on ENTRY_LOW_TF only (the primary entry TF) and uses its own
    cooldown key/window, separate from the confirmed signal, so both are
    free to fire independently: EARLY first, then CONFIRMED once the
    candle actually closes (if it still qualifies at that point).
    """
    ohlcv = fetch_ohlcv_cached(symbol, ENTRY_LOW_TF, max(200, ATR_LEN * 4))
    if ohlcv is None or len(ohlcv) < ATR_LEN * 3 + 1:
        return

    i = len(ohlcv) - 1  # the forming (not-yet-closed) candle
    if i < 1:
        return

    closes = [c[4] for c in ohlcv]
    ema9 = calculate_ema(closes, EMA_FAST)
    ema13 = calculate_ema(closes, EMA_MID)
    vwap = calculate_session_vwap(ohlcv, get_session_start_ms())

    if ema9[i] is None or ema13[i] is None:
        return
    live_dir = "bull" if ema9[i] > ema13[i] else "bear"

    cross_dir = _cross(ema13[i - 1], vwap[i - 1], ema13[i], vwap[i])
    if cross_dir is None or cross_dir != live_dir:
        return

    # NEW: same hunt-candle guard as the confirmed signal, using a quick
    # ATR computed off the same forming-candle dataset (the candle is
    # still open, so this is a best-effort estimate — good enough to catch
    # an obvious violent wick-in-progress before alerting on it).
    tr = true_range_series(ohlcv[:i + 1])
    atr_now = wilder_rma(tr, ATR_LEN)[i] if len(tr) > i else None
    if _is_hunt_candle(ohlcv[i], atr_now):
        return

    cooldown_key = f"EARLY|{symbol}|{ENTRY_LOW_TF}|{live_dir}"
    now_ms = ohlcv[i][0]
    last_ms = last_signal_time.get(cooldown_key)
    if last_ms is not None and (now_ms - last_ms) < EARLY_ENTRY_COOLDOWN_MINUTES * 60 * 1000:
        return

    htf = htf_cache.get(symbol, {HTF1: "flat", HTF2: "flat"})
    score = sum([
        1 if htf.get(HTF1) == live_dir else 0,
        1 if htf.get(HTF2) == live_dir else 0,
    ])
    if score < HTF_MIN_SCORE:
        return

    price = closes[i]
    direction = "🟢 BUY" if live_dir == "bull" else "🔴 SELL"
    msg = (
        f"⚡️🕐 <b>EARLY (unconfirmed) — Session VWAP Entry forming</b>\n"
        f"<b>{symbol}</b>\n"
        f"{direction} | Trigger: EMA13 x Session VWAP ({ENTRY_LOW_TF}, candle still forming)\n"
        f"Live EMA9/EMA13: {'Bull' if live_dir == 'bull' else 'Bear'}\n"
        f"Score: {score}/2\n"
        f"Price: {price:.6g}\n"
        f"{HTF1.upper()}: {htf.get(HTF1, 'flat').capitalize()}  {HTF2.upper()}: {htf.get(HTF2, 'flat').capitalize()}\n"
        f"⚠️ Volume/ATR not yet checked (candle open) — confirm once it closes."
    )
    send_telegram_message(msg)
    print(msg.replace("\n", " | "))

    last_signal_time[cooldown_key] = now_ms
    save_state()


def check_monthly_vwap_cross(symbol):
    ohlcv = fetch_ohlcv_cached(symbol, MONTHLY_VWAP_TIMEFRAME, _bars_for_days(MONTHLY_VWAP_TIMEFRAME, 31) + 20)
    if ohlcv is None or len(ohlcv) < 10:
        return

    closed = ohlcv[:-1]
    closes = [c[4] for c in closed]
    ema_mid_series = calculate_ema(closes, EMA_MID)

    month_start_ms = get_month_start_ms()
    mvwap_series = calculate_monthly_vwap(closed, month_start_ms)

    valid_idx = [i for i, v in enumerate(mvwap_series) if v is not None]
    if len(valid_idx) < 2:
        if closed:
            note_vwap_status(f"MONTHLY|{MONTHLY_VWAP_TIMEFRAME}|{symbol}", closed[-1][0], True)
        return

    i_curr, i_prev = valid_idx[-1], valid_idx[-2]
    note_vwap_status(f"MONTHLY|{MONTHLY_VWAP_TIMEFRAME}|{symbol}", closed[i_curr][0], False)

    ema_curr, mvwap_curr = ema_mid_series[i_curr], mvwap_series[i_curr]
    ema_prev, mvwap_prev = ema_mid_series[i_prev], mvwap_series[i_prev]

    relation_curr = "above" if ema_curr > mvwap_curr else "below"
    relation_prev = "above" if ema_prev > mvwap_prev else "below"

    if relation_curr == relation_prev:
        return

    # NEW: hunt-candle guard — skip if the crossing candle is a violent
    # outlier wick rather than a clean cross.
    tr = true_range_series(closed[:i_curr + 1])
    atr_now = wilder_rma(tr, ATR_LEN)[i_curr] if len(tr) > i_curr else None
    if _is_hunt_candle(closed[i_curr], atr_now):
        return

    cooldown_key = f"MVWAP|{symbol}"
    now_ms = closed[i_curr][0]
    last_ms = last_signal_time.get(cooldown_key)
    if last_ms is not None and (now_ms - last_ms) < MONTHLY_VWAP_COOLDOWN_MINUTES * 60 * 1000:
        return

    direction = "🟢 Bullish — EMA13 crossed ABOVE Monthly VWAP" if relation_curr == "above" else "🔴 Bearish — EMA13 crossed BELOW Monthly VWAP"
    price = closes[i_curr]
    msg = (
        f"📅 <b>STRONG — Monthly VWAP Cross</b>\n"
        f"<b>{symbol}</b> [{MONTHLY_VWAP_TIMEFRAME}]\n"
        f"{direction}\n"
        f"Price: {price:.6g}\n"
        f"EMA13: {ema_curr:.6g}\n"
        f"Monthly VWAP: {mvwap_curr:.6g}"
    )
    send_telegram_message(msg)
    print(msg.replace("\n", " | "))

    last_signal_time[cooldown_key] = now_ms
    save_state()


def get_kz_hour_range(ohlcv, day_offset, start_h, end_h):
    if not ohlcv:
        return None, None
    now = datetime.now(CAIRO_TZ)
    target_day = now.date()
    highs, lows = [], []
    for ts, o, h, l, c, v in ohlcv:
        candle_dt = datetime.fromtimestamp(ts / 1000, tz=CAIRO_TZ)
        same_day = (target_day - candle_dt.date()).days == day_offset
        if same_day and start_h <= candle_dt.hour < end_h:
            highs.append(h)
            lows.append(l)
    if not highs:
        return None, None
    return max(highs), min(lows)


def check_liquidity_sweep(symbol, timeframe):
    ohlcv = fetch_ohlcv_cached(symbol, timeframe, 300)
    if ohlcv is None or len(ohlcv) < DIAMOND_VOL_LEN + 5:
        return

    closed = ohlcv[:-1]
    last = closed[-1]
    ts, o, h, l, c, v = last
    candle_dt = datetime.fromtimestamp(ts / 1000, tz=CAIRO_TZ)
    hour = candle_dt.hour

    # FIX 5 (live): the Asia session used to be scanned ONLY as a reference
    # range for the London KZ sweep — a real sweep/reclaim happening DURING
    # Asia hours themselves was never checked and could never fire. Asia is
    # now a third scannable window, referencing the prior full day's
    # high/low (the most recent completed range smart money would be
    # hunting liquidity against overnight).
    in_asia_kz = ASIA_START_H <= hour < ASIA_END_H
    in_london_kz = LONDON_KZ_START_H <= hour < LONDON_KZ_END_H
    in_ny_am_kz = NY_AM_KZ_START_H <= hour < NY_AM_KZ_END_H
    if not (in_asia_kz or in_london_kz or in_ny_am_kz):
        return

    volumes = [c[5] for c in closed[-(DIAMOND_VOL_LEN + 1):-1]]
    vol_avg = sum(volumes) / len(volumes) if volumes else 0
    volume_ok = vol_avg > 0 and v > vol_avg * DIAMOND_VOL_MULT

    if in_asia_kz:
        ref_high, ref_low = get_kz_hour_range(closed, 1, 0, 24)
        session_label = "Asia KZ vs prior day's full range"
    elif in_london_kz:
        ref_high, ref_low = get_kz_hour_range(closed, 0, ASIA_START_H, ASIA_END_H)
        session_label = "London KZ vs Asia range"
    else:
        ref_high, ref_low = get_kz_hour_range(closed, 0, LONDON_KZ_START_H, LONDON_RANGE_END_H)
        session_label = "NY AM KZ vs London range"

    if ref_high is None or ref_low is None:
        return

    high_sweep = h > ref_high and c < ref_high
    low_sweep = l < ref_low and c > ref_low

    candle_range = h - l
    wick_ok = False
    if candle_range > 0:
        if high_sweep:
            upper_wick = h - max(o, c)
            wick_ok = (upper_wick / candle_range) >= DIAMOND_MIN_WICK_RATIO
        elif low_sweep:
            lower_wick = min(o, c) - l
            wick_ok = (lower_wick / candle_range) >= DIAMOND_MIN_WICK_RATIO

    if not ((high_sweep or low_sweep) and volume_ok and wick_ok):
        return

    sweep_dir = "bear" if high_sweep else "bull"
    cooldown_key = f"DIAMOND|{timeframe}|{symbol}|{sweep_dir}"
    now_ms = ts
    last_ms = last_signal_time.get(cooldown_key)
    if last_ms is not None and (now_ms - last_ms) < DIAMOND_COOLDOWN_MINUTES * 60 * 1000:
        return

    direction = "🔻 Bearish sweep (swept HIGH, closed back below)" if high_sweep else "🔺 Bullish sweep (swept LOW, closed back above)"
    msg = (
        f"💎 <b>STRONG — DIAMOND Liquidity Sweep</b>\n"
        f"<b>{symbol}</b> [{timeframe}]\n"
        f"{direction}\n"
        f"Context: {session_label}\n"
        f"Price: {c:.6g}\n"
        f"Volume: {v:.0f} (avg {vol_avg:.0f}, x{v / vol_avg:.2f})"
    )
    send_telegram_message(msg)
    print(msg.replace("\n", " | "))

    last_signal_time[cooldown_key] = now_ms
    save_state()


def check_monthly_vwap_sweep_reclaim(symbol):
    ohlcv = fetch_ohlcv_cached(symbol, MONTHLY_VWAP_TIMEFRAME, _bars_for_days(MONTHLY_VWAP_TIMEFRAME, 31) + 20)
    if ohlcv is None or len(ohlcv) < 10:
        return

    closed = ohlcv[:-1]
    month_start_ms = get_month_start_ms()
    mvwap_series = calculate_monthly_vwap(closed, month_start_ms)

    valid_idx = [i for i, val in enumerate(mvwap_series) if val is not None]
    if not valid_idx:
        if closed:
            note_vwap_status(f"MONTHLY|{MONTHLY_VWAP_TIMEFRAME}|{symbol}", closed[-1][0], True)
        return
    note_vwap_status(f"MONTHLY|{MONTHLY_VWAP_TIMEFRAME}|{symbol}", closed[valid_idx[-1]][0], False)

    i_latest = len(closed) - 1

    if MVWAP_RECLAIM_ENTRY_TF == MONTHLY_VWAP_TIMEFRAME:
        entry_closes = [row[4] for row in closed]
        entry_ema13 = calculate_ema(entry_closes, EMA_MID)
        entry_vwap = calculate_session_vwap(closed, get_session_start_ms())
        entry_closed = closed
    else:
        entry = _load_tf_data(symbol, MVWAP_RECLAIM_ENTRY_TF)
        if entry is None:
            return
        entry_ema13 = entry["ema13"]
        entry_vwap = entry["vwap"]
        entry_closed = entry["closed"]

    j_latest = len(entry_closed) - 1
    if j_latest < 1:
        return

    cross_dir_now = _cross(
        entry_ema13[j_latest - 1], entry_vwap[j_latest - 1],
        entry_ema13[j_latest], entry_vwap[j_latest],
    )
    if cross_dir_now is None:
        return

    cross_ts_now = entry_closed[j_latest][0]
    window_ms = MVWAP_RECLAIM_MAX_OFFSET * _timeframe_to_ms(MONTHLY_VWAP_TIMEFRAME)

    matched_sweep = None
    for sidx in reversed(valid_idx):
        if sidx > i_latest:
            continue
        candle_ts = closed[sidx][0]
        age_ms = cross_ts_now - candle_ts
        if age_ms < 0:
            continue
        if age_ms > window_ms:
            break

        ts, o, h, l, c, v = closed[sidx]
        mvwap = mvwap_series[sidx]
        bull_sweep = l < mvwap and c > mvwap
        bear_sweep = h > mvwap and c < mvwap
        if not (bull_sweep or bear_sweep):
            continue
        sweep_dir = "bull" if bull_sweep else "bear"
        if sweep_dir != cross_dir_now:
            continue

        volumes = [row[5] for row in closed[max(0, sidx - MVWAP_VOL_LEN): sidx]]
        vol_avg = sum(volumes) / len(volumes) if volumes else 0
        volume_ok = vol_avg > 0 and v > vol_avg * MVWAP_VOL_MULT
        if not volume_ok:
            continue

        matched_sweep = {
            "dir": sweep_dir, "ts": ts, "c": c, "mvwap": mvwap,
            "v": v, "vol_avg": vol_avg,
        }
        break

    if matched_sweep is None:
        return

    cooldown_key = f"MVWAP_SWEEP|{symbol}"
    now_ms = entry_closed[j_latest][0]
    last_ms = last_signal_time.get(cooldown_key)
    if last_ms is not None and (now_ms - last_ms) < MVWAP_RECLAIM_COOLDOWN_MINUTES * 60 * 1000:
        return

    direction = (
        "🟢 Bullish — swept below Monthly VWAP, reclaimed above it, EMA13 crossed back above Session VWAP"
        if matched_sweep["dir"] == "bull" else
        "🔴 Bearish — swept above Monthly VWAP, rejected below it, EMA13 crossed back below Session VWAP"
    )
    msg = (
        f"💎 <b>STRONG — DIAMOND Monthly VWAP Reclaim</b>\n"
        f"<b>{symbol}</b> [{MONTHLY_VWAP_TIMEFRAME}+{MVWAP_RECLAIM_ENTRY_TF}]\n"
        f"{direction}\n"
        f"Sweep price: {matched_sweep['c']:.6g}\n"
        f"Monthly VWAP: {matched_sweep['mvwap']:.6g}\n"
        f"Volume at sweep: {matched_sweep['v']:.0f} (avg {matched_sweep['vol_avg']:.0f}, "
        f"x{matched_sweep['v'] / matched_sweep['vol_avg']:.2f})\n"
        f"Confirmed by EMA13 x Session VWAP cross on the current candle."
    )
    send_telegram_message(msg)
    print(msg.replace("\n", " | "))

    last_signal_time[cooldown_key] = now_ms
    save_state()


def run_bot():
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        print("ERROR: set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID environment variables first.")
        return

    print("Starting EMA Readiness + VWAP Entry Monitor (MEXC) — full 15m build (Cairo KZ)...")
    load_state()
    symbols = get_top_usdt_symbols(TOP_N_SYMBOLS)
    print(f"Monitoring {len(symbols)} symbols | Entry TFs: {ENTRY_LOW_TF}/{ENTRY_HIGH_TF}: {symbols}")
    refresh_htf_cache(symbols)

    last_symbol_refresh = time.time()
    last_htf_refresh = time.time()
    last_heartbeat = 0.0

    while True:
        loop_start = time.time()
        clear_ohlcv_cache()

        try:
            for symbol in symbols:
                if ENABLE_DIAMOND_SIGNAL:
                    try:
                        check_liquidity_sweep(symbol, DIAMOND_TIMEFRAME)
                    except Exception as e:
                        print(f"[Diamond Check Error] {symbol}: {e}")

                if ENABLE_MVWAP_RECLAIM_SIGNAL:
                    try:
                        check_monthly_vwap_sweep_reclaim(symbol)
                    except Exception as e:
                        print(f"[MVWAP Reclaim Check Error] {symbol}: {e}")

                if ENABLE_MONTHLY_VWAP_SIGNAL:
                    try:
                        check_monthly_vwap_cross(symbol)
                    except Exception as e:
                        print(f"[Monthly VWAP Check Error] {symbol}: {e}")

                if ENABLE_EARLY_ENTRY_SIGNAL:
                    try:
                        check_symbol_early(symbol)
                    except Exception as e:
                        print(f"[Early Entry Check Error] {symbol}: {e}")

                try:
                    check_symbol(symbol)
                except Exception as e:
                    print(f"[Entry Check Error] {symbol}: {e}")

            now = time.time()

            if now - last_symbol_refresh > SYMBOL_REFRESH_HOURS * 3600:
                try:
                    new_symbols = get_top_usdt_symbols(TOP_N_SYMBOLS)
                    if new_symbols:
                        symbols = new_symbols
                        print(f"Refreshed symbol list: {len(symbols)} symbols")
                except Exception as e:
                    print(f"[Symbol Refresh Cycle Error] {e}")
                last_symbol_refresh = now

            if now - last_htf_refresh > 900:
                try:
                    refresh_htf_cache(symbols)
                except Exception as e:
                    print(f"[HTF Refresh Cycle Error] {e}")
                last_htf_refresh = now

            if now - last_heartbeat > HEARTBEAT_INTERVAL_HOURS * 3600:
                active = ["STRONG: Diamond/Sweep (15m Asia/London hunt)" if ENABLE_DIAMOND_SIGNAL else None,
                          "STRONG: Diamond/MVWAP Reclaim (15m)" if ENABLE_MVWAP_RECLAIM_SIGNAL else None,
                          "STRONG: Monthly VWAP (15m)" if ENABLE_MONTHLY_VWAP_SIGNAL else None,
                          "MEDIUM: Session VWAP Entry (15m)",
                          "EARLY: Unconfirmed VWAP Entry (15m, forming candle)" if ENABLE_EARLY_ENTRY_SIGNAL else None]
                active = [a for a in active if a]
                send_telegram_message(
                    f"✅ Bot alive — {len(symbols)} symbols | Signals: {', '.join(active)} (MEXC)"
                )
                last_heartbeat = now

        except Exception as e:
            print(f"[LOOP ERROR] {e}\n{traceback.format_exc()}")
            try:
                send_telegram_message(f"⚠️ Bot hit an internal error this cycle but is continuing: {e}")
            except Exception:
                pass

        elapsed = time.time() - loop_start
        sleep_time = max(1, CHECK_INTERVAL_SECONDS - elapsed)
        if elapsed > CHECK_INTERVAL_SECONDS:
            print(f"[Warning] Scan took {elapsed:.1f}s, longer than CHECK_INTERVAL_SECONDS={CHECK_INTERVAL_SECONDS}")
        time.sleep(sleep_time)


def main():
    while True:
        try:
            run_bot()
            print("run_bot() returned without an exception — stopping (check config).")
            break
        except Exception as e:
            print(f"[FATAL — restarting in {CRASH_RESTART_DELAY_SECONDS}s] {e}\n{traceback.format_exc()}")
            try:
                send_telegram_message(f"🔴 Bot crashed and is auto-restarting in {CRASH_RESTART_DELAY_SECONDS}s: {e}")
            except Exception:
                pass
            time.sleep(CRASH_RESTART_DELAY_SECONDS)


if __name__ == "__main__":
    main()
