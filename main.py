"""
EMA9/13 Readiness + VWAP Entry Bot (MEXC) — HARDENED, v6 (fixes applied)
-------------------------------------------------------------------------
Same core entry logic as v5, PLUS one additional fix:

  FIX 8 — Redundant OHLCV fetches per symbol per scan cycle:
    Previously check_liquidity_sweep, check_monthly_vwap_cross,
    check_monthly_vwap_sweep_reclaim, and check_symbol (via _load_tf_data)
    each called fetch_ohlcv_safe independently — up to 4 separate exchange
    calls per symbol per cycle, several of them for the IDENTICAL
    (symbol, timeframe) pair (e.g. MONTHLY_VWAP_TIMEFRAME is fetched by both
    the monthly-cross and the monthly-sweep/reclaim checks with the exact
    same limit). fetch_ohlcv_cached() now wraps fetch_ohlcv_safe with a
    per-scan-cycle cache keyed by (symbol, timeframe): the first caller for
    a given pair fetches, later callers in the same cycle reuse the result
    (slicing down if they need fewer candles than what's cached). The cache
    is cleared at the top of every scan cycle so data always reflects the
    latest fetch for that cycle. With default settings this cuts fetches
    per symbol per cycle from 4 down to ~2.

Carried over from v5 (three fixes on top of v4's four):

  FIX 5 — Cooldown was direction-blind:

  FIX 5 — Cooldown was direction-blind:
    Previously cooldown_key = f"{symbol}|{fired_tf}" ignored direction, so a
    BUY signal would block a genuine, opposite-direction SELL signal on the
    same symbol/timeframe until the cooldown expired — even on a real trend
    reversal. Cooldown key now includes fired_dir, so opposite-direction
    signals are never blocked by each other; only repeats of the SAME
    direction are throttled.

  FIX 6 — Missing None-guard on atr_avg[i] at the actual fired candle:
    FIX 4 (v4) allows the confirming cross to be found at an index `i` that
    is earlier than the latest closed candle (i_low/i_high). The old code
    only checked atr_avg at i_low/i_high, not at the actual candle `i` where
    the signal fires — if atr_avg[i] happened to be None there, atr_ok's
    comparison would raise a TypeError, get silently swallowed by the
    outer try/except in the main loop, and the entry would vanish with no
    alert. Now atr_avg[i] (and atr[i]) are explicitly checked before use.

  FIX 7 — Monthly VWAP sweep/reclaim offset was candle-index based, which
    silently breaks if MVWAP_RECLAIM_ENTRY_TF != MONTHLY_VWAP_TIMEFRAME
    (an index offset of N candles means a different amount of real time on
    each series). The lookback window is now expressed and compared in
    milliseconds, computed from the monthly-TF candle duration, so it stays
    correct regardless of whether the two timeframes match.

SIGNAL STRENGTH TIERS:
    STRONG  -> Diamond (Liquidity Sweep), Monthly VWAP Cross, Monthly VWAP Reclaim
    MEDIUM  -> Session VWAP / EMA entry

MAIN TIMEFRAME: 1h, for everything EXCEPT the Asia/London kill-zone
liquidity hunt, which stays on 15m by design (a kill-zone wick sweep is a
fast, low-timeframe pattern — the whole kill zone window is only 2 hours).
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

ENTRY_LOW_TF = os.environ.get("ENTRY_LOW_TF", "1h")    # EMA13 x VWAP — main timeframe
ENTRY_HIGH_TF = os.environ.get("ENTRY_HIGH_TF", "1h")   # EMA9  x VWAP — main timeframe
HTF1 = os.environ.get("HTF1", "1h")
HTF2 = os.environ.get("HTF2", "4h")

EMA_FAST = int(os.environ.get("EMA_FAST", "9"))
EMA_MID = int(os.environ.get("EMA_MID", "13"))
EMA_SLOW = int(os.environ.get("EMA_SLOW", "21"))

ENABLE_VOL_FILTER = os.environ.get("ENABLE_VOL_FILTER", "false").lower() == "true"
VOL_LEN = int(os.environ.get("VOL_LEN", "20"))
VOL_MULT = float(os.environ.get("VOL_MULT", "1.0"))

ATR_LEN = int(os.environ.get("ATR_LEN", "14"))
ATR_MULT = float(os.environ.get("ATR_MULT", "0.85"))

COOLDOWN_MINUTES = int(os.environ.get("COOLDOWN_MINUTES", "15"))

# --- FIX 1: readiness must persist for N consecutive closed candles on
# BOTH entry TFs, in the same direction, before an entry is allowed to fire.
READINESS_MIN_PERSIST = int(os.environ.get("READINESS_MIN_PERSIST", "2"))

# --- FIX 4: how many candles BACK from "now" the confirming EMA13/EMA9 x
# VWAP cross is still allowed to have happened on, once readiness has
# persisted on the latest closed candle. Handles the case where the EMA
# flip (readiness) and the VWAP cross land on the exact same fast candle.
READINESS_CROSS_MAX_OFFSET = int(os.environ.get("READINESS_CROSS_MAX_OFFSET", "2"))

# --- FIX 2: how many consecutive CLOSED candles a VWAP value can be missing
# before the bot sends an explicit "data gap" warning (instead of silence).
VWAP_GAP_ALERT_THRESHOLD = int(os.environ.get("VWAP_GAP_ALERT_THRESHOLD", "5"))

# --- FIX 3 / FIX 7: how many candles AFTER the Monthly VWAP sweep/reclaim
# candle the confirming EMA13 x Session VWAP cross is still allowed to land
# on. Expressed in units of MONTHLY_VWAP_TIMEFRAME candles; internally
# converted to milliseconds (FIX 7) so it stays correct even when
# MVWAP_RECLAIM_ENTRY_TF differs from MONTHLY_VWAP_TIMEFRAME.
MVWAP_RECLAIM_MAX_OFFSET = int(os.environ.get("MVWAP_RECLAIM_MAX_OFFSET", "2"))

CHECK_INTERVAL_SECONDS = int(os.environ.get("CHECK_INTERVAL_SECONDS", "60"))
SYMBOL_REFRESH_HOURS = float(os.environ.get("SYMBOL_REFRESH_HOURS", "6"))
HEARTBEAT_INTERVAL_HOURS = float(os.environ.get("HEARTBEAT_INTERVAL_HOURS", "3"))
STATE_FILE = os.environ.get("STATE_FILE", "/app/state.json")
MAX_CONSECUTIVE_FAILURES = int(os.environ.get("MAX_CONSECUTIVE_FAILURES", "5"))
CRASH_RESTART_DELAY_SECONDS = int(os.environ.get("CRASH_RESTART_DELAY_SECONDS", "10"))

# --- Timezone used for kill-zone / session-range hour checks ---
CAIRO_TZ = timezone(timedelta(hours=2))

# --- Diamond (Liquidity Sweep / Judas Swing) settings --- STRONG signal
ENABLE_MVWAP_RECLAIM_SIGNAL = os.environ.get("ENABLE_MVWAP_RECLAIM_SIGNAL", "true").lower() == "true"
MVWAP_RECLAIM_COOLDOWN_MINUTES = int(os.environ.get("MVWAP_RECLAIM_COOLDOWN_MINUTES", "60"))
MVWAP_VOL_LEN = int(os.environ.get("MVWAP_VOL_LEN", "20"))
MVWAP_VOL_MULT = float(os.environ.get("MVWAP_VOL_MULT", "1.1"))
ENABLE_DIAMOND_SIGNAL = os.environ.get("ENABLE_DIAMOND_SIGNAL", "true").lower() == "true"
DIAMOND_TIMEFRAME = os.environ.get("DIAMOND_TIMEFRAME", "15m")
DIAMOND_VOL_MULT = float(os.environ.get("DIAMOND_VOL_MULT", "1.3"))
DIAMOND_VOL_LEN = int(os.environ.get("DIAMOND_VOL_LEN", "20"))
DIAMOND_COOLDOWN_MINUTES = int(os.environ.get("DIAMOND_COOLDOWN_MINUTES", "30"))

# All of the following are CAIRO LOCAL HOURS (UTC+2), not UTC:
ASIA_START_H, ASIA_END_H = 0, 8
LONDON_KZ_START_H, LONDON_KZ_END_H = 10, 12
LONDON_RANGE_END_H = 16
NY_AM_KZ_START_H, NY_AM_KZ_END_H = 16, 18

# --- Monthly VWAP Cross settings --- STRONG signal
ENABLE_MONTHLY_VWAP_SIGNAL = os.environ.get("ENABLE_MONTHLY_VWAP_SIGNAL", "true").lower() == "true"
MONTHLY_VWAP_COOLDOWN_MINUTES = int(os.environ.get("MONTHLY_VWAP_COOLDOWN_MINUTES", "60"))
MONTHLY_VWAP_TIMEFRAME = os.environ.get("MONTHLY_VWAP_TIMEFRAME", "1h")
MVWAP_RECLAIM_ENTRY_TF = os.environ.get("MVWAP_RECLAIM_ENTRY_TF", "1h")
# ------------------------------------------------------------

exchange = ccxt.mexc({"enableRateLimit": True, "options": {"defaultType": "swap"}})
binance_exchange = ccxt.binanceusdm({"enableRateLimit": True})

last_signal_time = {}
htf_cache = {}
fail_counts = {}
last_known_symbols = []
last_known_binance_symbols = None

# --- FIX 2 state: tracks consecutive-missing-VWAP counts per (kind|tf|symbol) key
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
    """FIX 2: track consecutive CLOSED candles where a VWAP value was
    unavailable. De-duplicated by candle timestamp so repeated polling of the
    same still-forming candle doesn't inflate the count. Sends one warning
    when the threshold is crossed, and one recovery message when data returns."""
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


# --- FIX 8 state: per-scan-cycle OHLCV cache keyed by (symbol, timeframe).
# Cleared once at the top of every scan cycle in run_bot() so data always
# reflects that cycle's fetch, never a stale prior cycle.
ohlcv_cache = {}


def clear_ohlcv_cache():
    ohlcv_cache.clear()


def fetch_ohlcv_cached(symbol, timeframe, limit, retries=2):
    """FIX 8: wraps fetch_ohlcv_safe with a per-scan-cycle cache keyed by
    (symbol, timeframe). Several checks (Diamond, Monthly VWAP Cross, Monthly
    VWAP Reclaim, Entry) request the same symbol/timeframe — sometimes with
    the exact same limit, sometimes a smaller one — within a single scan
    cycle. The first call for a given (symbol, timeframe) in a cycle hits the
    exchange and caches the result; later calls in the same cycle reuse it,
    slicing to the most recent `limit` candles if they need fewer than what
    is cached. If a later call needs MORE candles than what's cached, it
    fetches fresh (at the larger limit) and replaces the cache entry. A
    failed fetch (None) is not cached, so the next caller will retry it."""
    key = (symbol, timeframe)
    cached = ohlcv_cache.get(key)
    if cached is not None and cached["limit"] >= limit:
        data = cached["data"]
        return data[-limit:] if limit < len(data) else data
    data = fetch_ohlcv_safe(symbol, timeframe, limit, retries=retries)
    if data is not None:
        ohlcv_cache[key] = {"limit": limit, "data": data}
    return data


def normalize_base_asset(base: str) -> str:
    if not base:
        return base
    return re.sub(r"^(1000000|100000|10000|1000|1M|1B)", "", base.upper())


def get_binance_usdt_bases(retries=2):
    global last_known_binance_symbols
    for attempt in range(retries):
        try:
            markets = binance_exchange.load_markets()
            bases = set()
            for symbol, market in markets.items():
                if market.get("quote") == "USDT" and market.get("swap") and market.get("active") and market.get("linear"):
                    base = market.get("base")
                    if base:
                        bases.add(normalize_base_asset(base))
            if bases:
                last_known_binance_symbols = bases
                return bases
        except Exception as e:
            print(f"[Binance Symbol Fetch Error] attempt {attempt + 1}/{retries}: {e}")
            time.sleep(2 * (attempt + 1))

    if last_known_binance_symbols:
        print("[Binance Symbol Fetch] All attempts failed — reusing last known Binance base-asset set.")
        return last_known_binance_symbols
    print("[Binance Symbol Fetch] All attempts failed and no fallback set exists yet.")
    return None


def get_top_usdt_symbols(n: int, retries=3):
    global last_known_symbols
    for attempt in range(retries):
        try:
            markets = exchange.load_markets()
            tickers = exchange.fetch_tickers()
            usdt_perp = []
            for symbol, market in markets.items():
                if market.get("quote") == "USDT" and market.get("swap") and market.get("active") and market.get("linear"):
                    ticker = tickers.get(symbol)
                    if ticker and ticker.get("quoteVolume"):
                        base = normalize_base_asset(market.get("base", ""))
                        usdt_perp.append((symbol, ticker["quoteVolume"], base))
            usdt_perp.sort(key=lambda x: x[1], reverse=True)

            binance_bases = get_binance_usdt_bases()
            if binance_bases is None:
                if last_known_symbols:
                    print("[Cross-check] Binance unavailable — reusing last known FILTERED symbol list (not unfiltered MEXC data).")
                    return last_known_symbols
                print("[Cross-check] Binance unavailable and no filtered fallback list exists yet — returning empty list this cycle.")
                return []

            before = len(usdt_perp)
            usdt_perp = [(s, v, b) for s, v, b in usdt_perp if b in binance_bases]
            print(f"[Cross-check] {before} MEXC USDT perps -> {len(usdt_perp)} with a base asset also listed on Binance")

            symbols = [s[0] for s in usdt_perp[:n]]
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
    """FIX 1: returns 'bull'/'bear' only if EMA_FAST vs EMA_MID has held the
    SAME relative position for the last `min_persist` consecutive closed
    candles ending at idx. Returns None if data is missing or the direction
    flipped anywhere in that window (i.e. readiness is not yet stable)."""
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
    """FIX 4: looks for an EMA x VWAP cross in `direction`, on the candle at
    `idx` itself OR up to `max_offset` candles BEFORE it. Returns the index
    of the candle where the cross actually happened, or None if no matching
    cross is found in the window. This lets the entry still fire when the
    EMA9/EMA13 flip (readiness) and the EMA x VWAP cross land on the exact
    same fast candle, in which case the persistence check only confirms
    readiness one or more candles later than the cross itself."""
    for offset in range(0, max_offset + 1):
        i = idx - offset
        if i - 1 < 0:
            continue
        d = _cross(ema_series[i - 1], vwap_series[i - 1], ema_series[i], vwap_series[i])
        if d == direction:
            return i
    return None


def check_symbol(symbol):
    """
    Readiness (EMA9 vs EMA13 agreeing on both TFs, now required to PERSIST
    for READINESS_MIN_PERSIST closed candles — FIX 1) gates the Entry
    (EMA13 x VWAP on the low TF, EMA9 x VWAP on the high TF). FIX 4: the
    confirming VWAP cross is allowed to have happened up to
    READINESS_CROSS_MAX_OFFSET candles before "now", not only on the exact
    latest closed candle — this catches the case where the EMA flip and the
    VWAP cross both land on the same fast candle.
    """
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

    # FIX 2: track VWAP data gaps for both entry TFs.
    note_vwap_status(f"SESSION|{ENTRY_LOW_TF}|{symbol}", low["closed"][i_low][0], low["vwap"][i_low] is None)
    if high is not low:
        note_vwap_status(f"SESSION|{ENTRY_HIGH_TF}|{symbol}", high["closed"][i_high][0], high["vwap"][i_high] is None)

    # FIX 1: readiness must be a STABLE direction over the persistence window
    # on BOTH TFs, evaluated as of the LATEST closed candle, not just true on
    # this single candle.
    low_state = _persisted_direction(low["ema9"], low["ema13"], i_low, READINESS_MIN_PERSIST)
    high_state = _persisted_direction(high["ema9"], high["ema13"], i_high, READINESS_MIN_PERSIST)
    if low_state is None or high_state is None or low_state != high_state:
        return
    readiness_dir = low_state

    # FIX 4: search back up to READINESS_CROSS_MAX_OFFSET candles for the
    # confirming EMA13/EMA9 x VWAP cross in the readiness direction, instead
    # of requiring it on the exact latest closed candle.
    cross_idx_low = _cross_within_window(
        low["ema13"], low["vwap"], i_low, readiness_dir, READINESS_CROSS_MAX_OFFSET
    )
    cross_idx_high = _cross_within_window(
        high["ema9"], high["vwap"], i_high, readiness_dir, READINESS_CROSS_MAX_OFFSET
    )

    fired_tf, data, i = None, None, None
    # Prefer whichever cross happened more recently if both TFs qualify.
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

    # FIX 6: the fired candle `i` can be earlier than i_low/i_high (thanks to
    # FIX 4's lookback window). atr_avg[i_low]/[i_high] being non-None does
    # NOT guarantee atr[i]/atr_avg[i] are non-None too — check explicitly at
    # the actual fired index, or atr_ok's comparison below could raise and
    # get silently swallowed by the caller's try/except.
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

    # FIX 5: cooldown key now includes direction. Previously a BUY signal
    # would block a genuine opposite-direction SELL on the same symbol/TF
    # until the cooldown expired, even on a real reversal. Same-direction
    # repeats are still throttled as before.
    cooldown_key = f"{symbol}|{fired_tf}|{fired_dir}"
    now_ms = data["closed"][i][0]
    last_ms = last_signal_time.get(cooldown_key)
    cooldown_ok = last_ms is None or (now_ms - last_ms) >= COOLDOWN_MINUTES * 60 * 1000

    if not (atr_ok and vol_ok and cooldown_ok):
        return

    price = data["closes"][i]
    htf = htf_cache.get(symbol, {HTF1: "flat", HTF2: "flat"})
    score = sum([
        1 if htf.get(HTF1) == fired_dir else 0,
        1 if htf.get(HTF2) == fired_dir else 0,
    ])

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


def check_monthly_vwap_cross(symbol):
    """STRONG signal: EMA_MID crossing the monthly (month-to-date) VWAP."""
    ohlcv = fetch_ohlcv_cached(symbol, MONTHLY_VWAP_TIMEFRAME, 24 * 31 + 20)
    if ohlcv is None or len(ohlcv) < 10:
        return

    closed = ohlcv[:-1]
    closes = [c[4] for c in closed]
    ema_mid_series = calculate_ema(closes, EMA_MID)

    month_start_ms = get_month_start_ms()
    mvwap_series = calculate_monthly_vwap(closed, month_start_ms)

    valid_idx = [i for i, v in enumerate(mvwap_series) if v is not None]
    if len(valid_idx) < 2:
        # FIX 2: track this as a data gap on the most recent closed candle.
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
    """STRONG signal — Diamond: Judas Swing liquidity-sweep logic (unchanged)."""
    ohlcv = fetch_ohlcv_cached(symbol, timeframe, 300)
    if ohlcv is None or len(ohlcv) < DIAMOND_VOL_LEN + 5:
        return

    closed = ohlcv[:-1]
    last = closed[-1]
    ts, o, h, l, c, v = last
    candle_dt = datetime.fromtimestamp(ts / 1000, tz=CAIRO_TZ)
    hour = candle_dt.hour

    in_london_kz = LONDON_KZ_START_H <= hour < LONDON_KZ_END_H
    in_ny_am_kz = NY_AM_KZ_START_H <= hour < NY_AM_KZ_END_H
    if not (in_london_kz or in_ny_am_kz):
        return

    volumes = [c[5] for c in closed[-(DIAMOND_VOL_LEN + 1):-1]]
    vol_avg = sum(volumes) / len(volumes) if volumes else 0
    volume_ok = vol_avg > 0 and v > vol_avg * DIAMOND_VOL_MULT

    if in_london_kz:
        ref_high, ref_low = get_kz_hour_range(closed, 0, ASIA_START_H, ASIA_END_H)
        session_label = "London KZ vs Asia range"
    else:
        ref_high, ref_low = get_kz_hour_range(closed, 0, LONDON_KZ_START_H, LONDON_RANGE_END_H)
        session_label = "NY AM KZ vs London range"

    if ref_high is None or ref_low is None:
        return

    high_sweep = h > ref_high and c < ref_high
    low_sweep = l < ref_low and c > ref_low

    if not ((high_sweep or low_sweep) and volume_ok):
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


def _timeframe_to_ms(timeframe: str) -> int:
    """Converts a ccxt-style timeframe string ('1h', '15m', '4h', '1d', ...)
    into milliseconds. Used by FIX 7 to express the sweep/reclaim lookback
    window in real time rather than raw candle-index offsets, so it stays
    correct even when MVWAP_RECLAIM_ENTRY_TF differs from
    MONTHLY_VWAP_TIMEFRAME."""
    units = {"m": 60_000, "h": 3_600_000, "d": 86_400_000, "w": 604_800_000}
    unit = timeframe[-1]
    amount = int(timeframe[:-1])
    return amount * units[unit]


def check_monthly_vwap_sweep_reclaim(symbol):
    """STRONG signal — Diamond, Case 2: Monthly VWAP sweep/rejection + reclaim.

    FIX 3: the EMA13 x Session VWAP confirmation no longer has to land on the
    EXACT same candle as the sweep/reclaim. It's now allowed to confirm on
    the sweep candle itself OR up to MVWAP_RECLAIM_MAX_OFFSET candles AFTER
    it (same direction). The signal fires on whichever candle the confirming
    cross actually happens on, so it still only fires once per setup.

    FIX 7: the lookback window is now measured in milliseconds (derived from
    MONTHLY_VWAP_TIMEFRAME candle duration) and compared against each
    candidate sweep candle's own timestamp, instead of a raw index offset.
    A raw index offset silently means different amounts of real time on the
    monthly series vs. the entry-TF series whenever they're not the same
    timeframe — the ms-based window fixes that regardless of the two TFs.
    """
    ohlcv = fetch_ohlcv_cached(symbol, MONTHLY_VWAP_TIMEFRAME, 24 * 31 + 20)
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

    i_latest = len(closed) - 1  # last CLOSED candle overall

    # Build the EMA13 / Session VWAP series once for the confirmation leg.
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

    # The confirming cross must be happening RIGHT NOW (on the latest closed
    # candle) — that's what makes the signal fire exactly once, when it's
    # actually confirmed, instead of re-firing every cycle.
    cross_dir_now = _cross(
        entry_ema13[j_latest - 1], entry_vwap[j_latest - 1],
        entry_ema13[j_latest], entry_vwap[j_latest],
    )
    if cross_dir_now is None:
        return

    # FIX 7: the confirming cross's own timestamp anchors the lookback
    # window; the window width is MVWAP_RECLAIM_MAX_OFFSET expressed in
    # MONTHLY_VWAP_TIMEFRAME candle-durations, converted to milliseconds.
    cross_ts_now = entry_closed[j_latest][0]
    window_ms = MVWAP_RECLAIM_MAX_OFFSET * _timeframe_to_ms(MONTHLY_VWAP_TIMEFRAME)

    # Look back up to window_ms of real time for a sweep/reclaim in the SAME
    # direction as the cross happening now.
    matched_sweep = None
    for sidx in reversed(valid_idx):
        if sidx > i_latest:
            continue
        candle_ts = closed[sidx][0]
        age_ms = cross_ts_now - candle_ts
        if age_ms < 0:
            continue
        if age_ms > window_ms:
            break  # valid_idx scanned newest-first; older candles only get further out of range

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

    print("Starting EMA Readiness + VWAP Entry Monitor (MEXC) — hardened build v6 (Cairo KZ, 8 fixes)...")
    load_state()
    symbols = get_top_usdt_symbols(TOP_N_SYMBOLS)
    print(f"Monitoring {len(symbols)} symbols | Entry TFs: {ENTRY_LOW_TF}/{ENTRY_HIGH_TF}: {symbols}")
    refresh_htf_cache(symbols)

    last_symbol_refresh = time.time()
    last_htf_refresh = time.time()
    last_heartbeat = 0.0

    while True:
        loop_start = time.time()

        # FIX 8: fresh cache each cycle so all checks within THIS cycle share
        # fetches, but nothing carries over stale into the next cycle.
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
                          "STRONG: Diamond/MVWAP Reclaim (1h)" if ENABLE_MVWAP_RECLAIM_SIGNAL else None,
                          "STRONG: Monthly VWAP (1h)" if ENABLE_MONTHLY_VWAP_SIGNAL else None,
                          "MEDIUM: Session VWAP Entry (1h)"]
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
