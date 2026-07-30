"""
EMA9/13 Readiness + VWAP Entry Bot (MEXC) — HARDENED
--------------------------------------------
Same entry logic as before:

  READINESS (gate, not an alert by itself):
    - EMA9 vs EMA13 relative position must agree on BOTH 15m and 1h

  ENTRY (the actual signal sent to Telegram):
    - 15m entry: EMA13 crosses the Session VWAP on the 15m chart
    - 1h  entry: EMA9  crosses the Session VWAP on the 1h chart
    - Direction of the VWAP cross must match the readiness direction

  Mandatory noise filters (unchanged):
    - ATR Volatility Gate, Cooldown, Volume filter (off by default)

SIGNAL STRENGTH TIERS:
    STRONG  -> Diamond (Liquidity Sweep), Monthly VWAP Cross
    MEDIUM  -> Session VWAP / EMA entry

MAIN TIMEFRAME: 1h, for everything in this bot EXCEPT the Asia/London
kill-zone liquidity hunt below, which is the only component that stays on 15m
(a kill-zone wick sweep is a fast, low-timeframe pattern by nature — running
it on 1h would miss it, since the whole kill zone window is only 2 hours).

DIAMOND LIQUIDITY-SWEEP — 2 CASES (either firing sends a STRONG alert):
    Case 1 (15m, the one 15m exception): sweep of the Asia session high/low
        during the London kill zone, or sweep of the London session
        high/low during the NY AM kill zone. Confirmed on the last CLOSED
        15m candle.
    Case 2 (1h main timeframe): price wicks through the monthly VWAP and
        the candle closes back on the other side of it (sweep/rejection +
        reclaim), AND EMA13 crosses the Session VWAP in the same direction.
        Confirmed on the last CLOSED 1h candle for both legs.

TIMEZONE FOR KILL ZONES (FIXED):
  - All kill-zone / session-range hour checks (Asia range, London kill
    zone, London range used as the NY AM reference, NY AM kill zone) are
    now evaluated in Africa/Cairo local time (UTC+2, fixed — Egypt has not
    observed DST since 2016), not UTC.
  - Previously the hour comparison used the candle's UTC hour directly
    against constants, which — depending on how those constants were set —
    could fire the Diamond kill-zone sweep check up to 2 hours later than
    intended relative to Cairo wall-clock time. Now the timestamp is
    converted to Cairo time FIRST, and the constants below are plain Cairo
    clock hours:
        Asia range:      00:00–08:00 Cairo
        London kill zone: 10:00–12:00 Cairo
        (London range used as NY AM reference): 10:00–16:00 Cairo
        NY AM kill zone:  16:00–18:00 Cairo
  - This only affects the Diamond/liquidity-sweep kill-zone gating. Session
    VWAP (daily reset) and Monthly VWAP (month reset) still reset at UTC
    midnight/month-start, since those are exchange-session conventions, not
    the kill-zone timing you asked about. Say the word if you want those
    shifted to Cairo midnight too.

DUAL-LISTING FILTER:
  - Symbols are only monitored if their BASE ASSET exists as a USDT-margined
    perpetual on BOTH MEXC and Binance. This removes MEXC-only synthetic/index
    products (e.g. SPX500USDT-style index perps, tokenized-stock perps like
    SOXL/SKHYNIXSTOCK) that you can't actually trade the same way on Binance,
    since you only trade USDT pairs.
  - Matching is done on the normalized base asset (e.g. "BTC"), not the exact
    symbol string — exchanges sometimes prefix the same coin differently
    (Binance's "1000PEPE" vs MEXC's "PEPE"), and matching full symbol
    strings would wrongly exclude coins that are genuinely listed on both.
  - If the Binance cross-check itself fails to fetch (network issue), the
    bot NEVER falls back to the unfiltered MEXC list (that would let
    synthetic/index/tokenized-stock products like SOXL or SKHYNIXSTOCK slip
    through unfiltered). Instead it reuses the last known GOOD (already
    filtered) symbol list, or returns an empty list for that cycle if no
    filtered list exists yet — it never trades on unfiltered data.

HARDENING (no logic changes to the signals themselves):
  - Every per-symbol check is wrapped individually — one symbol's exception
    never stops the other symbols from being checked in the same loop.
  - get_top_usdt_symbols() has retries + falls back to the last known good
    (filtered) symbol list if the exchange call or the Binance cross-check
    fails, instead of crashing or trading unfiltered.
  - refresh_htf_cache() is wrapped per-symbol too.
  - The entire main loop body is wrapped in try/except: any unexpected error
    is logged (and optionally sent to Telegram) and the loop continues on
    the next cycle instead of dying.
  - main() itself is wrapped in an outer auto-restart loop: if something
    truly fatal happens before the main loop even starts, the process waits
    a few seconds and restarts itself instead of exiting and waiting on
    Railway's own restart policy.

No approach can guarantee "impossible to crash" for a 24/7 network process —
but this makes every realistic single-point failure (bad symbol, one failed
API call, one bad candle) non-fatal to the whole bot.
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

CHECK_INTERVAL_SECONDS = int(os.environ.get("CHECK_INTERVAL_SECONDS", "60"))
SYMBOL_REFRESH_HOURS = float(os.environ.get("SYMBOL_REFRESH_HOURS", "6"))
HEARTBEAT_INTERVAL_HOURS = float(os.environ.get("HEARTBEAT_INTERVAL_HOURS", "3"))
STATE_FILE = os.environ.get("STATE_FILE", "/app/state.json")
MAX_CONSECUTIVE_FAILURES = int(os.environ.get("MAX_CONSECUTIVE_FAILURES", "5"))
CRASH_RESTART_DELAY_SECONDS = int(os.environ.get("CRASH_RESTART_DELAY_SECONDS", "10"))

# --- Timezone used for kill-zone / session-range hour checks ---
# Egypt (Africa/Cairo) has been fixed at UTC+2 with no DST since 2016, so a
# fixed offset is safe here (no zoneinfo/DST-table dependency needed).
CAIRO_TZ = timezone(timedelta(hours=2))

# --- Diamond (Liquidity Sweep / Judas Swing) settings --- STRONG signal
# This is the ONLY 15m component left in the bot: Asia/London kill-zone
# liquidity hunt. Everything else in the bot runs on the 1h main timeframe.

# Case 2: Monthly VWAP sweep/rejection + reclaim, confirmed by an EMA13 x
# Session VWAP cross in the same direction. Runs on MONTHLY_VWAP_TIMEFRAME
# (defined below) for the sweep/reclaim, and on MVWAP_RECLAIM_ENTRY_TF for
# the EMA13 x Session VWAP confirmation.
ENABLE_MVWAP_RECLAIM_SIGNAL = os.environ.get("ENABLE_MVWAP_RECLAIM_SIGNAL", "true").lower() == "true"
MVWAP_RECLAIM_COOLDOWN_MINUTES = int(os.environ.get("MVWAP_RECLAIM_COOLDOWN_MINUTES", "60"))
MVWAP_VOL_LEN = int(os.environ.get("MVWAP_VOL_LEN", "20"))
MVWAP_VOL_MULT = float(os.environ.get("MVWAP_VOL_MULT", "1.1"))
ENABLE_DIAMOND_SIGNAL = os.environ.get("ENABLE_DIAMOND_SIGNAL", "true").lower() == "true"
DIAMOND_TIMEFRAME = os.environ.get("DIAMOND_TIMEFRAME", "15m")
DIAMOND_VOL_MULT = float(os.environ.get("DIAMOND_VOL_MULT", "1.3"))
DIAMOND_VOL_LEN = int(os.environ.get("DIAMOND_VOL_LEN", "20"))
DIAMOND_COOLDOWN_MINUTES = int(os.environ.get("DIAMOND_COOLDOWN_MINUTES", "30"))

# All of the following are now CAIRO LOCAL HOURS (UTC+2), not UTC:
ASIA_START_H, ASIA_END_H = 0, 8            # Asia range: 00:00-08:00 Cairo
LONDON_KZ_START_H, LONDON_KZ_END_H = 10, 12  # London kill zone: 10:00-12:00 Cairo
LONDON_RANGE_END_H = 16                     # London reference range extends to 16:00 Cairo
NY_AM_KZ_START_H, NY_AM_KZ_END_H = 16, 18   # NY AM kill zone: 16:00-18:00 Cairo

# --- Monthly VWAP Cross settings --- STRONG signal
ENABLE_MONTHLY_VWAP_SIGNAL = os.environ.get("ENABLE_MONTHLY_VWAP_SIGNAL", "true").lower() == "true"
MONTHLY_VWAP_COOLDOWN_MINUTES = int(os.environ.get("MONTHLY_VWAP_COOLDOWN_MINUTES", "60"))
MONTHLY_VWAP_TIMEFRAME = os.environ.get("MONTHLY_VWAP_TIMEFRAME", "1h")
MVWAP_RECLAIM_ENTRY_TF = os.environ.get("MVWAP_RECLAIM_ENTRY_TF", "1h")
# ------------------------------------------------------------

exchange = ccxt.mexc({"enableRateLimit": True, "options": {"defaultType": "swap"}})
# Used only to cross-check which symbols also exist as USDT-margined
# perpetuals on Binance — filters out MEXC-only synthetic products
# (index perps like SPX500USDT, tokenized-stock perps like SOXL/
# SKHYNIXSTOCK, etc.) since you only trade USDT pairs that are actually
# listed on both.
binance_exchange = ccxt.binanceusdm({"enableRateLimit": True})

last_signal_time = {}
htf_cache = {}
fail_counts = {}
last_known_symbols = []       # fallback list if a symbol refresh fails — ALWAYS a
                               # previously Binance-filtered list, never raw/unfiltered
last_known_binance_symbols = None  # fallback set if a Binance cross-check fails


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


def normalize_base_asset(base: str) -> str:
    """Strip multiplier/denomination prefixes some exchanges add to the same
    underlying coin (Binance's '1000PEPE', '1MBABYDOGE', etc.) so the same
    coin matches across exchanges regardless of how each one names it."""
    if not base:
        return base
    return re.sub(r"^(1000000|100000|10000|1000|1M|1B)", "", base.upper())


def get_binance_usdt_bases(retries=2):
    """Set of normalized base assets that exist as a USDT-margined perpetual
    on Binance. Returns None (not an empty set) on total failure, so callers
    can tell 'fetch failed' apart from 'Binance genuinely has zero listings'."""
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
    """Fetch top MEXC USDT-margined perpetual symbols with retries, then keep
    only the ones whose BASE ASSET also exists as a USDT-margined perpetual
    on Binance (excludes MEXC-only synthetic products like SPX500USDT /
    tokenized-stock perps such as SOXL, SKHYNIXSTOCK, while tolerating naming
    differences like '1000PEPE' vs 'PEPE').

    FIX: if the Binance cross-check fails (returns None), this NEVER falls
    back to the unfiltered MEXC list — that would let synthetic/tokenized
    products slip straight through as if they were real coins. Instead it
    reuses the last known GOOD (already Binance-filtered) symbol list, or
    returns an empty list for this cycle if no such list exists yet."""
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

            # Cross-check: only keep symbols whose base asset is ALSO a USDT-M
            # perp on Binance (matched on the normalized base, not the full
            # symbol string, so prefix differences like '1000PEPE' don't
            # wrongly exclude a coin that's genuinely listed on both).
            binance_bases = get_binance_usdt_bases()
            if binance_bases is None:
                # Binance cross-check failed this attempt — do NOT trade on an
                # unfiltered MEXC list. Fall back to the last known GOOD
                # (filtered) list instead, or bail out with an empty list.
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

    # total failure — fall back instead of crashing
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
    """Fetch OHLCV once and pre-compute EMA9/EMA13/EMA21 + Session VWAP for a timeframe."""
    ohlcv = fetch_ohlcv_safe(symbol, timeframe, max(200, ATR_LEN * 4))
    if ohlcv is None or len(ohlcv) < ATR_LEN * 3:
        return None

    closed = ohlcv[:-1]  # only closed candles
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
    """Returns 'bull' if a crossed above b, 'bear' if a crossed below b, else None."""
    if prev_a is None or prev_b is None or curr_a is None or curr_b is None:
        return None
    prev_diff = prev_a - prev_b
    curr_diff = curr_a - curr_b
    if prev_diff <= 0 and curr_diff > 0:
        return "bull"
    if prev_diff >= 0 and curr_diff < 0:
        return "bear"
    return None


def check_symbol(symbol):
    """
    Readiness (EMA9 vs EMA13 agreeing on both TFs) gates the Entry
    (EMA13 x VWAP on the low TF, EMA9 x VWAP on the high TF).
    With ENTRY_LOW_TF == ENTRY_HIGH_TF == "1h" by default, this collapses to
    a single 1h check: entry fires when either EMA13 or EMA9 crosses the
    Session VWAP on the 1h chart, in the direction EMA9/EMA13 already agree on.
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

    low_state = "bull" if low["ema9"][i_low] > low["ema13"][i_low] else "bear"
    high_state = "bull" if high["ema9"][i_high] > high["ema13"][i_high] else "bear"
    if low_state != high_state:
        return
    readiness_dir = low_state

    entry_low_dir = _cross(
        low["ema13"][i_low - 1], low["vwap"][i_low - 1],
        low["ema13"][i_low], low["vwap"][i_low],
    )
    entry_high_dir = _cross(
        high["ema9"][i_high - 1], high["vwap"][i_high - 1],
        high["ema9"][i_high], high["vwap"][i_high],
    )

    fired_tf, fired_dir, data = None, None, None
    if entry_low_dir == readiness_dir:
        fired_tf, fired_dir, data = ENTRY_LOW_TF, entry_low_dir, low
    elif entry_high_dir == readiness_dir:
        fired_tf, fired_dir, data = ENTRY_HIGH_TF, entry_high_dir, high

    if fired_tf is None:
        return

    i = len(data["closed"]) - 1
    atr_ok = data["atr"][i] >= data["atr_avg"][i] * ATR_MULT

    if ENABLE_VOL_FILTER:
        vols = data["volumes"]
        vol_ma = sum(vols[max(0, i - VOL_LEN + 1): i + 1]) / min(VOL_LEN, i + 1)
        vol_ok = vols[i] > vol_ma * VOL_MULT
    else:
        vol_ok = True

    cooldown_key = f"{symbol}|{fired_tf}"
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
        f"Readiness (EMA9/EMA13, {ENTRY_LOW_TF}+{ENTRY_HIGH_TF}): {'Bull' if readiness_dir == 'bull' else 'Bear'}\n"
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
    ohlcv = fetch_ohlcv_safe(symbol, MONTHLY_VWAP_TIMEFRAME, 24 * 31 + 20)
    if ohlcv is None or len(ohlcv) < 10:
        return

    closed = ohlcv[:-1]
    closes = [c[4] for c in closed]
    ema_mid_series = calculate_ema(closes, EMA_MID)

    month_start_ms = get_month_start_ms()
    mvwap_series = calculate_monthly_vwap(closed, month_start_ms)

    valid_idx = [i for i, v in enumerate(mvwap_series) if v is not None]
    if len(valid_idx) < 2:
        return

    i_curr, i_prev = valid_idx[-1], valid_idx[-2]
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
    """Returns (high, low) for candles falling on the given Cairo-local
    calendar day (day_offset relative to Cairo 'today') and Cairo-local
    hour window [start_h, end_h). All comparisons use Cairo local time
    (UTC+2), not UTC, so the window lines up with the Cairo kill-zone
    clock times defined above."""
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
    """STRONG signal — Diamond: Judas Swing liquidity-sweep logic.

    This is the one 15m exception in the bot: sweep of the Asia high/low
    during the London kill zone, or sweep of the London high/low during
    the NY AM kill zone. Always evaluated against ohlcv[:-1] (the last
    CLOSED candle) — never the still-forming one.

    Kill-zone hour check is done in Cairo local time (UTC+2) via CAIRO_TZ,
    matching the ASIA_/LONDON_KZ_/NY_AM_KZ_ constants above, which are now
    plain Cairo clock hours (10:00-12:00 London KZ, 16:00-18:00 NY AM KZ,
    etc.) instead of UTC hours — this is what fixes the 2-hour-late signal.

    The direction-aware cooldown key (bull/bear) is unchanged: a bullish
    sweep no longer blocks a genuinely different bearish sweep on the same
    symbol for the cooldown window, and vice versa.
    """
    ohlcv = fetch_ohlcv_safe(symbol, timeframe, 300)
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


def check_monthly_vwap_sweep_reclaim(symbol):
    """STRONG signal — Diamond, Case 2: Monthly VWAP sweep/rejection + reclaim.

    Bullish: the last CLOSED candle on MONTHLY_VWAP_TIMEFRAME wicks BELOW the
    monthly VWAP (sweep/rejection there), closes back ABOVE it on above-average
    volume (x MVWAP_VOL_MULT, default 1.1), AND EMA13 crosses above the Session
    VWAP (same bullish direction) on MVWAP_RECLAIM_ENTRY_TF.

    Bearish: mirror image — wick ABOVE the monthly VWAP, close back BELOW
    it on above-average volume, with EMA13 crossing below the Session VWAP.

    When MVWAP_RECLAIM_ENTRY_TF == MONTHLY_VWAP_TIMEFRAME (both default 1h),
    the EMA13/Session VWAP confirmation reuses the same OHLCV already fetched
    for the sweep/reclaim check instead of fetching it a second time.
    """
    ohlcv = fetch_ohlcv_safe(symbol, MONTHLY_VWAP_TIMEFRAME, 24 * 31 + 20)
    if ohlcv is None or len(ohlcv) < 10:
        return

    closed = ohlcv[:-1]
    month_start_ms = get_month_start_ms()
    mvwap_series = calculate_monthly_vwap(closed, month_start_ms)

    valid_idx = [i for i, val in enumerate(mvwap_series) if val is not None]
    if not valid_idx:
        return
    i = valid_idx[-1]
    ts, o, h, l, c, v = closed[i]
    mvwap = mvwap_series[i]

    bull_sweep = l < mvwap and c > mvwap
    bear_sweep = h > mvwap and c < mvwap
    if not (bull_sweep or bear_sweep):
        return
    needed_dir = "bull" if bull_sweep else "bear"

    volumes = [row[5] for row in closed[max(0, i - MVWAP_VOL_LEN): i]]
    vol_avg = sum(volumes) / len(volumes) if volumes else 0
    volume_ok = vol_avg > 0 and v > vol_avg * MVWAP_VOL_MULT
    if not volume_ok:
        return

    # EMA13 x Session VWAP confirmation, same direction, on its own TF —
    # reuse this fetch's data instead of a second API call when the TFs match.
    if MVWAP_RECLAIM_ENTRY_TF == MONTHLY_VWAP_TIMEFRAME:
        entry_closes = [row[4] for row in closed]
        entry_ema13 = calculate_ema(entry_closes, EMA_MID)
        entry_vwap = calculate_session_vwap(closed, get_session_start_ms())
        j = len(closed) - 1
        if j < 1:
            return
        cross_dir = _cross(
            entry_ema13[j - 1], entry_vwap[j - 1],
            entry_ema13[j], entry_vwap[j],
        )
    else:
        entry = _load_tf_data(symbol, MVWAP_RECLAIM_ENTRY_TF)
        if entry is None:
            return
        j = len(entry["closed"]) - 1
        if j < 1:
            return
        cross_dir = _cross(
            entry["ema13"][j - 1], entry["vwap"][j - 1],
            entry["ema13"][j], entry["vwap"][j],
        )
    if cross_dir != needed_dir:
        return

    cooldown_key = f"MVWAP_SWEEP|{symbol}"
    now_ms = ts
    last_ms = last_signal_time.get(cooldown_key)
    if last_ms is not None and (now_ms - last_ms) < MVWAP_RECLAIM_COOLDOWN_MINUTES * 60 * 1000:
        return

    direction = (
        "🟢 Bullish — swept below Monthly VWAP, reclaimed above it, EMA13 crossed back above Session VWAP"
        if bull_sweep else
        "🔴 Bearish — swept above Monthly VWAP, rejected below it, EMA13 crossed back below Session VWAP"
    )
    msg = (
        f"💎 <b>STRONG — DIAMOND Monthly VWAP Reclaim</b>\n"
        f"<b>{symbol}</b> [{MONTHLY_VWAP_TIMEFRAME}+{MVWAP_RECLAIM_ENTRY_TF}]\n"
        f"{direction}\n"
        f"Price: {c:.6g}\n"
        f"Monthly VWAP: {mvwap:.6g}\n"
        f"Volume: {v:.0f} (avg {vol_avg:.0f}, x{v / vol_avg:.2f})"
    )
    send_telegram_message(msg)
    print(msg.replace("\n", " | "))

    last_signal_time[cooldown_key] = now_ms
    save_state()


def run_bot():
    """The actual bot loop. Any exception inside a single symbol's checks is
    caught right there; any exception that somehow escapes that is caught by
    the outer per-cycle try/except so the loop keeps running."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        print("ERROR: set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID environment variables first.")
        return

    print("Starting EMA Readiness + VWAP Entry Monitor (MEXC) — hardened build (Cairo KZ)...")
    load_state()
    symbols = get_top_usdt_symbols(TOP_N_SYMBOLS)
    print(f"Monitoring {len(symbols)} symbols | Entry TFs: {ENTRY_LOW_TF}/{ENTRY_HIGH_TF}: {symbols}")
    refresh_htf_cache(symbols)

    last_symbol_refresh = time.time()
    last_htf_refresh = time.time()
    last_heartbeat = 0.0

    while True:
        loop_start = time.time()

        try:
            for symbol in symbols:
                # STRONG signals first, then MEDIUM — each wrapped individually
                # so one bad symbol/API hiccup never blocks the rest.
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
            # Absolute last line of defense for one loop cycle: log it,
            # notify, and keep the process alive for the next cycle.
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
    """Outer auto-restart wrapper: if run_bot() ever dies from something
    fatal that happened before/outside its own internal loop protection
    (e.g. during startup), wait a bit and restart it instead of exiting."""
    while True:
        try:
            run_bot()
            # run_bot() only returns normally on a config error (missing
            # tokens) — don't restart-loop forever in that case.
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
