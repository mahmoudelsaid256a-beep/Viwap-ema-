"""
EMA9/13 Readiness + VWAP Entry Bot (MEXC) — HARDENED, v8 (3 standalone VWAP signals)
------------------------------------------------------------------------------------
LIVE-READY BUILD. Entry/Monthly-VWAP/Diamond-Sweep all run on 15m. HTF bias
runs on 1h + 4h (real higher timeframes above the entry, not the entry TF
compared to itself).

WHAT'S NEW IN v8 (this build):
This build separates and completes the 3 distinct signal cases that were
tangled together / missing in v7:

  CASE 1 — Monthly VWAP PRICE cross (up/down)
    NEW. check_monthly_vwap_cross() (still present, unchanged) fires when
    EMA13 crosses Monthly VWAP. That is NOT the same thing as price itself
    crossing Monthly VWAP. This build adds a fully standalone signal,
    check_monthly_vwap_price_cross(), that tracks close price vs Monthly
    VWAP directly, with the same noise-gap (MVWAP_MIN_GAP_BPS), persistence
    (MVWAP_CROSS_PERSIST_BARS) and month-start (MVWAP_MIN_BARS_SINCE_MONTH_START)
    guards as the EMA13 version, so it doesn't get the same false-cross bug.

  CASE 2 — EMA13 x Session VWAP cross (up/down)
    Already correct in v7 (check_symbol / check_symbol_early). Unchanged
    here — confirmed signal fires after candle close, early signal fires
    while the candle is still forming, both gated by readiness/HTF/vol/ATR.

  CASE 3 — Rejection / Liquidity Sweep AT the VWAP line itself
    NEW, and split into two fully independent signals (previously this
    only half-existed, bolted onto other signals):
      - check_vwap_rejection(symbol, "session")  -> pure Session VWAP
        wick-sweep-and-reclaim/reject, standalone, no EMA13 requirement.
      - check_vwap_rejection(symbol, "monthly")  -> pure Monthly VWAP
        wick-sweep-and-reclaim/reject, standalone, no EMA13 requirement.
    These are different from check_liquidity_sweep (the Diamond signal),
    which sweeps session RANGE highs/lows (Asia/London/NY), not the VWAP
    line. They're also different from check_monthly_vwap_sweep_reclaim,
    which required an EMA13 x Session VWAP cross as extra confirmation —
    that function is kept as-is (it's a valid *stronger* combo signal),
    but the rejection itself is no longer only available bundled inside it.

EARLY vs CONFIRMED, for all 3 cases:
Every one of the 3 cases above now has both:
  - a CONFIRMED version, which only looks at fully closed candles (safe,
    slower, no repaint), and
  - an EARLY version, which looks at the still-forming (open) candle so
    you get a "heads up, get ready" ping the moment the cross/sweep first
    happens intrabar, followed later by the CONFIRMED ping once the
    candle actually closes and the move holds. Early signals are clearly
    labeled "EARLY (unconfirmed)" in the Telegram message and should be
    treated as a warning, not an entry trigger.

Watchlist (unchanged from v7): trimmed to 10 bases — BTC + gold
(XAU/XAG/XAUT, the core macro-driven, crypto-decorrelated focus) + 6
curated majors (ETH, SOL, XRP, LINK, TON, NEAR).

------------------------------------------------------------------------------------
v9 CHANGE LOG (backtest-driven, BTCUSDT 15m, Dec 2025 - Jun 2026, 7 months):
A historical backtest of every signal type in this file was run against
real closed BTCUSDT 15m candles. Findings and the changes made because of
them are documented next to each affected piece of config/code below,
tagged "[v9 BACKTEST]". Summary:

  - check_liquidity_sweep (Diamond) showed a REAL, non-overfit improvement
    when restricted to trades taken WITH the prevailing macro trend
    (price on the same side of Monthly VWAP as the sweep direction):
    win rate at 2R went from ~37% (all sweeps) to ~53% (trend-aligned
    sweeps only), at the cost of roughly 60% fewer signals. This filter
    is now ON by default for the Diamond signal (ENABLE_TREND_FILTER_DIAMOND).

  - The same trend filter was ALSO tested on every other signal type
    (session_vwap_entry, session/monthly rejection). It did NOT produce a
    real improvement there — win rate stayed within noise of breakeven
    regardless of the filter or of widening SESSION_VWAP_MIN_GAP_BPS from
    5 to 60 bps. The filter is available as an option on those signals too
    (ENABLE_TREND_FILTER_OTHERS) but defaults to OFF since it isn't proven
    for them — turning it on won't hurt, but don't expect the Diamond-level
    jump.

  - check_vwap_rejection(symbol, "session") was firing ~8x/day on BTC — far
    too often to be a "STRONG" signal; that frequency is a symptom of
    SESSION_VWAP_MIN_GAP_BPS (5 bps) being noise-level on an asset like BTC,
    not a sign of a strong, selective setup. Raising the gap threshold does
    NOT raise the win rate (tested from 5 to 60 bps — win rate stayed flat,
    ~30-36%), it only cuts volume/noise. Default raised to 25 bps purely for
    signal hygiene (fewer, more meaningful pings), not because it improves
    edge — that expectation should be set correctly.

  - check_monthly_vwap_price_cross was the weakest performer in every test
    (worst win rate, most negative average return, no improvement under any
    filter tried). Disabled by default (ENABLE_MVWAP_PRICE_CROSS_SIGNAL is
    now "false"). Left in the code in case future data changes the picture,
    but shouldn't be relied on as-is.

  - IMPORTANT — none of this raises win rate to 60-70% on its own. With
    realistic TP/SL brackets (~2R), nothing in this file cleared much above
    the ~33% breakeven line except the Diamond+trend combo (~45-53%, small
    sample). Treat any promise of a 60-70% win rate from parameter-tuning
    alone as overfitting to this specific historical window until it's
    validated out-of-sample (new data the filter wasn't tuned on).
------------------------------------------------------------------------------------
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

HTF_MIN_SCORE = int(os.environ.get("HTF_MIN_SCORE", "2"))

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

# ---- Hunt/Spike guard ----
MIN_24H_QUOTE_VOLUME_USD = float(os.environ.get("MIN_24H_QUOTE_VOLUME_USD", "30000000"))
SPIKE_GUARD_ATR_MULT = float(os.environ.get("SPIKE_GUARD_ATR_MULT", "2.2"))
SPIKE_GUARD_MAX_BODY_RATIO = float(os.environ.get("SPIKE_GUARD_MAX_BODY_RATIO", "0.4"))


def _is_hunt_candle(candle, atr_value):
    """True if this candle looks like a stop-hunt/liquidity-grab wick
    rather than a clean technical move. candle = (ts, o, h, l, c, v).
    NOTE: this guard is intentionally NOT applied to the rejection/sweep
    signals below (case 3) — a big wick with a small body is exactly the
    shape a real sweep/rejection is supposed to have, so filtering it out
    there would kill the very thing we're trying to detect."""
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

# ---- Monthly VWAP noise/whipsaw guard ----
# 8 bps (~0.08%) minimum gap to count as a real side, 3 consecutive
# confirmed bars required on the prior side before a flip counts as a
# cross, and the first 8 bars (2 hours on 15m) of every month are ignored
# entirely because MVWAP is too fresh/unstable to trust yet. Reused by
# both the EMA13 version (check_monthly_vwap_cross) and the new
# standalone price version (check_monthly_vwap_price_cross) below.
MVWAP_MIN_GAP_BPS = float(os.environ.get("MVWAP_MIN_GAP_BPS", "8"))
MVWAP_CROSS_PERSIST_BARS = int(os.environ.get("MVWAP_CROSS_PERSIST_BARS", "3"))
MVWAP_MIN_BARS_SINCE_MONTH_START = int(os.environ.get("MVWAP_MIN_BARS_SINCE_MONTH_START", "8"))

# ---- v8: standalone Monthly VWAP PRICE cross (Case 1) ----
# Price (close) crossing Monthly VWAP directly — independent of EMA13.
# [v9 BACKTEST] Weakest performer of every signal tested (worst win rate,
# most negative average return, no improvement under any filter). Default
# disabled — flip back to "true" only if you've re-validated it yourself.
ENABLE_MVWAP_PRICE_CROSS_SIGNAL = os.environ.get("ENABLE_MVWAP_PRICE_CROSS_SIGNAL", "false").lower() == "true"
MVWAP_PRICE_CROSS_COOLDOWN_MINUTES = int(os.environ.get("MVWAP_PRICE_CROSS_COOLDOWN_MINUTES", "60"))
ENABLE_EARLY_MVWAP_PRICE_CROSS = os.environ.get("ENABLE_EARLY_MVWAP_PRICE_CROSS", "false").lower() == "true"
EARLY_MVWAP_PRICE_CROSS_COOLDOWN_MINUTES = int(os.environ.get("EARLY_MVWAP_PRICE_CROSS_COOLDOWN_MINUTES", "15"))

# ---- NEW v8: standalone VWAP-line Rejection/Sweep (Case 3) ----
# Wick sweeps through the VWAP line and closes back on the original side.
# Two independent flavors: on Session VWAP and on Monthly VWAP. Neither
# requires an EMA13 cross and neither is the same as the Diamond signal
# (which sweeps session RANGE highs/lows, not a VWAP line).
ENABLE_SESSION_VWAP_REJECTION_SIGNAL = os.environ.get("ENABLE_SESSION_VWAP_REJECTION_SIGNAL", "true").lower() == "true"
ENABLE_MONTHLY_VWAP_REJECTION_SIGNAL = os.environ.get("ENABLE_MONTHLY_VWAP_REJECTION_SIGNAL", "true").lower() == "true"
# [v9 BACKTEST] Raised 5 -> 25 bps. This was firing ~8x/day on BTC at 5 bps
# (noise-level threshold, not a "STRONG" setup). Note: raising this cuts
# signal VOLUME/noise, it does NOT raise win rate on its own — tested 5
# through 60 bps and win rate stayed flat (~30-36%). Treat as hygiene, not
# an edge fix.
SESSION_VWAP_MIN_GAP_BPS = float(os.environ.get("SESSION_VWAP_MIN_GAP_BPS", "25"))
REJECTION_VOL_LEN = int(os.environ.get("REJECTION_VOL_LEN", "20"))
REJECTION_VOL_MULT = float(os.environ.get("REJECTION_VOL_MULT", "1.2"))
SESSION_VWAP_REJECTION_COOLDOWN_MINUTES = int(os.environ.get("SESSION_VWAP_REJECTION_COOLDOWN_MINUTES", "45"))
MONTHLY_VWAP_REJECTION_COOLDOWN_MINUTES = int(os.environ.get("MONTHLY_VWAP_REJECTION_COOLDOWN_MINUTES", "60"))
ENABLE_EARLY_VWAP_REJECTION = os.environ.get("ENABLE_EARLY_VWAP_REJECTION", "true").lower() == "true"
EARLY_VWAP_REJECTION_COOLDOWN_MINUTES = int(os.environ.get("EARLY_VWAP_REJECTION_COOLDOWN_MINUTES", "15"))
REJECTION_RECLAIM_MAX_OFFSET_BARS = int(os.environ.get("REJECTION_RECLAIM_MAX_OFFSET_BARS", "3"))

# ---- [v9 BACKTEST] Macro trend filter (Monthly VWAP side) ----
# Only take a signal if price is on the SAME side of Monthly VWAP as the
# signal's direction (i.e. trade with the macro trend, not against it).
# Proven on the Diamond sweep signal: ~37% -> ~53% win rate at 2R in
# backtest. NOT proven on the others (session entry / session+monthly
# rejection) — tested and it did not move their win rate outside noise.
# Kept as a separate, honestly-labeled switch for each group rather than
# a single global flag, so it doesn't quietly "fix" things it didn't fix.
ENABLE_TREND_FILTER_DIAMOND = os.environ.get("ENABLE_TREND_FILTER_DIAMOND", "true").lower() == "true"
ENABLE_TREND_FILTER_OTHERS = os.environ.get("ENABLE_TREND_FILTER_OTHERS", "false").lower() == "true"
TREND_FILTER_MIN_GAP_BPS = float(os.environ.get("TREND_FILTER_MIN_GAP_BPS", "8"))

# ---------------- WATCHLIST (fixed candidate universe) ----------------
# get_top_usdt_symbols() restricts its candidate pool to ONLY these bases,
# ranks whichever of them exist as active linear USDT perps on MEXC by 24h
# quote volume, and takes the top TOP_N_SYMBOLS (default 25). Anything in
# this list with no matching MEXC perp is skipped silently.
WATCHLIST_BASES = [
    "BTC",
    "XAU", "XAG", "XAUT",
    "ETH", "SOL", "XRP", "LINK", "TON", "NEAR",
]
# ------------------------------------------------------------

exchange = ccxt.mexc({"enableRateLimit": True, "options": {"defaultType": "swap"}})

last_signal_time = {}
htf_cache = {}
fail_counts = {}
last_known_symbols = []
vwap_gap_state = {}
monthly_vwap_cache = {}  # [v9] cache of latest Monthly VWAP value per symbol, for the trend filter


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
    the fixed WATCHLIST_BASES universe only (see config section above)."""
    global last_known_symbols
    watchlist_set = {b.upper() for b in WATCHLIST_BASES}

    for attempt in range(retries):
        try:
            markets = exchange.load_markets()
            tickers = exchange.fetch_tickers()
            usdt_perp = []
            skipped_not_listed = set(watchlist_set)
            for symbol, market in markets.items():
                if not (market.get("quote") == "USDT" and market.get("swap") and market.get("active") and market.get("linear")):
                    continue
                base = (market.get("base") or "").upper()
                if base not in watchlist_set:
                    continue
                ticker = tickers.get(symbol)
                if ticker and ticker.get("quoteVolume"):
                    qvol = ticker["quoteVolume"]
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


def _mvwap_side(value, ref_val, min_gap_bps):
    """Classify value-vs-reference (EMA-vs-MonthlyVWAP, or price-vs-VWAP)
    relationship, but only if the gap is wide enough (in basis points) to
    be a real signal. Inside the band it's 'neutral' — noise, not a side.
    Generic: works for any (value, reference) pair, e.g. (ema13, mvwap)
    or (close, mvwap)."""
    if value is None or ref_val is None or ref_val == 0:
        return None
    gap_bps = (value - ref_val) / ref_val * 10000
    if gap_bps > min_gap_bps:
        return "above"
    if gap_bps < -min_gap_bps:
        return "below"
    return "neutral"


def _monthly_trend_ok(direction, closed, month_start_ms, price=None):
    """[v9 BACKTEST] Macro trend filter: True only if `direction` agrees
    with which side of the Monthly VWAP price is currently on. This is the
    filter that showed a real win-rate improvement on the Diamond signal.
    `closed` = list of closed candles for the SAME timeframe the signal
    fired on (used to compute Monthly VWAP fresh, cheaply, off the same
    data already fetched — no extra API call). `price` defaults to the
    latest closed candle's close if not given."""
    if not closed:
        return True  # fail open — don't block a signal on missing data
    mvwap_series = calculate_monthly_vwap(closed, month_start_ms)
    mvwap_now = mvwap_series[-1]
    px = price if price is not None else closed[-1][4]
    side = _mvwap_side(px, mvwap_now, TREND_FILTER_MIN_GAP_BPS)
    if side not in ("above", "below"):
        return False  # inside the neutral band -> no clear trend -> don't force a trade
    return (side == "above") if direction == "bull" else (side == "below")


def _vwap_sweep_reject(candle, vwap_val, min_gap_bps):
    """Case 3 core logic: does this single candle wick THROUGH the vwap
    line and then CLOSE back on the original side, by at least
    min_gap_bps? candle = (ts, o, h, l, c, v).
    Returns 'bull' (swept below, closed back above -> VWAP held as
    support), 'bear' (swept above, closed back below -> VWAP held as
    resistance), or None."""
    if vwap_val is None or vwap_val == 0:
        return None
    ts, o, h, l, c, v = candle
    gap_bps = (c - vwap_val) / vwap_val * 10000
    if l < vwap_val and c > vwap_val and gap_bps > min_gap_bps:
        return "bull"
    if h > vwap_val and c < vwap_val and gap_bps < -min_gap_bps:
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


# ============================================================
# CASE 2 — EMA13 x Session VWAP cross (confirmed + early)
# Unchanged logic from v7 — this one was already correct.
# [v9 BACKTEST] Optional trend filter available (ENABLE_TREND_FILTER_OTHERS)
# but NOT proven to help this signal — off by default.
# ============================================================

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

    if _is_hunt_candle(data["closed"][i], data["atr"][i]):
        return

    # [v9 BACKTEST] Optional macro trend filter — off by default, see note above.
    if ENABLE_TREND_FILTER_OTHERS:
        if not _monthly_trend_ok(fired_dir, data["closed"][:i + 1], get_month_start_ms(), price=data["closes"][i]):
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
    ohlcv = fetch_ohlcv_cached(symbol, ENTRY_LOW_TF, max(200, ATR_LEN * 4))
    if ohlcv is None or len(ohlcv) < ATR_LEN * 3 + 1:
        return

    i = len(ohlcv) - 1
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

    tr = true_range_series(ohlcv[:i + 1])
    atr_now = wilder_rma(tr, ATR_LEN)[i] if len(tr) > i else None
    if _is_hunt_candle(ohlcv[i], atr_now):
        return

    if ENABLE_TREND_FILTER_OTHERS:
        if not _monthly_trend_ok(live_dir, ohlcv[:i + 1], get_month_start_ms(), price=closes[i]):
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


# ============================================================
# CASE 1 (EMA13 flavor, kept from v7) — EMA13 x Monthly VWAP cross
# ============================================================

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

    if len(valid_idx) < MVWAP_MIN_BARS_SINCE_MONTH_START:
        if closed:
            note_vwap_status(f"MONTHLY|{MONTHLY_VWAP_TIMEFRAME}|{symbol}", closed[-1][0], True)
        return

    i_curr = valid_idx[-1]
    note_vwap_status(f"MONTHLY|{MONTHLY_VWAP_TIMEFRAME}|{symbol}", closed[i_curr][0], False)

    ema_curr, mvwap_curr = ema_mid_series[i_curr], mvwap_series[i_curr]
    side_curr = _mvwap_side(ema_curr, mvwap_curr, MVWAP_MIN_GAP_BPS)

    if side_curr not in ("above", "below"):
        return

    if len(valid_idx) < MVWAP_CROSS_PERSIST_BARS + 1:
        return

    prior_window = valid_idx[-(MVWAP_CROSS_PERSIST_BARS + 1):-1]
    prior_sides = [_mvwap_side(ema_mid_series[idx], mvwap_series[idx], MVWAP_MIN_GAP_BPS) for idx in prior_window]

    if any(s is None for s in prior_sides):
        return
    if len(set(prior_sides)) != 1:
        return
    side_prev = prior_sides[0]

    if side_prev not in ("above", "below") or side_prev == side_curr:
        return

    relation_curr = side_curr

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
    gap_bps_now = (ema_curr - mvwap_curr) / mvwap_curr * 10000 if mvwap_curr else 0
    msg = (
        f"📅 <b>STRONG — Monthly VWAP Cross (EMA13)</b>\n"
        f"<b>{symbol}</b> [{MONTHLY_VWAP_TIMEFRAME}]\n"
        f"{direction}\n"
        f"Price: {price:.6g}\n"
        f"EMA13: {ema_curr:.6g}\n"
        f"Monthly VWAP: {mvwap_curr:.6g}\n"
        f"Gap: {gap_bps_now:+.1f} bps (min required: {MVWAP_MIN_GAP_BPS:.1f})\n"
        f"Prior side confirmed for {MVWAP_CROSS_PERSIST_BARS} bars before flipping"
    )
    send_telegram_message(msg)
    print(msg.replace("\n", " | "))

    last_signal_time[cooldown_key] = now_ms
    save_state()


# ============================================================
# CASE 1 — v8: standalone Monthly VWAP PRICE cross
# (price vs Monthly VWAP directly, independent of EMA13)
# [v9 BACKTEST] Disabled by default — see config note above.
# ============================================================

def check_monthly_vwap_price_cross(symbol):
    """CONFIRMED: close price crosses Monthly VWAP, on a fully closed
    candle. Same noise-gap + persistence + month-start guards as the
    EMA13 version above, applied to price instead of EMA13."""
    if not ENABLE_MVWAP_PRICE_CROSS_SIGNAL:
        return

    ohlcv = fetch_ohlcv_cached(symbol, MONTHLY_VWAP_TIMEFRAME, _bars_for_days(MONTHLY_VWAP_TIMEFRAME, 31) + 20)
    if ohlcv is None or len(ohlcv) < 10:
        return

    closed = ohlcv[:-1]
    closes = [c[4] for c in closed]

    month_start_ms = get_month_start_ms()
    mvwap_series = calculate_monthly_vwap(closed, month_start_ms)

    valid_idx = [i for i, v in enumerate(mvwap_series) if v is not None]
    if len(valid_idx) < MVWAP_MIN_BARS_SINCE_MONTH_START:
        return
    if len(valid_idx) < MVWAP_CROSS_PERSIST_BARS + 1:
        return

    i_curr = valid_idx[-1]
    price_curr, mvwap_curr = closes[i_curr], mvwap_series[i_curr]
    side_curr = _mvwap_side(price_curr, mvwap_curr, MVWAP_MIN_GAP_BPS)
    if side_curr not in ("above", "below"):
        return

    prior_window = valid_idx[-(MVWAP_CROSS_PERSIST_BARS + 1):-1]
    prior_sides = [_mvwap_side(closes[idx], mvwap_series[idx], MVWAP_MIN_GAP_BPS) for idx in prior_window]
    if any(s is None for s in prior_sides) or len(set(prior_sides)) != 1:
        return
    side_prev = prior_sides[0]
    if side_prev not in ("above", "below") or side_prev == side_curr:
        return

    tr = true_range_series(closed[:i_curr + 1])
    atr_now = wilder_rma(tr, ATR_LEN)[i_curr] if len(tr) > i_curr else None
    if _is_hunt_candle(closed[i_curr], atr_now):
        return

    cooldown_key = f"MVWAP_PRICE|{symbol}"
    now_ms = closed[i_curr][0]
    last_ms = last_signal_time.get(cooldown_key)
    if last_ms is not None and (now_ms - last_ms) < MVWAP_PRICE_CROSS_COOLDOWN_MINUTES * 60 * 1000:
        return

    direction = "🟢 Bullish — price crossed ABOVE Monthly VWAP" if side_curr == "above" else "🔴 Bearish — price crossed BELOW Monthly VWAP"
    gap_bps_now = (price_curr - mvwap_curr) / mvwap_curr * 10000 if mvwap_curr else 0
    msg = (
        f"📅 <b>STRONG — Monthly VWAP PRICE Cross</b>\n"
        f"<b>{symbol}</b> [{MONTHLY_VWAP_TIMEFRAME}]\n"
        f"{direction}\n"
        f"Close: {price_curr:.6g}\n"
        f"Monthly VWAP: {mvwap_curr:.6g}\n"
        f"Gap: {gap_bps_now:+.1f} bps (min required: {MVWAP_MIN_GAP_BPS:.1f})\n"
        f"Prior side confirmed for {MVWAP_CROSS_PERSIST_BARS} bars before flipping\n"
        f"(price-based cross — independent of EMA13)"
    )
    send_telegram_message(msg)
    print(msg.replace("\n", " | "))

    last_signal_time[cooldown_key] = now_ms
    save_state()


def check_monthly_vwap_price_cross_early(symbol):
    """EARLY (unconfirmed): live price is currently on the opposite side
    of Monthly VWAP from where it was confirmed to be, while THIS candle
    is still open. Fires the moment the cross happens intrabar."""
    if not ENABLE_EARLY_MVWAP_PRICE_CROSS:
        return

    ohlcv = fetch_ohlcv_cached(symbol, MONTHLY_VWAP_TIMEFRAME, _bars_for_days(MONTHLY_VWAP_TIMEFRAME, 31) + 20)
    if ohlcv is None or len(ohlcv) < 10:
        return

    closes = [c[4] for c in ohlcv]
    month_start_ms = get_month_start_ms()
    mvwap_series = calculate_monthly_vwap(ohlcv, month_start_ms)

    valid_idx = [i for i, v in enumerate(mvwap_series) if v is not None]
    if len(valid_idx) < MVWAP_MIN_BARS_SINCE_MONTH_START + 1:
        return

    i_live = valid_idx[-1]  # still-forming candle
    live_side = _mvwap_side(closes[i_live], mvwap_series[i_live], MVWAP_MIN_GAP_BPS)
    if live_side not in ("above", "below"):
        return

    closed_valid = [idx for idx in valid_idx if idx < i_live]
    if len(closed_valid) < MVWAP_CROSS_PERSIST_BARS:
        return
    prior_window = closed_valid[-MVWAP_CROSS_PERSIST_BARS:]
    prior_sides = [_mvwap_side(closes[idx], mvwap_series[idx], MVWAP_MIN_GAP_BPS) for idx in prior_window]
    if any(s is None for s in prior_sides) or len(set(prior_sides)) != 1:
        return
    side_prev = prior_sides[0]
    if side_prev not in ("above", "below") or side_prev == live_side:
        return

    cooldown_key = f"EARLY_MVWAP_PRICE|{symbol}"
    now_ms = ohlcv[i_live][0]
    last_ms = last_signal_time.get(cooldown_key)
    if last_ms is not None and (now_ms - last_ms) < EARLY_MVWAP_PRICE_CROSS_COOLDOWN_MINUTES * 60 * 1000:
        return

    direction = "🟢 BUY forming" if live_side == "above" else "🔴 SELL forming"
    price_curr, mvwap_curr = closes[i_live], mvwap_series[i_live]
    gap_bps_now = (price_curr - mvwap_curr) / mvwap_curr * 10000 if mvwap_curr else 0
    msg = (
        f"⚡️🕐 <b>EARLY (unconfirmed) — Monthly VWAP PRICE Cross forming</b>\n"
        f"<b>{symbol}</b> [{MONTHLY_VWAP_TIMEFRAME}, candle still open]\n"
        f"{direction} | Live price is {live_side.upper()} Monthly VWAP\n"
        f"Price: {price_curr:.6g}\n"
        f"Monthly VWAP: {mvwap_curr:.6g}\n"
        f"Gap: {gap_bps_now:+.1f} bps (min required: {MVWAP_MIN_GAP_BPS:.1f})\n"
        f"⚠️ Not yet confirmed — wait for candle close before acting."
    )
    send_telegram_message(msg)
    print(msg.replace("\n", " | "))

    last_signal_time[cooldown_key] = now_ms
    save_state()


# ============================================================
# CASE 3 — VWAP-line Rejection/Sweep
# (Session VWAP and Monthly VWAP, each independent, no EMA13 needed)
# [v9 BACKTEST] Optional trend filter available but NOT proven for this
# signal group — off by default (ENABLE_TREND_FILTER_OTHERS).
# ============================================================

def _vwap_type_config(vwap_type):
    """Returns (timeframe, min_gap_bps, cooldown_minutes, label) for the
    given vwap_type ('session' or 'monthly')."""
    if vwap_type == "session":
        return (ENTRY_LOW_TF, SESSION_VWAP_MIN_GAP_BPS, SESSION_VWAP_REJECTION_COOLDOWN_MINUTES, "Session VWAP")
    return (MONTHLY_VWAP_TIMEFRAME, MVWAP_MIN_GAP_BPS, MONTHLY_VWAP_REJECTION_COOLDOWN_MINUTES, "Monthly VWAP")


def _find_sweep_before_reclaim(closed, vwap_series, reclaim_idx, side_now, max_offset_bars):
    """Given that `reclaim_idx` candle just CLOSED confirming `side_now`
    (above/below) by the gap threshold, search backward up to
    max_offset_bars candles (reclaim_idx itself included, offset 0) for a
    candle whose WICK breached to the OPPOSITE side of side_now — i.e.
    the actual liquidity sweep that this candle is now rejecting/reclaiming
    away from. Covers both:
      - offset 0: sweep and reclaim are the SAME candle (old behavior)
      - offset 1..max_offset_bars: sweep happened on an earlier candle and
        the reclaim close came later — the case that was missing before.
    Returns the sweep candle's index, or None if no sweep found in range."""
    window_start = max(0, reclaim_idx - max_offset_bars)
    for s in range(reclaim_idx, window_start - 1, -1):
        vw = vwap_series[s]
        if vw is None:
            continue
        ts, o, h, l, c, v = closed[s]
        if side_now == "above" and l < vw:
            return s
        if side_now == "below" and h > vw:
            return s
    return None


def check_vwap_rejection(symbol, vwap_type):
    """CONFIRMED: on a fully closed candle, price CLOSES back on a given
    side of the VWAP line by at least min_gap_bps, and somewhere in the
    last REJECTION_RECLAIM_MAX_OFFSET_BARS candles (including this one)
    a wick had breached to the opposite side first — i.e. a genuine
    sweep-then-reclaim/reject, whether it happened within one candle or
    played out across a few. vwap_type: 'session' or 'monthly'."""
    enabled = ENABLE_SESSION_VWAP_REJECTION_SIGNAL if vwap_type == "session" else ENABLE_MONTHLY_VWAP_REJECTION_SIGNAL
    if not enabled:
        return

    tf, min_gap_bps, cooldown_minutes, label = _vwap_type_config(vwap_type)

    if vwap_type == "session":
        ohlcv = fetch_ohlcv_cached(symbol, tf, max(200, ATR_LEN * 4))
    else:
        ohlcv = fetch_ohlcv_cached(symbol, tf, _bars_for_days(tf, 31) + 20)
    if ohlcv is None or len(ohlcv) < REJECTION_VOL_LEN + 5:
        return

    closed = ohlcv[:-1]

    if vwap_type == "session":
        vwap_series = calculate_session_vwap(closed, get_session_start_ms())
    else:
        vwap_series = calculate_monthly_vwap(closed, get_month_start_ms())
        valid_idx = [i for i, v in enumerate(vwap_series) if v is not None]
        if len(valid_idx) < MVWAP_MIN_BARS_SINCE_MONTH_START:
            return

    i = len(closed) - 1  # the reclaim/confirmation candle — must be the LATEST closed one
    if i < 1 or vwap_series[i] is None:
        return

    ts, o, h, l, c, v = closed[i]
    side_now = _mvwap_side(c, vwap_series[i], min_gap_bps)
    if side_now not in ("above", "below"):
        return

    sweep_idx = _find_sweep_before_reclaim(closed, vwap_series, i, side_now, REJECTION_RECLAIM_MAX_OFFSET_BARS)
    if sweep_idx is None:
        return

    # Volume confirmation: accept either the sweep candle or the reclaim
    # candle showing above-average volume — a real liquidity grab usually
    # shows up as a volume spike on one of the two, not necessarily both.
    vol_window_start = max(0, sweep_idx - REJECTION_VOL_LEN)
    volumes = [row[5] for row in closed[vol_window_start:sweep_idx]]
    vol_avg = sum(volumes) / len(volumes) if volumes else 0
    sweep_vol = closed[sweep_idx][5]
    reclaim_vol = v
    vol_ok = vol_avg > 0 and (sweep_vol > vol_avg * REJECTION_VOL_MULT or reclaim_vol > vol_avg * REJECTION_VOL_MULT)
    if not vol_ok:
        return

    # [v9 BACKTEST] Optional macro trend filter — off by default, see note above.
    rd_for_trend = "bull" if side_now == "above" else "bear"
    if ENABLE_TREND_FILTER_OTHERS:
        if not _monthly_trend_ok(rd_for_trend, closed, get_month_start_ms(), price=c):
            return

    cooldown_key = f"VWAP_REJECT|{vwap_type}|{symbol}|{side_now}"
    now_ms = closed[i][0]
    last_ms = last_signal_time.get(cooldown_key)
    if last_ms is not None and (now_ms - last_ms) < cooldown_minutes * 60 * 1000:
        return

    gap_bps_now = (c - vwap_series[i]) / vwap_series[i] * 10000 if vwap_series[i] else 0
    same_candle = sweep_idx == i
    direction = (
        f"🟢 Bullish rejection — swept below {label}, closed back above"
        if side_now == "above" else
        f"🔴 Bearish rejection — swept above {label}, closed back below"
    )
    timing_note = (
        "Sweep and reclaim on the same candle"
        if same_candle else
        f"Sweep {i - sweep_idx} candle(s) ago, reclaimed now"
    )
    msg = (
        f"💎 <b>STRONG — {label} Rejection/Sweep</b>\n"
        f"<b>{symbol}</b> [{tf}]\n"
        f"{direction}\n"
        f"Close: {c:.6g}\n"
        f"{label}: {vwap_series[i]:.6g}\n"
        f"Gap at close: {gap_bps_now:+.1f} bps (min required: {min_gap_bps:.1f})\n"
        f"{timing_note}\n"
        f"Volume — sweep: {sweep_vol:.0f}, reclaim: {reclaim_vol:.0f} (avg {vol_avg:.0f})\n"
        f"(standalone — independent of EMA13 and of the Diamond session-range sweep)"
    )
    send_telegram_message(msg)
    print(msg.replace("\n", " | "))

    last_signal_time[cooldown_key] = now_ms
    save_state()


def check_vwap_rejection_early(symbol, vwap_type):
    """EARLY (unconfirmed): the still-forming candle's LIVE close is
    already sitting back on one side of the VWAP line by min_gap_bps,
    and somewhere in the last REJECTION_RECLAIM_MAX_OFFSET_BARS candles
    (this forming one included) a wick breached the opposite side first.
    This can still change before the candle closes — treat as a
    heads-up, not an entry."""
    if not ENABLE_EARLY_VWAP_REJECTION:
        return

    tf, min_gap_bps, _cd, label = _vwap_type_config(vwap_type)

    if vwap_type == "session":
        ohlcv = fetch_ohlcv_cached(symbol, tf, max(200, ATR_LEN * 4))
    else:
        ohlcv = fetch_ohlcv_cached(symbol, tf, _bars_for_days(tf, 31) + 20)
    if ohlcv is None or len(ohlcv) < REJECTION_VOL_LEN + 5:
        return

    if vwap_type == "session":
        vwap_series = calculate_session_vwap(ohlcv, get_session_start_ms())
    else:
        vwap_series = calculate_monthly_vwap(ohlcv, get_month_start_ms())
        valid_idx = [i for i, v in enumerate(vwap_series) if v is not None]
        if len(valid_idx) < MVWAP_MIN_BARS_SINCE_MONTH_START + 1:
            return

    i = len(ohlcv) - 1  # forming candle, live values
    if i < 1 or vwap_series[i] is None:
        return

    ts, o, h, l, c, v = ohlcv[i]
    side_now = _mvwap_side(c, vwap_series[i], min_gap_bps)
    if side_now not in ("above", "below"):
        return

    sweep_idx = _find_sweep_before_reclaim(ohlcv, vwap_series, i, side_now, REJECTION_RECLAIM_MAX_OFFSET_BARS)
    if sweep_idx is None:
        return

    if sweep_idx != i:
        vol_window_start = max(0, sweep_idx - REJECTION_VOL_LEN)
        volumes = [row[5] for row in ohlcv[vol_window_start:sweep_idx]]
        vol_avg = sum(volumes) / len(volumes) if volumes else 0
        sweep_vol = ohlcv[sweep_idx][5]
        vol_ok = vol_avg == 0 or sweep_vol > vol_avg * REJECTION_VOL_MULT
        if not vol_ok:
            return

    rd_for_trend = "bull" if side_now == "above" else "bear"
    if ENABLE_TREND_FILTER_OTHERS:
        if not _monthly_trend_ok(rd_for_trend, ohlcv[:i + 1], get_month_start_ms(), price=c):
            return

    cooldown_key = f"EARLY_VWAP_REJECT|{vwap_type}|{symbol}|{side_now}"
    now_ms = ohlcv[i][0]
    last_ms = last_signal_time.get(cooldown_key)
    if last_ms is not None and (now_ms - last_ms) < EARLY_VWAP_REJECTION_COOLDOWN_MINUTES * 60 * 1000:
        return

    gap_bps_now = (c - vwap_series[i]) / vwap_series[i] * 10000 if vwap_series[i] else 0
    same_candle = sweep_idx == i
    direction = (
        f"🟢 BUY forming — sweeping below {label}, currently trading back above"
        if side_now == "above" else
        f"🔴 SELL forming — sweeping above {label}, currently trading back below"
    )
    timing_note = (
        "Sweep is happening on this same forming candle"
        if same_candle else
        f"Sweep {i - sweep_idx} candle(s) ago, reclaiming live now"
    )
    msg = (
        f"⚡️🕐 <b>EARLY (unconfirmed) — {label} Rejection/Sweep forming</b>\n"
        f"<b>{symbol}</b> [{tf}, candle still open]\n"
        f"{direction}\n"
        f"Live price: {c:.6g}\n"
        f"{label}: {vwap_series[i]:.6g}\n"
        f"Gap: {gap_bps_now:+.1f} bps (min required: {min_gap_bps:.1f})\n"
        f"{timing_note}\n"
        f"⚠️ Wick/close could still change before candle closes — confirm on close."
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
    """Diamond signal — sweeps session RANGE highs/lows (Asia/London/NY),
    NOT a VWAP line.
    [v9 BACKTEST] This is the ONE signal where the macro trend filter
    (only take sweeps in the direction of the Monthly VWAP trend) showed a
    real, non-overfit win-rate improvement (~37% -> ~53% at 2R). Filter is
    ON by default here (ENABLE_TREND_FILTER_DIAMOND)."""
    ohlcv = fetch_ohlcv_cached(symbol, timeframe, 300)
    if ohlcv is None or len(ohlcv) < DIAMOND_VOL_LEN + 5:
        return

    closed = ohlcv[:-1]
    last = closed[-1]
    ts, o, h, l, c, v = last
    candle_dt = datetime.fromtimestamp(ts / 1000, tz=CAIRO_TZ)
    hour = candle_dt.hour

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

    # [v9 BACKTEST] Macro trend filter — proven for this signal, ON by default.
    if ENABLE_TREND_FILTER_DIAMOND:
        if not _monthly_trend_ok(sweep_dir, closed, get_month_start_ms(), price=c):
            return

    cooldown_key = f"DIAMOND|{timeframe}|{symbol}|{sweep_dir}"
    now_ms = ts
    last_ms = last_signal_time.get(cooldown_key)
    if last_ms is not None and (now_ms - last_ms) < DIAMOND_COOLDOWN_MINUTES * 60 * 1000:
        return

    direction = "🔻 Bearish sweep (swept HIGH, closed back below)" if high_sweep else "🔺 Bullish sweep (swept LOW, closed back above)"
    trend_note = " | Trend-aligned (Monthly VWAP)" if ENABLE_TREND_FILTER_DIAMOND else ""
    msg = (
        f"💎 <b>STRONG — DIAMOND Liquidity Sweep</b>\n"
        f"<b>{symbol}</b> [{timeframe}]\n"
        f"{direction}{trend_note}\n"
        f"Context: {session_label}\n"
        f"Price: {c:.6g}\n"
        f"Volume: {v:.0f} (avg {vol_avg:.0f}, x{v / vol_avg:.2f})"
    )
    send_telegram_message(msg)
    print(msg.replace("\n", " | "))

    last_signal_time[cooldown_key] = now_ms
    save_state()


def check_monthly_vwap_sweep_reclaim(symbol):
    """Combo signal (kept from v7): Monthly VWAP sweep+reclaim THAT ALSO
    requires an EMA13 x Session VWAP cross as extra confirmation. This is
    a valid *stronger* combined signal on top of the standalone
    check_vwap_rejection(symbol, 'monthly') above, not a replacement for
    it."""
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

    if len(valid_idx) < MVWAP_MIN_BARS_SINCE_MONTH_START:
        note_vwap_status(f"MONTHLY|{MONTHLY_VWAP_TIMEFRAME}|{symbol}", closed[valid_idx[-1]][0], True)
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

        candle = closed[sidx]
        mvwap = mvwap_series[sidx]

        sweep_dir = _vwap_sweep_reject(candle, mvwap, MVWAP_MIN_GAP_BPS)
        if sweep_dir is None or sweep_dir != cross_dir_now:
            continue

        ts, o, h, l, c, v = candle
        volumes = [row[5] for row in closed[max(0, sidx - MVWAP_VOL_LEN): sidx]]
        vol_avg = sum(volumes) / len(volumes) if volumes else 0
        volume_ok = vol_avg > 0 and v > vol_avg * MVWAP_VOL_MULT
        if not volume_ok:
            continue

        gap_bps = (c - mvwap) / mvwap * 10000 if mvwap else 0
        matched_sweep = {
            "dir": sweep_dir, "ts": ts, "c": c, "mvwap": mvwap,
            "v": v, "vol_avg": vol_avg, "gap_bps": gap_bps,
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
        f"💎 <b>STRONG — DIAMOND Monthly VWAP Reclaim (combo, EMA13-confirmed)</b>\n"
        f"<b>{symbol}</b> [{MONTHLY_VWAP_TIMEFRAME}+{MVWAP_RECLAIM_ENTRY_TF}]\n"
        f"{direction}\n"
        f"Sweep price: {matched_sweep['c']:.6g}\n"
        f"Monthly VWAP: {matched_sweep['mvwap']:.6g}\n"
        f"Gap at reclaim: {matched_sweep['gap_bps']:+.1f} bps (min required: {MVWAP_MIN_GAP_BPS:.1f})\n"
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

    print("Starting EMA Readiness + VWAP Entry Monitor (MEXC) — v9 (backtest-tuned, Cairo KZ)...")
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
                # --- Diamond (session-range sweep, trend-filtered by default) ---
                if ENABLE_DIAMOND_SIGNAL:
                    try:
                        check_liquidity_sweep(symbol, DIAMOND_TIMEFRAME)
                    except Exception as e:
                        print(f"[Diamond Check Error] {symbol}: {e}")

                # --- Combo: Monthly VWAP sweep+reclaim + EMA13 confirm (unchanged) ---
                if ENABLE_MVWAP_RECLAIM_SIGNAL:
                    try:
                        check_monthly_vwap_sweep_reclaim(symbol)
                    except Exception as e:
                        print(f"[MVWAP Reclaim Check Error] {symbol}: {e}")

                # --- Case 1a: EMA13 x Monthly VWAP cross (unchanged) ---
                if ENABLE_MONTHLY_VWAP_SIGNAL:
                    try:
                        check_monthly_vwap_cross(symbol)
                    except Exception as e:
                        print(f"[Monthly VWAP Check Error] {symbol}: {e}")

                # --- Case 1b: standalone price x Monthly VWAP cross (disabled by default, v9) ---
                if ENABLE_MVWAP_PRICE_CROSS_SIGNAL:
                    try:
                        check_monthly_vwap_price_cross(symbol)
                    except Exception as e:
                        print(f"[MVWAP Price Cross Error] {symbol}: {e}")

                if ENABLE_EARLY_MVWAP_PRICE_CROSS:
                    try:
                        check_monthly_vwap_price_cross_early(symbol)
                    except Exception as e:
                        print(f"[MVWAP Price Cross Early Error] {symbol}: {e}")

                # --- Case 3: standalone VWAP-line rejection/sweep (gap raised, v9) ---
                if ENABLE_SESSION_VWAP_REJECTION_SIGNAL:
                    try:
                        check_vwap_rejection(symbol, "session")
                    except Exception as e:
                        print(f"[Session VWAP Rejection Error] {symbol}: {e}")

                if ENABLE_MONTHLY_VWAP_REJECTION_SIGNAL:
                    try:
                        check_vwap_rejection(symbol, "monthly")
                    except Exception as e:
                        print(f"[Monthly VWAP Rejection Error] {symbol}: {e}")

                if ENABLE_EARLY_VWAP_REJECTION:
                    try:
                        check_vwap_rejection_early(symbol, "session")
                    except Exception as e:
                        print(f"[Session VWAP Rejection Early Error] {symbol}: {e}")
                    try:
                        check_vwap_rejection_early(symbol, "monthly")
                    except Exception as e:
                        print(f"[Monthly VWAP Rejection Early Error] {symbol}: {e}")

                # --- Case 2: EMA13 x Session VWAP, early + confirmed (unchanged) ---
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
                active = [
                    "STRONG: Diamond/Sweep (15m Asia/London hunt, trend-filtered)" if ENABLE_DIAMOND_SIGNAL else None,
                    "STRONG: Diamond/MVWAP Reclaim combo (EMA13-confirmed)" if ENABLE_MVWAP_RECLAIM_SIGNAL else None,
                    "STRONG: Monthly VWAP Cross (EMA13)" if ENABLE_MONTHLY_VWAP_SIGNAL else None,
                    "STRONG: Monthly VWAP PRICE Cross" if ENABLE_MVWAP_PRICE_CROSS_SIGNAL else None,
                    "EARLY: Monthly VWAP PRICE Cross forming" if ENABLE_EARLY_MVWAP_PRICE_CROSS else None,
                    "STRONG: Session VWAP Rejection/Sweep (25bps min)" if ENABLE_SESSION_VWAP_REJECTION_SIGNAL else None,
                    "STRONG: Monthly VWAP Rejection/Sweep" if ENABLE_MONTHLY_VWAP_REJECTION_SIGNAL else None,
                    "EARLY: VWAP Rejection/Sweep forming" if ENABLE_EARLY_VWAP_REJECTION else None,
                    "MEDIUM: Session VWAP Entry (EMA13 x Session VWAP)",
                    "EARLY: Session VWAP Entry forming" if ENABLE_EARLY_ENTRY_SIGNAL else None,
                ]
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
