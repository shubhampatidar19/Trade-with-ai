#!/usr/bin/env python3
# -*- coding: utf-8 -*-
#
# Binance 5m USDT Breakout Scanner v4 — Enhanced Edition
# -------------------------------------------------------
# Based on scanner_v4 with additional high-performance filters:
#   A) Min Candle Body %      >= 2.0%
#   B) Min Pre-12h Change %   >= 7.5%
#   C) Min Pre-12h Range %    >= 10.0%
#   D) Min Breakout Gap %     >= 1.6%
#
# Live-scan counters track:
#   - Total scans performed since start
#   - Scans this session
#   - Scans per minute / hour
#   - Signals found / total and per coin
#
# Pydroid-friendly: pure python, requests only, no API key.
# Concurrency: 25 workers, 20-second scan loop, alerts sorted by 24h vol.

import requests
import time
import sys
import concurrent.futures
from datetime import datetime, timezone, timedelta

# =====================================================================
# Config
# =====================================================================
BINANCE_BASE = "https://data-api.binance.vision"   # use api.binance.com if not blocked
INTERVAL          = "5m"                            # 5-minute timeframe
HISTORY_LEN       = 45                              # previous 5m candles for breakout/vol
VOL24H_CANDLES    = 288                             # 288 x 5m = 24h trailing window
LIMIT             = VOL24H_CANDLES + 3              # buffer
SCAN_INTERVAL_SEC = 20
MAX_WORKERS       = 25

# Core breakout thresholds (5m-tuned)
VOLUME_MULTIPLIER = 3.0                             # qv > 3x 45-candle avg
USE_SECOND_LAST_CANDLE = True

# Filter #1: breakout candle's USDT (quote) volume
USE_QUOTE_VOL_FILTER  = True
MIN_QUOTE_VOL_USDT    = 180_000
MAX_QUOTE_VOL_USDT    = 2_500_000

# Filter #2: trailing 24h USDT volume EXCLUDING the breakout candle
USE_VOL24H_FILTER     = True
MIN_VOL24H_USDT       = 250_000
MAX_VOL24H_USDT       = 20_000_000

# ----- ENHANCED FILTERS (from backtest validation) -----
# These are applied after the core v4 filters to drastically improve hit rate.
# Backtested over 30 days: 692 signals -> 188 (68.6% hit >5% rally)
ENABLE_ENHANCED_FILTERS = True
MIN_CANDLE_BODY_PCT     = 2.0       # Filter A: breakout candle body >= 2%
MIN_PRE_12H_CHANGE_PCT  = 7.5       # Filter B: pre-12h price change >= 7.5%
MIN_PRE_12H_RANGE_PCT   = 10.0      # Filter C: pre-12h volatility range >= 10%
MIN_BREAKOUT_GAP_PCT    = 1.6       # Filter D: breakout gap above prior high >= 1.6%
PRE_12H_CANDLES         = 144       # 144 x 5m = 12 hours

# Filter #3: 4h Break of Structure (BOS)
USE_4H_BOS_FILTER     = True
H4_BOS_LOOKBACK_PRIOR  = 20
H4_BOS_LOOKBACK_RECENT = 5

# Filter #4: 4h Bullish Fair Value Gap (FVG)
USE_4H_FVG_FILTER     = True
H4_FVG_LOOKBACK       = 15

H4_KLINE_LIMIT        = max(
    H4_BOS_LOOKBACK_PRIOR + H4_BOS_LOOKBACK_RECENT,
    H4_FVG_LOOKBACK,
) + 2

# Leveraged token exclusion
EXCLUDE_LEVERAGED_TOKENS = True
EXCLUDE_SUFFIXES         = ("UP", "DOWN", "BULL", "BEAR")

# Telegram
TELEGRAM_BOT_TOKEN = "8724694416:AAGyKznYHEiNKarCiUcNwxD7aHIXWF_bn-0"
TELEGRAM_CHAT_ID   = "8856994941"

IST_TZ = timezone(timedelta(hours=5, minutes=30))

# =====================================================================
# Scan Counters (live tracking)
# =====================================================================
class ScanCounters:
    """Tracks live scan statistics."""
    def __init__(self):
        self.total_scans = 0            # Total scan cycles performed
        self.total_candles_checked = 0  # Total candles evaluated across all symbols
        self.total_signals_found = 0    # Total signals ever found
        self.symbol_signals = {}        # Per-symbol signal count: {symbol: count}
        self.start_time = time.time()
        self.scan_times = []            # Track last 100 scan durations

    def record_scan(self, symbols_checked, signals_found):
        """Call once per scan cycle."""
        self.total_scans += 1
        self.total_candles_checked += symbols_checked
        self.total_signals_found += signals_found

    def record_signal(self, symbol):
        """Call for each signal generated."""
        self.symbol_signals[symbol] = self.symbol_signals.get(symbol, 0) + 1

    def record_scan_duration(self, seconds):
        """Record how long the scan cycle took."""
        self.scan_times.append(seconds)
        if len(self.scan_times) > 100:
            self.scan_times.pop(0)

    @property
    def uptime_seconds(self):
        return time.time() - self.start_time

    @property
    def scans_per_hour(self):
        uptime_h = self.uptime_seconds / 3600.0
        return self.total_scans / uptime_h if uptime_h > 0 else 0

    @property
    def avg_scan_time(self):
        return sum(self.scan_times) / len(self.scan_times) if self.scan_times else 0

    def stats_string(self):
        """Return a formatted stats banner for console output."""
        uptime = self.uptime_seconds
        uptime_str = f"{int(uptime//3600)}h {int((uptime%3600)//60)}m {int(uptime%60)}s"
        top_coins = sorted(self.symbol_signals.items(), key=lambda x: x[1], reverse=True)[:10]
        top_str = " | ".join(f"{s}:{c}" for s, c in top_coins) if top_coins else "none yet"
        return (
            f"\n{'='*72}\n"
            f"📊 SCAN STATS  |  Uptime: {uptime_str}  |  "
            f"Scans: {self.total_scans} ({self.scans_per_hour:.1f}/hr)\n"
            f"   Candles checked: {self.total_candles_checked:,}  |  "
            f"Signals found: {self.total_signals_found}\n"
            f"   Avg scan: {self.avg_scan_time*1000:.0f}ms  |  "
            f"Top coins: {top_str}\n"
            f"{'='*72}"
        )


# =====================================================================
# HTTP session
# =====================================================================
session = requests.Session()
session.headers.update({"User-Agent": "Binance-5m-Scanner-Enhanced/1.0"})
try:
    adapter = requests.adapters.HTTPAdapter(
        pool_connections=MAX_WORKERS,
        pool_maxsize=MAX_WORKERS,
        max_retries=2,
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
except Exception:
    pass


# =====================================================================
# Helpers
# =====================================================================
counters = ScanCounters()


def to_ist_str(ts_ms):
    dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).astimezone(IST_TZ)
    return dt.strftime("%Y-%m-%d %H:%M:%S IST")


def get_usdt_spot_symbols():
    url = f"{BINANCE_BASE}/api/v3/exchangeInfo"
    try:
        r = session.get(url, timeout=20)
        r.raise_for_status()
        data = r.json()
    except Exception as e:
        print(f"Failed to fetch exchangeInfo: {e}")
        return []

    symbols = []
    for s in data.get("symbols", []):
        try:
            if s.get("status") != "TRADING":              continue
            if s.get("quoteAsset") != "USDT":             continue
            perms   = s.get("permissions") or []
            is_spot = ("SPOT" in perms) if perms else bool(s.get("isSpotTradingAllowed", False))
            if not is_spot:                                continue
            base = s.get("baseAsset", "")
            sym  = s.get("symbol", "")
            if not sym:                                    continue
            if EXCLUDE_LEVERAGED_TOKENS and base and base.endswith(EXCLUDE_SUFFIXES):
                continue
            symbols.append(sym)
        except Exception:
            continue
    return sorted(set(symbols))


def get_klines(symbol, interval=INTERVAL, limit=LIMIT):
    url = f"{BINANCE_BASE}/api/v3/klines"
    params = {"symbol": symbol, "interval": interval, "limit": limit}
    r = session.get(url, params=params, timeout=12)
    r.raise_for_status()
    return r.json()


def _h4_bos(highs_closed):
    """4h BOS: any of last RECENT 4h highs > max of prior PRIOR 4h highs."""
    need = H4_BOS_LOOKBACK_PRIOR + H4_BOS_LOOKBACK_RECENT
    if len(highs_closed) < need:
        return False
    prior  = highs_closed[-need:-H4_BOS_LOOKBACK_RECENT]
    recent = highs_closed[-H4_BOS_LOOKBACK_RECENT:]
    if not prior or not recent:
        return False
    return any(h > max(prior) for h in recent)


def _h4_bull_fvg(kl_closed):
    """Bullish Fair Value Gap on 4h."""
    if len(kl_closed) < 3:
        return False
    window = kl_closed[-min(H4_FVG_LOOKBACK, len(kl_closed)):]
    for i in range(1, len(window) - 1):
        h_prev = float(window[i-1][2])
        l_next = float(window[i+1][3])
        if h_prev < l_next:
            return True
    return False


def has_4h_confirmation(symbol):
    """Returns (bos_ok, fvg_ok, both_ok). Single 4h-klines fetch shared."""
    try:
        kl = get_klines(symbol, interval="4h", limit=H4_KLINE_LIMIT)
    except Exception as e:
        print(f"[{symbol}] 4h klines error: {e}")
        return (False, False, False)
    if not isinstance(kl, list) or len(kl) < 3:
        return (False, False, False)
    closed = kl[:-1]
    highs_closed = [float(x[2]) for x in closed]
    bos_ok = _h4_bos(highs_closed)
    fvg_ok = _h4_bull_fvg(closed)
    return (bos_ok, fvg_ok, bos_ok and fvg_ok)


def compute_pre_12h_metrics(klines, idx):
    """
    Compute pre-12h (144 candles) metrics for enhanced filters.
    Returns (change_pct, range_pct).
    """
    pre_start = max(0, idx - PRE_12H_CANDLES)
    pre_candles = klines[pre_start:idx]
    if len(pre_candles) < 2:
        return (0.0, 0.0)

    try:
        pre_open = float(pre_candles[0][1])
        pre_close = float(pre_candles[-1][4])
        pre_high = max(float(pc[2]) for pc in pre_candles)
        pre_low = min(float(pc[3]) for pc in pre_candles)

        change_pct = (pre_close / pre_open - 1) * 100.0 if pre_open > 0 else 0.0
        range_pct = (pre_high / pre_low - 1) * 100.0 if pre_low > 0 else 0.0
        return (change_pct, range_pct)
    except Exception:
        return (0.0, 0.0)


def analyze_symbol(symbol, klines_cache=None):
    """
    Analyze a single symbol.
    If klines_cache is provided, use it to avoid repeated fetches (for backtest).
    In live mode, always fetches fresh.
    """
    if klines_cache:
        kl = klines_cache
    else:
        try:
            kl = get_klines(symbol)
        except Exception as e:
            print(f"[{symbol}] klines error: {e}")
            return None

    need = HISTORY_LEN + 2
    if not isinstance(kl, list) or len(kl) < need:
        return None

    cand_idx = (len(kl) - 2) if USE_SECOND_LAST_CANDLE else (len(kl) - 1)
    cand     = kl[cand_idx]
    prev     = kl[max(0, cand_idx - HISTORY_LEN): cand_idx]
    prev_24h = kl[max(0, cand_idx - VOL24H_CANDLES): cand_idx]

    try:
        o = float(cand[1]); h = float(cand[2]); l = float(cand[3]); c = float(cand[4])
        qv = float(cand[7])
        is_bull = c > o

        prev_highs = [float(x[2]) for x in prev]
        prev_qv    = [float(x[7]) for x in prev]
        vol_avg = sum(prev_qv) / len(prev_qv) if prev_qv else 0.0

        breakout_ok = (h > max(prev_highs)) if prev_highs else False
        volume_ok   = (qv > VOLUME_MULTIPLIER * vol_avg) if vol_avg > 0 else False

        # Filter #1: breakout-candle USDT vol range
        qv_range_ok = True
        if USE_QUOTE_VOL_FILTER:
            qv_range_ok = (MIN_QUOTE_VOL_USDT <= qv <= MAX_QUOTE_VOL_USDT)

        # Filter #2: trailing 24h USDT vol excluding breakout
        vol_24h_excl = sum(float(x[7]) for x in prev_24h) if prev_24h else 0.0
        v24_range_ok = True
        if USE_VOL24H_FILTER:
            v24_range_ok = (MIN_VOL24H_USDT <= vol_24h_excl <= MAX_VOL24H_USDT)

        # Cheap checks first
        if not (is_bull and breakout_ok and volume_ok and qv_range_ok and v24_range_ok):
            return None

        # Compute additional metrics needed for enhanced filters
        body_pct = (c - o) / o * 100.0 if o > 0 else 0.0
        breakout_gap_pct = (h - max(prev_highs)) / max(prev_highs) * 100.0 if max(prev_highs) > 0 else 0.0

        # Pre-12h metrics (require the full klines list to be available)
        # In live mode we only fetched LIMIT candles, not the full 144+ for pre-12h
        # So we'll need to compute this differently for live vs backtest
        # For live, we'll fetch separate 12h data
        pre_change_pct = 0.0
        pre_range_pct = 0.0

        if ENABLE_ENHANCED_FILTERS and klines_cache:
            # We have full klines, compute pre-12h
            pre_change_pct, pre_range_pct = compute_pre_12h_metrics(klines_cache, cand_idx)
        elif ENABLE_ENHANCED_FILTERS:
            # Live mode: fetch extra 12h of 5m data
            try:
                pre_kl = get_klines(symbol, limit=PRE_12H_CANDLES + 5)
                # Build a synthetic index: the last candle is the latest (may be live)
                # We want the history before the breakout candle
                # Simple approach: use the fetched pre-cl as the 12h window ending at breakout
                if isinstance(pre_kl, list) and len(pre_kl) >= PRE_12H_CANDLES:
                    # The breakout time is cand[0]; use candles that close before it
                    brk_time = cand[0]
                    # Filter candles that close before breakout
                    hist_candles = [k for k in pre_kl if k[6] < brk_time]
                    if len(hist_candles) >= 2:
                        hist_candles = hist_candles[-min(PRE_12H_CANDLES, len(hist_candles)):]
                        p_open = float(hist_candles[0][1])
                        p_close = float(hist_candles[-1][4])
                        p_high = max(float(k[2]) for k in hist_candles)
                        p_low = min(float(k[3]) for k in hist_candles)
                        pre_change_pct = (p_close / p_open - 1) * 100.0 if p_open > 0 else 0.0
                        pre_range_pct = (p_high / p_low - 1) * 100.0 if p_low > 0 else 0.0
            except Exception:
                pass

        # ----- ENHANCED FILTERS CHECK -----
        if ENABLE_ENHANCED_FILTERS:
            # Filter A: Minimum candle body %
            if body_pct < MIN_CANDLE_BODY_PCT:
                return None

            # Filter B: Minimum pre-12h change %
            if pre_change_pct < MIN_PRE_12H_CHANGE_PCT:
                return None

            # Filter C: Minimum pre-12h range %
            if pre_range_pct < MIN_PRE_12H_RANGE_PCT:
                return None

            # Filter D: Minimum breakout gap %
            if breakout_gap_pct < MIN_BREAKOUT_GAP_PCT:
                return None

        # Filters #3 & #4: 4h BOS + 4h FVG (single shared fetch)
        if USE_4H_BOS_FILTER or USE_4H_FVG_FILTER:
            bos_ok, fvg_ok, _ = has_4h_confirmation(symbol)
            if USE_4H_BOS_FILTER and not bos_ok:
                return None
            if USE_4H_FVG_FILTER and not fvg_ok:
                return None
        else:
            bos_ok = fvg_ok = False

        return {
            "symbol": symbol,
            "open": o, "high": h, "low": l, "close": c,
            "quote_vol": qv, "vol_avg": vol_avg,
            "open_time":  int(cand[0]),
            "close_time": int(cand[6]),
            "prev_high_max": max(prev_highs) if prev_highs else None,
            "vol_24h_excl_breakout": vol_24h_excl,
            "vol_24h_candles_used":  len(prev_24h),
            "h4_bos_confirmed":      bos_ok,
            "h4_fvg_confirmed":      fvg_ok,
            # Enhanced filter metrics
            "candle_body_pct":       round(body_pct, 2),
            "breakout_gap_pct":      round(breakout_gap_pct, 2),
            "pre_12h_change_pct":    round(pre_change_pct, 2),
            "pre_12h_range_pct":     round(pre_range_pct, 2),
        }
    except Exception as e:
        print(f"[{symbol}] parse/analyze error: {e}")
        return None


def send_telegram_alert(sig):
    token   = TELEGRAM_BOT_TOKEN
    chat_id = TELEGRAM_CHAT_ID
    if (not token or "PUT_YOUR_BOT_TOKEN_HERE" in token
            or not chat_id or "PUT_YOUR_CHAT_ID_HERE" in chat_id):
        print("Telegram not configured. Skipping send.")
        return

    url     = f"https://api.telegram.org/bot{token}/sendMessage"
    symbol  = sig["symbol"]
    body_pct = ((sig["close"] - sig["open"]) / sig["open"] * 100.0) if sig["open"] else 0.0
    vol_mult = (sig["quote_vol"] / sig["vol_avg"]) if sig["vol_avg"] else 0.0
    vol_24h  = sig.get("vol_24h_excl_breakout", 0.0)
    v24_n    = sig.get("vol_24h_candles_used", 0)
    gap_pct  = sig.get("breakout_gap_pct", 0.0)
    pre_chg  = sig.get("pre_12h_change_pct", 0.0)
    pre_rng  = sig.get("pre_12h_range_pct", 0.0)
    body_str = sig.get("candle_body_pct", 0.0)
    # TradingView 5m chart link
    tv_url   = f"https://www.tradingview.com/chart/?symbol=BINANCE:{symbol}&interval=5"

    enhanced_tag = " 🔥" if ENABLE_ENHANCED_FILTERS else ""
    msg = (
        f"🎯 5m Breakout Signal{enhanced_tag}\n"
        f"Symbol: {symbol}\n"
        f"Candle: {to_ist_str(sig['open_time'])} → {to_ist_str(sig['close_time'])}\n"
        f"Breakout above prev {HISTORY_LEN} highs: {sig['high']} > {sig['prev_high_max']}\n"
        f"O/H/L/C: {sig['open']} / {sig['high']} / {sig['low']} / {sig['close']} ({body_pct:.2f}%)\n"
        f"Breakout USDT Vol: ${sig['quote_vol']:,.0f} (~{vol_mult:.2f}x {HISTORY_LEN}-c avg) "
        f"[range ${MIN_QUOTE_VOL_USDT:,.0f}-${MAX_QUOTE_VOL_USDT:,.0f}]\n"
        f"24h USDT Vol (excl. breakout): ${vol_24h:,.0f} "
        f"[{v24_n} x 5m candles, range ${MIN_VOL24H_USDT:,.0f}-${MAX_VOL24H_USDT:,.0f}]\n"
        f"4h BOS: {'YES ✓' if sig.get('h4_bos_confirmed') else 'no'}   "
        f"4h FVG: {'YES ✓' if sig.get('h4_fvg_confirmed') else 'no'}\n"
    )

    if ENABLE_ENHANCED_FILTERS:
        msg += (
            f"📊 Enhanced: Body={body_str}% | Gap={gap_pct:.2f}% | "
            f"PreΔ={pre_chg:+.2f}% | PreRange={pre_rng:.2f}%\n"
        )

    msg += f"Link: {tv_url}"

    try:
        r = session.post(url, data={
            "chat_id": chat_id,
            "text":    msg,
            "disable_web_page_preview": True,
        }, timeout=12)
        if r.status_code != 200 or not r.json().get("ok", False):
            print("Telegram send failed:", r.text)
    except Exception as e:
        print("Telegram error:", e)


def main():
    global counters

    print("=" * 72)
    print("🎯 5m USDT Breakout Scanner v4 — Enhanced Edition")
    print("=" * 72)
    print(f"Timeframe                      : {INTERVAL}  (prev-{HISTORY_LEN} highs, "
          f">{VOLUME_MULTIPLIER:.0f}x {HISTORY_LEN}-c avg vol)")
    print(f"Breakout-candle USDT vol range : ${MIN_QUOTE_VOL_USDT:,} - ${MAX_QUOTE_VOL_USDT:,}")
    print(f"24h USDT vol (excl. breakout)  : ${MIN_VOL24H_USDT:,} - ${MAX_VOL24H_USDT:,}")
    print(f"4h BOS filter                  : {'ON' if USE_4H_BOS_FILTER else 'OFF'}  "
          f"(last {H4_BOS_LOOKBACK_RECENT} of 4h must break high of prior {H4_BOS_LOOKBACK_PRIOR})")
    print(f"4h FVG filter                  : {'ON' if USE_4H_FVG_FILTER else 'OFF'}  "
          f"(bullish FVG in last {H4_FVG_LOOKBACK} 4h candles)")

    if ENABLE_ENHANCED_FILTERS:
        print(f"\n🔥 ENHANCED FILTERS ACTIVE:")
        print(f"   A) Min Candle Body %      : >= {MIN_CANDLE_BODY_PCT}%")
        print(f"   B) Min Pre-12h Change %   : >= {MIN_PRE_12H_CHANGE_PCT}%")
        print(f"   C) Min Pre-12h Range %    : >= {MIN_PRE_12H_RANGE_PCT}%")
        print(f"   D) Min Breakout Gap %     : >= {MIN_BREAKOUT_GAP_PCT}%")
        print(f"   (Backtest: 68.6% hit rate for >5% rally)")

    print(f"\nConcurrency: {MAX_WORKERS} workers | Scan interval: {SCAN_INTERVAL_SEC}s")
    print("=" * 72)

    print("Fetching USDT spot symbols from Binance...")
    symbols = get_usdt_spot_symbols()
    if not symbols:
        print("No symbols found. Exiting.")
        sys.exit(1)
    print(f"Loaded {len(symbols)} symbols.\n")

    last_alerted_open_time = {}
    stats_interval = 10  # Print stats every N scans

    try:
        while True:
            t0 = time.time()
            alerts = []
            symbols_checked = 0

            with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
                fut_map = {ex.submit(analyze_symbol, s): s for s in symbols}
                for fut in concurrent.futures.as_completed(fut_map):
                    symbols_checked += 1
                    try:
                        sig = fut.result()
                    except Exception as e:
                        print(f"[{fut_map[fut]}] worker error: {e}")
                        continue
                    if not sig:
                        continue
                    if last_alerted_open_time.get(sig["symbol"]) == sig["open_time"]:
                        continue
                    alerts.append(sig)

            # Sort by trailing 24h USDT vol (excluding breakout), highest first
            alerts.sort(key=lambda s: s.get("vol_24h_excl_breakout", 0.0), reverse=True)

            # Record scan
            counters.record_scan(symbols_checked, len(alerts))
            for sig in alerts:
                counters.record_signal(sig["symbol"])

            if alerts:
                print(f"\n--- {len(alerts)} signal(s) @ {to_ist_str(int(time.time()*1000))} ---")
                for i, sig in enumerate(alerts, 1):
                    v24 = sig.get("vol_24h_excl_breakout", 0.0)
                    body = sig.get("candle_body_pct", 0.0)
                    gap = sig.get("breakout_gap_pct", 0.0)
                    pre = sig.get("pre_12h_change_pct", 0.0)
                    print(f"  #{i:>2}  {sig['symbol']:<14}  "
                          f"24h=${v24:>14,.0f}  "
                          f"body={body:>5.2f}%  "
                          f"gap={gap:>5.2f}%  "
                          f"preΔ={pre:>+6.2f}%  "
                          f"@ {to_ist_str(sig['close_time'])}")

            # Print periodic stats
            if counters.total_scans % stats_interval == 0 and counters.total_scans > 0:
                print(counters.stats_string())

            for sig in alerts:
                send_telegram_alert(sig)
                last_alerted_open_time[sig["symbol"]] = sig["open_time"]
                print(f"📨 Alert sent: {sig['symbol']} @ {to_ist_str(sig['close_time'])}")

            elapsed = time.time() - t0
            counters.record_scan_duration(elapsed)
            remaining = max(0, SCAN_INTERVAL_SEC - elapsed)
            if remaining > 0:
                time.sleep(remaining)

            # Print compact scan status
            sys.stdout.write(f"\r🔄 Scan #{counters.total_scans} | "
                             f"{symbols_checked} symbols | "
                             f"{len(alerts)} signals | "
                             f"{counters.avg_scan_time*1000:.0f}ms avg | "
                             f"Uptime: {int(counters.uptime_seconds//3600)}h "
                             f"{int((counters.uptime_seconds%3600)//60)}m")
            sys.stdout.flush()

    except KeyboardInterrupt:
        print("\n\n" + "=" * 72)
        print("🛑 SCANNER STOPPED — Final Statistics")
        print("=" * 72)
        print(counters.stats_string())
        print(f"\nTotal runtime: {counters.uptime_seconds:.0f}s")
        print(f"Total scan cycles: {counters.total_scans}")
        print(f"Total candles checked: {counters.total_candles_checked:,}")
        print(f"Total signals generated: {counters.total_signals_found}")
        print(f"Unique coins alerted: {len(counters.symbol_signals)}")
        print("\nPer-coin breakdown:")
        for sym, cnt in sorted(counters.symbol_signals.items(), key=lambda x: x[1], reverse=True):
            print(f"  {sym:<14} : {cnt} signals")
        print("\nStopped by user.")


if __name__ == "__main__":
    main()
