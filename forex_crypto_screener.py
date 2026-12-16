# forex_crypto_screener.py - FOREX + CRYPTO + COMMODITY SWING SCREENER
# Separate from screener.py (Indian F&O stocks + Nifty).
#
# Calvin's swing strategies, checked every 30 minutes.
# Default alert mode is BOS + retest ONLY (Calvin's main strategy while
# building consistency); pass --all-setups to alert on every strategy:
#   1. Break of structure (BOS) + retest
#   2. Trend pullback (to EMA / support-resistance, with a trigger)
#   3. Break of pattern (range / flag / triangle-style consolidation break)
#   4. Sudden news shock (abnormal 1H move; alert to wait for the retest,
#      never chase the spike - headlines checked where Yahoo provides them)
#
# Timeframes: daily trend (EMA50), 4H structure, 1H trigger.
# Score out of 100, minimum 60, top 2 per asset class.
# Data: OKX public candles for crypto and gold/silver, Yahoo Finance for
# forex and other commodities. No account or API key needed.
# Entry / SL / TP output from Calvin's rules. Research tool, not advice.
#
# Usage:
#   python forex_crypto_screener.py --dry-run --verbose
#   python forex_crypto_screener.py --assets=forex
#   python forex_crypto_screener.py --fx-symbols=GBPUSD=X,EURUSD=X
import datetime
import json
import logging
import os
import sys
import warnings

import numpy as np
import pandas as pd
import requests
import yfinance as yf

warnings.filterwarnings("ignore")
logging.getLogger("yfinance").setLevel(logging.CRITICAL)

TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")
DRY_RUN = "--dry-run" in sys.argv
VERBOSE = "--verbose" in sys.argv
FORCE = "--force" in sys.argv
MIN_SCORE = 60

FOREX_LIST = [
    "EURUSD=X","GBPUSD=X","USDJPY=X","USDCHF=X","AUDUSD=X","USDCAD=X","NZDUSD=X",
    "EURGBP=X","EURJPY=X","EURCHF=X","EURAUD=X","EURCAD=X","EURNZD=X",
    "GBPJPY=X","GBPCHF=X","GBPAUD=X","GBPCAD=X","GBPNZD=X",
    "AUDJPY=X","AUDCHF=X","AUDCAD=X","AUDNZD=X",
    "CADJPY=X","CADCHF=X","NZDJPY=X","NZDCHF=X","CHFJPY=X",
    "USDINR=X","USDSGD=X","USDHKD=X","USDMXN=X","USDZAR=X","USDTRY=X",
    "USDPLN=X","USDSEK=X","USDNOK=X","USDDKK=X",
]
CRYPTO_LIST = [
    "BTC-USD","ETH-USD","SOL-USD","XRP-USD","ADA-USD","DOGE-USD","BNB-USD",
    "TRX-USD","LINK-USD","AVAX-USD","DOT-USD","LTC-USD","BCH-USD","NEAR-USD",
    "UNI-USD","APT-USD","ARB-USD","OP-USD","INJ-USD","SUI-USD","PEPE-USD",
    "SHIB-USD","ATOM-USD","FIL-USD","ICP-USD","ETC-USD","XLM-USD","HBAR-USD",
    "VET-USD","MKR-USD",
]
COMMODITY_LIST = [
    "GC=F", "SI=F", "CL=F", "BZ=F", "NG=F", "HG=F", "PL=F", "PA=F",
    "ZC=F", "ZS=F", "ZW=F", "KC=F", "SB=F", "CC=F",
]
COMMODITY_NAMES = {
    "GC=F": "Gold", "SI=F": "Silver", "CL=F": "WTI Crude Oil",
    "BZ=F": "Brent Crude Oil", "NG=F": "Natural Gas", "HG=F": "Copper",
    "PL=F": "Platinum", "PA=F": "Palladium", "ZC=F": "Corn",
    "ZS=F": "Soybean", "ZW=F": "Wheat", "KC=F": "Coffee",
    "SB=F": "Sugar", "CC=F": "Cocoa",
}
ASSETS = {"forex", "crypto", "commodity"}
BOS_ONLY = "--all-setups" not in sys.argv


def send_telegram(msg):
    print(msg)
    if DRY_RUN or not TOKEN or not CHAT_ID:
        return
    try:
        requests.post(f"https://api.telegram.org/bot{TOKEN}/sendMessage",
                      data={"chat_id": CHAT_ID, "text": msg}, timeout=10)
    except Exception:
        pass


def safe_dl(t, p, i):
    try:
        df = yf.download(t, period=p, interval=i, progress=False,
                         auto_adjust=True, threads=False)
        if df is None or df.empty:
            return pd.DataFrame()
        if isinstance(df.columns, pd.MultiIndex):
            df.columns = df.columns.get_level_values(0)
        return df
    except Exception:
        return pd.DataFrame()



def okx_candles(inst_id, bar, limit=300):
    """OKX public candles (no key). Returns OHLCV DataFrame or empty."""
    try:
        r = requests.get("https://www.okx.com/api/v5/market/candles",
                         params={"instId": inst_id, "bar": bar, "limit": limit},
                         timeout=10)
        data = r.json().get("data", [])
        if not data:
            return pd.DataFrame()
        df = pd.DataFrame(data, columns=["ts", "Open", "High", "Low", "Close",
                                         "Volume", "volCcy", "volCcyQuote", "confirm"])
        df["ts"] = pd.to_datetime(df["ts"].astype(float), unit="ms", utc=True)
        return (df.set_index("ts").sort_index()
                [["Open", "High", "Low", "Close", "Volume"]].astype(float))
    except Exception:
        return pd.DataFrame()

def get_market_data(ticker, label):
    """(daily, 4h, 1h, source). OKX for crypto/gold/silver, Yahoo otherwise."""
    okx_id = None
    if label == "Crypto" and ticker.endswith("-USD"):
        okx_id = ticker.replace("-USD", "-USDT")
    elif ticker == "GC=F":
        okx_id = "XAU-USDT-SWAP"
    elif ticker == "SI=F":
        okx_id = "XAG-USDT-SWAP"
    if okx_id:
        daily = okx_candles(okx_id, "1D", 100)
        h4 = okx_candles(okx_id, "4H", 300)
        h1 = okx_candles(okx_id, "1H", 300)
        if not daily.empty and not h4.empty and not h1.empty:
            return daily, h4, h1, "OKX public"
    return (safe_dl(ticker, "3mo", "1d"), safe_dl(ticker, "60d", "4h"),
            safe_dl(ticker, "14d", "1h"), "Yahoo Finance")

def fmt(x):
    if abs(x) >= 100:
        return f"{x:.2f}"
    if abs(x) >= 1:
        return f"{x:.4f}"
    return f"{x:.6f}"


def atr_of(df, n=14):
    tr = np.maximum(df["High"] - df["Low"],
                    np.maximum(abs(df["High"] - df["Close"].shift(1)),
                               abs(df["Low"] - df["Close"].shift(1))))
    return float(tr.rolling(n).mean().iloc[-1])


def swing_points(df, left=2, right=2):
    """Fractal swing highs/lows: list of (index_position, price)."""
    highs, lows = [], []
    h, l = df["High"].values, df["Low"].values
    for i in range(left, len(df) - right):
        if h[i] == max(h[i - left:i + right + 1]):
            highs.append((i, float(h[i])))
        if l[i] == min(l[i - left:i + right + 1]):
            lows.append((i, float(l[i])))
    return highs, lows


def rsi(close, n=14):
    delta = close.diff()
    gain = delta.clip(lower=0).rolling(n).mean()
    loss = (-delta.clip(upper=0)).rolling(n).mean()
    rs = gain / loss.replace(0, np.nan)
    return float((100 - 100 / (1 + rs)).iloc[-1])


def recent_headline(ticker):
    try:
        news = yf.Ticker(ticker).news or []
        for item in news[:3]:
            content = item.get("content", item)
            title = content.get("title") or item.get("title")
            if title:
                return title[:120]
    except Exception:
        pass
    return None


def evaluate(ticker, label):
    """Return the best-scoring setup dict for this instrument, or None."""
    daily, h4, h1, _source = get_market_data(ticker, label)
    if daily.empty or h4.empty or h1.empty or len(daily) < 55 or len(h4) < 60:
        return None
    curr = float(h1["Close"].iloc[-1])
    atr_d = atr_of(daily)
    atr_4h = atr_of(h4)
    if not atr_d or atr_d != atr_d or not atr_4h:
        return None
    ema50 = daily["Close"].ewm(span=50, adjust=False).mean()
    trend_up = curr > float(ema50.iloc[-1]) and float(ema50.iloc[-1]) > float(ema50.iloc[-6])
    trend_down = curr < float(ema50.iloc[-1]) and float(ema50.iloc[-1]) < float(ema50.iloc[-6])
    trend = "up" if trend_up else "down" if trend_down else "flat"
    rsi_4h = rsi(h4["Close"])
    highs, lows = swing_points(h4)
    setups = []

    def add(kind, direction, score, invalidation, note):
        entry = curr
        risk = abs(entry - invalidation)
        if risk <= 0 or risk > 1.5 * atr_d:
            return
        sign = 1 if direction == "BUY" else -1
        setups.append({
            "name": COMMODITY_NAMES.get(
                ticker, ticker.replace("=X", "").replace("-USD", "/USD")),
            "label": label, "kind": kind, "direction": direction,
            "score": int(min(score, 100)), "entry": entry, "sl": invalidation,
            "tps": [entry + sign * risk * m for m in (1.5, 2.5, 4)],
            "note": note, "trend": trend, "rsi": rsi_4h,
        })

    # 1) Break of structure + retest (4H swing level)
    for direction, points, sign in (("BUY", highs, 1), ("SELL", lows, -1)):
        if trend != ("up" if direction == "BUY" else "down"):
            continue
        # Most recent swing level that price has broken in the last 8 4H bars
        for pos, level in reversed(points[-8:]):
            broke = any(sign * (float(c) - level) > 0 for c in h4["Close"].iloc[-8:])
            if not broke or sign * (curr - level) <= 0:
                continue
            # Retest: price came back within 0.3 ATR(4H) of the level recently
            recent = h4.iloc[-4:]
            touched = (float(recent["Low"].min()) <= level + 0.3 * atr_4h if direction == "BUY"
                       else float(recent["High"].max()) >= level - 0.3 * atr_4h)
            extended = abs(curr - level) / atr_4h
            if touched and extended <= 1.0:
                score = 70 + (15 if extended <= 0.5 else 5)
                if direction == "BUY":
                    score += 10 if 45 <= rsi_4h <= 68 else -10 if rsi_4h > 72 else 0
                else:
                    score += 10 if 32 <= rsi_4h <= 55 else -10 if rsi_4h < 28 else 0
                add("BOS + retest", direction, score,
                    level - sign * 0.35 * atr_4h,
                    f"4H structure broke {fmt(level)}, retested and holding")
                break

    # 2) Trend pullback to 4H EMA20 / swing support-resistance + 1H trigger
    ema20_4h = float(h4["Close"].ewm(span=20, adjust=False).mean().iloc[-1])
    last_h1, prev_h1 = h1.iloc[-1], h1.iloc[-2]
    bullish_trigger = float(last_h1["Close"]) > float(prev_h1["High"])
    bearish_trigger = float(last_h1["Close"]) < float(prev_h1["Low"])
    near_ema = abs(curr - ema20_4h) <= 0.6 * atr_4h
    if trend_up and near_ema and bullish_trigger and rsi_4h < 68:
        swing_low = lows[-1][1] if lows else curr - atr_d
        add("Pullback", "BUY", 78, min(swing_low, ema20_4h - 0.35 * atr_4h),
            f"uptrend pullback to 4H EMA20 {fmt(ema20_4h)}, 1H trigger up")
    if trend_down and near_ema and bearish_trigger and rsi_4h > 32:
        swing_high = highs[-1][1] if highs else curr + atr_d
        add("Pullback", "SELL", 78, max(swing_high, ema20_4h + 0.35 * atr_4h),
            f"downtrend pullback to 4H EMA20 {fmt(ema20_4h)}, 1H trigger down")

    # 3) Break of pattern: 20-bar 4H consolidation range break
    window = h4.iloc[-22:-2]
    range_high, range_low = float(window["High"].max()), float(window["Low"].min())
    width_atr = (range_high - range_low) / atr_4h
    last4 = h4.iloc[-1]
    body = abs(float(last4["Close"] - last4["Open"]))
    if width_atr <= 6:
        if curr > range_high and trend_up and body >= 0.4 * atr_4h:
            add("Pattern break", "BUY", 74, range_high - 0.35 * atr_4h,
                f"20-bar 4H range broke up through {fmt(range_high)}")
        if curr < range_low and trend_down and body >= 0.4 * atr_4h:
            add("Pattern break", "SELL", 74, range_low + 0.35 * atr_4h,
                f"20-bar 4H range broke down through {fmt(range_low)}")

    # 4) Sudden news shock: abnormal 1H move. Alert only - plan the retest.
    h1_ranges = (h1["High"] - h1["Low"]).astype(float)
    last_range = float(h1_ranges.iloc[-1])
    avg_range = float(h1_ranges.iloc[-49:-1].mean()) if len(h1_ranges) > 50 else 0
    if avg_range and last_range >= 2.2 * avg_range and last_range >= 0.45 * atr_d:
        direction = "BUY" if float(last_h1["Close"]) > float(last_h1["Open"]) else "SELL"
        sign = 1 if direction == "BUY" else -1
        headline = recent_headline(ticker)
        note = (f"sudden {last_range / avg_range:.1f}x normal 1H move - "
                "do not chase, wait for retest")
        if headline:
            note += f"; headline: {headline}"
        # Entry is the retest of the shock candle midpoint, not the spike.
        mid = float((last_h1["High"] + last_h1["Low"]) / 2)
        risk = abs(mid - float(last_h1["Low"] if direction == "BUY" else last_h1["High"]))
        if risk > 0:
            setups.append({
                "name": COMMODITY_NAMES.get(
                    ticker, ticker.replace("=X", "").replace("-USD", "/USD")),
                "label": label, "kind": "Sudden news shock (wait for retest)",
                "direction": direction, "score": 65, "entry": mid,
                "sl": mid - sign * risk,
                "tps": [mid + sign * risk * m for m in (1.5, 2.5, 4)],
                "note": note, "trend": trend, "rsi": rsi_4h,
            })

    if BOS_ONLY:
        setups = [s for s in setups if s["kind"] == "BOS + retest"]
    setups = [s for s in setups if s["score"] >= MIN_SCORE]
    if not setups:
        if VERBOSE:
            print(f"  {label} {ticker}: no setup (trend {trend}, RSI4H {rsi_4h:.0f})")
        return None
    return max(setups, key=lambda s: s["score"])


def scan_asset_class(tickers, label, top_n=2):
    picks = []
    for t in tickers:
        try:
            pick = evaluate(t, label)
        except Exception as exc:
            if VERBOSE:
                print(f"  {label} {t}: error {exc}")
            pick = None
        if pick:
            picks.append(pick)
    return sorted(picks, key=lambda x: x["score"], reverse=True)[:top_n]


def line(p):
    return (f"{p['name']} ({p['label']}) - {p['kind']} - {p['direction']} - "
            f"{'A+' if p['score'] >= 85 else 'A'} {p['score']}/100\n"
            f"{p['note']} | daily trend {p['trend']}, RSI4H {p['rsi']:.0f}\n"
            f"ENTRY: {fmt(p['entry'])}\nSL: {fmt(p['sl'])}\n"
            f"TP1: {fmt(p['tps'][0])}\nTP2: {fmt(p['tps'][1])}\nTP3: {fmt(p['tps'][2])}")


def forex_market_open(now_utc):
    """Forex trades Sun ~22:00 UTC to Fri ~22:00 UTC. Crypto is 24/7."""
    wd, hour = now_utc.weekday(), now_utc.hour
    if wd == 5:
        return False
    if wd == 6:
        return hour >= 22
    if wd == 4:
        return hour < 22
    return True


def main():
    assets = {"forex", "crypto", "commodity"}
    forex, crypto, commodity = list(FOREX_LIST), list(CRYPTO_LIST), list(COMMODITY_LIST)
    for a in sys.argv:
        if a.startswith("--assets="):
            assets = {x.strip().lower() for x in a.split("=", 1)[1].split(",") if x.strip()}
        elif a.startswith("--fx-symbols="):
            forex = [x.strip().upper() for x in a.split("=", 1)[1].split(",") if x.strip()]
        elif a.startswith("--crypto-symbols="):
            crypto = [x.strip().upper() for x in a.split("=", 1)[1].split(",") if x.strip()]
        elif a.startswith("--commodity-symbols="):
            commodity = [x.strip().upper() for x in a.split("=", 1)[1].split(",") if x.strip()]

    now_utc = datetime.datetime.now(datetime.timezone.utc)
    print(f"Forex/crypto/commodity swing scan {now_utc:%Y-%m-%d %H:%M} UTC"
          f" | {'BOS+retest only' if BOS_ONLY else 'all setups'}")
    if not forex_market_open(now_utc) and not FORCE:
        print("Forex/commodity markets closed (weekend) - crypto still scans.")
        assets.discard("forex")
        assets.discard("commodity")

    # Dedupe repeat alerts across 30-minute runs.
    state_file = os.environ.get("ALERT_STATE_FILE", "fx_alerted.json")
    today = str(now_utc.date())
    try:
        state = json.load(open(state_file))
        if state.get("date") != today:
            state = {"date": today, "keys": {}}
    except Exception:
        state = {"date": today, "keys": {}}

    picks = []
    if "forex" in assets:
        print(f"Scanning {len(forex)} forex instruments...")
        picks += scan_asset_class(forex, "Forex")
    if "crypto" in assets:
        print(f"Scanning {len(crypto)} crypto pairs...")
        picks += scan_asset_class(crypto, "Crypto")
    if "commodity" in assets:
        print(f"Scanning {len(commodity)} commodities...")
        picks += scan_asset_class(commodity, "Commodity")

    fresh = []
    for p in picks:
        key = f"{p['name']}|{p['kind']}|{p['direction']}|{fmt(p['entry'])}"
        if key in state["keys"]:
            if VERBOSE:
                print(f"  already alerted today: {key}")
            continue
        state["keys"][key] = p["score"]
        fresh.append(p)
    try:
        json.dump(state, open(state_file, "w"))
    except Exception:
        pass

    if not fresh:
        send_telegram("NO SWING SETUP\n"
                      + ("No BOS + retest setup " if BOS_ONLY else
                         "No BOS+retest, pullback, pattern break or news shock ")
                      + f"scored {MIN_SCORE}/100 or more. Don't force trade.")
        return
    for p in fresh:
        send_telegram(line(p))


if __name__ == "__main__":
    main()
