# forex_crypto_screener.py - FOREX + CRYPTO ONLY
# Separate from screener.py (Indian F&O stocks + Nifty): different market,
# different rules. No NSE open interest, no stock fundamentals, no VWAP
# session logic - forex/crypto trade ~24h and forex has no central volume.
#
# Rules: daily EMA50 trend + previous-day high/low breakout held on hourly
# closes (BUY and SELL) + not extended past the level + room to the
# 20-day high/low + volume expansion where real volume exists.
# Score out of 80, minimum 60, top 2 per asset class.
# Entry / SL / TP output from Calvin's rules. Research tool, not advice.
#
# Usage:
#   python forex_crypto_screener.py --dry-run --verbose
#   python forex_crypto_screener.py --assets=forex
#   python forex_crypto_screener.py --assets=crypto
#   python forex_crypto_screener.py --fx-symbols=GBPUSD=X,EURUSD=X
#   python forex_crypto_screener.py --crypto-symbols=BTC-USD,ETH-USD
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


FOREX_LIST = [
    "EURUSD=X","GBPUSD=X","USDJPY=X","USDCHF=X","AUDUSD=X","USDCAD=X","NZDUSD=X",
    "EURGBP=X","EURJPY=X","EURCHF=X","EURAUD=X","EURCAD=X","EURNZD=X",
    "GBPJPY=X","GBPCHF=X","GBPAUD=X","GBPCAD=X","GBPNZD=X",
    "AUDJPY=X","AUDCHF=X","AUDCAD=X","AUDNZD=X",
    "CADJPY=X","CADCHF=X","NZDJPY=X","NZDCHF=X","CHFJPY=X",
    "USDINR=X","USDSGD=X","USDHKD=X","USDMXN=X","USDZAR=X","USDTRY=X",
    "USDPLN=X","USDSEK=X","USDNOK=X","USDDKK=X","GC=F","SI=F"  # gold / silver futures (spot tickers return no Yahoo data),
]
CRYPTO_LIST = [
    "BTC-USD","ETH-USD","SOL-USD","XRP-USD","ADA-USD","DOGE-USD","BNB-USD",
    "TRX-USD","LINK-USD","AVAX-USD","DOT-USD","LTC-USD","BCH-USD","NEAR-USD",
    "UNI-USD","APT-USD","ARB-USD","OP-USD","INJ-USD","SUI-USD","PEPE-USD",
    "SHIB-USD","ATOM-USD","FIL-USD","ICP-USD","ETC-USD","XLM-USD","HBAR-USD",
    "VET-USD","MKR-USD",
]
ASSETS = {"stocks", "forex", "crypto"}
FX_MIN_SCORE = 60

def _fmt_price(x):
    if abs(x) >= 100: return f"{x:.2f}"
    if abs(x) >= 1: return f"{x:.4f}"
    return f"{x:.6f}"

def scan_breakout(ticker, label):
    """Trend-aligned PDH/PDL breakout for forex/crypto. Returns pick or None."""
    dd = safe_dl(ticker, "3mo", "1d")
    mm = safe_dl(ticker, "5d", "1h")
    if dd.empty or mm.empty or len(dd) < 55:
        return None
    prev, today = dd.iloc[-2], dd.iloc[-1]
    pdh, pdl = float(prev["High"]), float(prev["Low"])
    curr = float(today["Close"])
    dd = dd.copy()
    dd["TR"] = np.maximum(dd["High"] - dd["Low"],
        np.maximum(abs(dd["High"] - dd["Close"].shift(1)),
                   abs(dd["Low"] - dd["Close"].shift(1))))
    atr = float(dd["TR"].rolling(14).mean().iloc[-1])
    if not atr or atr != atr:
        return None
    ema50 = dd["Close"].ewm(span=50, adjust=False).mean()
    trend_up = curr > float(ema50.iloc[-1]) and float(ema50.iloc[-1]) > float(ema50.iloc[-6])
    trend_down = curr < float(ema50.iloc[-1]) and float(ema50.iloc[-1]) < float(ema50.iloc[-6])
    last2 = [float(c) for c in mm["Close"].iloc[-2:]]

    direction = None
    if curr > pdh and all(c > pdh for c in last2) and trend_up:
        direction, level = "BUY", pdh
    elif curr < pdl and all(c < pdl for c in last2) and trend_down:
        direction, level = "SELL", pdl
    else:
        if VERBOSE: print(f"  {label} {ticker}: no trend-aligned breakout")
        return None

    extended_atr = abs(curr - level) / atr
    if extended_atr > 0.75:
        if VERBOSE: print(f"  {label} {ticker}: extended {extended_atr:.2f} ATR past level")
        return None

    score = 20  # breakout held on hourly closes
    score += 20  # daily EMA50 trend aligned
    # Volume expansion where real volume exists (crypto yes, forex mostly no)
    vol_ratio = None
    try:
        vols = mm["Volume"].astype(float)
        if vols.iloc[:-4].mean() > 0 and vols.iloc[-4:].mean() > 0:
            vol_ratio = float(vols.iloc[-4:].mean() / vols.iloc[:-4].mean())
    except Exception:
        pass
    if vol_ratio is None:
        score += 7  # unknown volume: neutral, not invented
    elif vol_ratio >= 1.5:
        score += 15
    elif vol_ratio >= 1.2:
        score += 10
    elif vol_ratio >= 1.0:
        score += 5
    score += 15 if extended_atr <= 0.35 else 8
    if direction == "BUY":
        room = (float(dd["High"].iloc[-21:-1].max()) - curr) / atr
    else:
        room = (curr - float(dd["Low"].iloc[-21:-1].min())) / atr
    score += 10 if room > 1.0 else (5 if room > 0.5 else 0)

    if score < FX_MIN_SCORE:
        if VERBOSE: print(f"  near miss {label} {ticker}: {score}/80")
        return None
    entry = curr
    if direction == "BUY":
        sl = min(level - 0.1 * atr, entry - 0.5 * atr)
        risk = entry - sl
        tps = [entry + risk * m for m in (1.5, 2.5, 4)]
    else:
        sl = max(level + 0.1 * atr, entry + 0.5 * atr)
        risk = sl - entry
        tps = [entry - risk * m for m in (1.5, 2.5, 4)]
    if risk <= 0 or risk > 1.5 * atr:
        return None
    name = {"GC=F": "XAUUSD (gold)", "SI=F": "XAGUSD (silver)"}.get(ticker, ticker.replace("=X", "").replace("-USD", "/USD"))
    return {"name": name, "label": label, "direction": direction,
            "score": score, "vol": vol_ratio, "entry": entry, "sl": sl,
            "tps": tps}

def scan_asset_class(tickers, label, top_n=2):
    picks = []
    for t in tickers:
        try:
            pick = scan_breakout(t, label)
        except Exception:
            pick = None
        if pick:
            picks.append(pick)
    return sorted(picks, key=lambda x: x["score"], reverse=True)[:top_n]

def fx_crypto_line(p):
    vol = "n/a" if p["vol"] is None else f"{p['vol']:.2f}x"
    return (f"{p['name']} ({p['label']}) - {p['direction']} - "
            f"{'A+' if p['score'] >= 75 else 'A'} {p['score']}/80\n"
            f"Hourly volume {vol}\nENTRY: {_fmt_price(p['entry'])}\n"
            f"SL: {_fmt_price(p['sl'])}\nTP1: {_fmt_price(p['tps'][0])}\n"
            f"TP2: {_fmt_price(p['tps'][1])}\nTP3: {_fmt_price(p['tps'][2])}")


def main():
    assets = {"forex", "crypto"}
    forex, crypto = list(FOREX_LIST), list(CRYPTO_LIST)
    for a in sys.argv:
        if a.startswith("--assets="):
            assets = {x.strip().lower() for x in a.split("=", 1)[1].split(",") if x.strip()}
        elif a.startswith("--fx-symbols="):
            forex = [x.strip().upper() for x in a.split("=", 1)[1].split(",") if x.strip()]
        elif a.startswith("--crypto-symbols="):
            crypto = [x.strip().upper() for x in a.split("=", 1)[1].split(",") if x.strip()]
    picks = []
    if "forex" in assets:
        print(f"Scanning {len(forex)} forex instruments...")
        picks += scan_asset_class(forex, "Forex")
    if "crypto" in assets:
        print(f"Scanning {len(crypto)} crypto pairs...")
        picks += scan_asset_class(crypto, "Crypto")
    if not picks:
        send_telegram("NO FOREX/CRYPTO TRADE\n"
                      f"No setup scored {FX_MIN_SCORE}/80 or more. Don't force trade.")
        return
    for p in picks:
        send_telegram(fx_crypto_line(p))


if __name__ == "__main__":
    main()
