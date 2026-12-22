#!/usr/bin/env python3
"""Dhan Indian F&O intraday scan for GitHub Actions. Read-only, no orders.

Auth: generates a fresh Dhan access token each run from GitHub Secrets
DHAN_CLIENT_ID + DHAN_PIN + DHAN_TOTP_SECRET (RFC 6238 TOTP), so Calvin
never pastes a 24h token daily and needs no computer. Secrets/token are
never printed, logged or written to the result file.

WARNING: generating a token here invalidates the token connected inside
Muse. Once this runs, the GitHub results feed is the primary Dhan source
and Kai reads it in chat; the Muse Dhan connector becomes fallback only
after Calvin reconnects a fresh token there.

Scan (simplified core of Calvin's screener.py, stdlib only):
CE = PDH breakout + retest above VWAP, buyers in control;
PE = PDL breakdown + retest below VWAP, sellers in control.
Volume pace above last-1-week average, Nifty regime block, gap rules,
extension cap, ATR stop check, candidate score >= 65. best_setup only
for A+ paper gate: score >=70/75 + backtest-shadow tagged (BT-SHADOW-MOM
first, then BT-SHADOW-A) + volume >=1.5x + risk >=0.5% + beyond 5-day
chain + room >=1.5R to nearest option wall/20-day shelf + not extended
>1.2% beyond PDH/PDL without a retest + exact live Dhan premium bid/ask
(spread <=10%) within caps. Telegram ✅ URGENT additionally requires
news_checked (this scan cannot check news, so Telegram urgent is
suppressed and the candidate stays in the feed for Kai's news check in
chat -- PFC 2026-12-22 false A+ fix). Untagged/failed candidates stay
silent in the feed picks list, never Telegram. Observe shortlist
09:15-09:45 IST (no entry), entry window 09:45-11:30 IST.
Sector strength confluence (shadow tag/score, no hard block): sector
index day change vs Nifty, constituent-median fallback, breadth.
Top pick gets Dhan option-chain ATM premium/SL/TP estimate, lot size,
premium outlay and risk vs caps (premium <= Rs25,000, risk <= Rs3,000).

Delay fix (5-minute fast trigger): the workflow cron fires every 5 min
09:15-11:30 IST; this script decides full vs fast by minute + cache age.
Full scan (all F&O, ~2 min) at 09:15/09:30 then every 15 min; it caches
a shortlist state file (symbols, instrument info, daily bars/levels,
prior picks, option expiry, fundamentals). The 5-min runs between full
scans re-check ONLY those cached symbols with fresh intraday candles +
quote + 20-level depth + option chain for the top picks (exact live
premium), same evaluate() rules, so a retest trigger is caught within
~5 min instead of up to 15. Fast runs never widen the universe; a name
that was not near PDH/PDL at the last full scan waits for the next one.
No token is generated outside the scan windows in either mode.

Option-chain accumulation early warning (OC-ACCUM-SHADOW, shadow only):
stage-1 price/volume/location/sector prefilter over all F&O, stage-2 Dhan
chain snapshots for top candidates (reusing pick chains; chain rate limit
1/3s makes all-218 chains impossible in 5 min), OI/volume/premium/PCR/wall
change vs prior snapshots stored in the Actions-cache state. First snapshot
is baseline-only (score capped). Never best_setup/Telegram/live; promotion
only via option_accumulation.promotion_gate on fresh paper journal.

Unified strategy bundle (Calvin 2026-12-22): ONE scan checks separate
strategies together -- PDH/PDL break+retest, momentum shallow pullback,
BOS, trendline break, cup-and-handle approx, volume break, triangle/
compression, weekly compression break, ORB, VWAP reclaim/rejection,
gap continuation/fade, heavy buying/selling proxy, option accumulation
+ strike chain flow, sector, Nifty regime. Feed 'bundle' segregates
candidates with strategy tags, confluence count, probability score
(confluence score, NOT win %), reward tier + money line when premium
known, news_flow NOT_CHECKED (Kai checks news in chat). Only main
system A+ gates can alert; other strategies shadow/watch until paper
proof.

Writes sanitized dhan_scan_result.json (no secrets/account/token) for
the workflow to publish to the dhan-results branch. Telegram urgent
alert optional. Research tool, not advice; Calvin controls execution.
"""
import argparse
import base64
import csv
import datetime
import hashlib
import hmac
import json
import os
import socket
import ssl
import struct
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from zoneinfo import ZoneInfo

import option_accumulation as oa
import overnight_buildup as ob

IST = ZoneInfo("Asia/Kolkata")
DUBAI = ZoneInfo("Asia/Dubai")
AUTH_URL = "https://auth.dhan.co/app/generateAccessToken"
BASE = "https://api.dhan.co/v2"
MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master-detailed.csv"
MASTER_CSV = os.environ.get("DHAN_MASTER_CSV", "dhan_scrip_master_detailed.csv")
RESULT_FILE = os.environ.get("RESULT_FILE", "dhan_scan_result.json")
ALERTED_FILE = os.environ.get("ALERTED_FILE", "dhan_alerted.json")
STATE_FILE = os.environ.get("STATE_FILE", "dhan_state.json")
CACHE_MAX_SYMBOLS = 20   # shortlist+picks carried into fast runs
FULL_CACHE_AGE_MIN = 13  # cache older than this -> full scan, not fast
ALIASES = {"PIDILIT": "PIDILITIND", "ICICIPRULI": "ICICILIFE",
           "LTIM": "LTM"}  # legacy input names; FO_LIST uses current
HOLIDAYS = {"2026-12-25", "2027-01-01", "2027-01-26"}
MIN_SCORE = 65
PREMIUM_CAP = 25000
RISK_CAP = 3000

FO_LIST = ["360ONE","ABB","ABCAPITAL","ACUTAAS","ADANIENSOL","ADANIENT","ADANIGREEN","ADANIPORTS","ADANIPOWER","ALKEM","AMBER","AMBUJACEM","ANANDRATHI","ANGELONE","APARINDS","APLAPOLLO","APOLLOHOSP","ASHOKLEY","ASIANPAINT","ASTRAL","ATHERENERG","AUBANK","AUROPHARMA","AXISBANK","BAJAJ-AUTO","BAJAJFINSV","BAJFINANCE","BANDHANBNK","BANKBARODA","BANKINDIA","BDL","BEL","BHARATFORG","BHARTIARTL","BHEL","BIOCON","BLUESTARCO","BOSCHLTD","BPCL","BRITANNIA","BSE","CAMS","CANBK","CDSL","CGPOWER","CHOLAFIN","CIPLA","COALINDIA","COCHINSHIP","COFORGE","COLPAL","CONCOR","COROMANDEL","CROMPTON","CUB","CUMMINSIND","DABUR","DATAPATTNS","DELHIVERY","DIVISLAB","DIXON","DLF","DMART","DRREDDY","EICHERMOT","ENRIN","ETERNAL","FEDERALBNK","FORCEMOT","FORTIS","GAIL","GLENMARK","GMRAIRPORT","GODFRYPHLP","GODREJCP","GODREJPROP","GRASIM","GVT&D","HAL","HAVELLS","HCLTECH","HDFCAMC","HDFCBANK","HDFCLIFE","HEROMOTOCO","HINDALCO","HINDPETRO","HINDUNILVR","HINDZINC","HYUNDAI","ICICIBANK","ICICIGI","ICICILIFE","IDEA","IDFCFIRSTB","INDHOTEL","INDIANB","INDIGO","INDUSINDBK","INDUSTOWER","INFY","INOXWIND","IOC","IRFC","ITC","JINDALSTEL","JIOFIN","JSWENERGY","JSWSTEEL","JUBLFOOD","KALYANKJIL","KARURVYSYA","KAYNES","KEI","KFINTECH","KOTAKBANK","KPITTECH","LAURUSLABS","LICHSGFIN","LICI","LODHA","LT","LTF","LTM","LUPIN","M&M","MAHABANK","MANAPPURAM","MANKIND","MARICO","MARUTI","MAXHEALTH","MAZDOCK","MCX","MFSL","MOTHERSON","MOTILALOFS","MPHASIS","MUTHOOTFIN","NAM-INDIA","NATIONALUM","NAUKRI","NAVINFLUOR","NBCC","NESTLEIND","NHPC","NMDC","NTPC","NYKAA","OBEROIRLTY","OFSS","OIL","ONGC","PAGEIND","PATANJALI","PAYTM","PERSISTENT","PETRONET","PFC","PGEL","PHOENIXLTD","PIDILITIND","PIIND","PNB","PNBHOUSING","POLICYBZR","POLYCAB","POWERGRID","POWERINDIA","PREMIERENE","PRESTIGE","RADICO","RBLBANK","RECLTD","RELIANCE","RVNL","SAGILITY","SAIL","SBICARD","SBILIFE","SBIN","SHREECEM","SHRIRAMFIN","SIEMENS","SOLARINDS","SONACOMS","SRF","SUNPHARMA","SUPREMEIND","SUZLON","SWIGGY","SYRMA","TATACONSUM","TATAELXSI","TATAPOWER","TATASTEEL","TCS","TECHM","TIINDIA","TITAN","TMPV","TORNTPHARM","TRENT","TVSMOTOR","UJJIVANSFB","ULTRACEMCO","UNIONBANK","UNITDSPR","UNOMINDA","UPL","VBL","VEDL","VMM","VOLTAS","WAAREEENER","WIPRO","YESBANK","ZYDUSLIFE"]

# Sector strength confluence (Calvin 2026-12-20, shadow only): stock +
# sector + Nifty aligned. Sector day change from Dhan sector index
# (daily prev close + live quote) where an index exists, else median
# day change of F&O constituents in the sector. Score/tag only --
# NO hard block and NO main-score change until paper journal proves it.
SECTOR_GROUPS = {
    "BANK": "AUBANK AXISBANK BANDHANBNK BANKBARODA BANKINDIA CANBK CUB FEDERALBNK HDFCBANK ICICIBANK IDFCFIRSTB INDIANB INDUSINDBK KARURVYSYA KOTAKBANK MAHABANK PNB RBLBANK SBIN UJJIVANSFB UNIONBANK YESBANK",
    "FINANCE": "360ONE ABCAPITAL BAJAJFINSV BAJFINANCE CHOLAFIN HDFCAMC HDFCLIFE ICICIGI ICICILIFE JIOFIN LICHSGFIN LICI LTF MANAPPURAM MFSL MUTHOOTFIN NAM-INDIA PNBHOUSING POLICYBZR SBICARD SBILIFE SHRIRAMFIN",
    "CAPMARKET": "ANANDRATHI ANGELONE BSE CAMS CDSL KFINTECH MCX MOTILALOFS PAYTM",
    "IT": "COFORGE HCLTECH INFY KPITTECH LTM MPHASIS OFSS PERSISTENT TATAELXSI TCS TECHM WIPRO",
    "PHARMA": "ALKEM AUROPHARMA BIOCON CIPLA DIVISLAB DRREDDY GLENMARK LAURUSLABS LUPIN MANKIND SUNPHARMA TORNTPHARM ZYDUSLIFE",
    "HEALTHCARE": "APOLLOHOSP FORTIS MAXHEALTH SAGILITY",
    "AUTO": "ASHOKLEY ATHERENERG BAJAJ-AUTO BHARATFORG BOSCHLTD EICHERMOT FORCEMOT HEROMOTOCO HYUNDAI M&M MARUTI MOTHERSON SONACOMS TIINDIA TMPV TVSMOTOR UNOMINDA",
    "METAL": "HINDALCO HINDZINC JINDALSTEL JSWSTEEL NATIONALUM NMDC SAIL TATASTEEL VEDL",
    "FMCG": "BRITANNIA COLPAL DABUR GODFRYPHLP GODREJCP HINDUNILVR ITC MARICO NESTLEIND PATANJALI RADICO TATACONSUM UNITDSPR VBL",
    "REALTY": "DLF GODREJPROP LODHA NBCC OBEROIRLTY PHOENIXLTD PRESTIGE",
    "ENERGY": "ADANIGREEN ADANIPOWER BPCL COALINDIA GAIL HINDPETRO INOXWIND IOC JSWENERGY NHPC NTPC OIL ONGC PETRONET POWERGRID PREMIERENE RELIANCE SUZLON TATAPOWER WAAREEENER",
    "INFRA": "ADANIENSOL ADANIENT ADANIPORTS AMBUJACEM APLAPOLLO ASTRAL CGPOWER CONCOR CUMMINSIND GMRAIRPORT GRASIM INDIGO IRFC KEI LT PFC POLYCAB POWERINDIA RECLTD RVNL SHREECEM SIEMENS ULTRACEMCO",
    "DEFENCE": "BDL BEL COCHINSHIP DATAPATTNS HAL MAZDOCK SOLARINDS",
    "CAPGOODS": "ABB AMBER APARINDS BHEL BLUESTARCO CROMPTON DIXON ENRIN GVT&D HAVELLS KAYNES PGEL SYRMA VOLTAS",
    "CHEMICAL": "ACUTAAS COROMANDEL NAVINFLUOR PIIND SRF UPL",
    "CONSUMER": "ASIANPAINT DELHIVERY DMART ETERNAL INDHOTEL JUBLFOOD KALYANKJIL NYKAA PAGEIND PIDILITIND SUPREMEIND SWIGGY TITAN TRENT VMM",
    "MEDIA_TELECOM": "BHARTIARTL IDEA INDUSTOWER NAUKRI",
}
SECTOR_MAP = {s: sec for sec, syms in SECTOR_GROUPS.items()
              for s in syms.split()}
# Sector -> Dhan scrip-master INDEX underlying symbol (None = no clean
# index, constituent-median day change is the source, labelled as such).
SECTOR_INDEX = {
    "BANK": "BANKNIFTY", "FINANCE": "FINNIFTY",
    "CAPMARKET": "Nifty Capital Mkt", "IT": "NIFTYIT",
    "PHARMA": "NIFTY PHARMA", "HEALTHCARE": "NIFTY HEALTHCARE",
    "AUTO": "NIFTY AUTO", "METAL": "NIFTY METAL", "FMCG": "NIFTY FMCG",
    "REALTY": "NIFTY REALTY", "ENERGY": "NIFTY ENERGY",
    "INFRA": "NIFTYINFRA", "DEFENCE": "NIFTY IND DEFENCE",
    "CAPGOODS": "NIFTY INDIA MFG", "CHEMICAL": None,
    "CONSUMER": "NIFTY CONSUMPTION", "MEDIA_TELECOM": None,
}


def sector_context(sym, direction, sector_ch, nifty_ch, source=None,
                   breadth_up_pct=None):
    """Confluence score 0-5 + shadow tag. CE wants sector up and at
    least keeping pace with Nifty; PE mirror. Never blocks a pick."""
    sector = SECTOR_MAP.get(sym)
    out = {"sector": sector, "sector_index": SECTOR_INDEX.get(sector),
           "sector_day_ch_pct": (round(sector_ch, 2)
                                 if sector_ch is not None else None),
           "sector_vs_nifty_pct": (round(sector_ch - nifty_ch, 2)
                                   if sector_ch is not None else None),
           "sector_breadth_up_pct": breadth_up_pct,
           "sector_source": source, "sector_score": None,
           "sector_aligned": None, "sector_shadow": "SECTOR-N/A"}
    if sector_ch is None or direction not in ("CE", "PE"):
        return out
    sign = 1 if direction == "CE" else -1
    abs_dir = sign * sector_ch
    rel = sign * (sector_ch - nifty_ch)
    score = (2 if abs_dir > 0.2 else 1 if abs_dir > 0 else 0)
    score += (2 if rel > 0.3 else 1 if rel > 0 else 0)
    if breadth_up_pct is not None:
        aligned_breadth = (breadth_up_pct if direction == "CE"
                           else 100 - breadth_up_pct)
        score += 1 if aligned_breadth >= 60 else 0
    out["sector_score"] = score
    if abs_dir > 0 and rel >= -0.1:
        out["sector_aligned"] = True
        out["sector_shadow"] = "SECTOR-ALIGNED"
    elif abs_dir < -0.2 or rel < -0.5:
        out["sector_aligned"] = False
        out["sector_shadow"] = "SECTOR-AGAINST"
    else:
        out["sector_aligned"] = False
        out["sector_shadow"] = "SECTOR-NEUTRAL"
    return out



def _secret_values():
    return [os.environ.get(k, "") for k in
            ("DHAN_CLIENT_ID", "DHAN_PIN", "DHAN_TOTP_SECRET",
             "TELEGRAM_TOKEN")]


def sanitize(text):
    out = str(text)
    for s in _secret_values():
        if s and len(s) >= 3:
            out = out.replace(s, "***")
    return out[:300]


def _clean_totp_secret(secret):
    """Accept base32 key, whitespace, or a full otpauth:// URL."""
    s = (secret or "").strip()
    if "secret=" in s:  # otpauth://totp/...?secret=XXXX&issuer=Dhan
        s = urllib.parse.parse_qs(
            urllib.parse.urlparse(s).query).get("secret", [""])[0]
    return "".join(s.split()).replace("-", "").upper().rstrip("=")


def totp_code(secret_b32, at=None, digits=6, period=30):
    """RFC 6238 TOTP from a base32 secret (spaces/dashes tolerated)."""
    cleaned = _clean_totp_secret(secret_b32)
    if cleaned.isdigit() and len(cleaned) <= 8:
        raise DhanError(
            "DHAN_TOTP_SECRET looks like a 6-digit code, not the base32 "
            "secret key from TOTP setup - replace the GitHub secret with "
            "the long text key shown under the QR code")
    try:
        key = base64.b32decode(cleaned + "=" * (-len(cleaned) % 8))
    except Exception:
        raise DhanError(
            "DHAN_TOTP_SECRET is not valid base32 - replace the GitHub "
            "secret with the long text key from Dhan TOTP setup")
    counter = int((at if at is not None else time.time()) // period)
    digest = hmac.new(key, struct.pack(">Q", counter),
                      hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    code = struct.unpack(">I", digest[offset:offset + 4])[0] & 0x7FFFFFFF
    return str(code % (10 ** digits)).zfill(digits)


class DhanError(RuntimeError):
    pass


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise DhanError("redirect refused, verify endpoint")


def _http(method, url, headers=None, body=None, timeout=30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={
        "Content-Type": "application/json", "Accept": "application/json",
        **(headers or {})})
    try:
        with urllib.request.build_opener(NoRedirect()).open(
                req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode(errors="replace")
        try:
            return exc.code, json.loads(raw)
        except Exception:
            return exc.code, {"error": raw[:300]}


class DhanClient:
    """Token generated in-memory from env secrets; never printed/stored."""

    def __init__(self):
        self.client_id = os.environ.get("DHAN_CLIENT_ID", "")
        pin = os.environ.get("DHAN_PIN", "")
        secret = os.environ.get("DHAN_TOTP_SECRET", "")
        if not (self.client_id and pin and secret):
            raise DhanError("missing DHAN_CLIENT_ID/DHAN_PIN/DHAN_TOTP_SECRET")
        status, out, token = 0, {}, ""
        for offset in (0, -30, 30):
            qs = urllib.parse.urlencode({
                "dhanClientId": self.client_id, "pin": pin,
                "totp": totp_code(secret, at=time.time() + offset)})
            status, out = _http("POST", f"{AUTH_URL}?{qs}")
            token = out.get("accessToken") or out.get("access_token")
            if status == 200 and token:
                break
            msg = str(out.get("errorMessage") or out.get("message") or "")
            if "totp" not in msg.lower():
                break
        if status != 200 or not token:
            raise DhanError(sanitize(
                f"token generation failed HTTP {status} "
                f"{out.get('errorMessage') or out.get('message') or ''} "
                "- check DHAN_TOTP_SECRET is the current base32 key from "
                "Dhan TOTP setup (re-setup TOTP if unsure) and DHAN_PIN"))
        self._token = token
        self._last = {"data": 0.0, "quote": 0.0, "optionchain": 0.0}
        self._lock = threading.RLock()

    def _pace(self, bucket, interval):
        with self._lock:
            now = time.monotonic()
            start = max(now, self._last[bucket] + interval)
            self._last[bucket] = start
        if start > now:
            time.sleep(start - now)

    def _call(self, path, method="GET", body=None, client_id=False,
              bucket="data", interval=0.21):
        for attempt in range(3):
            self._pace(bucket, interval)
            headers = {"access-token": self._token}
            if client_id:
                headers["client-id"] = self.client_id
            try:
                status, out = _http(method, BASE + path, headers, body)
            except (urllib.error.URLError, TimeoutError):
                if attempt < 2:
                    time.sleep(1.0)
                    continue
                raise DhanError(f"Dhan request timed out: {path}")
            code = str(out.get("errorCode", "")) if isinstance(out, dict) else ""
            if (status == 429 or code == "RL001") and attempt < 2:
                time.sleep(1.2 if bucket != "optionchain" else 3.2)
                continue
            if status != 200 or (isinstance(out, dict)
                                 and out.get("status") == "failure"):
                msg = ""
                if isinstance(out, dict):
                    msg = out.get("errorMessage") or out.get("error") or ""
                raise DhanError(sanitize(f"{path} HTTP {status} {msg}"))
            return out
        raise DhanError(f"Dhan request failed: {path}")

    def profile_sanitized(self):
        out = self._call("/profile")
        return {k: out.get(k) for k in
                ("dataPlan", "dataValidity", "tokenValidity")
                if out.get(k) is not None}

    def candles(self, kind, info, from_date, to_date, interval=15):
        body = {"securityId": str(info["security_id"]),
                "exchangeSegment": info["segment"],
                "instrument": info["instrument"],
                "fromDate": from_date, "toDate": to_date, "oi": "false"}
        if kind == "intraday":
            body["interval"] = str(interval)
            out = self._call("/charts/intraday", "POST", body)
        else:
            body["expiryCode"] = 0
            out = self._call("/charts/historical", "POST", body)
        ts = out.get("timestamp") or []
        bars = []
        for i, t in enumerate(ts):
            bars.append({
                "ts": datetime.datetime.fromtimestamp(t, IST),
                "open": float(out["open"][i]), "high": float(out["high"][i]),
                "low": float(out["low"][i]), "close": float(out["close"][i]),
                "volume": float((out.get("volume") or [0] * len(ts))[i] or 0)})
        return sorted(bars, key=lambda b: b["ts"])

    def quote_batch(self, mapping):
        return self._call("/marketfeed/quote", "POST",
                          {s: [int(i) for i in ids]
                           for s, ids in mapping.items() if ids},
                          client_id=True, bucket="quote", interval=1.05)

    def expirylist(self, info):
        out = self._call("/optionchain/expirylist", "POST",
                         {"UnderlyingScrip": int(info["security_id"]),
                          "UnderlyingSeg": info["segment"]},
                         client_id=True, bucket="optionchain", interval=3.05)
        return out.get("data") or []

    def optionchain(self, info, expiry):
        out = self._call("/optionchain", "POST",
                         {"UnderlyingScrip": int(info["security_id"]),
                          "UnderlyingSeg": info["segment"], "Expiry": expiry},
                         client_id=True, bucket="optionchain", interval=3.05)
        return out.get("data") or {}

    def company_info(self, info):
        """Fundamentals snapshot (CO/RATIOS/SHP) for one equity."""
        out = self._call("/data/companyinfo", "POST",
                         {"securityId": str(info["security_id"]),
                          "exchangeSegment": info["segment"],
                          "instrument": "EQUITY",
                          "metrics": ["CO", "RATIOS", "SHP"]})
        data = out.get("data") or {}
        co, ra, shp = (data.get("CO") or {}, data.get("RATIOS") or {},
                       data.get("SHP") or {})
        return {"pe": ra.get("PE_RATIO"), "roe": ra.get("ROE"),
                "roce": ra.get("ROCE"),
                "debt_to_equity": ra.get("DEBT_TO_EQUITY"),
                "eps": co.get("EPS"), "sector": co.get("SECTOR"),
                "promoter_pct": shp.get("PROMOTER_HOLDING"),
                "fii_pct": shp.get("FII_HOLDING"),
                "dii_pct": shp.get("DII_HOLDING"),
                "source": "Dhan companyinfo"}

    def depth20_snapshot(self, infos, timeout=8):
        """Live 20-level depth snapshot via WebSocket (stdlib only).

        infos: {symbol: info} max 50, NSE_EQ only here. Connects, subscribes
        RequestCode 23, collects bid(41)/ask(51) binary messages until both
        sides seen per symbol or timeout, disconnects. Fail-soft: returns
        {} on any error so the scan never breaks. Token travels in the WS
        URL query per Dhan docs and is never logged.
        Returns {symbol: imbalance dict} (pending orders, not trades)."""
        wanted = {int(i["security_id"]): s for s, i in infos.items()
                  if i.get("segment") == "NSE_EQ"}
        if not wanted:
            return {}
        try:
            return _depth20_ws(self._token, self.client_id, wanted, timeout)
        except Exception:
            return {}


def _parse_depth20(data):
    if len(data) < 12:
        return None
    msg_len, code, _seg, sec_id, _rows = struct.unpack("<hBBiI", data[:12])
    if code not in (41, 51) or msg_len <= 12 or msg_len > len(data):
        return None
    levels = []
    body = data[12:msg_len]
    for i in range(20):
        chunk = body[i * 16:(i + 1) * 16]
        if len(chunk) < 16:
            break
        price, qty, orders = struct.unpack("<dII", chunk)
        if price > 0 and qty > 0:
            levels.append({"price": price, "quantity": qty,
                           "orders": orders})
    return {"side": "bid" if code == 41 else "ask", "security_id": sec_id,
            "levels": levels, "consumed": msg_len}


def _imbalance(bid_levels, ask_levels):
    def agg(rows):
        qty = sum(float(r["quantity"]) for r in rows)
        wall = max(rows, key=lambda r: float(r["quantity"]), default=None)
        return qty, wall
    bid_qty, bid_wall = agg(bid_levels)
    ask_qty, ask_wall = agg(ask_levels)
    total = bid_qty + ask_qty
    best_bid = bid_levels[0]["price"] if bid_levels else None
    best_ask = ask_levels[0]["price"] if ask_levels else None
    return {"levels_bid": len(bid_levels), "levels_ask": len(ask_levels),
            "bid_qty": bid_qty, "ask_qty": ask_qty,
            "imbalance": round((bid_qty - ask_qty) / total, 3)
            if total else None,
            "bid_share": round(bid_qty / total, 3) if total else None,
            "best_bid": best_bid, "best_ask": best_ask,
            "spread": round(best_ask - best_bid, 4)
            if best_bid and best_ask else None,
            "bid_wall": bid_wall, "ask_wall": ask_wall,
            "source": "Dhan 20-level depth WebSocket snapshot",
            "note": "pending order-book quantity, not traded buy/sell"}


def _ws_send(sock, opcode, payload):
    mask = os.urandom(4)
    header = bytearray([0x80 | opcode])
    n = len(payload)
    if n < 126:
        header.append(0x80 | n)
    elif n < 65536:
        header.append(0x80 | 126)
        header += struct.pack(">H", n)
    else:
        header.append(0x80 | 127)
        header += struct.pack(">Q", n)
    header += mask
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    sock.sendall(bytes(header) + masked)


def _depth20_ws(token, client_id, wanted, timeout):
    host = "depth-api-feed.dhan.co"
    path = ("/twentydepth?token=" + urllib.parse.quote(token, safe="")
            + "&clientId=" + urllib.parse.quote(str(client_id), safe="")
            + "&authType=2")
    raw = socket.create_connection((host, 443), timeout=timeout)
    sock = ssl.create_default_context().wrap_socket(raw, server_hostname=host)
    sock.settimeout(timeout)
    try:
        key = base64.b64encode(os.urandom(16)).decode()
        sock.sendall((
            f"GET {path} HTTP/1.1\r\nHost: {host}\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n"
            "\r\n").encode())
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = sock.recv(4096)
            if not chunk:
                raise DhanError("depth ws closed in handshake")
            buf += chunk
        head, buf = buf.split(b"\r\n\r\n", 1)
        if b" 101" not in head.split(b"\r\n")[0]:
            raise DhanError("depth ws handshake refused")
        # Official docs (docs.dhanhq.co 20-level depth): RequestCode 23,
        # SecurityId as string, disconnect feed = 11 (unsubscribe = 25).
        sub = {"RequestCode": 23, "InstrumentCount": len(wanted),
               "InstrumentList": [{"ExchangeSegment": "NSE_EQ",
                                   "SecurityId": str(sid)} for sid in wanted]}
        _ws_send(sock, 0x1, json.dumps(sub).encode())
        sides = {}
        deadline = time.monotonic() + timeout
        frag = b""
        while time.monotonic() < deadline:
            if all(s in sides and "bid" in sides[s] and "ask" in sides[s]
                   for s in wanted.values()):
                break
            try:
                chunk = sock.recv(65536)
            except (socket.timeout, TimeoutError):
                break
            if not chunk:
                break
            buf += chunk
            while len(buf) >= 2:
                fin, opcode = buf[0] & 0x80, buf[0] & 0x0F
                masked, ln = buf[1] & 0x80, buf[1] & 0x7F
                off = 2
                if ln == 126:
                    if len(buf) < off + 2:
                        break
                    ln = struct.unpack(">H", buf[off:off + 2])[0]
                    off += 2
                elif ln == 127:
                    if len(buf) < off + 8:
                        break
                    ln = struct.unpack(">Q", buf[off:off + 8])[0]
                    off += 8
                mask = b""
                if masked:
                    if len(buf) < off + 4:
                        break
                    mask = buf[off:off + 4]
                    off += 4
                if len(buf) < off + ln:
                    break
                payload = buf[off:off + ln]
                buf = buf[off + ln:]
                if mask:
                    payload = bytes(b ^ mask[i % 4]
                                    for i, b in enumerate(payload))
                if opcode == 0x9:      # ping -> pong
                    _ws_send(sock, 0xA, payload)
                    continue
                if opcode == 0x8:      # close
                    buf = b""
                    break
                if opcode in (0x0, 0x2):
                    frag += payload
                    if not fin:
                        continue
                    data, frag = frag, b""
                    while data:
                        msg = _parse_depth20(data)
                        if not msg:
                            break
                        sym = wanted.get(msg["security_id"])
                        if sym:
                            sides.setdefault(sym, {})[msg["side"]] = \
                                msg["levels"]
                        data = data[msg["consumed"]:]
        try:
            _ws_send(sock, 0x1, json.dumps({"RequestCode": 11}).encode())
            _ws_send(sock, 0x8, b"")
        except Exception:
            pass
        return {sym: _imbalance(v.get("bid") or [], v.get("ask") or [])
                for sym, v in sides.items()}
    finally:
        try:
            sock.close()
        except Exception:
            pass


def instrument_map():
    """Public scrip master -> {symbol: equity/index + nearest futures lot}."""
    if not (os.path.exists(MASTER_CSV)
            and time.time() - os.path.getmtime(MASTER_CSV) < 20 * 3600):
        req = urllib.request.Request(MASTER_URL,
                                     headers={"User-Agent": "Mozilla/5.0"})
        tmp = MASTER_CSV + ".tmp"
        with urllib.request.urlopen(req, timeout=180) as resp, \
                open(tmp, "wb") as fh:
            while True:
                chunk = resp.read(1 << 20)
                if not chunk:
                    break
                fh.write(chunk)
        os.replace(tmp, MASTER_CSV)
    today = datetime.datetime.now(IST).date().isoformat()
    equities, futures, options = {}, {}, set()
    with open(MASTER_CSV, newline="") as fh:
        for r in csv.DictReader(fh):
            sym = (r.get("UNDERLYING_SYMBOL") or "").strip()
            if not sym:
                continue
            if r["EXCH_ID"] == "NSE" and r["SEGMENT"] == "E" \
                    and r["INSTRUMENT"] == "EQUITY":
                equities[sym] = {"security_id": int(r["SECURITY_ID"]),
                                 "segment": "NSE_EQ", "instrument": "EQUITY"}
            elif r["INSTRUMENT"] == "INDEX" and sym in (
                    {"NIFTY", "BANKNIFTY"}
                    | {v for v in SECTOR_INDEX.values() if v}):
                equities[sym] = {"security_id": int(r["SECURITY_ID"]),
                                 "segment": "IDX_I", "instrument": "INDEX"}
            elif r["EXCH_ID"] == "NSE" and r["INSTRUMENT"] == "OPTSTK":
                if (r.get("SM_EXPIRY_DATE") or "")[:10] >= today:
                    options.add(sym)
            elif r["EXCH_ID"] == "NSE" and r["INSTRUMENT"] in ("FUTSTK", "FUTIDX"):
                exp = (r.get("SM_EXPIRY_DATE") or "")[:10]
                if exp >= today:
                    cur = futures.get(sym)
                    if cur is None or exp < cur["fut_expiry"]:
                        futures[sym] = {
                            "fut_id": int(r["SECURITY_ID"]),
                            "fut_expiry": exp,
                            "lot": float(r["LOT_SIZE"] or 0) or None}
    for sym, info in equities.items():
        info.update(futures.get(sym, {}))
        info["has_options"] = sym in options
    return equities


def derivative_ok(info):
    """Hard F&O gate (2026-12-21): live future (fut_id) + stock options
    in the scrip master. Stale-universe names never scan/pick again."""
    return bool(info and info.get("fut_id") and info.get("has_options"))


def vwap(bars):
    pv = sum(((b["high"] + b["low"] + b["close"]) / 3) * b["volume"]
             for b in bars)
    vol = sum(b["volume"] for b in bars)
    return pv / vol if vol > 0 else (bars[-1]["close"] if bars else 0)


def atr14(daily):
    trs = []
    for i in range(1, len(daily)):
        d, p = daily[i], daily[i - 1]
        trs.append(max(d["high"] - d["low"], abs(d["high"] - p["close"]),
                       abs(d["low"] - p["close"])))
    return sum(trs[-14:]) / len(trs[-14:]) if trs else 0


def pressure(bars, direction):
    """(points 0-15, label) from up/down-candle volume share + close loc.
    Order-book share overrides when quote supplied separately."""
    total = sum(b["volume"] for b in bars)
    if total <= 0 or not bars:
        return 0, "pressure n/a"
    up = sum(b["volume"] for b in bars if b["close"] >= b["open"]) / total
    share = up if direction == "CE" else 1 - up
    hi, lo = max(b["high"] for b in bars), min(b["low"] for b in bars)
    loc = (bars[-1]["close"] - lo) / (hi - lo) if hi > lo else 0.5
    if direction == "PE":
        loc = 1 - loc
    pts = 8 if share >= 0.65 else 5 if share >= 0.58 else 3 if share >= 0.52 else 0
    pts += 7 if loc >= 0.8 else 4 if loc >= 0.65 else 0
    who = "buyers" if direction == "CE" else "sellers"
    return pts, f"{who} proxy {share:.0%} candle-volume, close-loc {loc:.0%}"


# ---- unified strategy bundle (Calvin 2026-12-22) ----------------------
# ONE scan, separate strategies, segregated + ranked by confluence.
# Every candidate is tagged with each strategy that fired; probability
# score is an honest confluence score 0-100, NOT a win probability %.
# Only the main PDH/PDL system can become A+ (existing hard gates);
# trendline/cup-handle/BOS/ORB/VWAP/gap/volume-break/accumulation are
# shadow/watch tags until paper journal proof. News flow is checked by
# Kai in chat (this scan cannot), so news_flow starts NOT_CHECKED and
# no bundle row is an entry on its own.
BUNDLE_WEIGHTS = {
    "PDH_PDL_BREAK_RETEST": 30, "MOMENTUM_SHALLOW_PULLBACK": 26,
    "BOS": 12, "TRENDLINE_BREAK": 8, "CUP_HANDLE_APPROX": 8,
    "INVERSE_CUP_HANDLE_APPROX": 8, "VOLUME_BREAK": 10,
    "TRIANGLE_COMPRESSION": 8, "WEEKLY_COMPRESSION_BREAK": 10,
    "ORB_BREAK": 8, "VWAP_RECLAIM": 8, "VWAP_REJECTION": 8,
    "GAP_CONTINUATION": 5, "GAP_FADE_REVERSAL": 5,
    "HEAVY_BUYING_PROXY": 10, "HEAVY_SELLING_PROXY": 10,
    "OC_ACCUMULATION": 12, "STRIKE_CHAIN_FLOW": 8,
    "SECTOR_ALIGNED": 5, "NIFTY_ALIGNED": 5,
    # Hidden/anomaly layer (Calvin 2026-12-22): things not visible to
    # the eye -- sudden volume, price about to break, OI+volume+premium
    # rising together, hidden strike flags, compression, order-book
    # imbalance. Segregated HIDDEN tag, watch/paper proof only.
    "HIDDEN_SIGNAL": 6, "VOLUME_ANOMALY": 8,
    "PRICE_ABOUT_TO_BREAK": 8, "OI_VOLUME_PREMIUM_RISING": 10,
    "ORDER_BOOK_IMBALANCE": 6,
    # Overnight buildup (Calvin 2026-12-22): position built day
    # before at far strikes, held overnight. Display label
    # SWING OPTIONS WATCH (hold next day) -- separate from
    # intraday A+ and delivery swing stocks, shadow only.
    "OVERNIGHT_BUILDUP": 12,
}


def _swing_points(vals, kind, k=2):
    """Indices of local swing highs/lows (k bars each side)."""
    out = []
    for i in range(k, len(vals) - k):
        w = vals[i - k:i + k + 1]
        if kind == "high" and vals[i] == max(w) and \
                vals[i] > vals[i - 1] and vals[i] > vals[i + 1]:
            out.append(i)
        if kind == "low" and vals[i] == min(w) and \
                vals[i] < vals[i - 1] and vals[i] < vals[i + 1]:
            out.append(i)
    return out


def _trendline_break(hist, curr, direction):
    """Daily trendline break approx: line through the last two swing
    highs (CE, must be descending resistance) / swing lows (PE,
    ascending support), extended to today; break = curr beyond line
    by >0.1% while prior close was on the other side. Shadow tag."""
    key = "high" if direction == "CE" else "low"
    vals = [b[key] for b in hist[-60:]]
    idx = _swing_points(vals, key)
    if len(idx) < 2:
        return None
    i1, i2 = idx[-2], idx[-1]
    if i2 - i1 < 3:
        return None
    slope = (vals[i2] - vals[i1]) / (i2 - i1)
    if direction == "CE" and slope >= 0:
        return None  # not descending resistance
    if direction == "PE" and slope <= 0:
        return None
    line_now = vals[i2] + slope * (len(vals) - i2)
    prev_close = hist[-1]["close"]
    sign = 1 if direction == "CE" else -1
    if sign * (curr - line_now) > 0.001 * curr and \
            sign * (prev_close - (line_now - slope)) <= 0.002 * curr:
        return round(line_now, 2)
    return None


def _cup_handle(hist, curr, direction):
    """Cup-and-handle APPROXIMATION on daily bars (labelled approx,
    shadow only): rim high, >=8% rounded dip, recovery to within 2%
    of rim, shallow handle pullback <=6%, curr breaking handle high
    toward/through rim. PE = inverse mirror. Needs >=40 daily bars."""
    if len(hist) < 40:
        return None
    bars = hist[-70:]
    sign = 1 if direction == "CE" else -1
    # Work in signed space so CE logic mirrors for PE.
    hi = [sign * (b["high"] if direction == "CE" else -b["low"])
          for b in bars]
    lo = [sign * (b["low"] if direction == "CE" else -b["high"])
          for b in bars]
    cl = [sign * b["close"] for b in bars]
    rim_i = max(range(len(bars) - 10), key=lambda i: hi[i])
    rim = hi[rim_i]
    if rim <= 0:
        return None
    after = lo[rim_i:]
    dip = min(after)
    dip_i = rim_i + after.index(dip)
    depth = (rim - dip) / abs(rim) * 100
    if depth < 8 or depth > 45 or dip_i >= len(bars) - 3:
        return None
    # Recovery: closes climbed back to within 2% of rim after the dip.
    rec = cl[dip_i:]
    if max(rec) < rim * 0.98:
        return None
    # Handle: last 3-10 bars pulled back <=6% from recovery high and
    # curr breaks the handle high, still near rim (not extended >3%).
    handle = bars[-8:]
    h_hi = max(sign * (b["high"] if direction == "CE" else -b["low"])
               for b in handle[:-1]) if len(handle) > 1 else None
    cur_s = sign * curr
    if h_hi is None or cur_s <= h_hi or cur_s > rim * 1.03:
        return None
    if (max(rec) - min(cl[-8:])) / abs(rim) * 100 > 6:
        return None
    return {"rim": round(sign * rim, 2), "depth_pct": round(depth, 1)}


def bundle_candidate(sym, daily, intra, quote, nifty_ch):
    """Segregated bundle rows (0-2, one per direction) with strategy
    tags + confluence probability score. Cheap: reuses fetched bars."""
    if len(daily) < 25 or len(intra) < 2:
        return []
    today = intra[-1]["ts"].date()
    t15 = [b for b in intra if b["ts"].date() == today]
    if len(t15) < 2:
        return []
    hist = daily[:-1] if daily[-1]["ts"].date() == today else daily
    prev = hist[-1]
    pdh, pdl, prev_close = prev["high"], prev["low"], prev["close"]
    curr = t15[-1]["close"]
    avg5 = sum(b["volume"] for b in daily[-6:-1]) / 5 \
        if len(daily) >= 6 else 0
    elapsed = (t15[-1]["ts"].hour * 60 + t15[-1]["ts"].minute) - 555 + 15
    frac = min(1.0, max(15 / 375, elapsed / 375))
    vol_ratio = (sum(b["volume"] for b in t15) / (avg5 * frac)) \
        if avg5 > 0 else 0
    vw = vwap(t15)
    atr = atr14(daily)
    gap = (t15[0]["open"] - prev_close) / prev_close * 100 \
        if prev_close else 0
    day_range = max(b["high"] for b in t15) - min(b["low"] for b in t15)
    compression = day_range / atr if atr else 9.9
    rows = []
    for direction in ("CE", "PE"):
        sign = 1 if direction == "CE" else -1
        level = pdh if direction == "CE" else pdl
        tags, detail = [], {}
        ext_pct = sign * (curr - level) / level * 100  # +ve = broken
        if 0 < ext_pct <= 3.0 and sign * (curr - vw) > 0 \
                and vol_ratio > 1.0:
            tags.append("PDH_PDL_BREAK_RETEST")  # refined by pick merge
            detail["level"] = round(level, 2)
        # BOS: 15m close beyond prior intraday swing + beyond 5D level
        prior = t15[:-1]
        if len(prior) >= 4:
            swing = max(b["high"] for b in prior) if direction == "CE" \
                else min(b["low"] for b in prior)
            lvl5 = max(b["high"] for b in hist[-5:]) \
                if direction == "CE" else min(b["low"] for b in hist[-5:])
            if sign * (curr - swing) > 0 and sign * (curr - lvl5) > 0:
                tags.append("BOS")
                detail["bos_level"] = round(lvl5, 2)
        tl = _trendline_break(hist, curr, direction)
        if tl is not None and sign * (curr - vw) > 0:
            tags.append("TRENDLINE_BREAK")
            detail["trendline"] = tl
        cup = _cup_handle(hist, curr, direction)
        if cup and sign * (curr - vw) > 0:
            tags.append("CUP_HANDLE_APPROX" if direction == "CE"
                        else "INVERSE_CUP_HANDLE_APPROX")
            detail["cup"] = cup
        # Volume break: pace >=2x and last bar volume spike in direction
        if vol_ratio >= 2.0 and len(t15) >= 3:
            prior_vol = [b["volume"] for b in t15[:-1]]
            avg_bar = sum(prior_vol) / len(prior_vol) if prior_vol else 0
            last = t15[-1]
            if avg_bar and last["volume"] >= 1.8 * avg_bar and \
                    sign * (last["close"] - last["open"]) > 0:
                tags.append("VOLUME_BREAK")
        # Triangle/compression: coiled + narrowing + near level
        if compression <= 0.8 and len(t15) >= 6:
            half = len(t15) // 2
            r1 = max(b["high"] for b in t15[:half]) - \
                min(b["low"] for b in t15[:half])
            r2 = max(b["high"] for b in t15[half:]) - \
                min(b["low"] for b in t15[half:])
            if r2 < r1 and abs(curr - level) / level * 100 <= 0.6 \
                    and vol_ratio >= 1.0:
                tags.append("TRIANGLE_COMPRESSION")
                detail["compression_atr"] = round(compression, 2)
        # Weekly compression break: tight 5D range vs ATR, break 5D lvl
        w_hi = max(b["high"] for b in hist[-5:])
        w_lo = min(b["low"] for b in hist[-5:])
        if atr and (w_hi - w_lo) / atr <= 2.2:
            wlvl = w_hi if direction == "CE" else w_lo
            if 0 < sign * (curr - wlvl) / wlvl * 100 <= 2.0 \
                    and vol_ratio >= 1.5:
                tags.append("WEEKLY_COMPRESSION_BREAK")
        # ORB: break of first-15m range, held, correct VWAP side
        orb_hi, orb_lo = t15[0]["high"], t15[0]["low"]
        orb_lvl = orb_hi if direction == "CE" else orb_lo
        if len(t15) >= 3 and sign * (curr - orb_lvl) > 0 and \
                sign * (t15[-2]["close"] - orb_lvl) > 0 and \
                sign * (curr - vw) > 0 and vol_ratio >= 1.0:
            tags.append("ORB_BREAK")
            detail["orb_level"] = round(orb_lvl, 2)
        # VWAP reclaim (CE) / rejection (PE): crossed in last 3 bars
        if len(t15) >= 4:
            closes = [b["close"] for b in t15[-4:]]
            crossed = any(sign * (c - vw) <= 0 for c in closes[:-1]) \
                and sign * (curr - vw) > 0
            if crossed and vol_ratio >= 1.0:
                tags.append("VWAP_RECLAIM" if direction == "CE"
                            else "VWAP_REJECTION")
        gap_dir = gap if direction == "CE" else -gap
        if 0.5 < gap_dir <= 1.5 and ext_pct > 0 and vol_ratio >= 1.5:
            tags.append("GAP_CONTINUATION")
        if gap_dir < -1.0 and sign * (curr - vw) > 0 \
                and sign * (curr - t15[0]["open"]) > 0 \
                and vol_ratio >= 1.5:
            tags.append("GAP_FADE_REVERSAL")
        pts, plabel = pressure(t15, direction)
        ob_share = None
        if quote:
            buy = float(quote.get("buy_quantity") or 0)
            sell = float(quote.get("sell_quantity") or 0)
            if buy + sell > 0:
                ob_share = (buy if direction == "CE" else sell) / (buy + sell)
        if pts >= 10 or (ob_share is not None and ob_share >= 0.65):
            tags.append("HEAVY_BUYING_PROXY" if direction == "CE"
                        else "HEAVY_SELLING_PROXY")
            detail["pressure"] = plabel
        # Hidden/anomaly detectors (shadow watch only)
        hidden = []
        if len(t15) >= 3:
            prior_vol = [b["volume"] for b in t15[:-1]]
            avg_bar = sum(prior_vol) / len(prior_vol) if prior_vol else 0
            last = t15[-1]
            day_vol = sum(b["volume"] for b in t15) or 1
            sudden = avg_bar and last["volume"] >= 3 * avg_bar
            concentrated = sum(b["volume"] for b in t15[-2:]) / day_vol > 0.5
            if (sudden or (concentrated and vol_ratio >= 2.0)) and \
                    sign * (last["close"] - last["open"]) > 0:
                hidden.append("VOLUME_ANOMALY")
                detail["volume_anomaly_x"] = round(
                    last["volume"] / avg_bar, 1) if avg_bar else None
        near_level = abs(curr - level) / level * 100 <= 0.3
        lvl5 = max(b["high"] for b in hist[-5:]) if direction == "CE" \
            else min(b["low"] for b in hist[-5:])
        near_5d = abs(curr - lvl5) / lvl5 * 100 <= 0.3
        if (near_level or near_5d) and compression <= 0.8 and \
                vol_ratio >= 1.2 and pts >= 5 and ext_pct <= 0.3:
            hidden.append("PRICE_ABOUT_TO_BREAK")
            detail["about_to_break_level"] = round(
                level if near_level else lvl5, 2)
            detail["compression_atr"] = round(compression, 2)
        if ob_share is not None and ob_share >= 0.70:
            hidden.append("ORDER_BOOK_IMBALANCE")
            detail["order_book_share"] = round(ob_share, 3)
        if hidden:
            tags.extend(hidden)
            tags.append("HIDDEN_SIGNAL")
            detail["hidden_tags"] = hidden
        if sign * nifty_ch > 0:
            tags.append("NIFTY_ALIGNED")
        # Require at least one real strategy tag beyond regime/heavy.
        core = [t for t in tags if t not in
                ("NIFTY_ALIGNED", "HEAVY_BUYING_PROXY",
                 "HEAVY_SELLING_PROXY", "SECTOR_ALIGNED",
                 "HIDDEN_SIGNAL", "ORDER_BOOK_IMBALANCE")]
        if not core:
            continue
        score = sum(BUNDLE_WEIGHTS.get(t, 0) for t in tags)
        if ext_pct > 1.5:
            score -= 10  # extended/chasing penalty
        if vol_ratio < 1.0:
            score -= 8
        rows.append({
            "symbol": sym, "direction": direction, "curr": round(curr, 2),
            "strategies": tags, "confluence_count": len(tags),
            "probability_score": max(0, min(100, int(score))),
            "probability_note": "confluence score, not win %",
            "tier": "WATCH_SHADOW", "a_plus": False,
            "news_flow": "NOT_CHECKED_IN_SCAN_KAI_CHECKS",
            "vol_ratio": round(vol_ratio, 2), "vwap": round(vw, 2),
            "gap_pct": round(gap, 2), "ext_pct": round(ext_pct, 2),
            "detail": detail, "alert_allowed": False})
    return rows


def finalize_bundle(bundle, picks, early, sector_data=None, nifty_ch=0.0,
                    overnight=None):
    """Merge pick/accumulation/sector evidence into bundle rows, rank
    segregated: A+ candidate first, then probability score, confluence,
    reward tier. Returns top 15. Shadow rows never alert_allowed."""
    by_key = {(r["symbol"], r["direction"]): r for r in bundle}
    for p in picks or []:
        direction = "CE" if p["direction"].endswith("CE") else "PE"
        row = by_key.get((p["symbol"], direction))
        if row is None:
            row = {"symbol": p["symbol"], "direction": direction,
                   "curr": p.get("entry"), "strategies": [],
                   "confluence_count": 0, "probability_score": 0,
                   "probability_note": "confluence score, not win %",
                   "tier": "WATCH_SHADOW", "a_plus": False,
                   "news_flow": "NOT_CHECKED_IN_SCAN_KAI_CHECKS",
                   "vol_ratio": p.get("vol_ratio"), "vwap": p.get("vwap"),
                   "gap_pct": p.get("gap_pct"), "ext_pct": p.get("ext_pct"),
                   "detail": {}, "alert_allowed": False}
            bundle.append(row)
            by_key[(p["symbol"], direction)] = row
        main_tag = "MOMENTUM_SHALLOW_PULLBACK" \
            if p.get("variant") == "MOMENTUM" else "PDH_PDL_BREAK_RETEST"
        if "PDH_PDL_BREAK_RETEST" in row["strategies"] \
                and main_tag != "PDH_PDL_BREAK_RETEST":
            row["strategies"].remove("PDH_PDL_BREAK_RETEST")
        if main_tag not in row["strategies"]:
            row["strategies"].append(main_tag)
        row["pick_score"] = p.get("score")
        row["backtest_shadow"] = p.get("backtest_shadow")
        row["reward_tier"] = p.get("reward_tier") or reward_tier(p)
        opt = p.get("option") or {}
        if opt:
            row["money_line"] = money_line(opt)
            row.update(money_amounts(opt) or {})
            row["room_r"] = opt.get("room_r")
        row["a_plus"] = bool(p.get("a_plus")) or a_plus_qualifies(p)
        if row["a_plus"]:
            row["tier"] = "A_PLUS_CANDIDATE_NEWS_CHECK_PENDING"
    for e in early or []:
        row = by_key.get((e["symbol"], e["direction"]))
        if row is None:
            continue
        if (e.get("accum_score") or 0) >= 50 and \
                "OC_ACCUMULATION" not in row["strategies"]:
            row["strategies"].append("OC_ACCUMULATION")
        flags = [f for f in (e.get("strike_flags") or [])
                 if f.get("bias") == ("bullish" if row["direction"] == "CE"
                                      else "bearish")]
        if flags and "STRIKE_CHAIN_FLOW" not in row["strategies"]:
            row["strategies"].append("STRIKE_CHAIN_FLOW")
            row["detail"]["strike_flags"] = flags[:3]
        row["accum_score"] = e.get("accum_score")
        # Hidden: OI + volume + premium rising together (accumulation
        # score already requires OI/premium/volume confirmation;
        # aligned buying strike flags corroborate). Proxy, watch only.
        buying = [f for f in flags if "buying" in f.get("class", "")]
        if ((e.get("accum_score") or 0) >= 65 or buying) and \
                (row.get("vol_ratio") or 0) >= 1.5:
            for t in ("OI_VOLUME_PREMIUM_RISING", "HIDDEN_SIGNAL"):
                if t not in row["strategies"]:
                    row["strategies"].append(t)
            row["detail"].setdefault("hidden_tags", [])
            if "OI_VOLUME_PREMIUM_RISING" not in row["detail"]["hidden_tags"]:
                row["detail"]["hidden_tags"].append(
                    "OI_VOLUME_PREMIUM_RISING")
    for o in overnight or []:
        if (o.get("buildup_score") or 0) < ob.WATCH_SCORE:
            continue
        row = by_key.get((o["symbol"], o["direction"]))
        if row is None:
            row = {"symbol": o["symbol"], "direction": o["direction"],
                   "curr": o.get("curr"), "strategies": [],
                   "confluence_count": 0, "probability_score": 0,
                   "probability_note": "confluence score, not win %",
                   "tier": "WATCH_SHADOW", "a_plus": False,
                   "news_flow": "NOT_CHECKED_IN_SCAN_KAI_CHECKS",
                   "vol_ratio": o.get("vol_ratio"), "vwap": None,
                   "gap_pct": None, "ext_pct": None,
                   "detail": {}, "alert_allowed": False}
            bundle.append(row)
            by_key[(o["symbol"], o["direction"])] = row
        if ob.TAG not in row["strategies"]:
            row["strategies"].append(ob.TAG)
        row["overnight_buildup"] = {
            "display_label": ob.DISPLAY_LABEL,
            "buildup_score": o.get("buildup_score"),
            "status": o.get("status"),
            "hidden_aligned_count": o.get("hidden_aligned_count"),
            "trigger_level": o.get("trigger_level"),
            "invalidation_level": o.get("invalidation_level")}
        # Swing-options watch never promotes tier/alert on its own.
        if not row.get("a_plus"):
            row["tier"] = "WATCH_SHADOW"
            row["alert_allowed"] = False
    for row in bundle:
        sec = SECTOR_MAP.get(row["symbol"])
        data = (sector_data or {}).get(sec) or {}
        if data.get("day_ch_pct") is not None:
            ctx = sector_context(row["symbol"], row["direction"],
                                 data["day_ch_pct"], nifty_ch,
                                 source=data.get("source"),
                                 breadth_up_pct=data.get("breadth_up_pct"))
            row["sector"] = sec
            row["sector_shadow"] = ctx["sector_shadow"]
            if ctx["sector_shadow"] == "SECTOR-ALIGNED" and \
                    "SECTOR_ALIGNED" not in row["strategies"]:
                row["strategies"].append("SECTOR_ALIGNED")
        row["hidden_signal"] = "HIDDEN_SIGNAL" in row["strategies"]
        row["confluence_count"] = len(row["strategies"])
        score = sum(BUNDLE_WEIGHTS.get(t, 0) for t in row["strategies"])
        if (row.get("ext_pct") or 0) > 1.5:
            score -= 10
        if (row.get("vol_ratio") or 0) < 1.0:
            score -= 8
        if row.get("a_plus"):
            score += 15
        row["probability_score"] = max(0, min(100, int(score)))
    bundle.sort(key=lambda r: (not r["a_plus"],
                               -r["probability_score"],
                               -r["confluence_count"],
                               r.get("reward_tier") != "HIGH",
                               -(r.get("vol_ratio") or 0)))
    for i, row in enumerate(bundle[:15], 1):
        row["bundle_rank"] = i
    return bundle[:15]


def overnight_rows(early):
    """SWING OPTIONS WATCH rows from early-warning chain snapshots.

    Reuses strike flags already fetched (previous_oi = prev day), so
    no extra chain calls. EOD snapshot proper runs locally 15:20 IST
    (overnight_buildup_local.py); intraday rows here are the same
    detector on the day-so-far footprint. Shadow only.
    """
    rows = []
    for e in early or []:
        cand = {"symbol": e["symbol"], "direction": e["direction"],
                "pre_score": min(30.0, (e.get("pre_score") or 0)),
                "curr": e.get("curr") or e.get("spot") or 0,
                "pdh": e.get("level") if e["direction"] == "CE" else 0,
                "pdl": e.get("level") if e["direction"] == "PE" else 0,
                "day_high": e.get("curr") or 0,
                "day_low": e.get("curr") or 0,
                "prev_close": e.get("curr") or 0,
                "day_ch_pct": e.get("day_ch_pct"),
                "vol_ratio": e.get("vol_ratio"),
                "compression_atr": e.get("compression_atr"),
                "close_loc": e.get("close_loc"),
                "dist_to_level_pct": e.get("dist_to_level_pct")}
        if not cand["curr"]:
            continue
        # pdh/pdl unknown on opposite side: trigger = level itself.
        if e["direction"] == "CE":
            cand["pdl"] = cand["curr"]
            cand["day_high"] = max(cand["day_high"], e.get("level") or 0)
        else:
            cand["pdh"] = cand["curr"]
            cand["day_low"] = min(cand["day_low"], e.get("level") or 9e18)
        rows.append(ob.score_buildup(
            cand, e.get("strike_flags") or [], expiry=e.get("expiry"),
            snapshot_ts=e.get("snapshot_ts_ist")))
    rows.sort(key=lambda r: -r["buildup_score"])
    return rows


def evaluate(sym, daily, intra, quote, nifty_ch, now_ist, observe=False):
    """Return pick dict, shortlist dict (observe), or None. Both sides."""
    if len(daily) < 25 or len(intra) < 2:
        return None
    today = intra[-1]["ts"].date()
    t15 = [b for b in intra if b["ts"].date() == today]
    if len(t15) < 2:
        return None
    prev = daily[-2] if daily[-1]["ts"].date() == today else daily[-1]
    pdh, pdl, prev_close = prev["high"], prev["low"], prev["close"]
    curr = t15[-1]["close"]
    avg5 = sum(b["volume"] for b in daily[-6:-1]) / 5 if len(daily) >= 6 else 0
    elapsed = (t15[-1]["ts"].hour * 60 + t15[-1]["ts"].minute) - (9 * 60 + 15) + 15
    frac = min(1.0, max(15 / 375, elapsed / 375))
    vol_ratio = (sum(b["volume"] for b in t15) / (avg5 * frac)) if avg5 > 0 else 0
    vw = vwap(t15)
    gap = (t15[0]["open"] - prev_close) / prev_close * 100 if prev_close else 0

    if observe:
        near = []
        if curr >= pdh * 0.997:
            near.append("CE near/above PDH")
        if curr <= pdl * 1.003:
            near.append("PE near/below PDL")
        if near and vol_ratio > 1.0:
            return {"symbol": sym, "watch": near, "curr": round(curr, 2),
                    "pdh": round(pdh, 2), "pdl": round(pdl, 2),
                    "vol_ratio": round(vol_ratio, 2),
                    "vwap": round(vw, 2)}
        return None

    picks = []
    for direction in ("CE", "PE"):
        if direction == "CE" and nifty_ch < -1.5:
            continue
        if direction == "PE" and nifty_ch > 1.5:
            continue
        level = pdh if direction == "CE" else pdl
        sign = 1 if direction == "CE" else -1
        if sign * (curr - level) <= 0:
            continue
        if not all(sign * (b["close"] - level) > 0 for b in t15[-2:]):
            continue  # break must hold on last two 15m closes
        if direction == "CE" and curr <= vw:
            continue
        if direction == "PE" and curr >= vw:
            continue
        ext_pct = abs(curr - level) / level * 100
        if ext_pct > 3.0:
            continue  # chasing
        if vol_ratio <= 1.0:
            continue  # volume must beat last-1-week average pace
        gap_dir = gap if direction == "CE" else -gap
        # Retest: a bar after the break came back within 0.3% of level,
        # closed on trade side; trigger = later/strong close beyond it.
        retest, variant = None, None
        broke_at = next((i for i, b in enumerate(t15)
                         if sign * (b["close"] - level) > 0), None)
        if broke_at is not None:
            for i in range(broke_at + 1, len(t15)):
                b = t15[i]
                touched = (b["low"] <= level * 1.003 if direction == "CE"
                           else b["high"] >= level * 0.997)
                held = sign * (b["close"] - level) > 0
                if touched and held:
                    later = t15[i + 1:]
                    trig = any(sign * (x["close"] - (b["high"] if direction == "CE"
                               else b["low"])) > 0 for x in later)
                    strong = (b["close"] - b["open"]) * sign > 0 and \
                        abs(b["close"] - b["open"]) >= 0.6 * max(
                            b["high"] - b["low"], 1e-9)
                    if trig or strong or i == len(t15) - 1:
                        retest, variant = b, "RETEST"
                    break
        if retest is None:
            # Momentum shallow pullback (shadow): strong break, vol>=1.5x,
            # pullback holds VWAP/breakout midpoint, no gap chase >1.5%.
            if vol_ratio < 1.5 or gap_dir > 1.5 or broke_at is None:
                continue
            brk = t15[broke_at]
            mid = (brk["high"] + brk["low"]) / 2
            pull = t15[broke_at + 1:]
            if not pull:
                continue
            hold = min(b["low"] for b in pull) if direction == "CE" \
                else max(b["high"] for b in pull)
            ok = (hold >= max(vw, mid) * 0.999 if direction == "CE"
                  else hold <= min(vw, mid) * 1.001)
            if not ok:
                continue
            retest = {"low": hold, "high": hold}
            variant = "MOMENTUM"
        pts, label = pressure(t15, direction)
        if quote:
            buy = float(quote.get("buy_quantity") or 0)
            sell = float(quote.get("sell_quantity") or 0)
            if buy + sell > 0:
                share = (buy if direction == "CE" else sell) / (buy + sell)
                ob_pts = 15 if share >= 0.65 else 10 if share >= 0.58 \
                    else 5 if share >= 0.52 else 0
                if ob_pts > pts:
                    pts = ob_pts
                    label = (f"order-book pending "
                             f"{'buy' if direction == 'CE' else 'sell'} "
                             f"{share:.0%} (not traded qty)")
        if 0.5 < gap_dir <= 1.5 and (vol_ratio < 1.5 or pts < 10):
            continue
        score = 15  # break + hold
        score += 15 if vol_ratio >= 2 else 10 if vol_ratio >= 1.5 else 5
        score += 10 if sign * (curr - vw) > 0 else 0
        score += 10 if variant == "RETEST" else 7
        score += pts
        score += 5 if ext_pct <= 1.5 else 2
        highs20 = max(b["high"] for b in daily[-21:-1])
        lows20 = min(b["low"] for b in daily[-21:-1])
        room = (highs20 - curr) / curr * 100 if direction == "CE" \
            else (curr - lows20) / curr * 100
        score += 5 if room > 1.5 or sign * (curr - (highs20 if direction == "CE"
                                                    else lows20)) >= 0 else 1
        if now_ist.time() >= datetime.time(11, 15):
            score -= 8
        elif now_ist.time() >= datetime.time(11, 0):
            score -= 5
        if score < MIN_SCORE:
            continue
        entry = curr
        extreme = retest["low"] if direction == "CE" else retest["high"]
        atr = atr14(daily)
        buffer = 0.15 * atr if atr else entry * 0.001
        sl = min(extreme, level) - buffer if direction == "CE" \
            else max(extreme, level) + buffer
        risk = abs(entry - sl)
        cap = entry * (0.008 if variant == "MOMENTUM" else 0.012)
        if risk > cap:
            sl = entry - sign * cap
            risk = cap
        if atr and (risk > 1.5 * atr or risk < 0.08 * atr):
            continue  # stop too wide / inside noise
        # Backtest shadow tag (2026-12-20 improvement sweep, shadow only,
        # no selection/alert change, NOT live promotion): classic retest
        # vol>=1.5x + risk>=0.5% (skip tight-SL) + beyond 5-day extreme
        # was -0.020R vs -0.113R base; momentum risk>=0.5% + 5D chain +
        # Nifty aligned closest shadow. Still negative after option
        # costs; paper journal must prove before any live rule.
        hist = daily[:-1] if daily[-1]["ts"].date() == today else daily
        chain5_level = (max(b["high"] for b in hist[-5:]) if direction == "CE"
                        else min(b["low"] for b in hist[-5:]))
        chain5 = sign * (curr - chain5_level) > 0
        risk_pct = risk / entry * 100 if entry else 0
        nifty_aligned = sign * nifty_ch > 0
        if variant == "RETEST" and vol_ratio >= 1.5 and risk_pct >= 0.5 and chain5:
            bt_shadow = "BT-SHADOW-A"
        elif variant == "MOMENTUM" and risk_pct >= 0.5 and chain5 and nifty_aligned:
            bt_shadow = "BT-SHADOW-MOM"
        else:
            bt_shadow = None
        picks.append({
            "symbol": sym, "direction": f"BUY {direction}",
            "setup": ("PDH breakout + retest" if direction == "CE"
                      else "PDL breakdown + retest") if variant == "RETEST"
                     else f"{'PDH' if direction == 'CE' else 'PDL'} "
                          "MOMENTUM shallow pullback (shadow, smaller)",
            "variant": variant, "score": int(score),
            "entry": round(entry, 2), "sl": round(sl, 2),
            "tp1": round(entry + sign * 1.5 * risk, 2),
            "tp2": round(entry + sign * 2.5 * risk, 2),
            "tp3": round(entry + sign * 4 * risk, 2),
            "level": round(level, 2), "vwap": round(vw, 2),
            "vol_ratio": round(vol_ratio, 2), "pressure": label,
            "gap_pct": round(gap, 2), "ext_pct": round(ext_pct, 2),
            "shelf_level": round(highs20 if direction == "CE"
                                 else lows20, 2),
            "backtest_shadow": bt_shadow,
            "risk_pct": round(risk_pct, 3), "chain5": chain5,
            "checks": {"break_hold": True, "retest": variant == "RETEST",
                       "vwap_side": True, "volume_gt_1wk": True,
                       "nifty_regime_ok": True, "news_checked": False,
                       "bt_shadow_a": bt_shadow == "BT-SHADOW-A",
                       "bt_shadow_mom": bt_shadow == "BT-SHADOW-MOM"}})
    if not picks:
        return None
    picks.sort(key=lambda p: (p["variant"] != "RETEST", -p["score"]))
    return picks[0]


def money_amounts(opt):
    """Calvin money line (2026-12-22): ALWAYS show 1-lot investment,
    loss at SL, TP1 profit, TP2 profit in rupees. Computed from the
    alert premium entry/SL/TP x lot; delta-estimated premiums mean
    these are estimates, labelled as such in messages."""
    try:
        entry=float(opt.get("premium_entry")); lot=float(opt.get("lot"))
        sl=float(opt.get("premium_sl_est")); tp1=float(opt.get("premium_tp1_est"))
        tp2=float(opt.get("premium_tp2_est"))
    except (TypeError,ValueError):
        return None
    if entry<=0 or lot<=0:
        return None
    # Round half-up so 19.5 x 175 shows Rs3,413 (Calvin's numbers),
    # not Python banker's/float Rs3,412.
    r=lambda x: int(x+0.5+1e-6)
    return {"investment_inr": r(entry*lot),
            "loss_inr_est": r((entry-sl)*lot),
            "tp1_profit_inr_est": r((tp1-entry)*lot),
            "tp2_profit_inr_est": r((tp2-entry)*lot)}


def money_line(opt):
    m=money_amounts(opt)
    if not m:
        return "Money (1 lot): investment/loss/TP profit n/a - verify live premium"
    return (f"Money (1 lot, est): Investment Rs{m['investment_inr']:,} | "
            f"If SL loss -Rs{m['loss_inr_est']:,} | "
            f"TP1 profit +Rs{m['tp1_profit_inr_est']:,} | "
            f"TP2 profit +Rs{m['tp2_profit_inr_est']:,}")


def option_plan(client, info, pick, expiry=None):
    """ATM premium entry/SL/TP estimate + caps from live Dhan chain.
    expiry may come from the fast-mode cache (still >= today) to skip
    one 3s-paced expirylist call; the chain itself is always fresh."""
    if not expiry or expiry < datetime.datetime.now(IST).date().isoformat():
        expiries = client.expirylist(info)
        if not expiries:
            raise DhanError("no expiries")
        expiry = expiries[0]
    data = client.optionchain(info, expiry)
    oc = data.get("oc") or {}
    spot = float(data.get("last_price") or pick["entry"])
    strikes = sorted(float(k) for k in oc)
    if not strikes:
        raise DhanError("empty chain")
    atm = min(strikes, key=lambda k: abs(k - spot))
    side_name = "ce" if pick["direction"].endswith("CE") else "pe"
    row = (oc.get(f"{atm:.6f}") or {}).get(side_name) or {}
    ce_oi = [(float(k), float((v.get("ce") or {}).get("oi") or 0))
             for k, v in oc.items()]
    pe_oi = [(float(k), float((v.get("pe") or {}).get("oi") or 0))
             for k, v in oc.items()]
    pcr = sum(v for _, v in pe_oi) / max(1.0, sum(v for _, v in ce_oi))
    pain = {k: sum(max(0, k - s) * oi for s, oi in ce_oi)
            + sum(max(0, s - k) * oi for s, oi in pe_oi) for k in strikes}
    cw = [x for x in ce_oi if x[0] >= spot]
    pw = [x for x in pe_oi if x[0] <= spot]
    bid = float(row.get("top_bid_price") or 0)
    ask = float(row.get("top_ask_price") or 0)
    ltp = float(row.get("last_price") or 0)
    delta = abs(float((row.get("greeks") or {}).get("delta") or 0))
    lot = info.get("lot")
    entry_prem = ask or ltp
    stock_risk = abs(pick["entry"] - pick["sl"])
    snap = oa.chain_snapshot(data, pick["symbol"], expiry,
                             datetime.datetime.now(IST).isoformat(),
                             lot=info.get("lot"))
    plan = {"expiry": expiry, "strike": atm, "side": side_name.upper(),
            "lot": lot, "premium_ltp": ltp or None,
            "premium_bid": bid or None, "premium_ask": ask or None,
            "premium_entry": round(entry_prem, 2) if entry_prem else None,
            "delta": delta or None,
            "iv": row.get("implied_volatility"),
            "oi": row.get("oi"), "volume": row.get("volume"),
            "pcr": round(pcr, 2), "max_pain": min(pain, key=pain.get),
            "call_wall": max(cw, key=lambda x: x[1])[0] if cw else None,
            "put_wall": max(pw, key=lambda x: x[1])[0] if pw else None,
            "spot": spot,
            "strike_flags": (snap or {}).get("strike_flags") or [],
            "_chain_snapshot": snap}
    # Room gate (PFC 2026-12-22): R to nearest opposing wall, capped by
    # the 20-day shelf when it still sits ahead of entry. TP1 is 1.5R,
    # so room <1.5R means TP1 sits beyond the wall -- not A+.
    is_ce = pick["direction"].endswith("CE")
    wall = plan["call_wall"] if is_ce else plan["put_wall"]
    plan["room_wall"] = wall
    if wall and stock_risk > 0:
        wall_room = ((wall - pick["entry"]) if is_ce
                     else (pick["entry"] - wall)) / stock_risk
        shelf = pick.get("shelf_level")
        shelf_room = None
        if shelf and ((is_ce and shelf > pick["entry"])
                      or (not is_ce and shelf < pick["entry"])):
            shelf_room = abs(shelf - pick["entry"]) / stock_risk
        plan["wall_room_r"] = round(wall_room, 2)
        plan["shelf_room_r"] = (round(shelf_room, 2)
                                if shelf_room is not None else None)
        plan["room_r"] = round(min(
            wall_room, shelf_room if shelf_room is not None
            else wall_room), 2)
    else:
        plan["wall_room_r"] = plan["shelf_room_r"] = plan["room_r"] = None
    if entry_prem and delta and lot:
        prem_risk = delta * stock_risk
        plan.update({
            "premium_sl_est": round(max(0.05, entry_prem - prem_risk), 2),
            "premium_tp1_est": round(entry_prem + delta
                                     * abs(pick["tp1"] - pick["entry"]), 2),
            "premium_tp2_est": round(entry_prem + delta
                                     * abs(pick["tp2"] - pick["entry"]), 2),
            "outlay_inr": round(entry_prem * lot),
            "investment_inr": round(entry_prem * lot),
            "loss_inr_est": round(prem_risk * lot),
            "tp1_profit_inr_est": round(
                delta * abs(pick["tp1"] - pick["entry"]) * lot),
            "tp2_profit_inr_est": round(
                delta * abs(pick["tp2"] - pick["entry"]) * lot),
            "risk_inr_est": round(prem_risk * lot),
            # Reward preference (Calvin 2026-12-22): show premium
            # reward/risk; room>=2R = HIGH tier ranked first.
            "premium_reward_r_tp1": round(
                delta * abs(pick["tp1"] - pick["entry"]) / prem_risk, 2)
            if prem_risk else None,
            "premium_reward_r_tp2": round(
                delta * abs(pick["tp2"] - pick["entry"]) / prem_risk, 2)
            if prem_risk else None,
            "underlying_tp1_r": 1.5, "underlying_tp2_r": 2.5,
            "within_caps": bool(entry_prem * lot <= PREMIUM_CAP
                                and prem_risk * lot <= RISK_CAP),
            "estimate_note": "delta-linear estimate, gamma/theta ignored; "
                             "recheck live premium/spread before order"})
    else:
        plan["within_caps"] = False
        plan["estimate_note"] = "premium/delta/lot incomplete, verify live"
    return plan


def send_telegram(msg):
    token = os.environ.get("TELEGRAM_TOKEN", "")
    chat = os.environ.get("TELEGRAM_CHAT_ID", "")
    if not token or not chat:
        return False
    try:
        data = urllib.parse.urlencode(
            {"chat_id": chat, "text": msg}).encode()
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{token}/sendMessage", data=data)
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status == 200
    except Exception:
        return False


def write_result(result):
    with open(RESULT_FILE, "w") as fh:
        json.dump(result, fh, indent=2, sort_keys=True)


def base_result(now_ist, status):
    return {"schema_version": 1, "source": "dhan-github",
            "generated_at_ist": now_ist.isoformat(),
            "generated_at_dubai": now_ist.astimezone(DUBAI).isoformat(),
            "status": status, "session_ok": False, "profile": None,
            "mode": None, "cache_age_sec": None, "symbols_cached": 0,
            "nifty": None, "sectors": {}, "shortlist": [], "picks": [],
            "best_setup": None, "alert_key": None,
            "early_warning_shadow": [], "bundle": [],
            "overnight_buildup": [],
            "bundle_meta": {"strategies": sorted(BUNDLE_WEIGHTS),
                            "note": "one scan, separate strategies, "
                                    "segregated+ranked; probability_score "
                                    "is confluence score not win %; only "
                                    "main A+ gates alert, rest shadow"},
            "early_warning_meta": {"tag": oa.SHADOW_TAG,
                                   "status": "SHADOW_ONLY",
                                   "alert_allowed": False,
                                   "live_promotion": False},
            "telegram_sent": False, "error": None,
            "news_checked": False,
            "note": "simplified GitHub core scan; Kai rechecks news/"
                    "location/live premium before any alert here"}


def _median(vals):
    vals = sorted(vals)
    if not vals:
        return None
    mid = len(vals) // 2
    return vals[mid] if len(vals) % 2 else (vals[mid - 1] + vals[mid]) / 2


def sector_day_changes(client, imap, ok, today, frm_d, to, quotes):
    """{sector: {day_ch_pct, source, breadth_up_pct, index, prev_close,
    info}} from Dhan sector index (daily prev close + live quote ltp;
    quote ohlc.close is last close, not prev, so daily is required),
    constituent-median fallback. ok: {sym: (info, daily, intra)}."""
    # Constituent day changes + breadth (also the fallback source).
    by_sector = {}
    for sym, (_info, daily, intra) in ok.items():
        sec = SECTOR_MAP.get(sym)
        if not sec or len(daily) < 2 or not intra:
            continue
        prev = daily[-2] if daily[-1]["ts"].date() == today else daily[-1]
        if prev["close"]:
            by_sector.setdefault(sec, []).append(
                (intra[-1]["close"] - prev["close"]) / prev["close"] * 100)
    out = {}
    index_secs = {sec: idx for sec, idx in SECTOR_INDEX.items() if idx}

    def fetch_index(item):
        sec, idx = item
        info = imap.get(idx)
        if not info:
            return sec, None
        try:
            daily = client.candles("historical", info, frm_d, to)
            if len(daily) < 2:
                return sec, None
            prev = daily[-2] if daily[-1]["ts"].date() == today else daily[-1]
            last = daily[-1]["close"]
            return sec, {"info": info, "prev_close": prev["close"],
                         "last_daily_close": last}
        except Exception:
            return sec, None

    with ThreadPoolExecutor(max_workers=4) as pool:
        fetched = dict(pool.map(fetch_index, index_secs.items()))
    for sec in SECTOR_GROUPS:
        changes = by_sector.get(sec) or []
        breadth = (round(100 * sum(1 for c in changes if c > 0)
                         / len(changes)) if changes else None)
        entry = {"index": SECTOR_INDEX.get(sec), "breadth_up_pct": breadth,
                 "constituents": len(changes), "day_ch_pct": None,
                 "source": None, "info": None, "prev_close": None}
        got = fetched.get(sec)
        if got and got["prev_close"]:
            ltp = None
            q = quotes.get("__sector__" + sec) or {}
            if q.get("last_price"):
                ltp = float(q["last_price"])
            curr = ltp or got["last_daily_close"]
            entry.update({
                "day_ch_pct": round((curr - got["prev_close"])
                                    / got["prev_close"] * 100, 2),
                "source": f"Dhan index {SECTOR_INDEX[sec]}",
                "info": got["info"], "prev_close": got["prev_close"]})
        elif changes:
            entry.update({"day_ch_pct": round(_median(changes), 2),
                          "source": "constituent median (F&O sector)"})
        out[sec] = entry
    return out


def attach_sector(rows, sector_data, nifty_ch, is_pick=True):
    """Add sector confluence fields in place. Shadow only: main score,
    selection and alerting are unchanged."""
    for r in rows:
        sec = SECTOR_MAP.get(r["symbol"])
        data = (sector_data or {}).get(sec) or {}
        if is_pick:
            direction = "CE" if r["direction"].endswith("CE") else "PE"
        else:  # shortlist watch side
            watch = " ".join(r.get("watch") or [])
            direction = "CE" if "CE" in watch else "PE" if "PE" in watch else None
        ctx = sector_context(r["symbol"], direction,
                             data.get("day_ch_pct"), nifty_ch,
                             source=data.get("source"),
                             breadth_up_pct=data.get("breadth_up_pct"))
        r.update(ctx)
        if is_pick and isinstance(r.get("checks"), dict):
            r["checks"]["sector_aligned"] = ctx["sector_aligned"]
            r["checks"]["sector_shadow"] = ctx["sector_shadow"]
    return rows


def sector_summary(sector_data, nifty_ch):
    return {sec: {"index": d.get("index"),
                  "day_ch_pct": d.get("day_ch_pct"),
                  "vs_nifty_pct": (round(d["day_ch_pct"] - nifty_ch, 2)
                                   if d.get("day_ch_pct") is not None
                                   else None),
                  "breadth_up_pct": d.get("breadth_up_pct"),
                  "source": d.get("source")}
            for sec, d in (sector_data or {}).items()}



def scan(now_ist, observe):
    client = DhanClient()
    profile = client.profile_sanitized()
    if str(profile.get("dataPlan", "")).lower() != "active":
        raise DhanError("Dhan dataPlan not Active")
    imap = instrument_map()
    today = now_ist.date()
    frm_d = str(today - datetime.timedelta(days=100))
    frm_i = str(today - datetime.timedelta(days=8))
    to = str(today + datetime.timedelta(days=1))

    def fetch(sym):
        info = imap.get(ALIASES.get(sym, sym))
        if not derivative_ok(info):
            return sym, None  # hard F&O gate: no fut/options, no scan
        try:
            daily = client.candles("historical", info, frm_d, to)
            intra = client.candles("intraday", info, frm_i, to, 15)
            return sym, (info, daily, intra)
        except Exception:
            return sym, None

    nifty_info = imap.get("NIFTY")
    nifty = None
    nifty_ch = 0.0
    nifty_cache = None
    if nifty_info:
        nd = client.candles("historical", nifty_info, frm_d, to)
        ni = client.candles("intraday", nifty_info, frm_i, to, 15)
        if len(nd) >= 2 and ni:
            prev = nd[-2] if nd[-1]["ts"].date() == today else nd[-1]
            curr = ni[-1]["close"]
            nifty_ch = (curr - prev["close"]) / prev["close"] * 100
            nifty = {"curr": round(curr, 2), "pdh": round(prev["high"], 2),
                     "pdl": round(prev["low"], 2),
                     "prev_close": round(prev["close"], 2),
                     "day_ch_pct": round(nifty_ch, 2),
                     "vwap": round(vwap([b for b in ni
                                         if b["ts"].date() == today]), 2)}
            nifty_cache = {"info": nifty_info,
                           "pdh": nifty["pdh"], "pdl": nifty["pdl"],
                           "prev_close": nifty["prev_close"]}
    with ThreadPoolExecutor(max_workers=4) as pool:
        fetched = dict(pool.map(fetch, FO_LIST))
    ok = {s: v for s, v in fetched.items() if v}
    quotes = {}
    try:
        mapping, id2sym = {}, {}
        for sym, (info, _, _) in ok.items():
            mapping.setdefault(info["segment"], []).append(info["security_id"])
            id2sym[(info["segment"], info["security_id"])] = sym
        for sec, idx in SECTOR_INDEX.items():
            info = imap.get(idx) if idx else None
            if info:
                mapping.setdefault(info["segment"], []).append(
                    info["security_id"])
                id2sym[(info["segment"], info["security_id"])] = \
                    "__sector__" + sec
        out = client.quote_batch(mapping)
        for seg, rows in (out.get("data") or {}).items():
            for sid, q in rows.items():
                sym = id2sym.get((seg, int(sid)))
                if sym:
                    quotes[sym] = q
    except Exception:
        quotes = {}
    results, near, early, bundle = [], [], [], []
    for sym, (info, daily, intra) in ok.items():
        bundle.extend(bundle_candidate(sym, daily, intra,
                                       quotes.get(sym), nifty_ch))
        cand = oa.prefilter_candidate(sym, daily, intra, quotes.get(sym),
                                      nifty_ch)
        if cand:
            cand["_info"] = info
            early.append(cand)
        # Near-PDH/PDL shortlist is computed in BOTH modes: in entry mode
        # it is the fast-mode cache universe (names close to triggering
        # that are not picks yet), in observe mode it is the result.
        watch = evaluate(sym, daily, intra, quotes.get(sym),
                         nifty_ch, now_ist, observe=True)
        if watch:
            watch["_info"] = info
            near.append(watch)
        if observe:
            continue
        pick = evaluate(sym, daily, intra, quotes.get(sym),
                        nifty_ch, now_ist, observe=False)
        if pick:
            pick["_info"] = info
            results.append(pick)
    if observe:
        results = near
    try:
        sector_data = sector_day_changes(client, imap, ok, today,
                                         frm_d, to, quotes)
    except Exception:
        sector_data = {}
    attach_sector(results, sector_data, nifty_ch, is_pick=not observe)
    if not observe:
        attach_sector(near, sector_data, nifty_ch, is_pick=False)
    for cand in early:  # sector confluence feeds stage-1 score (shadow)
        sec = SECTOR_MAP.get(cand["symbol"])
        data = (sector_data or {}).get(sec) or {}
        ctx = sector_context(cand["symbol"], cand["direction"],
                             data.get("day_ch_pct"), nifty_ch,
                             source=data.get("source"),
                             breadth_up_pct=data.get("breadth_up_pct"))
        cand.update({k: ctx[k] for k in
                     ("sector", "sector_day_ch_pct", "sector_vs_nifty_pct",
                      "sector_breadth_up_pct", "sector_shadow")})
        if ctx.get("sector_score") is not None:
            cand["pre_score"] = round(
                cand["pre_score"] + min(3.0, ctx["sector_score"] * 0.6), 1)
            cand["sector_score"] = ctx["sector_score"]
    early.sort(key=lambda r: -r["pre_score"])
    return (client, profile, nifty, results, len(ok), near, ok,
            nifty_cache, sector_data, early, bundle)


# ---- fast trigger mode: cached shortlist state -------------------------
# State file lives only in the Actions cache (never published): symbols,
# instrument info, compact daily bars (levels/ATR/volume context for
# evaluate()), last watch/pick levels, option expiry, fundamentals.
# No secrets/token/account data in it.

def _compact_daily(daily):
    return [[b["ts"].date().isoformat(), b["open"], b["high"], b["low"],
             b["close"], b["volume"]] for b in daily[-35:]]


def _expand_daily(rows):
    return [{"ts": datetime.datetime.fromisoformat(r[0]).replace(tzinfo=IST),
             "open": r[1], "high": r[2], "low": r[3], "close": r[4],
             "volume": r[5]} for r in rows]


def load_state():
    try:
        state = json.load(open(STATE_FILE))
        if not isinstance(state, dict) or not state.get("symbols"):
            return None
        return state
    except Exception:
        return None


def write_state(state):
    try:
        with open(STATE_FILE, "w") as fh:
            json.dump(state, fh)
    except Exception:
        pass  # cache write failure must not break the scan/feed


def state_age_min(state, now_ist):
    try:
        last = datetime.datetime.fromisoformat(state["last_full_at_ist"])
        return (now_ist - last).total_seconds() / 60
    except Exception:
        return None


def decide_mode(now_ist, state, force_full=False, force_fast=False):
    """Full at 09:15/09:30 then every 15 min; fast on the 5-min runs
    between. Minute + cache age, so GitHub cron lag cannot flip a
    quarter-hour full scan into a fast one or vice versa."""
    if force_full:
        return "full"
    if not state or state.get("date") != str(now_ist.date()) \
            or not state.get("symbols"):
        return "full"
    if force_fast:
        return "fast"
    age = state_age_min(state, now_ist)
    if age is None or age >= FULL_CACHE_AGE_MIN:
        return "full"
    if now_ist.minute % 15 < 5 and age >= 10:
        return "full"  # quarter-hour slot (incl. a few min cron lag)
    return "fast"


def build_state(now_ist, near, picks, ok, nifty_cache, sector_data=None,
                early=None, chain_history=None):
    """Cache universe = picks first, then near-PDH/PDL names by volume
    pace, capped. ok: {sym: (info, daily, intra)} from the full scan."""
    near_by = {r["symbol"]: r for r in near}
    pick_by = {p["symbol"]: p for p in picks}
    ordered = [p["symbol"] for p in picks] + [
        r["symbol"] for r in sorted(near, key=lambda r: -r["vol_ratio"])
        if r["symbol"] not in pick_by] + [
        r["symbol"] for r in (early or [])
        if r["symbol"] not in pick_by
        and r["symbol"] not in near_by]
    symbols = []
    for sym in ordered[:CACHE_MAX_SYMBOLS]:
        if sym not in ok:
            continue
        info, daily, _intra = ok[sym]
        watch = near_by.get(sym) or {}
        pick = pick_by.get(sym)
        symbols.append({
            "symbol": sym, "info": info, "daily": _compact_daily(daily),
            "levels": {k: watch.get(k) for k in
                       ("pdh", "pdl", "vwap", "vol_ratio", "watch", "curr")},
            "pick": ({k: pick.get(k) for k in
                      ("direction", "variant", "entry", "sl", "tp1", "tp2",
                       "score", "level")} if pick else None),
            "expiry": ((pick.get("option") or {}).get("expiry")
                       if pick else (next(
                           (r.get("expiry") for r in (early or [])
                            if r["symbol"] == sym), None))),
            "fundamentals": pick.get("fundamentals") if pick else None})
    return {"schema_version": 1, "date": str(now_ist.date()),
            "last_full_at_ist": now_ist.isoformat(),
            "updated_at_ist": now_ist.isoformat(), "mode": "full",
            "nifty": nifty_cache,
            "sectors": {sec: {"info": d.get("info"),
                              "prev_close": d.get("prev_close"),
                              "day_ch_pct": d.get("day_ch_pct"),
                              "breadth_up_pct": d.get("breadth_up_pct"),
                              "source": d.get("source"),
                              "index": d.get("index")}
                        for sec, d in (sector_data or {}).items()},
            "chain_history": chain_history or {},
            "symbols": symbols}


def enrich_shortlist(client, near_sorted):
    top = near_sorted[:10]
    depth = client.depth20_snapshot(
        {r["symbol"]: r["_info"] for r in top if r.get("_info")})
    for r in top:
        if r["symbol"] in depth:
            r["depth20"] = depth[r["symbol"]]
    return [{k: v for k, v in r.items() if not k.startswith("_")}
            for r in top]


def reward_tier(pick):
    """Calvin reward preference 2026-12-22 (preference, not a new hard
    gate): HIGH = room >=2R to wall/shelf (TP2 2.5R underlying by
    construction, premium TP2 reward shown); STANDARD = room
    1.5-2R, still A+ but labelled lower-reward and ranked below any
    HIGH candidate -- taken only if clearly the best/only A+ that
    scan. Room <1.5R remains hard fail in a_plus_qualifies (PFC).
    Shadow-tracked in paper journal by tier."""
    room = (pick.get("option") or {}).get("room_r") or 0
    if room >= 2.0:
        return "HIGH"
    if room >= 1.5:
        return "STANDARD-LOWER-REWARD"
    return "LOW-ROOM-FAIL"


def a_plus_qualifies(pick):
    """A+ paper gate for best_setup (silent otherwise).
    GitHub simplified score max 75, so A+ is score>=70/75 plus the agreed
    shadow criteria, not the local 88/105: tagged MOM/A, vol>=1.5x,
    risk>=0.5%, 5-day chain, room>=1.5R to nearest wall/shelf, not
    extended >1.2% beyond PDH/PDL without a retest, derivative verified,
    exact live premium bid/ask spread<=10%, delta/lot/SL/TP premiums
    present, within premium/risk caps. (PFC 2026-12-22: score 69,
    ext 1.58% MOMENTUM no retest, room 1.05R to 300 put wall -- the old
    gate called that A+ and Telegrammed it; every clause below that PFC
    fails is a hard gate, a caution label does not cure it.)"""
    opt = pick.get("option") or {}
    bid, ask = opt.get("premium_bid"), opt.get("premium_ask")
    ext_ok = ((pick.get("ext_pct") or 0) <= 1.2
              or pick.get("variant") == "RETEST")
    return bool(
        (pick.get("score") or 0) >= 70
        and pick.get("backtest_shadow") in ("BT-SHADOW-MOM", "BT-SHADOW-A")
        and (pick.get("vol_ratio") or 0) >= 1.5
        and (pick.get("risk_pct") or 0) >= 0.5
        and pick.get("chain5")
        and ext_ok
        and (opt.get("room_r") or 0) >= 1.5
        and (pick.get("checks") or {}).get("derivative_verified")
        and opt.get("within_caps") and opt.get("premium_entry")
        and bid and ask and ask >= bid
        and (ask - bid) <= 0.10 * ask
        and opt.get("delta") and opt.get("lot")
        and opt.get("premium_sl_est") and opt.get("premium_tp1_est")
        and opt.get("premium_tp2_est")
        and opt.get("strike") and opt.get("expiry"))


def telegram_qualifies(pick):
    """✅ URGENT Telegram gate = A+ gate + news checked + the contract
    in the message is exactly the feed option block (strike side matches
    direction, premium entry is the live ask). This scan never checks
    news (checks.news_checked=False), so Telegram urgent stays suppressed
    and the A+ candidate rides the feed for Kai's news/location check in
    chat before any urgent alert there."""
    opt = pick.get("option") or {}
    side = "CE" if pick.get("direction", "").endswith("CE") else "PE"
    return bool(
        a_plus_qualifies(pick)
        and (pick.get("checks") or {}).get("news_checked")
        and opt.get("side") == side
        and opt.get("premium_entry") == opt.get("premium_ask"))


def enrich_picks(client, results_sorted, expiry_by=None):
    """Top-10 picks + depth20 + fresh option chain (exact premium)."""
    picks = []
    top = results_sorted[:10]
    depth = client.depth20_snapshot(
        {p["symbol"]: p["_info"] for p in top if p.get("_info")})
    for pick in top:
        info = pick.pop("_info")
        if pick["symbol"] in depth:
            pick["depth20"] = depth[pick["symbol"]]
            imb = depth[pick["symbol"]].get("imbalance")
            if imb is not None:
                pick["checks"]["depth20_aligned"] = bool(
                    imb > 0.15 if pick["direction"].endswith("CE")
                    else imb < -0.15)
        if not derivative_ok(info):
            continue  # hard F&O gate
        try:
            plan = option_plan(
                client, info, pick,
                expiry=(expiry_by or {}).get(pick["symbol"]))
        except Exception:
            continue  # no live chain/premium = no pick (fail-closed)
        if not (plan.get("premium_entry") and plan.get("delta")
                and plan.get("lot")):
            continue  # chain incomplete = no pick
        pick["_chain_snapshot"] = plan.pop("_chain_snapshot", None)
        pick["option"] = plan
        pick["checks"]["derivative_verified"] = True
        picks.append(pick)
    return picks


def enrich_early(client, early, picks, chain_history, expiry_by,
                 now_ist):
    """Stage 2: chain snapshots for top early-warning candidates.

    Reuses chains already fetched for picks; fetches at most
    oa.MAX_CHAIN_FETCHES new chains (1 req/3s pacing). Scores vs prior
    snapshots in chain_history (mutated: today's snapshots appended).
    SHADOW ONLY -- result rows carry alert_allowed=False and are never
    best_setup/Telegram. Fail-soft per symbol."""
    snap_by = {}
    for pick in picks or []:
        snap = pick.pop("_chain_snapshot", None)
        if snap:
            snap_by[pick["symbol"]] = snap
    rows, fetched = [], 0
    for cand in (early or [])[:12]:
        sym = cand["symbol"]
        snap = snap_by.get(sym)
        if snap is None:
            if fetched >= oa.MAX_CHAIN_FETCHES:
                continue
            info = cand.get("_info")
            if not derivative_ok(info):
                continue
            try:
                expiry = (expiry_by or {}).get(sym) or cand.get("expiry")
                if not expiry or expiry < now_ist.date().isoformat():
                    expiries = client.expirylist(info)
                    if not expiries:
                        continue
                    expiry = expiries[0]
                data = client.optionchain(info, expiry)
                snap = oa.chain_snapshot(data, sym, expiry,
                                         now_ist.isoformat(),
                                         lot=info.get("lot"))
                fetched += 1
            except Exception:
                continue
            if not snap:
                continue
        cand["expiry"] = snap["expiry"]
        prior = oa.append_snapshot(chain_history, snap)
        clean = {k: v for k, v in cand.items() if not k.startswith("_")}
        rows.append(oa.score_accumulation(clean, snap, prior))
    rows.sort(key=lambda r: -r["accum_score"])
    return rows


def finalize_best(client, result, picks, now_ist, fund_by=None,
                  info_by=None):
    """Best = first within-caps pick; fundamentals (cached in fast mode,
    they do not change intraday) + stable alert_key + deduped Telegram.
    alert_key drops the entry price so 5-min refreshes of the same setup
    do not re-alert; entry/premium still update in best_setup."""
    for p in picks:
        p["reward_tier"] = reward_tier(p)
    ranked = sorted((p for p in picks if a_plus_qualifies(p)),
                    key=lambda p: (p["reward_tier"] != "HIGH",
                                   p.get("backtest_shadow")
                                   != "BT-SHADOW-MOM", -p["score"],
                                   -((p.get("option") or {})
                                     .get("room_r") or 0)))
    for p in picks:
        p["a_plus"] = a_plus_qualifies(p)
    best = ranked[0] if ranked else None
    if not best:
        return None
    cached_fund = (fund_by or {}).get(best["symbol"])
    if cached_fund:
        best["fundamentals"] = cached_fund
    else:
        try:
            info = (info_by or {}).get(best["symbol"]) or \
                instrument_map().get(ALIASES.get(best["symbol"],
                                                 best["symbol"]))
            if info and info["segment"] == "NSE_EQ":
                best["fundamentals"] = client.company_info(info)
        except Exception:
            pass  # fundamentals are context, never block the alert
    result["status"] = "setup"
    result["best_setup"] = best
    result["alert_key"] = (f"{now_ist.date()}:{best['symbol']}:"
                           f"{best['direction']}:{best['variant']}")
    result["telegram_sent"] = maybe_telegram(best, now_ist)
    if not result["telegram_sent"] and not telegram_qualifies(best):
        result["telegram_blocked_reason"] = (
            "news not checked in GitHub scan; A+ candidate in feed for "
            "Kai check in chat, no Telegram urgent")
    return best


def fast_scan(now_ist, observe, state):
    """Re-check cached symbols only: fresh 15m intraday candles (forming
    bar included, same evaluate() rules) + quote; daily context, expiry
    and fundamentals from cache. No scrip-master parse, no universe scan."""
    client = DhanClient()
    profile = client.profile_sanitized()
    if str(profile.get("dataPlan", "")).lower() != "active":
        raise DhanError("Dhan dataPlan not Active")
    today = now_ist.date()
    frm_i = str(today - datetime.timedelta(days=8))
    to = str(today + datetime.timedelta(days=1))
    entries = {e["symbol"]: e for e in state["symbols"]
               if e["symbol"] in FO_LIST
               and derivative_ok(e.get("info"))}  # stale-cache gate
    nifty, nifty_ch = None, 0.0
    nc = state.get("nifty") or {}
    if nc.get("info") and nc.get("prev_close"):
        ni = client.candles("intraday", nc["info"], frm_i, to, 15)
        if ni:
            curr = ni[-1]["close"]
            nifty_ch = (curr - nc["prev_close"]) / nc["prev_close"] * 100
            nifty = {"curr": round(curr, 2), "pdh": nc.get("pdh"),
                     "pdl": nc.get("pdl"), "prev_close": nc["prev_close"],
                     "day_ch_pct": round(nifty_ch, 2),
                     "vwap": round(vwap([b for b in ni
                                         if b["ts"].date() == today]), 2)}

    def fetch(sym):
        info = entries[sym]["info"]
        try:
            intra = client.candles("intraday", info, frm_i, to, 15)
            return sym, (info, _expand_daily(entries[sym]["daily"]), intra)
        except Exception:
            return sym, None

    with ThreadPoolExecutor(max_workers=4) as pool:
        fetched = dict(pool.map(fetch, list(entries)))
    ok = {s: v for s, v in fetched.items() if v}
    if not ok:
        raise DhanError("fast scan: no cached symbols fetched")
    quotes = {}
    try:
        mapping, id2sym = {}, {}
        for sym, (info, _, _) in ok.items():
            mapping.setdefault(info["segment"],
                               []).append(info["security_id"])
            id2sym[(info["segment"], info["security_id"])] = sym
        for sec, cached in (state.get("sectors") or {}).items():
            info = cached.get("info")
            if info:
                mapping.setdefault(info["segment"], []).append(
                    info["security_id"])
                id2sym[(info["segment"], info["security_id"])] = \
                    "__sector__" + sec
        out = client.quote_batch(mapping)
        for seg, rows in (out.get("data") or {}).items():
            for sid, q in rows.items():
                sym = id2sym.get((seg, int(sid)))
                if sym:
                    quotes[sym] = q
    except Exception:
        quotes = {}
    results, near, early, bundle = [], [], [], []
    for sym, (info, daily, intra) in ok.items():
        bundle.extend(bundle_candidate(sym, daily, intra,
                                       quotes.get(sym), nifty_ch))
        cand = oa.prefilter_candidate(sym, daily, intra, quotes.get(sym),
                                      nifty_ch)
        if cand:
            cand["_info"] = info
            early.append(cand)
        watch = evaluate(sym, daily, intra, quotes.get(sym),
                         nifty_ch, now_ist, observe=True)
        if watch:
            watch["_info"] = info
            near.append(watch)
        if observe:
            continue
        pick = evaluate(sym, daily, intra, quotes.get(sym),
                        nifty_ch, now_ist, observe=False)
        if pick:
            pick["_info"] = info
            results.append(pick)
    if observe:
        results = near
    # Sector refresh: cached index prev_close + fresh quote ltp; sectors
    # without an index keep the full-scan constituent median (labelled,
    # refreshed next full scan). Old state without sectors -> n/a fields.
    sector_data = {}
    for sec, cached in (state.get("sectors") or {}).items():
        entry = dict(cached)
        q = quotes.get("__sector__" + sec) or {}
        if cached.get("prev_close") and q.get("last_price"):
            entry["day_ch_pct"] = round(
                (float(q["last_price"]) - cached["prev_close"])
                / cached["prev_close"] * 100, 2)
            entry["source"] = f"Dhan index {cached.get('index')}"
        sector_data[sec] = entry
    attach_sector(results, sector_data, nifty_ch, is_pick=not observe)
    if not observe:
        attach_sector(near, sector_data, nifty_ch, is_pick=False)
    for cand in early:
        sec = SECTOR_MAP.get(cand["symbol"])
        data = (sector_data or {}).get(sec) or {}
        ctx = sector_context(cand["symbol"], cand["direction"],
                             data.get("day_ch_pct"), nifty_ch,
                             source=data.get("source"),
                             breadth_up_pct=data.get("breadth_up_pct"))
        cand.update({k: ctx[k] for k in
                     ("sector", "sector_day_ch_pct", "sector_vs_nifty_pct",
                      "sector_breadth_up_pct", "sector_shadow")})
        if ctx.get("sector_score") is not None:
            cand["pre_score"] = round(
                cand["pre_score"] + min(3.0, ctx["sector_score"] * 0.6), 1)
            cand["sector_score"] = ctx["sector_score"]
    early.sort(key=lambda r: -r["pre_score"])
    return (client, profile, nifty, results, len(ok), near, ok, entries,
            sector_data, early, bundle)


def refresh_state(now_ist, state, near, picks, early=None,
                  chain_history=None):
    """Fast run updates cached levels/picks/expiry/fundamentals in place;
    last_full_at_ist is untouched so cache-age mode logic still works.
    The symbol universe is NOT shrunk by a fast run."""
    near_by = {r["symbol"]: r for r in near}
    pick_by = {p["symbol"]: p for p in picks}
    for entry in state["symbols"]:
        sym = entry["symbol"]
        if sym in near_by:
            entry["levels"] = {k: near_by[sym].get(k) for k in
                               ("pdh", "pdl", "vwap", "vol_ratio",
                                "watch", "curr")}
        if sym in pick_by:
            pick = pick_by[sym]
            entry["pick"] = {k: pick.get(k) for k in
                             ("direction", "variant", "entry", "sl",
                              "tp1", "tp2", "score", "level")}
            expiry = (pick.get("option") or {}).get("expiry")
            if expiry:
                entry["expiry"] = expiry
            if pick.get("fundamentals"):
                entry["fundamentals"] = pick["fundamentals"]
    if chain_history is not None:
        state["chain_history"] = chain_history
    for cand in early or []:
        for entry in state["symbols"]:
            if entry["symbol"] == cand["symbol"] and cand.get("expiry"):
                entry["expiry"] = cand["expiry"]
    state["updated_at_ist"] = now_ist.isoformat()
    state["mode"] = "fast"
    write_state(state)


def main(argv=None):
    ap = argparse.ArgumentParser(description="Dhan GitHub Indian scan")
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--force", action="store_true",
                    help="run outside market hours (generates token!)")
    ap.add_argument("--observe", action="store_true",
                    help="force observe/shortlist mode")
    ap.add_argument("--full", action="store_true",
                    help="force full-universe scan")
    ap.add_argument("--fast", action="store_true",
                    help="force cached-shortlist fast scan (full if no cache)")
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args(argv)
    if args.self_test:
        return self_test()
    if args.limit:
        del FO_LIST[args.limit:]
    now_ist = datetime.datetime.now(IST)
    t = now_ist.time()
    market_day = now_ist.weekday() < 5 and \
        now_ist.date().isoformat() not in HOLIDAYS
    observe = args.observe or (market_day
                               and datetime.time(9, 15) <= t < datetime.time(9, 45))
    # < 11:31 so a cron run starting in the 11:30 minute still counts as
    # the 11:30 scan; nothing generates a token from 11:31 on.
    entry_window = market_day and datetime.time(9, 45) <= t < datetime.time(11, 31)
    if not args.force and not (observe or entry_window):
        # Do NOT generate a token outside scan windows: it would
        # invalidate the Muse Dhan token for nothing.
        result = base_result(now_ist, "market_closed" if not market_day
                             else "outside_window")
        write_result(result)
        print(f"{result['status']} {now_ist:%a %H:%M} IST, no token generated")
        return 0
    state = load_state()
    mode = decide_mode(now_ist, state,
                       force_full=args.full or args.force,
                       force_fast=args.fast)
    result = base_result(now_ist, "observe" if observe else "no_setup")
    result["mode"] = mode
    if mode == "fast" and state:
        age = state_age_min(state, now_ist)
        result["cache_age_sec"] = round(age * 60) if age is not None else None
        result["symbols_cached"] = len(state.get("symbols") or [])
    try:
        if mode == "fast":
            (client, profile, nifty, results, ok_count, near, ok,
             entries, sector_data, early, bundle) = fast_scan(
                now_ist, observe, state)
            expiry_by = {s: e.get("expiry") for s, e in entries.items()}
            fund_by = {s: e.get("fundamentals")
                       for s, e in entries.items()}
            info_by = {s: e.get("info") for s, e in entries.items()}
        else:
            (client, profile, nifty, results, ok_count, near, ok,
             nifty_cache, sector_data, early, bundle) = scan(now_ist,
                                                             observe)
            expiry_by = fund_by = info_by = None
        result.update({"session_ok": True, "profile": profile,
                       "nifty": nifty,
                       "sectors": sector_summary(
                           sector_data,
                           (nifty or {}).get("day_ch_pct") or 0.0),
                       "symbols_scanned": ok_count,
                       "symbols_total": len(FO_LIST)})
        near_sorted = sorted(near, key=lambda r: -r["vol_ratio"])
        chain_history = {}
        if state and state.get("date") == str(now_ist.date()):
            chain_history = state.get("chain_history") or {}
        picks = []
        if not observe:
            results.sort(key=lambda p: (
                p.get("backtest_shadow") is None,
                p.get("backtest_shadow") != "BT-SHADOW-MOM",
                -p["score"], -p["vol_ratio"]))
            picks = enrich_picks(client, results, expiry_by=expiry_by)
        # Early-warning shadow runs in observe AND entry windows: the
        # 09:15-09:45 snapshots are the baseline that makes 09:45+
        # OI-change scoring possible. Never alerts.
        result["early_warning_shadow"] = enrich_early(
            client, early, picks, chain_history, expiry_by, now_ist)
        result["early_warning_meta"].update({
            "candidates_prefiltered": len(early or []),
            "snapshots_scored": len(result["early_warning_shadow"]),
            "baseline_only": sum(
                1 for r in result["early_warning_shadow"]
                if r["status"] == "BASELINE_ONLY"),
            "note": "shadow/paper only; first snapshot baseline-capped; "
                    "promotion via promotion_gate on fresh journal"})
        result["overnight_buildup"] = overnight_rows(
            result["early_warning_shadow"])
        if observe:
            result["shortlist"] = enrich_shortlist(client, near_sorted)
            result["bundle"] = finalize_bundle(
                bundle, [], result["early_warning_shadow"],
                sector_data, (nifty or {}).get("day_ch_pct") or 0.0,
                overnight=result["overnight_buildup"])
            picks = []
            print(f"{mode} observe shortlist {len(result['shortlist'])} "
                  f"of {ok_count} scanned")
        else:
            result["picks"] = picks
            # Near names ride along in the feed too (schema-compatible
            # extra content in the existing shortlist field).
            result["shortlist"] = [
                {k: v for k, v in r.items() if not k.startswith("_")}
                for r in near_sorted[:10]]
            finalize_best(client, result, picks, now_ist,
                          fund_by=fund_by, info_by=info_by)
            result["bundle"] = finalize_bundle(
                bundle, picks, result["early_warning_shadow"],
                sector_data, (nifty or {}).get("day_ch_pct") or 0.0,
                overnight=result["overnight_buildup"])
            print(f"{mode} scanned {ok_count}, picks {len(picks)}, "
                  f"status {result['status']}")
        if mode == "full":
            new_state = build_state(now_ist, near, picks, ok, nifty_cache,
                                    sector_data, early=early,
                                    chain_history=chain_history)
            write_state(new_state)
            result["symbols_cached"] = len(new_state["symbols"])
        else:
            refresh_state(now_ist, state, near, picks, early=early,
                          chain_history=chain_history)
    except Exception as exc:
        result.update({"status": "error", "error": sanitize(exc)})
        print(f"error: {result['error']}")
        write_result(result)
        return 1
    write_result(result)
    return 0



def maybe_telegram(best, now_ist):
    try:
        state = json.load(open(ALERTED_FILE))
        if state.get("date") != str(now_ist.date()):
            state = {"date": str(now_ist.date()), "keys": []}
    except Exception:
        state = {"date": str(now_ist.date()), "keys": []}
    # Stable per setup per day (no entry price): fast 5-min refreshes of
    # the same setup update the feed premium without re-alerting.
    key = f"{best['symbol']}:{best['direction']}:{best['variant']}"
    if key in state["keys"]:
        return False
    if not telegram_qualifies(best):
        return False  # no urgent without news check; dedupe not consumed
    opt = best.get("option") or {}
    msg = (f"✅ URGENT — TAKE ORDER CHECK NOW ✅\n"
           f"A+ PAPER {best.get('backtest_shadow')} | "
           f"{best['symbol']} {best['direction']} score {best['score']}/75 "
           f"{best['setup']}\nStock entry {best['entry']} SL {best['sl']} "
           f"TP1 {best['tp1']} TP2 {best['tp2']}\n"
           f"Option {opt.get('strike')} {opt.get('side')} exp "
           f"{opt.get('expiry')} lot {opt.get('lot')} premium entry "
           f"{opt.get('premium_entry')} (bid {opt.get('premium_bid')}/"
           f"ask {opt.get('premium_ask')}) SL~{opt.get('premium_sl_est')} "
           f"TP1~{opt.get('premium_tp1_est')} "
           f"TP2~{opt.get('premium_tp2_est')} outlay~Rs"
           f"{opt.get('outlay_inr')} risk~Rs"
           f"{opt.get('risk_inr_est')}\n{money_line(opt)}\n"
           f"Sector {best.get('sector')} "
           f"{best.get('sector_day_ch_pct')}% vs Nifty "
           f"{best.get('sector_vs_nifty_pct')}% "
           f"({best.get('sector_shadow')}, shadow)\n"
           f"Reward {best.get('reward_tier') or reward_tier(best)}: "
           f"premium TP1 {opt.get('premium_reward_r_tp1')}R / TP2 "
           f"{opt.get('premium_reward_r_tp2')}R vs risk | "
           f"Vol {best['vol_ratio']}x | room "
           f"{opt.get('room_r')}R to wall {opt.get('room_wall')} | "
           f"{best['pressure']} | Data: Dhan API "
           f"{now_ist:%H:%M} IST | news checked")
    sent = send_telegram(msg)
    if sent:
        state["keys"].append(key)
        json.dump(state, open(ALERTED_FILE, "w"))
    return sent


def _bar(day, hh, mm, o, h, l, c, v):
    return {"ts": datetime.datetime(2026, 12, day, hh, mm, tzinfo=IST),
            "open": o, "high": h, "low": l, "close": c, "volume": v}


def self_test():
    # RFC 6238 vector: secret ASCII "12345678901234567890", t=59 -> 287082
    secret = base64.b32encode(b"12345678901234567890").decode()
    assert totp_code(secret, at=59) == "287082", totp_code(secret, at=59)
    assert sanitize("pin 1234 leak") == "pin 1234 leak"  # no env, no-op
    os.environ["DHAN_PIN"] = "987654"
    assert "987654" not in sanitize("x987654y")
    del os.environ["DHAN_PIN"]
    now = datetime.datetime(2026, 12, 21, 10, 0, tzinfo=IST)
    daily = [_bar(1 + i % 18, 15, 30, 100, 102, 98, 101, 100000)
             for i in range(30)]
    daily[-2] = _bar(18, 15, 30, 100, 105, 99, 104, 100000)  # PDH 105
    daily[-1] = _bar(21, 15, 30, 104, 108, 103, 107.5, 300000)
    intra = [_bar(21, 9, 15, 104, 106, 103.5, 105.8, 80000),
             _bar(21, 9, 30, 105.8, 106.5, 105.1, 105.4, 60000),
             _bar(21, 9, 45, 105.4, 106.8, 105.3, 106.6, 90000),
             _bar(21, 10, 0, 106.6, 107, 106.2, 106.8, 70000)]
    pick = evaluate("TEST", daily, intra, {"buy_quantity": 700,
                                           "sell_quantity": 300},
                    0.4, now)
    assert pick and pick["direction"] == "BUY CE", pick
    assert pick["variant"] == "RETEST" and pick["score"] >= MIN_SCORE, pick
    assert pick["sl"] < pick["entry"] < pick["tp1"] < pick["tp2"]
    assert pick["entry"] - pick["sl"] <= pick["entry"] * 0.012 + 0.01
    # PE mirror
    daily_pe = [_bar(1 + i % 18, 15, 30, 100, 102, 98, 99, 100000)
                for i in range(30)]
    daily_pe[-2] = _bar(18, 15, 30, 100, 101, 95, 96, 100000)  # PDL 95
    daily_pe[-1] = _bar(21, 15, 30, 96, 97, 92, 92.5, 300000)
    intra_pe = [_bar(21, 9, 15, 96, 96.5, 94, 94.2, 80000),
                _bar(21, 9, 30, 94.2, 94.9, 93.5, 94.6, 60000),
                _bar(21, 9, 45, 94.6, 94.7, 92.4, 92.6, 90000),
                _bar(21, 10, 0, 92.6, 93.2, 92, 92.2, 70000)]
    pick_pe = evaluate("TESTPE", daily_pe, intra_pe,
                       {"buy_quantity": 300, "sell_quantity": 700},
                       -0.4, now)
    assert pick_pe and pick_pe["direction"] == "BUY PE", pick_pe
    # Nifty regime blocks CE on strong down day; flat/low volume no pick
    assert evaluate("TEST", daily, intra, None, -2.0, now) is None
    low_vol = [dict(b, volume=1000) for b in intra]
    assert evaluate("TEST", daily, low_vol, None, 0.4, now) is None
    # Observe shortlist
    obs = evaluate("TEST", daily, intra, None, 0.4, now, observe=True)
    assert obs and "CE near/above PDH" in obs["watch"], obs
    # 20-depth binary parser + imbalance (synthetic packets)
    def depth_msg(code, levels):
        body = b"".join(struct.pack("<dII", p, q, o) for p, q, o in levels)
        body += b"\x00" * (20 * 16 - len(body))
        return struct.pack("<hBBiI", 12 + len(body), code, 1, 2885, 20) + body
    bid = _parse_depth20(depth_msg(41, [(100.0, 500, 3), (99.9, 300, 2)]))
    ask = _parse_depth20(depth_msg(51, [(100.1, 200, 1), (100.2, 100, 1)]))
    assert bid["side"] == "bid" and len(bid["levels"]) == 2, bid
    imb = _imbalance(bid["levels"], ask["levels"])
    assert imb["imbalance"] > 0.4 and imb["spread"] == 0.1, imb
    assert _parse_depth20(b"\x00" * 5) is None
    # Result JSON sanitized shape
    r = base_result(now, "no_setup")
    blob = json.dumps(r)
    assert "accessToken" not in blob and "DHAN_PIN" not in blob
    assert r["mode"] is None and r["shortlist"] == [] and r["picks"] == []
    assert r["early_warning_shadow"] == []
    assert r["early_warning_meta"]["alert_allowed"] is False
    assert oa.self_test() == 0
    # Fast-mode decision: full 09:15/09:30/quarter hours, fast between,
    # stale/missing/yesterday cache -> full, cron-lag quarter -> full.
    def at(hh, mm):
        return datetime.datetime(2026, 12, 21, hh, mm, tzinfo=IST)
    def state_at(hh, mm):
        return {"date": "2026-12-21", "symbols": [{"symbol": "TEST"}],
                "last_full_at_ist": at(hh, mm).isoformat()}
    assert decide_mode(at(9, 15), None) == "full"
    assert decide_mode(at(9, 20), state_at(9, 15)) == "fast"
    assert decide_mode(at(9, 25), state_at(9, 15)) == "fast"
    assert decide_mode(at(9, 30), state_at(9, 15)) == "full"
    assert decide_mode(at(9, 35), state_at(9, 30)) == "fast"
    assert decide_mode(at(9, 45), state_at(9, 30)) == "full"
    assert decide_mode(at(9, 50), state_at(9, 45)) == "fast"
    assert decide_mode(at(9, 55), state_at(9, 45)) == "fast"
    assert decide_mode(at(10, 0), state_at(9, 45)) == "full"
    assert decide_mode(at(10, 2), state_at(9, 45)) == "full"   # cron lag
    assert decide_mode(at(10, 0), state_at(9, 48)) == "full"   # lagged full
    assert decide_mode(at(10, 7), state_at(9, 45)) == "full"   # missed runs
    assert decide_mode(at(11, 25), state_at(11, 15)) == "fast"
    assert decide_mode(at(11, 30), state_at(11, 15)) == "full"
    stale = state_at(9, 15)
    stale["date"] = "2026-12-18"
    assert decide_mode(at(9, 20), stale) == "full"
    assert decide_mode(at(9, 20), state_at(9, 15), force_full=True) == "full"
    # State round-trip: cached daily bars still drive evaluate() to the
    # same pick; state carries levels/expiry, no secrets.
    info = {"security_id": 1, "segment": "NSE_EQ", "instrument": "EQUITY",
            "lot": 100}
    ok_map = {"TEST": (info, daily, intra)}
    near = [dict(obs, _info=info)]
    pick_cached = dict(pick, _info=info,
                       option={"expiry": "2026-12-31", "within_caps": True},
                       fundamentals={"pe": 20})
    st = build_state(now, near, [pick_cached], ok_map,
                     {"info": info, "prev_close": 100, "pdh": 101,
                      "pdl": 99})
    assert st["symbols"][0]["expiry"] == "2026-12-31"
    assert st["symbols"][0]["levels"]["pdh"] == 105
    assert "DHAN_PIN" not in json.dumps(st)
    daily_rt = _expand_daily(st["symbols"][0]["daily"])
    pick_rt = evaluate("TEST", daily_rt, intra,
                       {"buy_quantity": 700, "sell_quantity": 300},
                       0.4, now)
    assert pick_rt and pick_rt["direction"] == "BUY CE", pick_rt
    assert pick_rt["sl"] == pick["sl"] and pick_rt["score"] == pick["score"]
    # Sector map covers the whole F&O universe; confluence CE/PE mirror
    assert len(FO_LIST) == 218 and len(set(FO_LIST)) == 218
    assert not ({"ATGL", "TATAMOTORS", "GRANULES", "PEL", "ZENTEC"}
                & set(FO_LIST))  # pruned no-derivative names
    assert {"TMPV", "BDL", "WAAREEENER", "HYUNDAI"} <= set(FO_LIST)
    assert derivative_ok({"fut_id": 1, "has_options": True})
    assert not derivative_ok({"has_options": True})
    assert not derivative_ok({"fut_id": 1})
    assert not derivative_ok(None)
    assert len(SECTOR_MAP) == len(FO_LIST)
    assert all(s in SECTOR_MAP for s in FO_LIST)
    ctx = sector_context("HDFCBANK", "CE", 0.8, 0.3, "index", 70)
    assert ctx["sector_shadow"] == "SECTOR-ALIGNED" and ctx["sector_score"] == 5
    ctx_pe = sector_context("HDFCBANK", "PE", 0.8, 0.3, "index", 70)
    assert ctx_pe["sector_shadow"] == "SECTOR-AGAINST"
    assert sector_context("ALKEM", "CE", None, 0.3)["sector_shadow"] == "SECTOR-N/A"
    assert _median([1.0, 3.0, 2.0]) == 2.0 and _median([]) is None
    # WAAREEENER 2026-12-22 (must still pass): RETEST, score 72/75,
    # ext 2.03% but retest formed, vol 3.01x, room ~2.0R to 1900 wall.
    aplus = {"symbol": "WAAREEENER", "direction": "BUY PE",
             "variant": "RETEST", "score": 72, "ext_pct": 2.03,
             "backtest_shadow": "BT-SHADOW-A", "vol_ratio": 3.01,
             "risk_pct": 1.25, "chain5": True,
             "checks": {"derivative_verified": True,
                        "news_checked": False},
             "option": {"within_caps": True, "premium_entry": 63.6,
                        "premium_bid": 62.6, "premium_ask": 63.6,
                        "delta": 0.572, "lot": 175, "premium_sl_est": 49.6,
                        "premium_tp1_est": 83.1, "premium_tp2_est": 96.5,
                        "strike": 1980, "side": "PE", "room_r": 2.0,
                        "room_wall": 1900, "expiry": "2026-12-29"}}
    assert a_plus_qualifies(aplus)
    # Calvin money line: WAAREEENER 1 lot investment/loss/TP profits.
    assert money_amounts(aplus["option"]) == {
        "investment_inr": 11130, "loss_inr_est": 2450,
        "tp1_profit_inr_est": 3413, "tp2_profit_inr_est": 5758}, \
        money_amounts(aplus["option"])
    assert "Investment Rs11,130" in money_line(aplus["option"])
    assert "loss -Rs2,450" in money_line(aplus["option"])
    assert "TP1 profit +Rs3,413" in money_line(aplus["option"])
    assert "TP2 profit +Rs5,758" in money_line(aplus["option"])
    # News unchecked in GitHub scan: feed candidate, NO Telegram urgent.
    assert not telegram_qualifies(aplus)
    checked = json.loads(json.dumps(aplus))
    checked["checks"]["news_checked"] = True
    assert telegram_qualifies(checked)
    mismatch = json.loads(json.dumps(checked))
    mismatch["option"]["premium_entry"] = 5.2  # != ask: stale contract
    assert not telegram_qualifies(mismatch)
    # PFC 2026-12-22 false A+ (must reject): score 69, MOMENTUM ext
    # 1.58% no retest, room 1.05R to 300 put wall, news not checked.
    pfc = {"symbol": "PFC", "direction": "BUY PE", "variant": "MOMENTUM",
           "score": 69, "ext_pct": 1.58,
           "backtest_shadow": "BT-SHADOW-MOM", "vol_ratio": 2.8,
           "risk_pct": 0.8, "chain5": True,
           "checks": {"derivative_verified": True, "news_checked": False},
           "option": {"within_caps": True, "premium_entry": 5.2,
                      "premium_bid": 5.1, "premium_ask": 5.2,
                      "delta": 0.551, "lot": 1300, "premium_sl_est": 3.83,
                      "premium_tp1_est": 7.25, "premium_tp2_est": 8.62,
                      "strike": 305, "side": "PE", "room_r": 1.05,
                      "room_wall": 300, "expiry": "2026-12-29"}}
    assert not a_plus_qualifies(pfc)
    assert not telegram_qualifies(pfc)
    # Each PFC failure alone is a hard gate, not a caution:
    for fix in ({"score": 72}, {"ext_pct": 0.5},
                {"variant": "RETEST"}):
        still_bad = dict(pfc, **fix)
        assert not a_plus_qualifies(still_bad), fix
    room_only = json.loads(json.dumps(pfc))
    room_only.update(score=72, ext_pct=0.5)
    assert not a_plus_qualifies(room_only)  # room 1.05R alone blocks
    room_only["option"]["room_r"] = 1.6
    assert a_plus_qualifies(room_only)
    # Reward preference: WAAREEENER room 2.0R = HIGH, 1.6R room =
    # STANDARD lower-reward (still A+, ranked below HIGH), PFC fail.
    assert reward_tier(aplus) == "HIGH"
    assert reward_tier(room_only) == "STANDARD-LOWER-REWARD"
    assert reward_tier(pfc) == "LOW-ROOM-FAIL"
    assert not a_plus_qualifies(dict(aplus, backtest_shadow=None))
    assert not a_plus_qualifies(dict(aplus, vol_ratio=1.2))
    wide = json.loads(json.dumps(aplus)); wide["option"]["premium_bid"] = 40
    assert not a_plus_qualifies(wide)  # spread >10% = silent
    fake = [{"symbol": "ALKEM", "direction": "BUY CE", "checks": {}}]
    attach_sector(fake, {"PHARMA": {"day_ch_pct": 0.9, "source": "idx",
                                    "breadth_up_pct": 75}}, 0.2)
    assert fake[0]["sector_shadow"] == "SECTOR-ALIGNED"
    assert fake[0]["checks"]["sector_aligned"] is True
    # Unified bundle: trendline + volume break + cup approx + ranking
    import datetime as _dt
    def _dbar(i, o, h, l, c, v=100000):
        return {"ts": _dt.datetime(2026, 9, 1, tzinfo=IST)
                + _dt.timedelta(days=i),
                "open": o, "high": h, "low": l, "close": c, "volume": v}
    # Descending resistance swing highs 120 -> 112, curr breaks line
    tl_daily = [_dbar(i, 100, 101, 99, 100) for i in range(60)]
    tl_daily[40] = _dbar(40, 118, 120, 117, 118)
    tl_daily[50] = _dbar(50, 110, 112, 109, 110)
    tl_daily[59] = _dbar(59, 104, 105, 103, 104)  # prev close below line
    assert _trendline_break(tl_daily, 110.0, "CE") is not None
    assert _trendline_break(tl_daily, 100.0, "CE") is None
    # Cup approx: rim 120, dip 100 (-16.7%), recovery, handle, break
    cup_daily = [_dbar(i, 110, 112, 108, 110) for i in range(70)]
    cup_daily[20] = _dbar(20, 118, 120, 117, 119)
    for i in range(21, 40):
        px = 119 - (i - 20) * 1.0
        cup_daily[i] = _dbar(i, px, px + 1, px - 1, px)
    for i in range(40, 62):
        px = 100 + (i - 39) * 0.85
        cup_daily[i] = _dbar(i, px, px + 1, px - 1, px)
    for i in range(62, 70):
        cup_daily[i] = _dbar(i, 117, 118.5, 116, 117.5)
    assert _cup_handle(cup_daily, 119.0, "CE") is not None, \
        _cup_handle(cup_daily, 119.0, "CE")
    assert _cup_handle(cup_daily[:30], 119.0, "CE") is None  # too short
    # Bundle candidate on the CE retest fixture: tags + honest score
    brows = bundle_candidate("TEST", daily, intra,
                             {"buy_quantity": 700, "sell_quantity": 300},
                             0.4)
    ce_row = [r for r in brows if r["direction"] == "CE"]
    assert ce_row and "PDH_PDL_BREAK_RETEST" in ce_row[0]["strategies"]
    assert ce_row[0]["probability_score"] > 30
    assert ce_row[0]["news_flow"].startswith("NOT_CHECKED")
    assert ce_row[0]["alert_allowed"] is False
    assert ce_row[0]["tier"] == "WATCH_SHADOW"  # bundle alone never A+
    # Volume break tag: last bar spike
    intra_vb = [dict(b) for b in intra]
    intra_vb[-1] = dict(intra_vb[-1], volume=400000)
    vb = bundle_candidate("TEST", daily, intra_vb, None, 0.4)
    assert any("VOLUME_BREAK" in r["strategies"] for r in vb), vb
    # finalize_bundle segregation: A+ candidate ranks first, money line
    fake_pick = dict(aplus)
    ranked_b = finalize_bundle(
        [dict(ce_row[0])], [fake_pick], [], {}, 0.4)
    assert ranked_b[0]["a_plus"] is True
    assert ranked_b[0]["tier"].startswith("A_PLUS_CANDIDATE")
    assert "Investment" in ranked_b[0]["money_line"]
    assert ranked_b[0]["bundle_rank"] == 1
    shadow_only = finalize_bundle([dict(ce_row[0])], [], [], {}, 0.4)
    assert shadow_only[0]["tier"] == "WATCH_SHADOW"
    assert shadow_only[0]["a_plus"] is False
    # Hidden/anomaly layer: volume anomaly + imbalance + OI rising
    intra_h = [dict(b) for b in intra]
    intra_h[-1] = dict(intra_h[-1], volume=600000)
    hb = bundle_candidate("TEST", daily, intra_h,
                          {"buy_quantity": 800, "sell_quantity": 200}, 0.4)
    hce = [r for r in hb if r["direction"] == "CE"][0]
    assert "VOLUME_ANOMALY" in hce["strategies"], hce
    assert "ORDER_BOOK_IMBALANCE" in hce["strategies"]
    assert "HIDDEN_SIGNAL" in hce["strategies"]
    assert hce["tier"] == "WATCH_SHADOW" and not hce["alert_allowed"]
    fin_h = finalize_bundle([dict(hce)], [], [{
        "symbol": "TEST", "direction": "CE", "accum_score": 70,
        "strike_flags": [{"bias": "bullish",
                          "class": "call buying/long buildup"}]}],
        {}, 0.4)
    assert "OI_VOLUME_PREMIUM_RISING" in fin_h[0]["strategies"]
    assert fin_h[0]["hidden_signal"] is True
    assert fin_h[0]["tier"] == "WATCH_SHADOW"  # hidden never entry alone
    assert ob.self_test() == 0
    fin_o = finalize_bundle([dict(ce_row[0])], [], [], {}, 0.4,
                            overnight=[{"symbol": "TEST",
                                        "direction": "CE",
                                        "buildup_score": 72,
                                        "status": "STRONG_SWING_OPTIONS_WATCH",
                                        "hidden_aligned_count": 2,
                                        "trigger_level": 105,
                                        "invalidation_level": 99,
                                        "curr": 104.6, "vol_ratio": 1.8}])
    assert "OVERNIGHT_BUILDUP" in fin_o[0]["strategies"], fin_o
    assert fin_o[0]["overnight_buildup"]["display_label"].endswith(
        "SWING OPTIONS WATCH")
    assert fin_o[0]["tier"] == "WATCH_SHADOW"  # swing watch never A+
    assert fin_o[0]["alert_allowed"] is False
    print("self-test PASS: TOTP vector, sanitize, CE/PE retest, "
          "regime block, volume gate, observe, result shape, "
          "full/fast mode decision, state round-trip, sector map/context, "
          "option-accumulation shadow, strategy bundle; "
          f"universe {len(FO_LIST)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
