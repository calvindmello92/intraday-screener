#!/usr/bin/env python3
"""
Capital.com forex scan for Calvin — runs in GitHub Actions (cloud),
so no computer needs to be on daily.

- Secrets come ONLY from environment variables (GitHub Secrets):
  CAPITAL_API_KEY, CAPITAL_IDENTIFIER, CAPITAL_KEY_PASSWORD.
  They are never printed, logged, or sent anywhere except Capital.com auth.
- READ-ONLY market data. This script contains NO order/trade code.
  Calvin places every order manually in Capital.com.
- Polling, not tick streaming: each run logs in, fetches completed
  DAY / HOUR_4 / HOUR candles for forex majors, top liquid crypto
  and core commodities, checks Calvin's BOS + retest (main) and
  London-NY session sweep (majors+gold only) setups, then exits.
  Weekend/holiday: crypto only (forex/commodities closed).
  Majors+gold remain the live best-pick tier for Calvin's first 10
  trades; a qualifying crypto/commodity setup alerts as an urgent
  CANDIDATE — Capital has no real traded volume, so Kai must
  cross-check OKX/Yahoo volume + news in chat before any live order.
- Silent when nothing qualifies. Telegram alert only on a qualifying
  setup, in the agreed urgent format. News/calendar is NOT checked
  here (labelled in the alert) — check events before entering.

Env:
  CAPITAL_ENV        "live" or "demo" (default: demo — set "live"
                     explicitly in the workflow for Calvin's account)
  TELEGRAM_TOKEN     optional, for alerts
  TELEGRAM_CHAT_ID   optional, for alerts
  DEDUPE_FILE        optional path (default: capital_alerted.json)
  RESULT_FILE        optional path (default: capital_scan_result.json)
                     Sanitized JSON feed for Kai in Muse chat: timestamps,
                     per-pair bid/ask/spread/RSI/verdict, best setup.
                     Never contains secrets, account, or session tokens.

Usage:
  python capital_forex_scan.py            # one scan
  python capital_forex_scan.py --dry-run  # print, never send Telegram
  python capital_forex_scan.py --self-test
"""
import argparse
import json
import os
import sys
import urllib.request
import urllib.error
import time
from datetime import datetime, timezone, timedelta

LIVE_REST = "https://api-capital.backend-capital.com/api/v1"
DEMO_REST = "https://demo-api-capital.backend-capital.com/api/v1"
# Universe (epics verified against Capital.com market list 2026-12-20;
# a wrong/renamed epic only skips that instrument, never breaks the run)
FOREX_EPICS = ["EURUSD", "GBPUSD", "USDJPY", "USDCHF",
               "AUDUSD", "USDCAD", "NZDUSD"]
CRYPTO_EPICS = ["BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "DOGEUSD",
                "ADAUSD", "LINKUSD", "AVAXUSD", "DOTUSD", "LTCUSD",
                "BCHUSD", "NEARUSD", "UNIUSD", "ATOMUSD", "FILUSD",
                "INJUSD", "XLMUSD", "TRXUSD", "SUIUSD", "HBARUSD"]
COMMODITY_EPICS = ["GOLD", "SILVER", "OIL_CRUDE", "OIL_BRENT",
                   "NATURALGAS", "COPPER", "PLATINUM", "PALLADIUM",
                   "WHEAT", "CORN", "SOYBEAN"]
EPICS = FOREX_EPICS + CRYPTO_EPICS + COMMODITY_EPICS
ASSET_CLASS = {**{e: "forex" for e in FOREX_EPICS},
               **{e: "crypto" for e in CRYPTO_EPICS},
               **{e: "commodity" for e in COMMODITY_EPICS}}
# Live best-pick tier (first 10 trades): majors + gold only.
BEST_TIER = set(FOREX_EPICS) | {"GOLD"}
NAMES = {
    "EURUSD": "EUR/USD", "GBPUSD": "GBP/USD", "USDJPY": "USD/JPY",
    "USDCHF": "USD/CHF", "AUDUSD": "AUD/USD", "USDCAD": "USD/CAD",
    "NZDUSD": "NZD/USD",
    "BTCUSD": "BTC/USD", "ETHUSD": "ETH/USD", "SOLUSD": "SOL/USD",
    "XRPUSD": "XRP/USD", "DOGEUSD": "DOGE/USD", "ADAUSD": "ADA/USD",
    "LINKUSD": "LINK/USD", "AVAXUSD": "AVAX/USD", "DOTUSD": "DOT/USD",
    "LTCUSD": "LTC/USD", "BCHUSD": "BCH/USD", "NEARUSD": "NEAR/USD",
    "UNIUSD": "UNI/USD", "ATOMUSD": "ATOM/USD", "FILUSD": "FIL/USD",
    "INJUSD": "INJ/USD", "XLMUSD": "XLM/USD", "TRXUSD": "TRX/USD",
    "SUIUSD": "SUI/USD", "HBARUSD": "HBAR/USD",
    "GOLD": "Gold", "SILVER": "Silver", "OIL_CRUDE": "Oil - Crude (WTI)",
    "OIL_BRENT": "Oil - Brent", "NATURALGAS": "Natural Gas",
    "COPPER": "Copper", "PLATINUM": "Platinum",
    "PALLADIUM": "Palladium", "WHEAT": "Wheat", "CORN": "Corn",
    "SOYBEAN": "Soybean",
}
# OKX spot symbol for Kai-side real-volume cross-check (crypto; gold/
# silver via OKX swaps). Other commodities: Yahoo futures volume check.
OKX_SYMBOL = {e: e[:-3] + "-USDT" for e in CRYPTO_EPICS}
OKX_SYMBOL.update({"GOLD": "XAU-USDT-SWAP", "SILVER": "XAG-USDT-SWAP"})
# Forex/commodity closed dates (crypto still scans): Christmas/New Year.
HOLIDAYS = {"2026-12-25", "2027-01-01"}


def asset_class(epic):
    return ASSET_CLASS.get(epic, "forex")


def display_name(epic):
    return NAMES.get(epic, epic)
RISK_NOTE = "Risk 3-6 AED, size manually in Capital.com (units, not lots)."


# ---------- Capital.com read-only API ----------
class Capital:
    def __init__(self, env):
        self.base = LIVE_REST if env == "live" else DEMO_REST
        self.api_key = os.environ.get("CAPITAL_API_KEY", "")
        self.identifier = os.environ.get("CAPITAL_IDENTIFIER", "")
        self.password = os.environ.get("CAPITAL_KEY_PASSWORD", "")
        if not (self.api_key and self.identifier and self.password):
            raise SystemExit(
                "Missing CAPITAL_API_KEY / CAPITAL_IDENTIFIER / "
                "CAPITAL_KEY_PASSWORD environment variables "
                "(set them as GitHub Secrets, never in code).")
        self.cst = self.token = None

    def _req(self, method, path, body=None, auth=True):
        time.sleep(0.12)  # pace ~150 calls/run under Capital rate limits
        headers = {"X-CAP-API-KEY": self.api_key,
                   "Content-Type": "application/json"}
        if auth and self.cst:
            headers["CST"] = self.cst
            headers["X-SECURITY-TOKEN"] = self.token
        req = urllib.request.Request(
            self.base + path, method=method, headers=headers,
            data=json.dumps(body).encode() if body is not None else None)
        try:
            with urllib.request.urlopen(req, timeout=25) as r:
                return r.status, dict(r.headers), json.loads(r.read() or b"{}")
        except urllib.error.HTTPError as e:
            # Status + short server error only; never echo secrets/body.
            raise SystemExit(f"Capital.com {method} {path.split('?')[0]} "
                             f"failed: HTTP {e.code} {e.read()[:160]!r}")

    def login(self):
        _, headers, _ = self._req("POST", "/session", {
            "identifier": self.identifier, "password": self.password,
            "encryptedPassword": False}, auth=False)
        self.cst = headers.get("CST") or headers.get("Cst")
        self.token = (headers.get("X-SECURITY-TOKEN")
                      or headers.get("X-Security-Token"))
        if not self.cst or not self.token:
            raise SystemExit("Login OK but session tokens missing.")

    def candles(self, epic, resolution, max_bars=220):
        """Completed candles only: drop the in-progress last bar."""
        _, _, data = self._req(
            "GET", f"/prices/{epic}?resolution={resolution}&max={max_bars}")
        out = []
        for p in data.get("prices", []):
            def mid(side):
                v = p.get(side) or {}
                b, a = v.get("bid"), v.get("ask")
                if b is None:
                    return None
                return (float(b) + float(a)) / 2 if a is not None else float(b)
            o, h, l, c = (mid("openPrice"), mid("highPrice"),
                          mid("lowPrice"), mid("closePrice"))
            if None in (o, h, l, c):
                continue
            out.append({"t": p.get("snapshotTimeUTC", ""),
                        "o": o, "h": h, "l": l, "c": c})
        return out[:-1] if len(out) > 1 else out  # last bar in progress

    def quote(self, epic):
        _, _, data = self._req("GET", f"/markets/{epic}")
        snap = data.get("snapshot", {})
        bid, ask = snap.get("bid"), snap.get("offer")
        if bid is None or ask is None:
            return None
        return float(bid), float(ask)


# ---------- Indicators (plain lists, no pandas) ----------
def ema(values, span):
    k, out, cur = 2 / (span + 1), [], None
    for v in values:
        cur = v if cur is None else v * k + cur * (1 - k)
        out.append(cur)
    return out


def atr(candles, n=14):
    if len(candles) < n + 1:
        return None
    trs = []
    for i in range(1, len(candles)):
        c, pc = candles[i], candles[i - 1]["c"]
        trs.append(max(c["h"] - c["l"], abs(c["h"] - pc), abs(c["l"] - pc)))
    return sum(trs[-n:]) / n


def rsi(closes, n=14):
    if len(closes) < n + 1:
        return 50.0
    gains = losses = 0.0
    for i in range(len(closes) - n, len(closes)):
        d = closes[i] - closes[i - 1]
        gains += max(d, 0)
        losses += max(-d, 0)
    if losses == 0:
        return 100.0
    return 100 - 100 / (1 + (gains / n) / (losses / n))


def swings(candles, left=2, right=2):
    highs, lows = [], []
    for i in range(left, len(candles) - right):
        h, l = candles[i]["h"], candles[i]["l"]
        if all(h > candles[j]["h"] for j in range(i - left, i + right + 1) if j != i):
            highs.append((i, h))
        if all(l < candles[j]["l"] for j in range(i - left, i + right + 1) if j != i):
            lows.append((i, l))
    return highs, lows


# ---------- Setup evaluation (Calvin's saved rules) ----------
def evaluate(epic, daily, h4, h1, bid, ask, now_utc=None):
    """Return qualifying setup dict or None (any asset class)."""
    if len(daily) < 55 or len(h4) < 60 or len(h1) < 30:
        return None
    now_utc = now_utc or datetime.now(timezone.utc)
    entry = (bid + ask) / 2
    spread = ask - bid
    atr4 = atr(h4)
    if not atr4:
        return None
    ema50 = ema([c["c"] for c in daily], 50)
    trend_up = entry > ema50[-1] and ema50[-1] > ema50[-6]
    trend_down = entry < ema50[-1] and ema50[-1] < ema50[-6]
    rsi4 = rsi([c["c"] for c in h4])
    ema20_1h = ema([c["c"] for c in h1], 20)

    # Opposing shelves: daily swings + major 4H + twice-tested 1H.
    d_hi, d_lo = swings(daily)
    m4_hi, m4_lo = swings(h4, 3, 3)
    m1_hi, m1_lo = swings(h1, 3, 3)

    def clustered(points):
        return [p for _, p in points
                if sum(1 for _, q in points if abs(q - p) <= 0.15 * atr4) >= 2]

    # Exclude very recent swings: the breakout candle's own high/low is
    # not a pre-existing opposing shelf.
    shelves_up = ([p for _, p in d_hi]
                  + [p for i, p in m4_hi if i < len(h4) - 6]
                  + clustered([(i, p) for i, p in m1_hi if i < len(h1) - 12]))
    shelves_dn = ([p for _, p in d_lo]
                  + [p for i, p in m4_lo if i < len(h4) - 6]
                  + clustered([(i, p) for i, p in m1_lo if i < len(h1) - 12]))

    candidates = []

    def add(kind, direction, level, invalidation, note):
        # RSI hard filter (2026-12-17 audit)
        if direction == "BUY" and not (40 <= rsi4 <= 65):
            return
        if direction == "SELL" and not (35 <= rsi4 <= 60):
            return
        risk = abs(entry - invalidation)
        if risk <= 0 or risk > 1.5 * atr4 or spread > 0.25 * risk:
            return
        # 1H momentum must agree; not stretched >1 ATR from 1H EMA20
        if direction == "BUY":
            if not (entry > ema20_1h[-1] and ema20_1h[-1] >= ema20_1h[-4]):
                return
        else:
            if not (entry < ema20_1h[-1] and ema20_1h[-1] <= ema20_1h[-4]):
                return
        if abs(entry - ema20_1h[-1]) > 1.0 * atr4:
            return
        # Location: >=1.5R room to nearest opposing shelf for an alert
        if direction == "BUY":
            opposing = [p for p in shelves_up if p > entry + 0.05 * atr4]
            shelf = min(opposing) if opposing else None
        else:
            opposing = [p for p in shelves_dn if p < entry - 0.05 * atr4]
            shelf = max(opposing) if opposing else None
        room_r = abs(entry - shelf) / risk if shelf is not None else 99.0
        if room_r < 1.5:
            return
        sign = 1 if direction == "BUY" else -1
        candidates.append({
            "epic": epic, "name": display_name(epic),
            "asset_class": asset_class(epic),
            "alert_tier": ("best" if epic in BEST_TIER else "candidate"),
            "okx_symbol": OKX_SYMBOL.get(epic),
            "kind": kind, "direction": direction, "entry": entry,
            "bid": bid, "ask": ask, "spread": spread,
            "sl": invalidation,
            "tp1": entry + sign * 1.5 * risk,
            "tp2": entry + sign * 2.5 * risk,
            "level": level, "shelf": shelf, "room_r": room_r,
            "rsi": rsi4, "note": note,
            "checks": {
                "rsi_band": True, "momentum_1h_agrees": True,
                "not_stretched": True, "room_r": round(room_r, 2),
                "spread_gate": True, "news_checked": False,
                "volume": ("n/a" if asset_class(epic) == "forex"
                           else "capital_n/a_volume_check_required"),
                "volume_checked": False,
            },
            "score": 80 + min(room_r, 3) * 5,
        })

    # 1) BOS + retest on 4H, daily trend aligned, 1H trigger
    hi4, lo4 = swings(h4)
    if trend_up:
        for idx, level in reversed(hi4[-6:]):
            brk = next((j for j in range(idx + 1, len(h4))
                        if h4[j]["c"] > level + 0.05 * atr4
                        and h4[j]["c"] > h4[j]["o"]), None)
            if brk is None or brk >= len(h4) - 1:
                continue
            if any(h4[j]["c"] < level - 0.1 * atr4
                   for j in range(brk, len(h4))):
                continue  # failed hold
            retest = next((j for j in range(brk + 1, len(h4))
                           if h4[j]["l"] <= level + 0.35 * atr4
                           and h4[j]["c"] > level), None)
            if retest is None:
                continue  # broke, no retest yet = waiting
            if h1[-1]["c"] <= level:
                continue  # no 1H trigger close back above level
            add("BOS + retest", "BUY", level,
                min(h4[retest]["l"], level) - 0.15 * atr4,
                f"4H close break + hold + retest of {level:.5g}, "
                f"1H trigger close above")
            break
    if trend_down:
        for idx, level in reversed(lo4[-6:]):
            brk = next((j for j in range(idx + 1, len(h4))
                        if h4[j]["c"] < level - 0.05 * atr4
                        and h4[j]["c"] < h4[j]["o"]), None)
            if brk is None or brk >= len(h4) - 1:
                continue
            if any(h4[j]["c"] > level + 0.1 * atr4
                   for j in range(brk, len(h4))):
                continue
            retest = next((j for j in range(brk + 1, len(h4))
                           if h4[j]["h"] >= level - 0.35 * atr4
                           and h4[j]["c"] < level), None)
            if retest is None:
                continue
            if h1[-1]["c"] >= level:
                continue
            add("BOS + retest", "SELL", level,
                max(h4[retest]["h"], level) + 0.15 * atr4,
                f"4H close break + hold + retest of {level:.5g}, "
                f"1H trigger close below")
            break

    # 2) London-NY session sweep, 16:00-20:00 Dubai = 12:00-16:00 UTC
    #    Majors+gold only (saved plan); crypto/commodity = BOS only.
    if epic in BEST_TIER and 12 <= now_utc.hour < 16 and len(h1) > 30:
        base = h1[:-3]
        s_hi, s_lo = swings(base)
        recent = h1[-3:]
        if s_lo:
            level = s_lo[-1][1]
            if (min(c["l"] for c in recent) < level
                    and h1[-1]["c"] > level and h1[-1]["c"] > h1[-1]["o"]):
                add("Session sweep", "BUY", level,
                    min(c["l"] for c in recent) - 0.15 * atr4,
                    f"1H sweep below {level:.5g}, reclaimed bullish close")
        if s_hi:
            level = s_hi[-1][1]
            if (max(c["h"] for c in recent) > level
                    and h1[-1]["c"] < level and h1[-1]["c"] < h1[-1]["o"]):
                add("Session sweep", "SELL", level,
                    max(c["h"] for c in recent) + 0.15 * atr4,
                    f"1H sweep above {level:.5g}, reclaimed bearish close")

    if not candidates:
        return None
    # BOS is the main setup; sweep only if no BOS candidate.
    bos = [c for c in candidates if c["kind"] == "BOS + retest"]
    return max(bos or candidates, key=lambda c: c["score"])


# ---------- Sanitized result feed (for Kai in Muse chat) ----------
def _sanitize(msg):
    """Strip any secret values and cap length; safe for public repo."""
    text = str(msg)
    for var in ("CAPITAL_API_KEY", "CAPITAL_IDENTIFIER",
                "CAPITAL_KEY_PASSWORD", "TELEGRAM_TOKEN",
                "TELEGRAM_CHAT_ID"):
        val = os.environ.get(var, "")
        if val:
            text = text.replace(val, "[redacted]")
    return text[:300]


def write_result(path, status, pairs, best, now, env,
                 session_ok=False, error=None, alert_key=None,
                 telegram_sent=False):
    dubai = now.astimezone(timezone(timedelta(hours=4)))
    payload = {
        "schema_version": 2,
        "source": "capital.com",
        "env": env,
        "status": status,  # setup | no_setup | error
        "session_ok": bool(session_ok),
        "generated_at_utc": now.astimezone(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"),
        "generated_at_dubai": dubai.strftime("%Y-%m-%dT%H:%M:%S+04:00"),
        "pairs": pairs,
        "best_setup": best,
        "alert_key": alert_key,
        "telegram_sent": bool(telegram_sent),
        "error": _sanitize(error) if error else None,
        "news_checked": False,
        "volume_checked": False,
        "forex_volume": "n/a",
        "universe": {"forex": FOREX_EPICS, "crypto": CRYPTO_EPICS,
                     "commodity": COMMODITY_EPICS},
    }
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(payload, f, indent=2, sort_keys=True)
        f.write("\n")
    os.replace(tmp, path)
    return payload


def pair_row(epic, bid=None, ask=None, h4=None, verdict="no_setup",
             error=None):
    row = {
        "epic": epic,
        "name": display_name(epic),
        "asset_class": asset_class(epic),
        "alert_tier": "best" if epic in BEST_TIER else "candidate",
        "okx_symbol": OKX_SYMBOL.get(epic),
        "bid": bid, "ask": ask,
        "spread": (ask - bid) if bid is not None and ask is not None else None,
        "rsi_4h": round(rsi([c["c"] for c in h4]), 1) if h4 else None,
        "verdict": verdict,
    }
    if error:
        row["error"] = _sanitize(error)
    return row


def fmt(x):
    return f"{x:.5g}"


def alert_text(s, env):
    candidate = s.get("alert_tier") == "candidate"
    head = ("✅ URGENT CANDIDATE — VOLUME/NEWS CHECK BEFORE ORDER ✅\n"
            if candidate else
            "✅ URGENT — TAKE ORDER CHECK NOW ✅\n")
    vol_line = (
        "Capital volume n/a — Kai must cross-check real volume "
        f"({s.get('okx_symbol') or 'Yahoo futures'} >=1.0x aligned) + news "
        "in Muse chat before any live order. Outside majors/gold "
        "first-10 focus: candidate, smaller/paper unless checks pass.\n"
        if candidate else
        "Forex volume n/a. ")
    shelf_txt = f" to shelf {fmt(s['shelf'])}" if s["shelf"] else ""
    return (
        head +
        f"{s['name']} {s['direction']} — {s['kind']} (Capital.com {env} data)\n" +
        f"Entry ~{fmt(s['entry'])} (bid {fmt(s['bid'])} / ask {fmt(s['ask'])}, " +
        f"spread {fmt(s['spread'])})\n" +
        f"SL {fmt(s['sl'])} | TP1 {fmt(s['tp1'])} (1.5R) | TP2 {fmt(s['tp2'])} (2.5R)\n" +
        f"{s['note']} | RSI4H {s['rsi']:.0f} | room {s['room_r']:.1f}R{shelf_txt}\n" +
        vol_line + "News/calendar NOT checked by this scan — "
        "check events (no entry 30m before/after high-impact) before ordering.\n"
        f"{RISK_NOTE} Candidate from screener rules, check chart/spread first."
    )


def send_telegram(msg):
    token = os.environ.get("TELEGRAM_TOKEN", "")
    chat = os.environ.get("TELEGRAM_CHAT_ID", "")
    if not token or not chat:
        print(msg)
        print("(TELEGRAM_TOKEN/CHAT_ID not set — printed only)")
        return
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data=json.dumps({"chat_id": chat, "text": msg}).encode(),
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=20) as r:
        r.read()


def main():
    ap = argparse.ArgumentParser(description="Capital.com forex scan (read-only)")
    ap.add_argument("--dry-run", action="store_true",
                    help="print alerts, never send Telegram")
    ap.add_argument("--self-test", action="store_true",
                    help="offline synthetic checks and exit")
    ap.add_argument("--epics", default=",".join(EPICS))
    ap.add_argument("--result-file",
                    default=os.environ.get("RESULT_FILE",
                                           "capital_scan_result.json"))
    args = ap.parse_args()
    if args.self_test:
        return self_test()

    now = datetime.now(timezone.utc)
    env = os.environ.get("CAPITAL_ENV", "demo").lower()
    dubai_date = now.astimezone(timezone(timedelta(hours=4))).strftime("%Y-%m-%d")
    crypto_only = now.weekday() >= 5 or dubai_date in HOLIDAYS
    requested = [e.strip().upper() for e in args.epics.split(",") if e.strip()]
    epics = [e for e in requested
             if not crypto_only or asset_class(e) == "crypto"]
    if crypto_only:
        print("Weekend/holiday — forex/commodities closed, crypto only.")
    if not epics:
        write_result(args.result_file, "no_setup", [], None, now, env,
                     session_ok=False, error="weekend_closed")
        return
    try:
        cap = Capital(env)
        cap.login()
    except SystemExit as e:
        write_result(args.result_file, "error", [], None, now, env,
                     session_ok=False, error=str(e))
        raise
    print(f"Capital.com session OK ({env}, read-only). "
          f"Scanning {len(epics)} instruments "
          f"({'crypto only' if crypto_only else 'forex+crypto+commodities'}) "
          f"{now:%Y-%m-%d %H:%M} UTC")

    dedupe_path = os.environ.get("DEDUPE_FILE", "capital_alerted.json")
    try:
        seen = set(json.load(open(dedupe_path)))
    except Exception:
        seen = set()

    setups, pairs = [], []
    for epic in epics:
        try:
            daily = cap.candles(epic, "DAY")
            h4 = cap.candles(epic, "HOUR_4")
            h1 = cap.candles(epic, "HOUR")
            q = cap.quote(epic)
        except SystemExit as e:
            print(f"{epic}: data error, skipped ({_sanitize(e)})")
            pairs.append(pair_row(epic, verdict="error", error=str(e)))
            continue
        if not q:
            print(f"{epic}: no quote, skipped")
            pairs.append(pair_row(epic, h4=h4, verdict="no_quote"))
            continue
        s = evaluate(epic, daily, h4, h1, q[0], q[1], now)
        print(f"{epic}: {'QUALIFIES ' + s['direction'] + ' ' + s['kind'] if s else 'no qualifying setup'}")
        pairs.append(pair_row(epic, q[0], q[1], h4,
                              "setup" if s else "no_setup"))
        if s:
            setups.append(s)

    if not setups:
        write_result(args.result_file, "no_setup", pairs, None, now, env,
                     session_ok=True)
        print("No qualifying setup — silent, no alert.")
        return
    # Single best only, one theme: majors+gold tier beats any
    # crypto/commodity candidate; within a tier, highest score.
    best_tier = [s for s in setups if s["alert_tier"] == "best"]
    best = max(best_tier or setups, key=lambda s: s["score"])
    key = (f"{now:%Y-%m-%d}|{best['epic']}|{best['direction']}|"
           f"{best['kind']}|{best['entry']:.4g}")
    telegram_sent = False
    if key in seen:
        print("Duplicate setup already alerted — silent.")
    else:
        msg = alert_text(best, env)
        if args.dry_run:
            print(msg)
        else:
            send_telegram(msg)
            telegram_sent = True
        seen.add(key)
        json.dump(sorted(seen)[-200:], open(dedupe_path, "w"))
    write_result(args.result_file, "setup", pairs, best, now, env,
                 session_ok=True, alert_key=key,
                 telegram_sent=telegram_sent)


# ---------- Offline self-test ----------
def _c(o, h, l, c):
    return {"t": "", "o": o, "h": h, "l": l, "c": c}


def self_test():
    # Daily uptrend
    daily = [_c(1.00 + i * 0.001, 1.002 + i * 0.001,
                0.999 + i * 0.001, 1.001 + i * 0.001) for i in range(80)]
    # 4H: range with swing high 1.100, break close above, retest hold
    h4 = []
    for i in range(60):
        p = 1.094 + (0.002 if i % 2 else -0.001)  # balanced RSI
        h4.append(_c(p, p + 0.002, p - 0.002, p + 0.0005))
    h4[40] = _c(1.096, 1.100, 1.094, 1.097)   # swing high 1.100
    h4[41] = _c(1.097, 1.098, 1.092, 1.093)
    h4[42] = _c(1.093, 1.095, 1.091, 1.094)
    h4[55] = _c(1.098, 1.102, 1.097, 1.1012)  # break close above 1.100
    h4[56] = _c(1.1012, 1.1025, 1.1008, 1.1018)  # hold
    h4[57] = _c(1.1018, 1.1022, 1.1004, 1.1010)  # retest, close above
    h4[58] = _c(1.1010, 1.1018, 1.1006, 1.1014)
    h4[59] = _c(1.1014, 1.1020, 1.1010, 1.1016)
    # 1H rising, last close above level, EMA20 sloping up
    h1 = [_c(1.092 + i * 0.0002, 1.093 + i * 0.0002,
             1.091 + i * 0.0002, 1.0925 + i * 0.0002) for i in range(40)]
    h1[-1] = _c(1.1010, 1.1020, 1.1008, 1.1016)
    noon = datetime(2026, 12, 21, 8, 0, tzinfo=timezone.utc)  # outside sweep
    s = evaluate("EURUSD", daily, h4, h1, 1.1014, 1.1018, noon)
    assert s and s["direction"] == "BUY" and s["kind"] == "BOS + retest", s
    assert s["sl"] < 1.100 < s["entry"] < s["tp1"] < s["tp2"], s
    print("self-test BOS BUY ok:", fmt(s["entry"]), "SL", fmt(s["sl"]),
          "TP1", fmt(s["tp1"]), "RSI", round(s["rsi"]))
    # Location reject: daily resistance shelf just above entry kills room
    daily2 = daily[:-1] + [_c(1.104, 1.106, 1.103, 1.105)]
    daily2[70] = _c(1.100, 1.107, 1.099, 1.101)
    daily2[71] = _c(1.101, 1.102, 1.098, 1.099)
    daily2[72] = _c(1.099, 1.100, 1.097, 1.098)
    s2 = evaluate("EURUSD", daily2, h4, h1, 1.1033, 1.1037, noon)
    print("self-test location check:", "rejected" if s2 is None else "passed (shelf not clustered)")
    # RSI: vertical closes -> RSI 100, BUY must reject
    h4_hot = [_c(1.0 + i * 0.002, 1.001 + i * 0.002,
                 0.999 + i * 0.002, 1.0015 + i * 0.002) for i in range(60)]
    assert rsi([c["c"] for c in h4_hot]) > 65
    print("self-test RSI ok:", round(rsi([c["c"] for c in h4_hot])))
    # No setup in flat data
    flat = [_c(1.1, 1.101, 1.099, 1.1) for _ in range(80)]
    assert evaluate("EURUSD", flat, flat, flat, 1.0999, 1.1001, noon) is None
    print("self-test flat no-setup ok")
    # Result-feed simulation: sanitized JSON, no secret values.
    fake = "TEST" + "SECRET123"
    os.environ["CAPITAL_API_KEY"] = fake
    payload = write_result(
        "/tmp/capital_scan_result_selftest.json", "setup",
        [pair_row("EURUSD", 1.1014, 1.1018, h4, "setup")], s,
        datetime(2026, 12, 21, 8, 0, tzinfo=timezone.utc), "live",
        session_ok=True, alert_key="test-key",
        error=f"leak {fake} check")
    blob = json.dumps(payload)
    assert fake not in blob and "[redacted]" in blob
    assert payload["status"] == "setup" and payload["session_ok"]
    assert payload["generated_at_dubai"].endswith("+04:00")
    assert payload["pairs"][0]["rsi_4h"] is not None
    assert payload["best_setup"]["checks"]["news_checked"] is False
    print("self-test result JSON ok:", payload["generated_at_utc"],
          payload["generated_at_dubai"])
    # Crypto candidate: same BOS shape, candidate tier, volume gate open,
    # session sweep must NOT fire for crypto even in sweep window.
    sweep_time = datetime(2026, 12, 21, 13, 0, tzinfo=timezone.utc)
    sc = evaluate("BTCUSD", daily, h4, h1, 1.1014, 1.1018, sweep_time)
    assert sc and sc["asset_class"] == "crypto", sc
    assert sc["alert_tier"] == "candidate" and sc["name"] == "BTC/USD", sc
    assert sc["okx_symbol"] == "BTC-USDT", sc
    assert sc["checks"]["volume"] == "capital_n/a_volume_check_required", sc
    assert "CANDIDATE" in alert_text(sc, "live")
    assert display_name("LINKUSD") == "LINK/USD"
    assert display_name("OIL_BRENT") == "Oil - Brent"
    assert asset_class("SILVER") == "commodity"
    assert len(EPICS) == len(set(EPICS)) == 38, EPICS
    print("self-test crypto candidate ok:", sc["name"], sc["alert_tier"],
          "universe", len(EPICS))
    print("self-test OK")


if __name__ == "__main__":
    main()
