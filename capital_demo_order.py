#!/usr/bin/env python3
"""
Capital.com DEMO order sample for Calvin — GitHub Actions manual dispatch only.

Safety design (demo only, approved-order workflow):
- DEMO host is hard-coded. There is NO live host, NO env switch, and the
  script refuses to run if the base URL is anything but the demo host.
- Secrets come ONLY from environment variables (GitHub Secrets) with
  DEMO-specific names, so live-account secrets cannot be reused here:
    CAPITAL_DEMO_API_KEY, CAPITAL_DEMO_IDENTIFIER,
    CAPITAL_DEMO_KEY_PASSWORD
  They are never printed, logged, or sent anywhere except Capital.com
  demo auth. Session tokens are never printed either.
- An order is placed ONLY when APPROVAL env equals exactly
  "APPROVE DEMO ORDER" (typed by Calvin in the workflow_dispatch form
  after reviewing epic/direction/size/SL/TP). Default mode is "check":
  login + quote + open-position count, NO order.
- Majors + gold allowlist only, size capped, SL and TP both required
  and validated on the correct side of entry/quote before sending.
- After POST, the dealReference is confirmed via GET /confirms/...
  and the sanitized result (status, dealId, levels) is printed.
  No account number, balance, or secret is printed.

Modes (ORDER_MODE env): check | market | limit
Order inputs (env): EPIC, DIRECTION, SIZE, STOP_LEVEL, PROFIT_LEVEL,
LIMIT_LEVEL (limit mode), EXPIRY_HOURS (limit mode, default 24).

Usage:
  python3 capital_demo_order.py            # uses env inputs
  python3 capital_demo_order.py --self-test
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

# Hard-coded DEMO host. Do not add a live host or an env switch here:
# a separate, reviewed change is required before any live execution.
DEMO_REST = "https://demo-api-capital.backend-capital.com/api/v1"
APPROVAL_PHRASE = "APPROVE DEMO ORDER"
ALLOWED_EPICS = {"EURUSD", "GBPUSD", "USDJPY", "USDCHF", "AUDUSD",
                 "USDCAD", "NZDUSD", "GOLD"}
MAX_SIZE = 1000.0  # demo sample cap (units, not lots)


def fail(msg):
    raise SystemExit(f"REFUSED: {msg}")


def validate(order, quote=None):
    """Pure validation, unit-tested in --self-test. Returns payload."""
    mode = order["mode"]
    epic = order["epic"].strip().upper()
    direction = order["direction"].strip().upper()
    if epic not in ALLOWED_EPICS:
        fail(f"epic {epic!r} not in majors+gold allowlist")
    if direction not in ("BUY", "SELL"):
        fail("direction must be BUY or SELL")
    size = float(order["size"])
    if not (0 < size <= MAX_SIZE):
        fail(f"size must be >0 and <={MAX_SIZE:g} units (demo cap)")
    stop = float(order["stop_level"])
    profit = float(order["profit_level"])
    if stop <= 0 or profit <= 0:
        fail("stop_level and profit_level are both required (>0)")

    if mode == "limit":
        level = float(order["limit_level"])
        if level <= 0:
            fail("limit_level required for limit mode")
        entry = level
    elif mode == "market":
        if quote is None:
            fail("market mode needs a live demo quote to validate SL/TP")
        bid, ask = quote
        entry = ask if direction == "BUY" else bid
    else:
        fail(f"unknown mode {mode!r} (check|market|limit)")

    if direction == "BUY" and not (stop < entry < profit):
        fail(f"BUY needs stop < entry < profit (stop={stop}, "
             f"entry~{entry}, profit={profit})")
    if direction == "SELL" and not (profit < entry < stop):
        fail(f"SELL needs profit < entry < stop (profit={profit}, "
             f"entry~{entry}, stop={stop})")
    # Minimum 1.2R room on the sample so SL/TP cannot be 1:1 or worse.
    risk = abs(entry - stop)
    reward = abs(profit - entry)
    if reward < 1.2 * risk:
        fail(f"reward/risk {reward / risk:.2f}R below 1.2R minimum")

    payload = {"epic": epic, "direction": direction, "size": size,
               "guaranteedStop": False, "trailingStop": False,
               "stopLevel": stop, "profitLevel": profit}
    if mode == "limit":
        hours = float(order.get("expiry_hours") or 24)
        if not (0 < hours <= 24 * 7):
            fail("expiry_hours must be >0 and <=168")
        expiry = datetime.now(timezone.utc) + timedelta(hours=hours)
        payload.update({
            "level": float(order["limit_level"]),
            "type": "LIMIT",
            "goodTillDate": expiry.strftime("%Y-%m-%dT%H:%M:%SZ"),
        })
    return payload


class CapitalDemo:
    def __init__(self):
        if "demo-api-capital" not in DEMO_REST:
            fail("base URL is not the Capital.com demo host")
        self.base = DEMO_REST
        self.api_key = os.environ.get("CAPITAL_DEMO_API_KEY", "")
        self.identifier = os.environ.get("CAPITAL_DEMO_IDENTIFIER", "")
        self.password = os.environ.get("CAPITAL_DEMO_KEY_PASSWORD", "")
        if not (self.api_key and self.identifier and self.password):
            fail("missing CAPITAL_DEMO_API_KEY / CAPITAL_DEMO_IDENTIFIER "
                 "/ CAPITAL_DEMO_KEY_PASSWORD (GitHub Secrets, demo "
                 "account only, never in code or chat)")
        self.cst = self.token = None

    def _req(self, method, path, body=None, auth=True):
        headers = {"X-CAP-API-KEY": self.api_key,
                   "Content-Type": "application/json"}
        if auth and self.cst:
            headers["CST"] = self.cst
            headers["X-SECURITY-TOKEN"] = self.token
        req = urllib.request.Request(
            self.base + path, method=method, headers=headers,
            data=json.dumps(body).encode() if body is not None else None)
        try:
            with urllib.request.urlopen(req, timeout=20) as r:
                return dict(r.headers), json.loads(r.read() or b"{}")
        except urllib.error.HTTPError as e:
            detail = e.read()[:200].decode("utf-8", "replace")
            # Server error text only; never echo secrets or request body.
            raise SystemExit(
                f"Capital.com DEMO {method} {path.split('?')[0]} "
                f"failed: HTTP {e.code} {detail!r}")
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            raise SystemExit(
                f"Capital.com DEMO {method} {path.split('?')[0]} "
                f"failed: network error {type(e).__name__}")

    def login(self):
        headers, _ = self._req("POST", "/session", {
            "identifier": self.identifier, "password": self.password,
            "encryptedPassword": False}, auth=False)
        self.cst = headers.get("CST") or headers.get("Cst")
        self.token = (headers.get("X-SECURITY-TOKEN")
                      or headers.get("X-Security-Token"))
        if not self.cst or not self.token:
            raise SystemExit("Demo login OK but session tokens missing.")

    def quote(self, epic):
        _, data = self._req("GET", f"/markets/{epic}")
        snap = data.get("snapshot", {})
        bid, ask = snap.get("bid"), snap.get("offer")
        if bid is None or ask is None:
            fail(f"no demo quote for {epic} (market closed?)")
        return float(bid), float(ask)

    def open_positions_count(self):
        _, data = self._req("GET", "/positions")
        return len(data.get("positions", []))

    def place(self, mode, payload):
        path = "/positions" if mode == "market" else "/workingorders"
        _, data = self._req("POST", path, payload)
        ref = data.get("dealReference")
        if not ref:
            raise SystemExit("Order sent but no dealReference returned; "
                             "check demo account before retrying "
                             "(do NOT re-run blindly).")
        # Confirm async result; a timeout here does not mean rejection.
        for _ in range(10):
            time.sleep(1)
            try:
                _, conf = self._req("GET", f"/confirms/{ref}")
            except SystemExit:
                continue
            status = conf.get("dealStatus") or conf.get("status")
            if status:
                affected = conf.get("affectedDeals") or []
                deal_id = (affected[0].get("dealId") if affected
                           else conf.get("dealId"))
                return {"dealReference": ref, "status": status,
                        "dealId": deal_id,
                        "level": conf.get("level"),
                        "size": conf.get("size"),
                        "direction": conf.get("direction"),
                        "epic": conf.get("epic"),
                        "reason": conf.get("reason")}
        return {"dealReference": ref, "status": "UNCONFIRMED_TIMEOUT",
                "note": "check demo account; do not re-run blindly"}


def order_from_env():
    return {
        "mode": os.environ.get("ORDER_MODE", "check").strip().lower(),
        "epic": os.environ.get("EPIC", "GBPUSD"),
        "direction": os.environ.get("DIRECTION", "SELL"),
        "size": os.environ.get("SIZE", "100"),
        "stop_level": os.environ.get("STOP_LEVEL", "0"),
        "profit_level": os.environ.get("PROFIT_LEVEL", "0"),
        "limit_level": os.environ.get("LIMIT_LEVEL", "0"),
        "expiry_hours": os.environ.get("EXPIRY_HOURS", "24"),
    }


def main():
    order = order_from_env()
    mode = order["mode"]
    epic = order["epic"].strip().upper()
    if epic not in ALLOWED_EPICS:
        fail(f"epic {epic!r} not in majors+gold allowlist")

    client = CapitalDemo()
    client.login()
    bid, ask = client.quote(epic)
    print(f"Capital.com DEMO session OK. {epic} bid={bid} ask={ask} "
          f"spread={ask - bid:.5f}. Open demo positions: "
          f"{client.open_positions_count()}.")

    if mode == "check":
        print("Mode=check: no order placed. Re-run with mode market or "
              "limit plus the approval phrase to place a DEMO order.")
        return
    if os.environ.get("APPROVAL", "") != APPROVAL_PHRASE:
        fail(f"approval phrase missing: type exactly "
             f"{APPROVAL_PHRASE!r} in the workflow form after "
             f"reviewing epic/direction/size/SL/TP")

    payload = validate(order, quote=(bid, ask))
    print(f"Approved DEMO {mode} order: {payload['direction']} "
          f"{payload['size']:g} {payload['epic']} "
          f"SL={payload['stopLevel']} TP={payload['profitLevel']}"
          + (f" limit={payload['level']} expiry={payload['goodTillDate']}"
             if mode == "limit" else " at market"))
    result = client.place(mode, payload)
    print("DEMO order result:", json.dumps(result))
    if result["status"] not in ("ACCEPTED", "OPEN"):
        raise SystemExit(f"Demo order not accepted: {result['status']} "
                         f"{result.get('reason') or ''}")


def self_test():
    base = {"mode": "limit", "epic": "GBPUSD", "direction": "SELL",
            "size": "100", "stop_level": "1.2820",
            "profit_level": "1.2728", "limit_level": "1.2782",
            "expiry_hours": "24"}
    p = validate(base)
    assert p["type"] == "LIMIT" and p["level"] == 1.2782
    assert p["stopLevel"] == 1.2820 and p["profitLevel"] == 1.2728
    assert "goodTillDate" in p

    m = validate({**base, "mode": "market"}, quote=(1.27820, 1.27833))
    assert "level" not in m and m["direction"] == "SELL"

    def rejected(order, quote=None):
        try:
            validate(order, quote=quote)
        except SystemExit:
            return True
        return False

    assert rejected({**base, "epic": "BTCUSD"})          # allowlist
    assert rejected({**base, "size": "5000"})            # size cap
    assert rejected({**base, "stop_level": "1.2700"})    # SL wrong side
    assert rejected({**base, "profit_level": "1.2760"})  # <1.2R
    assert rejected({**base, "mode": "market"})          # needs quote
    assert "demo-api-capital" in DEMO_REST
    assert "api-capital.backend" not in DEMO_REST.replace(
        "demo-api-capital.backend", "")
    print("self-test PASS")


if __name__ == "__main__":
    if "--self-test" in sys.argv:
        self_test()
    else:
        main()
