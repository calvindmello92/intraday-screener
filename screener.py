#!/usr/bin/env python3
"""RETIRED 2026-12-21 — do not use, sends nothing.

This was the old Upstox/Yahoo intraday screener run by the legacy
.github/workflows/daily.yml ("Intraday Screener") workflow. It sent
Telegram alerts from Upstox public data with weaker rules (no PE,
stale F&O universe, no exact-premium/A+ gate) — e.g. BPCL/HDFCAMC
"A" alerts on 2026-12-21.

Calvin's Indian F&O Telegram + feed now come only from
dhan_github_scan.py via .github/workflows/dhan-indian.yml:
Dhan API data, 218-symbol verified F&O universe, hard derivative/
option-chain gate, A+ paper gate (backtest-shadow tagged, volume
>=1.5x, risk >=0.5%, 5-day chain, exact live premium bid/ask
spread <=10% within caps), silent unless a qualifying
"✅ URGENT — TAKE ORDER CHECK NOW ✅" trigger.

This stub keeps the legacy workflow harmless/silent until Calvin
disables/deletes daily.yml in GitHub (workflow files cannot be
pushed by Kai's GitHub App). No data fetch, no Telegram, no orders.
"""


def main():
    print("screener.py retired: Indian F&O alerts now Dhan-only via "
          "dhan_github_scan.py (dhan-indian.yml). Silent exit.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
