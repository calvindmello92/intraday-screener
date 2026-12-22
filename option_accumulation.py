#!/usr/bin/env python3
"""Option-chain accumulation early-warning scanner (SHADOW ONLY).

Purpose: spot positioning building *before* a PDH/PDL break completes,
instead of only reacting after break+retest. It never creates a live
pick, Telegram alert or order. Promotion requires the replay/paper
gates in ``promotion_gate`` on fresh, unseen journal data.

Honest limits
-------------
* Dhan option-chain rate limit is 1 unique request / 3 seconds, so all
  218 chains cannot be snapshotted every 5 minutes (that alone would
  take >10 minutes). Stage 1 prefilters the whole F&O universe on
  price/volume/location/sector; stage 2 snapshots only the top
  candidates and reuses chains already fetched for picks.
* OI *change* needs at least two snapshots. The first snapshot of a
  symbol/day is BASELINE_ONLY and its score is capped -- a single
  chain cannot prove accumulation, however large OI looks.
* OI is ambiguous: rising CE OI can be long calls or call writing.
  Scores therefore require price + premium + volume confirmation and
  are labelled proxies, never institution identity or a guarantee.
* Historical point-in-time full chains are not available from Dhan
  (rolling options are ATM-relative, one day/call), so this cannot be
  honestly backtested over years. ``evaluate_journal`` replays the
  forward snapshot/paper journal we collect from now on.
"""
import datetime
import json
import math

SHADOW_TAG = "OC-ACCUM-SHADOW"
BASELINE_SCORE_CAP = 49
EARLY_SCORE_MIN = 65          # shadow watch threshold, not an entry
MAX_CHAIN_FETCHES = 8         # new chains/run beyond reused pick chains
MAX_HISTORY_PER_SYMBOL = 48   # ~4h of 5-min snapshots in Actions cache


def _f(v, default=0.0):
    try:
        x = float(v)
        return x if math.isfinite(x) else default
    except (TypeError, ValueError):
        return default


def _pct(new, old):
    return (new - old) / abs(old) * 100 if old else None


def _vwap(bars):
    vol = sum(b["volume"] for b in bars)
    if vol <= 0:
        return bars[-1]["close"] if bars else 0.0
    return sum(((b["high"] + b["low"] + b["close"]) / 3) * b["volume"]
               for b in bars) / vol


def _atr(daily, n=14):
    trs = []
    for i in range(1, len(daily)):
        d, p = daily[i], daily[i - 1]
        trs.append(max(d["high"] - d["low"], abs(d["high"] - p["close"]),
                       abs(d["low"] - p["close"])))
    return sum(trs[-n:]) / len(trs[-n:]) if trs else 0.0


def prefilter_candidate(sym, daily, intra, quote=None, nifty_ch=0.0,
                        sector_score=None, sector_shadow=None):
    """Stage 1: whole-universe price/volume/location prefilter.

    Returns the stronger of CE/PE early-warning candidates or None.
    Deliberately wider than the entry screener: price may still be
    *below* PDH (CE) / above PDL (PE) -- that is the point of an
    early warning -- but chasing an already-extended move is rejected.
    """
    if len(daily) < 25 or len(intra) < 2:
        return None
    today = intra[-1]["ts"].date()
    t15 = [b for b in intra if b["ts"].date() == today]
    if len(t15) < 2:
        return None
    prev = daily[-2] if daily[-1]["ts"].date() == today else daily[-1]
    hist = daily[:-1] if daily[-1]["ts"].date() == today else daily
    pdh, pdl, prev_close = prev["high"], prev["low"], prev["close"]
    curr = t15[-1]["close"]
    avg5 = sum(b["volume"] for b in daily[-6:-1]) / 5 if len(daily) >= 6 else 0
    elapsed = (t15[-1]["ts"].hour * 60 + t15[-1]["ts"].minute) - 555 + 15
    frac = min(1.0, max(15 / 375, elapsed / 375))
    vol_ratio = (sum(b["volume"] for b in t15) / (avg5 * frac)) if avg5 else 0
    if vol_ratio < 0.8:
        return None  # accumulation without volume pace is just a level
    vw = _vwap(t15)
    atr = _atr(daily)
    day_range = max(b["high"] for b in t15) - min(b["low"] for b in t15)
    compression = day_range / atr if atr else 9.9  # <1 = coiled vs ATR
    total_vol = sum(b["volume"] for b in t15) or 1
    up_share = sum(b["volume"] for b in t15
                   if b["close"] >= b["open"]) / total_vol
    hi = max(b["high"] for b in t15)
    lo = min(b["low"] for b in t15)
    close_loc = (curr - lo) / (hi - lo) if hi > lo else 0.5
    ob_share = None
    if quote:
        buy = _f(quote.get("buy_quantity"))
        sell = _f(quote.get("sell_quantity"))
        if buy + sell > 0:
            ob_share = buy / (buy + sell)  # pending qty proxy, not trades
    out = []
    for direction in ("CE", "PE"):
        sign = 1 if direction == "CE" else -1
        if direction == "CE" and nifty_ch < -1.5:
            continue
        if direction == "PE" and nifty_ch > 1.5:
            continue
        level = pdh if direction == "CE" else pdl
        level5 = (max(b["high"] for b in hist[-5:]) if direction == "CE"
                  else min(b["low"] for b in hist[-5:]))
        dist_pct = sign * (level - curr) / curr * 100  # +ve = not yet broken
        if dist_pct < -1.5 or dist_pct > 1.2:
            continue  # extended chase, or too far away to be "early"
        vwap_side = sign * (curr - vw) > 0
        if not vwap_side and abs(curr - vw) / curr * 100 > 0.25:
            continue  # wrong side of VWAP and not even reclaiming it
        share = up_share if direction == "CE" else 1 - up_share
        loc = close_loc if direction == "CE" else 1 - close_loc
        ob = None if ob_share is None else (
            ob_share if direction == "CE" else 1 - ob_share)
        score = 0.0
        score += 12 if vol_ratio >= 2 else 9 if vol_ratio >= 1.5 else \
            6 if vol_ratio >= 1.0 else 3
        score += 8 if -0.3 <= dist_pct <= 0.5 else 5 if dist_pct <= 0.8 else 2
        score += 5 if vwap_side else 2
        score += 5 if share >= 0.65 else 3 if share >= 0.58 else \
            1 if share >= 0.52 else 0
        score += 4 if loc >= 0.8 else 2 if loc >= 0.65 else 0
        score += 3 if compression <= 0.7 else 2 if compression <= 1.0 else 0
        score += 3 if sign * (curr - level5) > 0 else 0  # beyond 5D chain
        if ob is not None:
            score += 3 if ob >= 0.65 else 2 if ob >= 0.58 else \
                1 if ob >= 0.52 else 0
        if sector_score is not None:
            score += min(3.0, sector_score * 0.6)
        out.append({
            "symbol": sym, "direction": direction, "shadow_tag": SHADOW_TAG,
            "pre_score": round(score, 1), "curr": round(curr, 2),
            "level": round(level, 2), "level5": round(level5, 2),
            "dist_to_level_pct": round(dist_pct, 3),
            "broken": dist_pct < 0, "vwap": round(vw, 2),
            "vwap_side": vwap_side, "vol_ratio": round(vol_ratio, 2),
            "pressure_share": round(share, 3),
            "order_book_share": round(ob, 3) if ob is not None else None,
            "close_loc": round(loc, 3),
            "compression_atr": round(compression, 2),
            "day_ch_pct": round(_pct(curr, prev_close) or 0, 2),
            "sector_score": sector_score, "sector_shadow": sector_shadow,
            "alert_allowed": False, "live_promotion": False})
    if not out:
        return None
    out.sort(key=lambda r: -r["pre_score"])
    return out[0]


def strike_chain_flags(data, spot, atm, step, lot=None, limit=6):
    """Strike-level heavy writing/buying flags (SHADOW, watch only).

    Uses Dhan per-strike previous_oi + previous_close_price (day change,
    available on the first snapshot of the day -- unlike aggregate OI
    change which needs two snapshots). Classification is the standard
    price+OI proxy, never proof of who traded:
      OI up + premium down = writing (CE=resistance, PE=support)
      OI up + premium up   = buying / long buildup (CE bullish, PE bearish)
      OI down + premium up = short covering
      OI down + premium down = long unwinding
    Material = |OI change| >= max(20 lots, 2% of side OI) and
    (|OI ch %| >= 20 or share >= 5% of side OI) and volume/OI >= 1.
    'hidden' = more than 2 strike steps away from ATM.
    """
    oc = (data or {}).get("oc") or {}
    side_tot = {s: sum(_f((v.get(s) or {}).get("oi"))
                       for v in oc.values()) for s in ("ce", "pe")}
    flags = []
    for ks, v in oc.items():
        k = _f(ks)
        if not k or not spot or abs(k - spot) / spot > 0.12:
            continue
        for side in ("ce", "pe"):
            r = v.get(side) or {}
            oi, poi = _f(r.get("oi")), _f(r.get("previous_oi"))
            vol, ltp = _f(r.get("volume")), _f(r.get("last_price"))
            pcp = _f(r.get("previous_close_price"))
            if oi <= 0 or vol <= 0 or not poi:
                continue
            d_oi = oi - poi
            share = abs(d_oi) / side_tot[side] * 100 if side_tot[side] else 0
            oi_pct = d_oi / poi * 100
            vol_oi = vol / oi
            min_abs = max(20 * (lot or 1), 0.02 * side_tot[side])
            if abs(d_oi) < min_abs or vol_oi < 1:
                continue
            if abs(oi_pct) < 20 and share < 5:
                continue
            prem_pct = _pct(ltp, pcp) if pcp and ltp else None
            if prem_pct is None:
                continue
            up_oi, up_prem = d_oi > 0, prem_pct > 0
            if up_oi and not up_prem:
                cls = "call writing (resistance)" if side == "ce" \
                    else "put writing (support)"
                bias = "bearish" if side == "ce" else "bullish"
            elif up_oi and up_prem:
                cls = "call buying/long buildup" if side == "ce" \
                    else "put buying/long buildup"
                bias = "bullish" if side == "ce" else "bearish"
            elif not up_oi and up_prem:
                cls, bias = "short covering", \
                    ("bullish" if side == "ce" else "bearish")
            else:
                cls, bias = "long unwinding", \
                    ("bearish" if side == "ce" else "bullish")
            flags.append({
                "strike": k, "side": side.upper(), "class": cls,
                "bias": bias, "oi": oi, "prev_oi": poi,
                "oi_ch": d_oi, "oi_ch_pct": round(oi_pct, 1),
                "oi_ch_share_side_pct": round(share, 2),
                "volume": vol, "vol_oi": round(vol_oi, 2),
                "premium": ltp, "premium_ch_pct": round(prem_pct, 1),
                "hidden_away_from_atm": bool(
                    step and abs(k - atm) > 2.01 * step),
                "alert_allowed": False})
    flags.sort(key=lambda f: -f["oi_ch_share_side_pct"])
    return flags[:limit]


def chain_snapshot(data, symbol, expiry, ts_iso, lot=None):
    """Compact aggregate snapshot of one Dhan option chain.

    Stores aggregates + ATM contract only (Actions-cache friendly):
    total/near-money OI & volume per side, delta-weighted OI, PCR,
    max pain, walls, IV, ATM premium/bid/ask/spread/delta.
    """
    oc = (data or {}).get("oc") or {}
    spot = _f((data or {}).get("last_price"))
    strikes = sorted(_f(k) for k in oc if _f(k) > 0)
    if not strikes or not spot:
        return None
    atm = min(strikes, key=lambda k: abs(k - spot))
    diffs = [b - a for a, b in zip(strikes, strikes[1:]) if b > a]
    step = sorted(diffs)[len(diffs) // 2] if diffs else spot * 0.01
    near = [k for k in strikes if abs(k - atm) <= 2.01 * step]
    snap = {"symbol": symbol, "expiry": expiry, "ts_ist": ts_iso,
            "spot": round(spot, 2), "atm": atm, "strike_step": step,
            "lot": lot}
    ce_oi, pe_oi = [], []
    for side in ("ce", "pe"):
        tot_oi = tot_vol = near_oi = near_vol = dw_oi = prem_turn = 0.0
        iv_num = iv_den = 0.0
        for k in strikes:
            row = (oc.get(f"{k:.6f}") or {}).get(side) or {}
            oi, vol = _f(row.get("oi")), _f(row.get("volume"))
            delta = abs(_f((row.get("greeks") or {}).get("delta")))
            ltp = _f(row.get("last_price"))
            iv = _f(row.get("implied_volatility"))
            tot_oi += oi
            tot_vol += vol
            dw_oi += delta * oi
            prem_turn += vol * ltp
            if k in near:
                near_oi += oi
                near_vol += vol
            if iv > 0 and oi > 0:
                iv_num += iv * oi
                iv_den += oi
            (ce_oi if side == "ce" else pe_oi).append((k, oi))
        snap[side] = {
            "oi": tot_oi, "volume": tot_vol, "near_oi": near_oi,
            "near_volume": near_vol, "delta_weighted_oi": round(dw_oi, 1),
            "premium_turnover": round(prem_turn, 1),
            "iv_oi_weighted": round(iv_num / iv_den, 2) if iv_den else None}
        atm_row = (oc.get(f"{atm:.6f}") or {}).get(side) or {}
        bid = _f(atm_row.get("top_bid_price"))
        ask = _f(atm_row.get("top_ask_price"))
        snap[f"atm_{side}"] = {
            "strike": atm, "ltp": _f(atm_row.get("last_price")) or None,
            "bid": bid or None, "ask": ask or None,
            "spread_pct": (round((ask - bid) / ask * 100, 2)
                           if ask > 0 and bid > 0 else None),
            "oi": _f(atm_row.get("oi")), "volume": _f(atm_row.get("volume")),
            "delta": abs(_f((atm_row.get("greeks") or {}).get("delta")))
                     or None,
            "iv": _f(atm_row.get("implied_volatility")) or None}
    snap["pcr_oi"] = round(snap["pe"]["oi"] / snap["ce"]["oi"], 3) \
        if snap["ce"]["oi"] else None
    snap["pcr_near_oi"] = round(snap["pe"]["near_oi"] / snap["ce"]["near_oi"], 3) \
        if snap["ce"]["near_oi"] else None
    pain = {k: sum(max(0, k - s) * oi for s, oi in ce_oi)
            + sum(max(0, s - k) * oi for s, oi in pe_oi) for k in strikes}
    snap["max_pain"] = min(pain, key=pain.get)
    cw = [x for x in ce_oi if x[0] >= spot]
    pw = [x for x in pe_oi if x[0] <= spot]
    snap["call_wall"] = max(cw, key=lambda x: x[1])[0] if cw else None
    snap["put_wall"] = max(pw, key=lambda x: x[1])[0] if pw else None
    snap["strike_flags"] = strike_chain_flags(data, spot, atm, step, lot)
    return snap


def _side_change(curr, prev, side):
    c, p = curr[side], prev[side]
    vol_inc = c["volume"] - p["volume"]
    if vol_inc < 0:
        vol_inc = c["volume"]  # day reset / expiry roll: do not go negative
    return {
        "oi_ch_pct": _pct(c["oi"], p["oi"]),
        "near_oi_ch_pct": _pct(c["near_oi"], p["near_oi"]),
        "dw_oi_ch_pct": _pct(c["delta_weighted_oi"],
                             p["delta_weighted_oi"]),
        "volume_inc": vol_inc,
        "volume_inc_vs_oi_pct": (vol_inc / p["oi"] * 100 if p["oi"] else None),
        "iv_ch": (round(c["iv_oi_weighted"] - p["iv_oi_weighted"], 2)
                  if c["iv_oi_weighted"] and p["iv_oi_weighted"] else None)}


def score_accumulation(candidate, snap, history):
    """Score 0-100 vs prior snapshots. history excludes ``snap``.

    Components: stage-1 prefilter (max ~46) + OI-change alignment (20)
    + option volume increment (12) + premium confirmation (10) +
    PCR/wall migration (7) + liquidity/IV sanity (5). First snapshot
    is capped at BASELINE_SCORE_CAP: no change, no accumulation claim.
    """
    direction = candidate["direction"]
    sign = 1 if direction == "CE" else -1
    own = "ce" if direction == "CE" else "pe"
    opp = "pe" if direction == "CE" else "ce"
    row = dict(candidate)
    row.update({"spot": snap["spot"], "expiry": snap["expiry"],
                "atm": snap["atm"], "pcr_oi": snap["pcr_oi"],
                "max_pain": snap["max_pain"],
                "call_wall": snap["call_wall"],
                "put_wall": snap["put_wall"],
                "snapshot_ts_ist": snap["ts_ist"],
                "strike_flags": snap.get("strike_flags") or [],
                "snapshots_seen": len(history) + 1,
                "atm_contract": snap[f"atm_{own}"]})
    same = [h for h in history if h.get("expiry") == snap["expiry"]]
    if not same:
        row.update({"accum_score": min(BASELINE_SCORE_CAP,
                                       round(candidate["pre_score"], 1)),
                    "status": "BASELINE_ONLY",
                    "classification": "baseline snapshot stored; OI change "
                                      "needs the next snapshot",
                    "oi_change": None})
        return row
    prev, first = same[-1], same[0]
    ch = {s: _side_change(snap, prev, s) for s in ("ce", "pe")}
    ch_first = {s: _side_change(snap, first, s) for s in ("ce", "pe")}
    spot_ch = _pct(snap["spot"], prev["spot"]) or 0
    own_prem_ch = _pct(snap[f"atm_{own}"]["ltp"] or 0,
                       prev[f"atm_{own}"]["ltp"] or 0)
    # Bullish positioning: put OI building (support/writing) and/or call
    # OI unwinding, confirmed by CE premium/volume. Bearish mirror.
    # Own-side OI rising alone is ambiguous (longs vs writers), so it
    # scores only when premium also rises (long-buildup pattern).
    def oi_points(c):
        pts = 0.0
        opp_oi = c[opp]["near_oi_ch_pct"] or 0
        own_oi = c[own]["near_oi_ch_pct"] or 0
        pts += 8 if opp_oi >= 5 else 5 if opp_oi >= 2 else \
            2 if opp_oi > 0 else 0
        pts += 5 if own_oi <= -5 else 3 if own_oi < 0 else 0
        if own_oi >= 2 and (own_prem_ch or 0) > 0:
            pts += 4  # long buildup pattern, premium-confirmed
        dw = c[opp]["dw_oi_ch_pct"] or 0
        pts += 3 if dw >= 3 else 1 if dw > 0 else 0
        return min(20.0, pts)
    score = candidate["pre_score"]
    score += max(oi_points(ch), 0.7 * oi_points(ch_first))
    vol_pct = ch[own]["volume_inc_vs_oi_pct"] or 0
    score += 12 if vol_pct >= 25 else 9 if vol_pct >= 15 else \
        6 if vol_pct >= 8 else 3 if vol_pct >= 3 else 0
    if own_prem_ch is not None:
        score += 10 if own_prem_ch >= 10 else 7 if own_prem_ch >= 5 else \
            4 if own_prem_ch > 0 else 0
        if sign * spot_ch < -0.15 and own_prem_ch > 0:
            score -= 4  # premium up only because spot went against us
    pcr_ch = (snap["pcr_oi"] - prev["pcr_oi"]) \
        if snap["pcr_oi"] is not None and prev["pcr_oi"] is not None else 0
    score += 4 if sign * pcr_ch >= 0.05 else 2 if sign * pcr_ch > 0 else 0
    wall = snap["call_wall"] if direction == "CE" else snap["put_wall"]
    prev_wall = prev["call_wall"] if direction == "CE" else prev["put_wall"]
    if wall and prev_wall and sign * (wall - prev_wall) > 0:
        score += 3  # opposing wall retreating in trade direction
    spread = snap[f"atm_{own}"]["spread_pct"]
    score += 3 if spread is not None and spread <= 5 else \
        1 if spread is not None and spread <= 10 else 0
    iv_ch = ch[own]["iv_ch"]
    score += 2 if iv_ch is not None and 0 <= iv_ch <= 3 else 0
    score = max(0.0, min(100.0, score))
    if sign * spot_ch > 0.05 and (ch[own]["near_oi_ch_pct"] or 0) > 0 \
            and (own_prem_ch or 0) > 0:
        cls = "long buildup proxy (spot+premium+own OI up)"
    elif sign * spot_ch > 0 and (ch[opp]["near_oi_ch_pct"] or 0) > 0:
        cls = "support/resistance writing + covering proxy"
    elif sign * spot_ch < -0.05:
        cls = "spot moving against direction; accumulation unconfirmed"
    else:
        cls = "positioning building, price confirmation pending"
    row.update({
        "accum_score": round(score, 1),
        "status": "EARLY_WARNING_SHADOW" if score >= EARLY_SCORE_MIN
                  else "WATCH_SHADOW",
        "classification": cls,
        "spot_ch_since_prev_pct": round(spot_ch, 3),
        "atm_premium_ch_pct": (round(own_prem_ch, 2)
                               if own_prem_ch is not None else None),
        "pcr_ch": round(pcr_ch, 3),
        "oi_change": {s: {k: (round(v, 2) if isinstance(v, float) else v)
                          for k, v in ch[s].items()} for s in ch},
        "oi_change_since_first": {
            s: {k: (round(v, 2) if isinstance(v, float) else v)
                for k, v in ch_first[s].items()} for s in ch_first}})
    return row


def append_snapshot(history_by_symbol, snap):
    """Append compact snapshot to per-symbol history (bounded, deduped
    by timestamp). Returns the prior history list for scoring."""
    hist = history_by_symbol.setdefault(snap["symbol"], [])
    prior = [h for h in hist if h.get("ts_ist") != snap["ts_ist"]]
    if not hist or hist[-1].get("ts_ist") != snap["ts_ist"]:
        hist.append(snap)
        del hist[:-MAX_HISTORY_PER_SYMBOL]
    return prior


def evaluate_journal(rows):
    """Replay forward shadow/paper journal rows.

    Each row: date, direction, score, r (net R after premium spread/
    theta/costs), optional day. This is the only honest 'backtest'
    available until point-in-time chain history exists.
    """
    rows = [r for r in rows if r.get("r") is not None]
    if not rows:
        return {"n": 0, "verdict": "NO_DATA"}
    rs = [float(r["r"]) for r in rows]
    wins = [r for r in rs if r > 0]
    losses = [r for r in rs if r < 0]
    equity = peak = max_dd = 0.0
    for r in rs:
        equity += r
        peak = max(peak, equity)
        max_dd = min(max_dd, equity - peak)
    by_day = {}
    for r in rows:
        by_day[r.get("date")] = by_day.get(r.get("date"), 0) + float(r["r"])
    total = sum(rs)
    best_day_share = (max(by_day.values()) / total
                      if total > 0 and by_day else None)
    return {
        "n": len(rs), "days": len(by_day),
        "ce_n": sum(1 for r in rows if r.get("direction") == "CE"),
        "pe_n": sum(1 for r in rows if r.get("direction") == "PE"),
        "win_rate": round(len(wins) / len(rs), 3),
        "avg_r": round(total / len(rs), 4), "total_r": round(total, 2),
        "profit_factor": (round(sum(wins) / abs(sum(losses)), 3)
                          if losses else None),
        "max_drawdown_r": round(max_dd, 2),
        "best_day_share_of_profit": (round(best_day_share, 3)
                                     if best_day_share is not None else None)}


def promotion_gate(rows):
    """Live-promotion gate. All must pass on fresh unseen journal data;
    until then the scanner stays shadow/paper only, no exceptions."""
    stats = evaluate_journal(rows)
    checks = {
        "n>=50": stats.get("n", 0) >= 50,
        "days>=15": stats.get("days", 0) >= 15,
        "ce_and_pe>=15_each": stats.get("ce_n", 0) >= 15
                              and stats.get("pe_n", 0) >= 15,
        "avg_r>0.05_after_costs": (stats.get("avg_r") or 0) > 0.05,
        "profit_factor>=1.15": stats.get("profit_factor") is None
                              or stats["profit_factor"] >= 1.15,
        "max_drawdown>=-8R": stats.get("max_drawdown_r", -99) >= -8,
        "no_single_day>35%_profit":
            (stats.get("best_day_share_of_profit") or 1) <= 0.35,
    }
    return {"stats": stats, "checks": checks,
            "promote_to_live": all(checks.values()),
            "status": "PROMOTE" if all(checks.values()) else "SHADOW_ONLY"}


def _bar(day, hh, mm, o, h, l, c, v):
    return {"ts": datetime.datetime(2026, 12, day, hh, mm),
            "open": o, "high": h, "low": l, "close": c, "volume": v}


def _chain(spot, ce_oi, pe_oi, ce_vol, pe_vol, ce_ltp, pe_ltp):
    oc = {}
    for k in (95, 100, 105):
        oc[f"{k:.6f}"] = {
            "ce": {"oi": ce_oi, "volume": ce_vol, "last_price": ce_ltp,
                   "top_bid_price": ce_ltp - 0.1,
                   "top_ask_price": ce_ltp + 0.1,
                   "implied_volatility": 14,
                   "greeks": {"delta": 0.5 if k == 100 else 0.3}},
            "pe": {"oi": pe_oi, "volume": pe_vol, "last_price": pe_ltp,
                   "top_bid_price": pe_ltp - 0.1,
                   "top_ask_price": pe_ltp + 0.1,
                   "implied_volatility": 15,
                   "greeks": {"delta": -0.5 if k == 100 else -0.3}}}
    return {"last_price": spot, "oc": oc}


def self_test():
    daily = [_bar(1 + i % 18, 15, 30, 100, 102, 98, 101, 100000)
             for i in range(30)]
    daily[-2] = _bar(18, 15, 30, 100, 105, 99, 104, 100000)  # PDH 105
    daily[-1] = _bar(21, 15, 30, 104, 104.8, 103.5, 104.6, 300000)
    intra = [_bar(21, 9, 15, 104, 104.5, 103.8, 104.3, 90000),
             _bar(21, 9, 30, 104.3, 104.7, 104.1, 104.6, 80000)]
    cand = prefilter_candidate("TEST", daily, intra,
                               {"buy_quantity": 700, "sell_quantity": 300},
                               0.3, sector_score=5,
                               sector_shadow="SECTOR-ALIGNED")
    assert cand and cand["direction"] == "CE" and not cand["broken"], cand
    assert cand["alert_allowed"] is False
    # Extended chase and dead volume are rejected at stage 1.
    intra_ext = [dict(b, close=108, high=108.5) for b in intra]
    assert prefilter_candidate("TEST", daily, intra_ext) is None
    intra_dead = [dict(b, volume=100) for b in intra]
    assert prefilter_candidate("TEST", daily, intra_dead) is None
    s1 = chain_snapshot(_chain(104.6, 1000, 1000, 100, 100, 2.0, 1.0),
                        "TEST", "2026-12-29", "2026-12-21T09:30:00+05:30",
                        lot=100)
    assert s1 and s1["pcr_oi"] == 1.0 and s1["atm"] == 105, s1
    base = score_accumulation(cand, s1, [])
    assert base["status"] == "BASELINE_ONLY"
    assert base["accum_score"] <= BASELINE_SCORE_CAP
    # Bullish build: PE OI +20% (writing), CE OI -10% (unwinding),
    # CE volume/premium up, spot up -> early warning shadow.
    s2 = chain_snapshot(_chain(105.2, 900, 1200, 400, 150, 2.4, 0.9),
                        "TEST", "2026-12-29", "2026-12-21T09:45:00+05:30",
                        lot=100)
    hist = {}
    append_snapshot(hist, s1)
    prior = append_snapshot(hist, s2)
    assert len(prior) == 1 and len(hist["TEST"]) == 2
    scored = score_accumulation(cand, s2, prior)
    assert scored["accum_score"] > base["accum_score"], scored
    assert scored["oi_change"]["pe"]["near_oi_ch_pct"] == 20.0
    assert scored["alert_allowed"] is False
    # Bearish mirror scores PE, not CE, on opposite positioning.
    cand_pe = dict(cand, direction="PE")
    s3 = chain_snapshot(_chain(103.8, 1200, 900, 150, 400, 1.7, 1.3),
                        "TEST", "2026-12-29", "2026-12-21T10:00:00+05:30")
    scored_pe = score_accumulation(cand_pe, s3, [s1])
    assert scored_pe["oi_change"]["ce"]["near_oi_ch_pct"] == 20.0
    # Journal replay + promotion gate: small sample never promotes.
    rows = [{"date": f"2026-12-{1 + i % 20:02d}",
             "direction": "CE" if i % 2 else "PE", "r": 0.4}
            for i in range(60)]
    gate = promotion_gate(rows)
    assert gate["stats"]["n"] == 60 and gate["promote_to_live"], gate
    assert not promotion_gate(rows[:10])["promote_to_live"]
    assert evaluate_journal([])["verdict"] == "NO_DATA"
    # Strike-level flags: heavy call writing + put buying away from ATM.
    oc = {}
    for k in (90, 95, 100, 105, 110):
        oc[f"{k:.6f}"] = {
            "ce": {"oi": 1000, "previous_oi": 1000, "volume": 100,
                   "last_price": 2.0, "previous_close_price": 2.0,
                   "greeks": {"delta": 0.3}},
            "pe": {"oi": 1000, "previous_oi": 1000, "volume": 100,
                   "last_price": 2.0, "previous_close_price": 2.0,
                   "greeks": {"delta": -0.3}}}
    oc["110.000000"]["ce"].update(
        oi=3000, previous_oi=1000, volume=6000,
        last_price=1.0, previous_close_price=2.0)   # call writing
    oc["90.000000"]["pe"].update(
        oi=3000, previous_oi=1000, volume=6000,
        last_price=3.0, previous_close_price=2.0)   # put buying
    flags = strike_chain_flags({"last_price": 100, "oc": oc},
                               100, 100, 4, lot=10)
    by = {(f["strike"], f["side"]): f for f in flags}
    assert by[(110, "CE")]["class"].startswith("call writing"), flags
    assert by[(110, "CE")]["hidden_away_from_atm"] is True
    assert by[(90, "PE")]["class"].startswith("put buying"), flags
    assert all(f["alert_allowed"] is False for f in flags)
    blob = json.dumps(scored)
    assert "accessToken" not in blob and SHADOW_TAG in blob
    print("option_accumulation self-test PASS: prefilter, baseline cap, "
          "OI-change CE/PE scoring, journal replay, promotion gate")
    return 0


if __name__ == "__main__":
    raise SystemExit(self_test())
