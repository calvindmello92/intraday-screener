#!/usr/bin/env python3
"""Overnight position-buildup detector (SHADOW / WATCH ONLY).

Calvin 2026-12-22: buyers/sellers often build a position one day
before the move -- not at ATM, but at strikes above/below, volume
slowly building, buying and holding; next day price can shoot
up/down. This module scores that end-of-day (EOD) footprint and
checks it again next morning. It NEVER creates an entry, A+ label
or Telegram alert; promotion needs paper-journal proof like every
other shadow strategy.

Evidence used (all proxies, never institution identity):
* Strike-level OI change vs previous day (Dhan previous_oi) +
  premium change vs previous close + volume/OI, classified by
  option_accumulation.strike_chain_flags: call/put buying (long
  buildup), call/put writing, short covering, long unwinding.
  Far-from-ATM ("hidden") aligned flags score extra -- that is the
  whole point of this detector.
* Slow volume build: equity volume pace vs prior-5-day average in
  the 0.8-2.5x band scores best; climax volume (>3x) is penalised
  (move already happened, not quiet building).
* Price compression (day range / ATR14) + close location + close
  near PDH (CE) / PDL (PE) without being extended beyond it.
* Futures quote OI/volume when available (level + volume/OI only;
  Dhan quote has no previous-day futures OI, so no OI-change claim).
* Delivery % is NOT in Dhan data. Volume + close location is used
  as a labelled delivery proxy, never presented as delivery data.

Score 0-100 per direction. >=60 = strong overnight watch for next
day; 45-59 = weak watch. Next-day check: gap/open vs buildup
direction and trigger level (EOD day high/PDH for CE, day low/PDL
for PE) -> CONFIRMED_WATCH / WAITING / GAP_CHASE_SKIP /
INVALIDATED. Entry still needs the normal A+ gates + news + exact
premium; this tag only prioritises which names to watch first.
"""
import datetime
import json
import math

TAG = "OVERNIGHT_BUILDUP"
DISPLAY_LABEL = "🟡 SWING OPTIONS WATCH"  # Calvin label: hold next day,
# NOT intraday A+, NOT delivery swing stocks
STRONG_SCORE = 60
WATCH_SCORE = 45


def _f(v, default=0.0):
    try:
        x = float(v)
        return x if math.isfinite(x) else default
    except (TypeError, ValueError):
        return default


def _atr(daily, n=14):
    trs = []
    for i in range(1, len(daily)):
        d, p = daily[i], daily[i - 1]
        trs.append(max(d["high"] - d["low"], abs(d["high"] - p["close"]),
                       abs(d["low"] - p["close"])))
    return sum(trs[-n:]) / len(trs[-n:]) if trs else 0.0


def prefilter(sym, daily, intra, nifty_ch=0.0):
    """Stage 1 (whole universe, cheap): quiet-build candidates.

    Wider than the entry screener: price may be up to 2% from the
    level, volume pace only >=0.7x (slow building), but extended
    chases (>2% beyond PDH/PDL) and dead names are out. Returns the
    stronger direction row or None.
    """
    if len(daily) < 25 or len(intra) < 2:
        return None
    today = intra[-1]["ts"].date()
    t15 = [b for b in intra if b["ts"].date() == today]
    if len(t15) < 2:
        return None
    hist = daily[:-1] if daily[-1]["ts"].date() == today else daily
    prev = hist[-1]
    pdh, pdl, prev_close = prev["high"], prev["low"], prev["close"]
    curr = t15[-1]["close"]
    day_hi = max(b["high"] for b in t15)
    day_lo = min(b["low"] for b in t15)
    avg5 = sum(b["volume"] for b in hist[-5:]) / 5 if len(hist) >= 5 else 0
    elapsed = (t15[-1]["ts"].hour * 60 + t15[-1]["ts"].minute) - 555 + 15
    frac = min(1.0, max(15 / 375, elapsed / 375))
    vol_ratio = (sum(b["volume"] for b in t15) / (avg5 * frac)) \
        if avg5 > 0 else 0
    if vol_ratio < 0.7:
        return None
    atr = _atr(daily)
    compression = (day_hi - day_lo) / atr if atr else 9.9
    close_loc = (curr - day_lo) / (day_hi - day_lo) \
        if day_hi > day_lo else 0.5
    out = []
    for direction in ("CE", "PE"):
        sign = 1 if direction == "CE" else -1
        if direction == "CE" and nifty_ch < -1.5:
            continue
        if direction == "PE" and nifty_ch > 1.5:
            continue
        level = pdh if direction == "CE" else pdl
        dist_pct = sign * (level - curr) / curr * 100  # +ve not broken
        if dist_pct < -2.0 or dist_pct > 2.0:
            continue
        loc = close_loc if direction == "CE" else 1 - close_loc
        score = 0.0
        score += 10 if 0.8 <= vol_ratio <= 2.5 else \
            6 if vol_ratio <= 3.0 else 2
        score += 8 if compression <= 0.8 else 5 if compression <= 1.1 \
            else 2 if compression <= 1.4 else 0
        score += 6 if loc >= 0.8 else 4 if loc >= 0.65 else \
            2 if loc >= 0.5 else 0
        score += 6 if -0.3 <= dist_pct <= 0.8 else \
            3 if dist_pct <= 1.5 else 1
        out.append({
            "symbol": sym, "direction": direction, "tag": TAG,
            "pre_score": round(score, 1), "curr": round(curr, 2),
            "pdh": round(pdh, 2), "pdl": round(pdl, 2),
            "day_high": round(day_hi, 2), "day_low": round(day_lo, 2),
            "prev_close": round(prev_close, 2),
            "day_ch_pct": round((curr - prev_close) / prev_close * 100, 2)
            if prev_close else None,
            "vol_ratio": round(vol_ratio, 2),
            "compression_atr": round(compression, 2),
            "close_loc": round(loc, 3),
            "dist_to_level_pct": round(dist_pct, 3),
            "alert_allowed": False, "live_promotion": False})
    if not out:
        return None
    out.sort(key=lambda r: -r["pre_score"])
    return out[0]


def _flag_points(flag, direction):
    """Points for one strike flag aligned with direction (0 if not)."""
    bias = "bullish" if direction == "CE" else "bearish"
    if flag.get("bias") != bias:
        return 0.0
    cls = flag.get("class", "")
    if "buying" in cls:            # long buildup: the core signal
        pts = 14.0
    elif "writing" in cls:         # put writing CE / call writing PE
        pts = 9.0
    elif "short covering" in cls:
        pts = 6.0
    else:                          # long unwinding aligned
        pts = 4.0
    if flag.get("hidden_away_from_atm"):
        pts += 5.0                 # built away from ATM: Calvin's case
    share = _f(flag.get("oi_ch_share_side_pct"))
    pts += 5 if share >= 10 else 3 if share >= 5 else 1
    vol_oi = _f(flag.get("vol_oi"))
    pts += 4 if vol_oi >= 3 else 2 if vol_oi >= 1.5 else 0
    oi_pct = abs(_f(flag.get("oi_ch_pct")))
    pts += 3 if oi_pct >= 100 else 2 if oi_pct >= 50 else 1
    return pts


def score_buildup(cand, strike_flags, expiry=None, futures=None,
                  snapshot_ts=None):
    """Score one prefilter candidate with its chain strike flags.

    futures: optional {oi, volume, last_price} quote of the stock
    future (level/volume-OI only, no prev-day OI in Dhan quote).
    Returns watch row; alert_allowed always False.
    """
    direction = cand["direction"]
    sign = 1 if direction == "CE" else -1
    flags = strike_flags or []
    aligned = [f for f in flags
               if f.get("bias") == ("bullish" if direction == "CE"
                                    else "bearish")]
    against = [f for f in flags if f not in aligned]
    chain_pts = min(55.0, sum(_flag_points(f, direction)
                              for f in aligned[:4]))
    against_pts = min(15.0, sum(_flag_points(
        f, "PE" if direction == "CE" else "CE") for f in against[:3]))
    score = cand["pre_score"] + chain_pts - 0.6 * against_pts
    fut_note = None
    if futures and _f(futures.get("oi")) > 0:
        fut_vol_oi = _f(futures.get("volume")) / _f(futures["oi"])
        if fut_vol_oi >= 1.0:
            score += 5
        elif fut_vol_oi >= 0.5:
            score += 3
        fut_note = {"fut_oi": _f(futures["oi"]),
                    "fut_volume": _f(futures.get("volume")),
                    "fut_vol_oi": round(fut_vol_oi, 2),
                    "note": "futures OI level + volume/OI only; "
                            "no prev-day futures OI in Dhan quote"}
    score = max(0.0, min(100.0, score))
    trigger = max(cand["day_high"], cand["pdh"]) if direction == "CE" \
        else min(cand["day_low"], cand["pdl"])
    invalidation = cand["day_low"] if direction == "CE" \
        else cand["day_high"]
    hidden = [f for f in aligned if f.get("hidden_away_from_atm")]
    row = dict(cand)
    row.update({
        "buildup_score": round(score, 1),
        "status": ("STRONG_SWING_OPTIONS_WATCH" if score >= STRONG_SCORE
                   else "SWING_OPTIONS_WATCH" if score >= WATCH_SCORE
                   else "WEAK_BUILDUP"),
        "display_label": DISPLAY_LABEL,
        "holding": "hold next day (swing options); not intraday, "
                   "not delivery swing stock",
        "expiry": expiry, "snapshot_ts_ist": snapshot_ts,
        "aligned_flags": aligned[:4], "against_flags": against[:3],
        "hidden_aligned_count": len(hidden),
        "trigger_level": round(trigger, 2),
        "invalidation_level": round(invalidation, 2),
        "next_day_plan": (
            f"{'15m close above' if direction == 'CE' else '15m close below'} "
            f"{trigger:.2f} with volume >=1.5x pace + retest hold = "
            f"watch confirms, then normal A+ gates/news/exact premium "
            f"decide; gap >1.5% in direction = no chase, wait retest; "
            f"close {'below' if direction == 'CE' else 'above'} "
            f"{invalidation:.2f} = buildup invalidated"),
        "delivery_proxy": (
            f"volume {cand['vol_ratio']}x pace + close-loc "
            f"{cand['close_loc']:.0%} (proxy only; delivery % not "
            f"in Dhan data)"),
        "futures": fut_note,
        "classification": (
            "far-strike buying/writing building, held into close "
            "(proxy)" if hidden else
            "near-ATM positioning building (proxy)" if aligned else
            "no material aligned strike flag; price/volume only"),
        "alert_allowed": False, "live_promotion": False})
    return row


def evaluate_next_day(row, open_price, curr_price, vol_ratio=None):
    """Next-morning check of an EOD watch row vs gap/open/trigger."""
    direction = row["direction"]
    sign = 1 if direction == "CE" else -1
    prev_close = _f(row.get("curr"))
    gap_pct = (open_price - prev_close) / prev_close * 100 \
        if prev_close else 0.0
    gap_dir = sign * gap_pct
    trigger = _f(row.get("trigger_level"))
    invalid = _f(row.get("invalidation_level"))
    if sign * (curr_price - invalid) < 0:
        status = "INVALIDATED"
    elif gap_dir > 1.5:
        status = "GAP_CHASE_SKIP"   # built position already paid out
    elif sign * (curr_price - trigger) > 0 and \
            (vol_ratio is None or vol_ratio >= 1.2):
        status = "CONFIRMED_WATCH"  # still needs A+ gates, not entry
    elif gap_dir < -1.0:
        status = "GAP_AGAINST"
    else:
        status = "WAITING"
    return {"symbol": row["symbol"], "direction": direction,
            "tag": TAG, "display_label": DISPLAY_LABEL, "buildup_score": row.get("buildup_score"),
            "gap_pct": round(gap_pct, 2), "open": open_price,
            "curr": curr_price, "trigger_level": trigger,
            "invalidation_level": invalid, "status": status,
            "alert_allowed": False}


def build_watchlist(rows, date_iso, top=10, min_score=WATCH_SCORE):
    rows = [r for r in rows if r.get("buildup_score", 0) >= min_score]
    rows.sort(key=lambda r: -r["buildup_score"])
    return {"date": date_iso, "tag": TAG,
            "display_label": DISPLAY_LABEL,
            "note": "SWING OPTIONS (hold next day), separate from "
                    "intraday A+ and delivery swing stocks; "
                    "shadow/watch only, chat only, never Telegram/"
                    "A+ alone; entry needs normal A+ gates + news + "
                    "exact premium next day",
            "watchlist": rows[:top]}


def _bar(day, hh, mm, o, h, l, c, v):
    return {"ts": datetime.datetime(2026, 12, day, hh, mm),
            "open": o, "high": h, "low": l, "close": c, "volume": v}


def self_test():
    daily = [_bar(1 + i % 18, 15, 30, 100, 102, 98, 101, 100000)
             for i in range(30)]
    daily[-2] = _bar(21, 15, 30, 100, 105, 99, 104, 100000)  # PDH 105
    daily[-1] = _bar(22, 15, 30, 104, 104.8, 103.5, 104.6, 180000)
    intra = [_bar(22, 9, 15, 104, 104.4, 103.8, 104.2, 60000),
             _bar(22, 15, 15, 104.2, 104.8, 104.0, 104.6, 70000)]
    cand = prefilter("TEST", daily, intra, nifty_ch=0.3)
    assert cand and cand["direction"] == "CE", cand
    assert cand["alert_allowed"] is False
    # Far-strike call buying + put writing = strong CE buildup.
    flags = [
        {"strike": 115, "side": "CE", "class": "call buying/long buildup",
         "bias": "bullish", "oi_ch_share_side_pct": 12.0, "vol_oi": 3.5,
         "oi_ch_pct": 150.0, "hidden_away_from_atm": True},
        {"strike": 95, "side": "PE", "class": "put writing (support)",
         "bias": "bullish", "oi_ch_share_side_pct": 6.0, "vol_oi": 2.0,
         "oi_ch_pct": 60.0, "hidden_away_from_atm": True},
    ]
    row = score_buildup(cand, flags, expiry="2026-12-29",
                        futures={"oi": 100000, "volume": 120000})
    assert row["buildup_score"] >= STRONG_SCORE, row
    assert row["hidden_aligned_count"] == 2
    assert row["trigger_level"] == 105 and row["alert_allowed"] is False
    # No flags -> price/volume only, never strong.
    weak = score_buildup(cand, [])
    assert weak["buildup_score"] < STRONG_SCORE, weak
    # Against flags drag the score down.
    against = [dict(flags[0], bias="bearish",
                    **{"class": "put buying/long buildup"})]
    assert score_buildup(cand, against)["buildup_score"] < \
        weak["buildup_score"]
    # Next-day outcomes.
    assert evaluate_next_day(row, 104.8, 105.4, 1.6)["status"] == \
        "CONFIRMED_WATCH"
    assert evaluate_next_day(row, 107.0, 107.2, 2.0)["status"] == \
        "GAP_CHASE_SKIP"
    assert evaluate_next_day(row, 103.0, 102.5, 1.0)["status"] == \
        "INVALIDATED"
    assert evaluate_next_day(row, 104.7, 104.9, 1.0)["status"] == "WAITING"
    wl = build_watchlist([row, weak], "2026-12-22")
    assert wl["watchlist"][0]["symbol"] == "TEST"
    assert "accessToken" not in json.dumps(wl)
    print("overnight_buildup self-test PASS: prefilter, far-strike "
          "scoring, against-flag penalty, next-day gap/trigger checks")
    return 0


if __name__ == "__main__":
    raise SystemExit(self_test())
