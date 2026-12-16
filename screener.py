# screener.py - INDIAN MARKET ONLY: F&O stocks + stock options + Nifty options
# Intraday setup: PDH breakout + retest, above VWAP, volume above the
# last 1-week average, real buyers in control. Entry window 09:45-11:30 IST
# (override with --anytime for testing).
# Data: Upstox public candles (no login) primary, Yahoo Finance fallback,
# Google Finance price cross-check on final picks.
# Forex/crypto live in forex_crypto_screener.py - different market, different rules.
# Entry / SL / TP output from Calvin's rules. Research tool, not advice.
# Fixed 2026-12-16: realistic score threshold, IST dates, enough daily
# history for 20-day windows, pro-rata intraday volume, no invented
# buyer/delivery/OI data, --dry-run / --symbols / --limit / --verbose.
import yfinance as yf, pandas as pd, numpy as np, datetime, warnings, logging, requests, os, sys
from zoneinfo import ZoneInfo
IST = ZoneInfo('Asia/Kolkata')
DRY_RUN = '--dry-run' in sys.argv
VERBOSE = '--verbose' in sys.argv
FORCE = '--force' in sys.argv  # run outside market hours (testing)
ANYTIME = '--anytime' in sys.argv  # ignore the 09:45-11:30 entry window
MIN_SCORE = 65  # out of 105; core filters are PDH break+retest, 1-week volume, buyers
MAX_SCORE = 105
warnings.filterwarnings('ignore')
logging.getLogger('yfinance').setLevel(logging.CRITICAL)

TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

def send_telegram(msg):
    print(msg)
    if DRY_RUN or not TOKEN or not CHAT_ID: return
    try:
        requests.post(f"https://api.telegram.org/bot{TOKEN}/sendMessage", data={"chat_id": CHAT_ID, "text": msg}, timeout=10)
    except: pass

FO_LIST = ["360ONE","ABB","ABCAPITAL","ABFRL","ACC","ACUTAAS","ADANIENSOL","ADANIENT","ADANIGREEN","ADANIPORTS","ADANIPOWER","ALKEM","AMBUJACEM","ANGELONE","APARINDS","APLAPOLLO","APOLLOHOSP","APOLLOTYRE","ASHOKLEY","ASIANPAINT","ASTRAL","ATGL","AUROPHARMA","AUBANK","AXISBANK","BAJAJ-AUTO","BAJFINANCE","BAJAJFINSV","BALKRISIND","BANDHANBNK","BANKBARODA","BATAINDIA","BEL","BERGEPAINT","BHARATFORG","BHARTIARTL","BHEL","BIOCON","BLUESTARCO","BOSCHLTD","BPCL","BRITANNIA","BSE","CAMS","CANBK","CDSL","CGPOWER","CHAMBLFERT","CHOLAFIN","CIPLA","COALINDIA","COFORGE","COLPAL","CONCOR","COROMANDEL","CROMPTON","CUMMINSIND","CYIENT","DABUR","DALBHARAT","DEEPAKNTR","DELHIVERY","DIVISLAB","DIXON","DLF","DMART","DRREDDY","EICHERMOT","ETERNAL","EXIDEIND","FEDERALBNK","FORTIS","GAIL","GLENMARK","GMRAIRPORT","GODREJCP","GODREJPROP","GRANULES","GRASIM","HAL","HAVELLS","HCLTECH","HDFCAMC","HDFCBANK","HDFCLIFE","HEROMOTOCO","HINDALCO","HINDUNILVR","HINDZINC","HUDCO","ICICIBANK","ICICIGI","ICICIPRULI","IDEA","IDFCFIRSTB","IEX","IGL","IIFL","INDHOTEL","INDIAMART","INDIGO","INDUSINDBK","INDUSTOWER","INFY","IOC","IPCALAB","IRCTC","IRFC","ITC","JINDALSTEL","JIOFIN","JKCEMENT","JSWENERGY","JSWSTEEL","JUBLFOOD","KAYNES","KEI","KFINTECH","KOTAKBANK","KPITTECH","LALPATHLAB","LAURUSLABS","LICHSGFIN","LICI","LLOYDSME","LT","LTF","LTIM","LUPIN","M&M","M&MFIN","MANAPPURAM","MANKIND","MARICO","MARUTI","MASTEK","MAXHEALTH","MCX","MFSL","MGL","MOTHERSON","MPHASIS","MRF","MUTHOOTFIN","NATIONALUM","NAUKRI","NBCC","NCC","NESTLEIND","NHPC","NMDC","NTPC","OBEROIRLTY","OFSS","OIL","ONGC","PAGEIND","PATANJALI","PAYTM","PEL","PERSISTENT","PETRONET","PFC","PGEL","PHOENIXLTD","PIDILIT","PIIND","PNB","PNBHOUSING","POLICYBZR","POLYCAB","POWERGRID","POWERINDIA","PRESTIGE","PTC","PVRINOX","RAMCOCEM","RBLBANK","RECLTD","RELIANCE","SAIL","SAMMAANCAP","SBICARD","SBILIFE","SBIN","SHREECEM","SHRIRAMFIN","SIEMENS","SJVN","SONACOMS","SRF","STARHEALTH","SUNPHARMA","SUPREMEIND","SUZLON","SWIGGY","SYNGENE","TATACHEM","TATACOMM","TATACONSUM","TATAELXSI","TATAMOTORS","TATAPOWER","TATASTEEL","TATATECH","TCS","TECHM","TITAN","TORNTPHARM","TORNTPOWER","TRENT","TVSMOTOR","UBL","ULTRACEMCO","UNIONBANK","UNITDSPR","UPL","VBL","VEDL","VOLTAS","WIPRO","YESBANK","ZENTEC","ZYDUSLIFE"]
SYMBOL_MAP = {"PIDILIT":"PIDILITIND","PEL":"PIRAMAL"}
def to_yahoo(s): return SYMBOL_MAP.get(s,s)+".NS"
def safe_dl(t,p,i):
    try:
        df=yf.download(t,period=p,interval=i,progress=False,auto_adjust=True,threads=False)
        if df.empty: return pd.DataFrame()
        if isinstance(df.columns,pd.MultiIndex): df.columns=df.columns.get_level_values(0)
        return df
    except: return pd.DataFrame()
def calc_vwap(df):
    try:
        typ=(df['High']+df['Low']+df['Close'])/3
        return float(((typ*df['Volume']).cumsum()/df['Volume'].cumsum()).iloc[-1])
    except: return 0

# --- NIFTY CHECK ---
def nifty_filter():
    try:
        n=safe_dl("^NSEI","5d","1d")
        ch=(n['Close'].iloc[-1]-n['Close'].iloc[-2])/n['Close'].iloc[-2]*100
        if ch < -1.5: return False, f"NIFTY DOWN {round(ch,2)}% - NO TRADE"
        return True, f"NIFTY {round(ch,2)}% OK"
    except: return True, "NIFTY OK"

# --- NIFTY OPTION ---
def nifty_option():
    try:
        d=safe_dl("^NSEI","15d","1d"); m=safe_dl("^NSEI","5d","15m")
        if d.empty or m.empty: return None
        prev=d.iloc[-2]; pdh=float(prev['High']); pdl=float(prev['Low'])
        t=m[m.index.date==m.index[-1].date()]
        if len(t)<2: t=m
        curr=float(t['Close'].iloc[-1]); vwap=calc_vwap(t)
        # PCR from 【entity-NSE¦canonical_name=NSE】
        pcr=1.0; ce_chg=0; pe_chg=0; atm=round(curr/50)*50; ce_p=0; pe_p=0
        try:
            h={'User-Agent':'Mozilla/5.0'}; s=requests.Session(); s.get("https://www.nseindia.com",headers=h,timeout=5)
            oc=s.get("https://www.nseindia.com/api/option-chain-indices?symbol=NIFTY",headers=h,timeout=10).json()
            ce_oi=sum([x['CE']['openInterest'] for x in oc['records']['data'] if 'CE' in x]); pe_oi=sum([x['PE']['openInterest'] for x in oc['records']['data'] if 'PE' in x])
            pcr=pe_oi/ce_oi if ce_oi>0 else 1.0
            ad=[x for x in oc['records']['data'] if x['strikePrice']==atm][0]
            ce_chg=ad['CE']['changeinOpenInterest']; pe_chg=ad['PE']['changeinOpenInterest']; ce_p=ad['CE']['lastPrice']; pe_p=ad['PE']['lastPrice']
        except: pass
        if curr>pdh and curr>vwap and pcr<0.9 and ce_p>0:
            e=ce_p; sl=round(e*0.68,2); return f"NIFTY {atm} CE - BUY\nENTRY: {e}\nSL: {sl}\nTP1: {round(e*1.4,2)}\nTP2: {round(e*1.84,2)}", f"PCR {round(pcr,2)}"
        if curr<pdl and curr<vwap and pcr>1.1 and pe_p>0:
            e=pe_p; sl=round(e*0.68,2); return f"NIFTY {atm} PE - BUY\nENTRY: {e}\nSL: {sl}\nTP1: {round(e*1.4,2)}\nTP2: {round(e*1.84,2)}", f"PCR {round(pcr,2)}"
        return None
    except: return None



def _find_key(obj, keys):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in keys and isinstance(v, (int, float)):
                return float(v)
            found = _find_key(v, keys)
            if found is not None:
                return found
    elif isinstance(obj, list):
        for item in obj:
            found = _find_key(item, keys)
            if found is not None:
                return found
    return None

def buyer_pressure(sym, t15, today):
    """Real buyer share if NSE returns it, else a labelled candle proxy.

    Real: total buy vs sell quantity and delivery % from NSE trade info.
    Proxy: share of today's 15m volume on up-candles + close near day high.
    Returns (points_out_of_15, label, passes).
    """
    try:
        h = {'User-Agent': 'Mozilla/5.0'}
        sess = requests.Session()
        sess.get("https://www.nseindia.com", headers=h, timeout=5)
        data = sess.get(
            f"https://www.nseindia.com/api/quote-equity?symbol={sym}&section=trade_info",
            headers=h, timeout=5).json()
        buy_q = _find_key(data, {"totalBuyQuantity", "totalBuyQty"})
        sell_q = _find_key(data, {"totalSellQuantity", "totalSellQty"})
        delivery = _find_key(data, {"deliveryToTradedQuantity", "deliveryPercentage"})
        if buy_q and sell_q and (buy_q + sell_q) > 0:
            buy_share = buy_q / (buy_q + sell_q)
            pts = 15 if buy_share >= 0.65 else 10 if buy_share >= 0.58 else 5 if buy_share >= 0.52 else 0
            label = f"real buyers {buy_share*100:.0f}%"
            if delivery:
                label += f", delivery {delivery:.0f}%"
            return pts, label, buy_share >= 0.55
    except Exception:
        pass
    # Candle proxy (labelled as such - not order-book data)
    try:
        up_vol = float(t15.loc[t15['Close'] > t15['Open'], 'Volume'].sum())
        total_vol = float(t15['Volume'].sum())
        up_share = up_vol / total_vol if total_vol else 0
        day_range = float(today['High'] - today['Low'])
        close_loc = (float(today['Close'] - today['Low']) / day_range) if day_range else 0
        pts = 0
        if up_share >= 0.65: pts += 8
        elif up_share >= 0.58: pts += 5
        elif up_share >= 0.52: pts += 2
        if close_loc >= 0.8: pts += 7
        elif close_loc >= 0.65: pts += 4
        elif close_loc >= 0.5: pts += 2
        return pts, f"buyer pressure proxy {up_share*100:.0f}% up-volume, close at {close_loc*100:.0f}% of range", ((up_share >= 0.58 and close_loc >= 0.6) or (up_share >= 0.55 and close_loc >= 0.7))
    except Exception:
        return 0, "buyer data unavailable", False


# --- Free public data: Upstox public candles (no login) ---
import gzip as _gzip
import json as _json_mod
import urllib.parse as _urlparse
_UPSTOX_MAP = None

def _upstox_map():
    global _UPSTOX_MAP
    if _UPSTOX_MAP is not None:
        return _UPSTOX_MAP
    cache = "upstox_nse_instruments.json"
    try:
        import os as _os, time as _time
        if _os.path.exists(cache) and _time.time() - _os.path.getmtime(cache) < 7 * 86400:
            _UPSTOX_MAP = _json_mod.load(open(cache))
            return _UPSTOX_MAP
    except Exception:
        pass
    try:
        r = requests.get(
            "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz",
            timeout=30)
        data = _json_mod.loads(_gzip.decompress(r.content))
        _UPSTOX_MAP = {x["trading_symbol"]: x["instrument_key"] for x in data
                       if x.get("segment") == "NSE_EQ" and x.get("trading_symbol")}
        try:
            _json_mod.dump(_UPSTOX_MAP, open(cache, "w"))
        except Exception:
            pass
    except Exception:
        _UPSTOX_MAP = {}
    return _UPSTOX_MAP

def _candles_df(candles):
    if not candles:
        return pd.DataFrame()
    df = pd.DataFrame(candles, columns=["ts", "Open", "High", "Low", "Close", "Volume", "oi"])
    df["ts"] = pd.to_datetime(df["ts"])
    return df.set_index("ts").sort_index()[["Open", "High", "Low", "Close", "Volume"]].astype(float)

def get_stock_data(sym):
    """(daily_df, 15m_df, source). Upstox public first, Yahoo fallback."""
    key = _upstox_map().get(sym)
    if key:
        try:
            q = _urlparse.quote(key, safe="")
            today = datetime.datetime.now(IST).date()
            h = {"Accept": "application/json"}
            daily = _candles_df(requests.get(
                f"https://api.upstox.com/v2/historical-candle/{q}/day/{today}/"
                f"{today - datetime.timedelta(days=100)}", headers=h, timeout=10
            ).json()["data"]["candles"])
            hist15 = _candles_df(requests.get(
                f"https://api.upstox.com/v3/historical-candle/{q}/minutes/15/"
                f"{today}/{today - datetime.timedelta(days=7)}", headers=h, timeout=10
            ).json()["data"]["candles"])
            intra15 = _candles_df(requests.get(
                f"https://api.upstox.com/v3/historical-candle/intraday/{q}/minutes/15",
                headers=h, timeout=10).json()["data"]["candles"])
            mm = pd.concat([hist15, intra15])
            mm = mm[~mm.index.duplicated(keep="last")].sort_index()
            if not daily.empty and not intra15.empty:
                # Append today's daily bar aggregated from intraday candles.
                if daily.index[-1].date() < intra15.index[-1].date():
                    today_bar = pd.DataFrame([{
                        "Open": float(intra15["Open"].iloc[0]),
                        "High": float(intra15["High"].max()),
                        "Low": float(intra15["Low"].min()),
                        "Close": float(intra15["Close"].iloc[-1]),
                        "Volume": float(intra15["Volume"].sum()),
                    }], index=[intra15.index[-1].normalize()])
                    daily = pd.concat([daily, today_bar])
                if len(daily) >= 25 and len(mm) >= 10:
                    return daily, mm, "Upstox public"
        except Exception:
            pass
    return (safe_dl(to_yahoo(sym), "3mo", "1d"),
            safe_dl(to_yahoo(sym), "5d", "15m"), "Yahoo Finance")

def google_finance_price(sym):
    """Best-effort Google Finance cross-check. No official API exists and
    the page is heavy/unreliable, so this never blocks a scan."""
    try:
        import re as _re
        r = requests.get(f"https://www.google.com/finance/quote/{sym}:NSE",
                         headers={"User-Agent": "Mozilla/5.0"}, timeout=8)
        m = _re.findall(r"₹([\d,]+\.\d+)", r.text)
        return float(m[0].replace(",", "")) if m else None
    except Exception:
        return None

# --- MAIN STOCKS ---
for _a in sys.argv:
    if _a.startswith('--symbols='):
        FO_LIST=[x.strip().upper() for x in _a.split('=',1)[1].split(',') if x.strip()]
    if _a.startswith('--limit='):
        FO_LIST=FO_LIST[:int(_a.split('=',1)[1])]
# Only scan while the Indian market is open (Mon-Fri 09:15-15:30 IST),
# unless --force is passed for testing. Scheduled every 30 minutes.
_now_ist = datetime.datetime.now(IST)
_market_open = _now_ist.weekday() < 5 and datetime.time(9, 15) <= _now_ist.time() <= datetime.time(15, 30)
if not _market_open and not FORCE:
    print(f"Market closed ({_now_ist:%a %H:%M} IST) - no scan. Use --force to test.")
    raise SystemExit(0)
print(f"Scan at {_now_ist:%Y-%m-%d %H:%M} IST")
if not ANYTIME and not (datetime.time(9, 45) <= _now_ist.time() <= datetime.time(11, 30)):
    print("Outside the 09:45-11:30 IST entry window - no new intraday alerts. Use --anytime to test.")
    raise SystemExit(0)
# Dedupe: do not re-alert the same symbol/entry repeatedly every 30 minutes.
import json as _json
_state_file = os.environ.get("ALERT_STATE_FILE", "alerted.json")
try:
    _alerted = _json.load(open(_state_file))
    if _alerted.get("date") != str(_now_ist.date()):
        _alerted = {"date": str(_now_ist.date()), "symbols": {}}
except Exception:
    _alerted = {"date": str(_now_ist.date()), "symbols": {}}
ok,msg=nifty_filter()
print(msg)
if not ok:
    send_telegram(f"NO TRADE TODAY\n{msg}")
else:
    picks=[]
    for sym in FO_LIST:
        try:
            dd,mm,_source=get_stock_data(sym)
            if dd.empty or mm.empty or len(dd)<25: continue
            prev=dd.iloc[-2]; pdh=float(prev['High']); prev_close=float(prev['Close'])
            dd['TR']=np.maximum(dd['High']-dd['Low'],np.maximum(abs(dd['High']-dd['Close'].shift(1)),abs(dd['Low']-dd['Close'].shift(1))))
            atr=float(dd['TR'].rolling(14).mean().iloc[-1])
            today=dd.iloc[-1]; curr=float(today['Close'])
            vols=dd['Volume'].iloc[-21:-1]
            w1=float(vols.iloc[-5:].mean()); w2=float(vols.iloc[-10:-5].mean()); w3=float(vols.iloc[-20:-10].mean())
            avg5=float(dd['Volume'].iloc[-6:-1].mean())
            # Compare intraday volume with the share of an average day
            # expected by this time (9:15-15:30 IST), not a full day.
            _t15_tmp=mm[mm.index.date==dd.index[-1].date()]
            if len(_t15_tmp)>=1 and avg5>0:
                _last=_t15_tmp.index[-1]
                _last=_last.tz_convert(IST) if getattr(_last,'tzinfo',None) else _last
                _elapsed=(_last.hour*60+_last.minute)-(9*60+15)+15
                _frac=min(1.0,max(15/375,_elapsed/375))
                vol_ratio=float(_t15_tmp['Volume'].sum()/(avg5*_frac))
            else:
                vol_ratio=float(today['Volume']/avg5) if avg5>0 else 0
            t15=mm[mm.index.date==dd.index[-1].date()]
            if len(t15)<2:
                ld=sorted(set(mm.index.date))[-1]; t15=mm[mm.index.date==ld]
            vwap=calc_vwap(t15)
            # A+ SCORE
            score=0
            if not (curr>pdh and all(c>pdh for c in t15['Close'].iloc[-2:])): continue
            score+=15
            # Volume pace vs the last 1 week (prior 5 sessions' average):
            # must be running above that weekly average, more is better.
            if vol_ratio>=2.0: score+=15
            elif vol_ratio>=1.5: score+=10
            elif vol_ratio>1.0: score+=5
            else: continue
            if w1>w2*1.05 and w2>w3*1.02: score+=10
            elif w1>w2: score+=5
            # rising weekly volume is a bonus, not a hard reject
            # VWAP rising
            typ=(t15['High']+t15['Low']+t15['Close'])/3; cv=((typ*t15['Volume']).cumsum()/t15['Volume'].cumsum())
            vwap_rising=float(cv.iloc[-1])>float(cv.iloc[-4]) if len(cv)>=4 else False
            if curr>vwap and vwap_rising: score+=10
            elif curr>vwap: score+=5
            else: continue
            # PDH breakout + RETEST: after breaking PDH, price must come
            # back to the level, hold it, and trigger back up. No retest,
            # no alert - this stops chasing the first breakout candle.
            _closes = [float(c) for c in t15['Close']]
            _lows = [float(x) for x in t15['Low']]
            _highs = [float(x) for x in t15['High']]
            _break_idx = next((i for i, c in enumerate(_closes) if c > pdh), None)
            _retest_low = None
            _triggered = False
            if _break_idx is not None:
                for i in range(_break_idx + 1, len(_closes)):
                    # retest bar: low comes back to PDH (within 0.3%) but
                    # does not close back below it
                    if _lows[i] <= pdh * 1.003 and _closes[i] > pdh:
                        _retest_low = _lows[i]
                        # trigger: a later close above the retest bar's high,
                        # or the retest bar itself closes strong above PDH
                        if i == len(_closes) - 1 or any(c > _highs[i] for c in _closes[i + 1:]):
                            _triggered = True
                        break
            if _retest_low is None or not _triggered:
                if VERBOSE: print(f"  {sym}: PDH breakout, waiting for retest")
                continue
            score += 10  # retest held and triggered
            # Real buyers: NSE buy/sell + delivery if available, else proxy.
            _buyer_pts, _buyer_label, _buyer_ok = buyer_pressure(sym, t15, today)
            if not _buyer_ok:
                if VERBOSE: print(f"  {sym}: buyers not in control ({_buyer_label})")
                continue
            score += _buyer_pts
            # OI from NSE futures
            oi_chg=None  # unknown until NSE returns a real value
            try:
                h={'User-Agent':'Mozilla/5.0'}; s=requests.Session(); s.get("https://www.nseindia.com",headers=h,timeout=5)
                r=s.get(f"https://www.nseindia.com/api/quote-derivative?symbol={sym}",headers=h,timeout=5).json()
                fut=[x for x in r.get('stocks',[]) if 'FUT' in x.get('metadata',{}).get('instrumentType','')]
                if fut and fut[0].get('pChangeInOpenInterest') is not None: oi_chg=float(fut[0]['pChangeInOpenInterest'])
            except: pass
            if oi_chg is not None and oi_chg>=5: score+=15
            elif oi_chg is not None and oi_chg>=3: score+=7
            # missing/weak OI scores 0; it no longer rejects or invents data
            # Fundamental A+
            try:
                info=yf.Ticker(to_yahoo(sym)).info; pe=info.get('trailingPE',0); roe=info.get('returnOnEquity',0); de=info.get('debtToEquity',999)
                if roe>0.15 and de<100 and 10<pe<35: score+=5
                elif roe>0.12: score+=2
                news=yf.Ticker(to_yahoo(sym)).news; titles=[n.get('title','') for n in news[:3]] if news else []; nt=" | ".join(titles)
                if any(w in nt.lower() for w in ['fraud','scam','penalty','downgrade','probe','raid','loss','default','ban']): continue
            except: pass  # fundamentals unavailable -> 0 points, not a reject
            # Resistance + Not extended
            h20=float(dd['High'].iloc[-21:-1].max()); room=(h20-curr)/curr*100
            if room>1.5 or curr>=h20: score+=5
            else: score+=1
            break_pct=(curr-pdh)/pdh*100
            if break_pct<=1.5: score+=2
            elif break_pct>3.0: continue  # too extended above PDH, chasing
            # Nifty already checked
            score+=3
            if score<MIN_SCORE:
                if VERBOSE: print(f"  near miss {sym}: {score}/{MAX_SCORE} vol {vol_ratio:.2f}x OI {oi_chg}")
                continue
            # ENTRY / SL / TP
            entry=round(curr,2)
            # Stop below the retest low: if PDH is lost, the breakout failed.
            sl=round(min(_retest_low, pdh) * 0.999, 2)
            if (entry-sl)/entry>0.012: sl=round(entry*0.988,2)
            risk=entry-sl
            if risk<=0: continue
            tp1=round(entry+risk*1.5,2); tp2=round(entry+risk*2.5,2); tp3=round(entry+risk*4,2)
            picks.append({'Stock':sym,'ENTRY':entry,'SL':sl,'TP1':tp1,'TP2':tp2,'TP3':tp3,'Vol':round(vol_ratio,2),'Score':score,'OI':('n/a' if oi_chg is None else f'{oi_chg:.1f}%'),'Buyer':_buyer_label,'VolWeek':round(vol_ratio,2),'Source':_source,'Curr':round(curr,2),'PDH':round(pdh,2)})
        except: continue
    picks=sorted(picks,key=lambda x: x['Vol'],reverse=True)[:2]
    _fresh=[]
    for _p in picks:
        _key=f"{_p['Stock']}@{_p['ENTRY']}"
        if _key in _alerted["symbols"]:
            if VERBOSE: print(f"  already alerted today: {_key}")
            continue
        _alerted["symbols"][_key]=_p["Score"]
        _fresh.append(_p)
    picks=_fresh
    try:
        _json.dump(_alerted, open(_state_file, "w"))
    except Exception:
        pass
    # Nifty option
    nopt=nifty_option()
    if not picks and not nopt:
        send_telegram(f"NO TRADE TODAY - {datetime.datetime.now(IST).date()}\nNo pick scored {MIN_SCORE}/{MAX_SCORE} or more. Don't force trade.")
    else:
        for p in picks:
            _gf = google_finance_price(p['Stock'])
            _gf_line = f"\nGoogle Finance cross-check: ₹{_gf:,.2f}" if _gf else ""
            # Stock
            send_telegram(f"{p['Stock']} - BUY - {'A+' if p['Score']>=88 else 'A'} {p['Score']}/{MAX_SCORE}\nPDH breakout + retest | Volume {p['VolWeek']}x last 1-week avg | {p['Buyer']} | OI {p['OI']}\nENTRY: {p['ENTRY']}\nSL: {p['SL']}\nTP1: {p['TP1']}\nTP2: {p['TP2']}\nTP3: {p['TP3']}{_gf_line}\nData: {p.get('Source','Yahoo Finance')}")
            # Stock Option - ATM CE (since bullish)
            try:
                h={'User-Agent':'Mozilla/5.0'}; s=requests.Session(); s.get("https://www.nseindia.com",headers=h,timeout=5)
                oc=s.get(f"https://www.nseindia.com/api/option-chain-equities?symbol={p['Stock']}",headers=h,timeout=10).json()
                strikes=sorted([x['strikePrice'] for x in oc['records']['data']]); atm=min(strikes,key=lambda x: abs(x-p['Curr']))
                ad=[x for x in oc['records']['data'] if x['strikePrice']==atm][0]; prem=ad['CE']['lastPrice'] if 'CE' in ad else 0
                if prem>0:
                    send_telegram(f"{p['Stock']} {atm} CE - BUY\nENTRY: {prem}\nSL: {round(prem*0.68,2)}\nTP1: {round(prem*1.4,2)}\nTP2: {round(prem*1.84,2)}")
            except: pass
        if nopt:
            send_telegram(f"{nopt[0]}\n{nopt[1]}")
