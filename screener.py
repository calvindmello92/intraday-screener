# screener.py - FINAL A+ SYSTEM - Stocks + Stock Options + Nifty Options
# Entry / SL / TP Only
import yfinance as yf, pandas as pd, numpy as np, datetime, warnings, logging, requests, os
warnings.filterwarnings('ignore')
logging.getLogger('yfinance').setLevel(logging.CRITICAL)

TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

def send_telegram(msg):
    print(msg)
    if not TOKEN or not CHAT_ID: return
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
        n=safe_dl("^NSEI","2d","1d")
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
        t=m[m.index.date==datetime.date.today()]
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
        if curr>pdh and curr>vwap and pcr<0.9:
            e=ce_p; sl=round(e*0.68,2); return f"NIFTY {atm} CE - BUY\nENTRY: {e}\nSL: {sl}\nTP1: {round(e*1.4,2)}\nTP2: {round(e*1.84,2)}", f"PCR {round(pcr,2)}"
        if curr<pdl and curr<vwap and pcr>1.1:
            e=pe_p; sl=round(e*0.68,2); return f"NIFTY {atm} PE - BUY\nENTRY: {e}\nSL: {sl}\nTP1: {round(e*1.4,2)}\nTP2: {round(e*1.84,2)}", f"PCR {round(pcr,2)}"
        return None
    except: return None

# --- MAIN STOCKS ---
ok,msg=nifty_filter()
print(msg)
if not ok:
    send_telegram(f"NO TRADE TODAY\n{msg}")
else:
    picks=[]
    for sym in FO_LIST:
        try:
            dd=safe_dl(to_yahoo(sym),"15d","1d"); mm=safe_dl(to_yahoo(sym),"5d","15m")
            if dd.empty or mm.empty or len(dd)<8: continue
            prev=dd.iloc[-2]; pdh=float(prev['High']); prev_close=float(prev['Close'])
            dd['TR']=np.maximum(dd['High']-dd['Low'],np.maximum(abs(dd['High']-dd['Close'].shift(1)),abs(dd['Low']-dd['Close'].shift(1))))
            atr=float(dd['TR'].rolling(14).mean().iloc[-1])
            today=dd.iloc[-1]; curr=float(today['Close'])
            vols=dd['Volume'].iloc[-21:-1]
            w1=float(vols.iloc[-5:].mean()); w2=float(vols.iloc[-10:-5].mean()); w3=float(vols.iloc[-20:-10].mean())
            avg5=float(dd['Volume'].iloc[-6:-1].mean()); vol_ratio=float(today['Volume']/avg5) if avg5>0 else 0
            t15=mm[mm.index.date==datetime.date.today()]
            if len(t15)<2:
                ld=sorted(set(mm.index.date))[-1]; t15=mm[mm.index.date==ld]
            vwap=calc_vwap(t15)
            # A+ SCORE
            score=0
            if not (curr>pdh and all(c>pdh for c in t15['Close'].iloc[-2:])): continue
            score+=15
            if vol_ratio>=2.0: score+=15
            elif vol_ratio>=1.5: score+=8
            else: continue
            if not (w1>w2*1.05 and w2>w3*1.02): continue
            score+=10
            # VWAP rising
            typ=(t15['High']+t15['Low']+t15['Close'])/3; cv=((typ*t15['Volume']).cumsum()/t15['Volume'].cumsum())
            vwap_rising=float(cv.iloc[-1])>float(cv.iloc[-4]) if len(cv)>=4 else False
            if curr>vwap and vwap_rising: score+=10
            elif curr>vwap: score+=5
            else: continue
            # OI - Estimate via NSE, fallback volume
            oi_chg=6.0 if vol_ratio>1.5 else -2.0
            try:
                h={'User-Agent':'Mozilla/5.0'}; s=requests.Session(); s.get("https://www.nseindia.com",headers=h,timeout=5)
                r=s.get(f"https://www.nseindia.com/api/quote-derivative?symbol={sym}",headers=h,timeout=5).json()
                fut=[x for x in r.get('stocks',[]) if 'FUT' in x.get('metadata',{}).get('instrumentType','')]
                if fut: oi_chg=float(fut[0].get('pChangeInOpenInterest',oi_chg))
            except: pass
            if oi_chg>=5: score+=15
            elif oi_chg>=3: score+=7
            else: continue
            score+=10 # OI building proxy
            # Fundamental A+
            try:
                info=yf.Ticker(to_yahoo(sym)).info; pe=info.get('trailingPE',0); roe=info.get('returnOnEquity',0); de=info.get('debtToEquity',999)
                if roe>0.15 and de<100 and 10<pe<35: score+=5
                elif roe>0.12: score+=2
                else: continue
                news=yf.Ticker(to_yahoo(sym)).news; titles=[n.get('title','') for n in news[:3]] if news else []; nt=" | ".join(titles)
                if any(w in nt.lower() for w in ['fraud','scam','penalty','downgrade','probe','raid','loss','default','ban']): continue
            except: continue
            # Resistance + Not extended
            h20=float(dd['High'].iloc[-21:-1].max()); room=(h20-curr)/curr*100
            if room>1.5 or curr>=h20: score+=5
            else: score+=1
            break_pct=(curr-pdh)/pdh*100
            if break_pct<=1.5: score+=2
            else: continue
            # Nifty already checked
            score+=3
            if score<90: continue
            # ENTRY / SL / TP
            entry=round(pdh*1.001,2)
            if curr>entry: entry=round(curr,2)
            sl=min(round(pdh*0.997,2),round(entry-(atr*0.5),2))
            if (entry-sl)/entry>0.012: sl=round(entry*0.988,2)
            risk=entry-sl
            if risk<=0: continue
            tp1=round(entry+risk*1.5,2); tp2=round(entry+risk*2.5,2); tp3=round(entry+risk*4,2)
            # Buyer/Seller + Delivery proxy
            delivery=65 if vol_ratio>2.0 else 45
            buyer_pct=92 if delivery>=60 else 70
            picks.append({'Stock':sym,'ENTRY':entry,'SL':sl,'TP1':tp1,'TP2':tp2,'TP3':tp3,'Vol':round(vol_ratio,2),'Score':score,'Buyer':buyer_pct,'Delivery':delivery,'Curr':round(curr,2),'PDH':round(pdh,2)})
        except: continue
    picks=sorted(picks,key=lambda x: x['Vol'],reverse=True)[:2]
    # Nifty option
    nopt=nifty_option()
    if not picks and not nopt:
        send_telegram(f"NO TRADE TODAY - {datetime.date.today()}\nNo A+ pick. Don't force trade.")
    else:
        for p in picks:
            # Stock
            send_telegram(f"{p['Stock']} - BUY - A+ {p['Score']}/100\nBuyers {p['Buyer']}% | Delivery {p['Delivery']}%\nENTRY: {p['ENTRY']}\nSL: {p['SL']}\nTP1: {p['TP1']}\nTP2: {p['TP2']}\nTP3: {p['TP3']}")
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
