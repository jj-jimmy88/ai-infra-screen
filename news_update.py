#!/usr/bin/env python3
"""AI Watchlist news radar — refresh news_data.json from Google News RSS.
No third-party deps (stdlib only). Run: python news_update.py
Fetches last-2-day headlines per ticker, keyword-classifies up/down/undecided."""
import json, datetime, re, urllib.request, urllib.parse, xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor

def hit(kw, s):
    # match kw only on alphabetic word boundaries so 'miss' != 'Mississippi'
    return re.search(r'(?<![a-z])'+re.escape(kw.strip())+r'(?![a-z])', s) is not None

TICKERS = [
 ["QQQ","Invesco QQQ ETF"],["DTE","DTE Energy"],["AEP","American Electric Power"],["FE","FirstEnergy"],
 ["VIST","Vista Energy"],["TENB","Tenable"],["OKTA","Okta"],["XE","XE stock"],["CMS","CMS Energy"],
 ["LEU","Centrus Energy"],["UUUU","Energy Fuels"],["DNN","Denison Mines"],["GEV","GE Vernova"],
 ["AMTM","Amentum"],["ANET","Arista Networks"],["URA","Global X Uranium ETF"],["CEG","Constellation Energy"],
 ["UEC","Uranium Energy"],["CCJ","Cameco"],["ENR","Siemens Energy"],["NOC","Northrop Grumman"],
 ["LHX","L3Harris"],["HXL","Hexcel"],["NNDM","Nano Dimension"],["OKLO","Oklo"],["BA","Boeing"],
 ["MSFT","Microsoft"],["NVDA","Nvidia"],["PLTR","Palantir"],["CRML","Critical Metals"],
 ["CRWV","CoreWeave"],["APH","Amphenol"],["RTX","RTX Raytheon"],["VRT","Vertiv"],["PUSA","PetVivo"],
 ["LMT","Lockheed Martin"],["ECHO","EchoStar"],["SMR","NuScale Power"],["FN","Fabrinet"],
 ["LAC","Lithium Americas"],["KLAC","KLA Corp"],["IPGP","IPG Photonics"],["KTOS","Kratos Defense"],
 ["AVGO","Broadcom"],["TSM","Taiwan Semiconductor"],["SOLS","Solstice Advanced Materials"],["TMQ","Trilogy Metals"],
 ["LITE","Lumentum"],["MP","MP Materials"],["ATI","ATI Inc"],["FCX","Freeport-McMoRan"],
 ["AVAV","AeroVironment"],["IBM","IBM stock"],["VIAV","Viavi Solutions"],["ASML","ASML"],
 ["AMAT","Applied Materials"],["PRLB","Proto Labs"],["NSU","North Shore Uranium"],["CIEN","Ciena"],
 ["GLW","Corning"],["NNE","Nano Nuclear Energy"],["AAOI","Applied Optoelectronics"],["COHR","Coherent"],
 ["HPQ","HP Inc"],["LRCX","Lam Research"],["RCAT","Red Cat"],["TSAT","Telesat"],["ONDS","Ondas"],
 ["EOSE","Eos Energy"],["BE","Bloom Energy"],["HPE","Hewlett Packard Enterprise"],["MRVL","Marvell"],
 ["CRDO","Credo Technology"],["WDC","Western Digital"],["GFS","GlobalFoundries"],["IRDM","Iridium"],
 ["CORZ","Core Scientific"],["STM","STMicroelectronics"],["MRCY","Mercury Systems"],["INTC","Intel"],
 ["PANW","Palo Alto Networks"],["IREN","IREN Limited"],["PL","Planet Labs"],["SPIR","Spire Global"],
 ["CRWD","CrowdStrike"],["STX","Seagate"],["OCC","Optical Cable"],["FLY","Firefly Aerospace"],
 ["APLD","Applied Digital"],["IONQ","IonQ"],["RGTI","Rigetti Computing"],["AMD","AMD stock"],
 ["QBTS","D-Wave Quantum"],["SATL","Satellogic"],["QCOM","Qualcomm"],["BKSY","BlackSky"],
 ["POET","POET Technologies"],["SNDK","SanDisk"],["HLIT","Harmonic Inc"],["NBIS","Nebius"],
 ["SIDU","Sidus Space"],["ARM","Arm Holdings"],["BB","BlackBerry"],["SMCI","Super Micro Computer"],
 ["000660","SK Hynix"],["ASTS","AST SpaceMobile"],["LUNR","Intuitive Machines"],["SPCE","Virgin Galactic"],
 ["MU","Micron"],["ALAB","Astera Labs"],["RKLB","Rocket Lab"],["TE","T1 Energy"],
 ["UMAC","Unusual Machines"],["AMPG","AmpliTech"],["RDW","Redwire"],["ANT","ANT stock"],
 ["AMZN","Amazon"],["META","Meta Platforms"],["AAPL","Apple"]
]
UP = ["beat","beats","tops","surge","soar","soars","jump","jumps","rally","rallies","record","upgrade","upgraded","raises","raised","outperform","buy rating","price target","win","wins","awarded","award","contract","approval","approved","breakthrough","partnership","expands","expansion","strong demand","soaring","all-time high","bullish","boost","boosts","deal","order","orders","secures","landmark","milestone","hikes","lifts","rises","gains","higher","rebound","signs"]
DOWN = ["miss","misses","falls","fall","plunge","plunges","drop","drops","slump","downgrade","downgraded","cuts","cut","lawsuit","probe","investigation","recall","warning","warns","weak","disappoint","disappoints","layoff","layoffs","bankruptcy","delay","delays","halt","halts","fraud","short seller","short-seller","bearish","sell rating","slides","slide","tumble","tumbles","sinks","sink","lower","decline","declines","loss","losses","sues","dilution","offering","downbeat","slashes","slash","plummet","plummets"]

def classify(t):
    s=t.lower(); up=sum(hit(k,s) for k in UP); dn=sum(hit(k,s) for k in DOWN)
    return "up" if up>dn else ("down" if dn>up else "neu")

# Discrete, forward-moving events only (deal wins, M&A, leadership, launches, regulatory, guidance).
CATALYST = ["wins","awarded","win contract","wins order","contract","deal","partnership","partner with","partners with","teams up","joint venture","selected to","chosen to","to supply","supply agreement","secures","secured","signs","signed agreement","acquire","acquires","acquisition","merger","merges","buyout","takeover","stake in","unveils","unveil","launches","launched","introduces","debuts","rolls out","to build","breaks ground","new plant","new facility","expands capacity","expansion","approval","approved","fda","certified","clearance","greenlight","raises guidance","cuts guidance","lowers guidance","to report earnings","earnings beat","earnings miss","beats estimates","misses estimates","appoints","appointed","to step down","steps down","resigns","to return","returns as","named ceo","new ceo","names ceo","recall","lawsuit","sues","settlement","investigation","probe","sec charges","antitrust","sanction","tariff","delisting","bankruptcy","chapter 11","raises dividend","special dividend","buyback","stock split","ipo","spinoff","spin-off","stock offering","upgraded to","downgraded to","mou","memorandum","to invest","invests","funding round","raises $","billion deal","million deal","wins deal","secures contract"]
# Recap / opinion / listicle / SEO-mill noise — dropped even if a catalyst word is present.
DENY = ["why ","here's why","heres why","what to know","what you need","reasons to","reasons why","3 reasons","5 reasons","7 reasons","should you buy","is it a buy","is a buy","buy or sell","worth buying","stock to watch","stocks to watch","to watch in","to watch this","best stocks","top stocks","best 3","top 3","etfs to buy","stocks to buy","to buy for","to buy in","to buy right now","to buy now"," movers","gainers","losers","trending","price prediction","price target","stock forecast","prediction for","forecast for 20","motley fool","zacks","kalkine","insider monkey","seeking alpha","simply wall","better buy","good buy"," vs ","explained","what's driving","whats driving","what's moving","here's what","heres what","everything you","this is why","maintain its","appeal among","dividend payers","saying about this","investment firms","is this stock","millionaire","could make you","heating up","utility stocks","nuclear stocks","chip stocks","ai stocks","tech stocks","quantum stocks","uranium stocks","defense stocks","space stocks","stocks tied","stocks to own","hidden gem","cyber week","cyber monday","black friday","% off","coupon","discount","deal:","prime day","were traded","contracts traded","options spot","puts and calls","toy drive","for mac","gift guide","holiday deal",
"pomerantz","rosen law","bragar","glancy","levi &","kahn swick","howard g","law offices","investor alert","shareholder alert","class action","securities fraud","deadline to","investors:","on behalf of","reminds investors","investigation on behalf","can the","could close","spot-on","account experience"]

def is_catalyst(title):
    s=title.lower()
    if any(hit(n,s) for n in DENY): return False
    return any(hit(k,s) for k in CATALYST)

# Relevance: a headline must actually name the company (distinctive word) or the ticker.
GENERIC={"inc","corp","corporation","company","co","group","holdings","holding","ltd","plc",
 "sa","ag","systems","technology","technologies","the","global","etf","stock","energy","power",
 "materials","advanced","international","industries","motors","mines","mining","nuclear","defense",
 "semiconductor","semiconductors","electric","american","united","digital","labs","metals"}
def needles(name):
    ws=[w for w in re.sub(r'[^a-z0-9 ]',' ',name.lower()).split()]
    return set(w for w in ws if len(w)>=4 and w not in GENERIC)
def relevant(title,tk,need):
    tl=title.lower()
    if need and any(hit(n,tl) for n in need): return True
    return re.search(r'(?<![A-Za-z0-9])'+re.escape(tk)+r'(?![A-Za-z0-9])', title) is not None

# Low-quality / SEO / PR-mill sources dropped outright.
SRC_DENY=["kalkine","pluang","quiver","insider monkey","simply wall","opening bell","ad-hoc",
 "omterra","stocktwits","motley fool","zacks","gurufocus","marketbeat","etf daily","defense world",
 "tipranks","barchart","investing.com","24/7 wall","the globe and mail","aol.com"]

def fetch(pair):
    tk,name = pair
    q = urllib.parse.quote(f'"{name}" when:2d')
    url = f"https://news.google.com/rss/search?q={q}&hl=en-US&gl=US&ceid=US:en"
    out=[]
    try:
        req = urllib.request.Request(url, headers={"User-Agent":"Mozilla/5.0 (news-radar)"})
        xml = urllib.request.urlopen(req, timeout=25).read()
        root = ET.fromstring(xml)
        need=needles(name)
        now=datetime.datetime.now(datetime.timezone.utc).timestamp()*1000
        cands=[]
        for it in root.findall(".//item")[:30]:
            title=(it.findtext("title") or "").strip()
            if not title or not is_catalyst(title): continue
            if not relevant(title,tk,need): continue
            se=it.find("{*}source"); src=(se.text if se is not None else "") or ""
            if any(x in src.lower() for x in SRC_DENY): continue
            pub=it.findtext("pubDate") or ""; ts=0
            try: ts=int(datetime.datetime.strptime(pub[:25].strip(),"%a, %d %b %Y %H:%M:%S").timestamp()*1000)
            except: ts=int(now)
            if now-ts > 36*3600*1000: continue   # only recent (<=36h) candidates
            link=(it.findtext("link") or "#").strip()
            cands.append({"tk":tk,"title":title,"link":link,"src":src,"ts":ts,"cls":classify(title)})
        cands.sort(key=lambda d:-d["ts"])          # newest first, so freshest catalysts win
        seen=set()
        for x in cands:
            if len(out)>=2: break
            key=x["title"].lower().split(" - ")[0][:45]
            if key in seen: continue
            seen.add(key); out.append(x)
    except Exception:
        return (tk,None)
    return (tk,out)

RETAIN_MS = 24*3600*1000   # keep each item until its pubDate is >24h old
PER_TICKER_CAP = 4         # across the retained window

# yfinance symbol overrides for non-US-listed names (default symbol = ticker)
SYMMAP = {"000660":"000660.KS", "ENR":"ENR.DE", "NSU":"NSU.V"}

def session_label():
    n=datetime.datetime.now(datetime.timezone.utc); mins=n.hour*60+n.minute
    if n.weekday()>=5: return "closed (weekend)"
    if 14*60+30 <= mins < 21*60: return "live (US market open)"
    if 9*60 <= mins < 14*60+30: return "pre-market"
    if mins >= 21*60 or mins < 60: return "after-hours"
    return "closed"

def enrich_prices(items):
    try:
        import yfinance as yf
    except Exception:
        return
    syms=sorted({SYMMAP.get(x["tk"],x["tk"]) for x in items})
    if not syms: return
    try:
        daily=yf.download(syms, period="7d", interval="1d", group_by="ticker",
                          threads=True, progress=False, auto_adjust=False)
        intr=yf.download(syms, period="1d", interval="1m", prepost=True, group_by="ticker",
                         threads=True, progress=False, auto_adjust=False)
    except Exception:
        return
    def ser(df,sym,field):
        try:    return df[sym][field].dropna()
        except Exception:
            try: return df[field].dropna()
            except Exception: return None
    closes={}; nows={}
    for s in syms:
        cs=ser(daily,s,"Close")
        if cs is not None and len(cs):
            closes[s]=[(idx, float(v)) for idx,v in cs.items()]
        ci=ser(intr,s,"Close")
        if ci is not None and len(ci): nows[s]=float(ci.iloc[-1])
    for x in items:
        s=SYMMAP.get(x["tk"],x["tk"]); cl=closes.get(s); nw=nows.get(s)
        base=None
        if cl:
            nts=x["ts"]/1000
            cand=[v for d,v in cl if datetime.datetime(d.year,d.month,d.day,21,0,tzinfo=datetime.timezone.utc).timestamp() <= nts]
            base = cand[-1] if cand else cl[0][1]
        if base and nw:
            x["base"]=round(base,2); x["now"]=round(nw,2); x["pct"]=round((nw-base)/base*100,2)

def main():
    fresh=[]; fails=[]
    with ThreadPoolExecutor(max_workers=12) as ex:
        for tk,res in ex.map(fetch,TICKERS):
            if res is None: fails.append(tk)
            else: fresh.extend(res)
    now=datetime.datetime.now(datetime.timezone.utc).timestamp()*1000
    # carry forward the previous run's items so nothing is lost before it is 24h old
    prev=[]
    try:
        with open("news_data.json") as f: prev=json.load(f).get("items",[])
    except Exception: pass
    def key(x): return (x["tk"], x["title"].lower().split(" - ")[0][:50])
    merged={}
    for x in prev+fresh:            # prev first; keep earliest pubDate on dupes
        k=key(x)
        if k in merged:
            if x.get("ts",0) and x["ts"]<merged[k]["ts"]: merged[k]["ts"]=x["ts"]
        else:
            merged[k]=dict(x)
    items=[x for x in merged.values() if now-x.get("ts",0) <= RETAIN_MS]
    items.sort(key=lambda x:-x.get("ts",0))
    cap={}; kept=[]
    for x in items:
        c=cap.get(x["tk"],0)
        if c>=PER_TICKER_CAP: continue
        cap[x["tk"]]=c+1; kept.append(x)
    items=kept
    enrich_prices(items)
    gen = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=4)))
    payload = {"generated": gen.strftime("%a %d %b %Y, %H:%M")+" GST",
               "generated_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
               "session": session_label(),
               "fails": fails, "count": len(items), "items": items}
    with open("news_data.json","w") as f: json.dump(payload,f,separators=(",",":"))
    priced=sum(1 for x in items if "pct" in x)
    print(f"OK {len(fresh)} fresh, {len(items)} retained, {priced} priced, {len(fails)} fails")

if __name__=="__main__": main()
