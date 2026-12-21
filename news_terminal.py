"""
DALAL WIRE (placeholder name - change APP_NAME below)
Live news, exchange filings and geopolitical alerts in a white, Bloomberg-style terminal.

Markets:  India is live. Other countries plug in through the MARKETS dict (see the
          "HOW TO ADD A COUNTRY" note next to it).
Streams:  stocks (exchange filings + market news) and GEO (world events that can move
          the market: oil, war, tariffs, central banks, border tension, shipping...).

Open http://localhost:5001   -- This tool only ALERTS. It never places trades.
"""
import os
import re
import json
import time
import threading
import hashlib
import calendar
import datetime as dt
from collections import deque
from urllib.parse import quote_plus

import requests
import feedparser
from flask import Flask, Response, jsonify, request

# ---------------------------------------------------------------- settings
APP_NAME = "DALAL WIRE"      # <- placeholder name, change anytime
MAX_ITEMS = 600
GEO_MAX_AGE_H = 48           # ignore geo stories older than this
WATCHLIST = []               # stock-news only, e.g. ["Tata", "Reliance", "HAL"]; empty = all

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
BSE_HEADERS = {
    "User-Agent": UA,
    "Referer": "https://www.bseindia.com/",
    "Origin": "https://www.bseindia.com",
    "Accept": "application/json, text/plain, */*",
}
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))


def gnews(query, region="IN", lang="en"):
    """Google News RSS search feed (free, no key)."""
    return (f"https://news.google.com/rss/search?q={quote_plus(query)}"
            f"&hl={lang}-{region}&gl={region}&ceid={region}:{lang}")


# ----------------------------------------------------------------- markets
# HOW TO ADD A COUNTRY
#   1. Copy the "IN" block, give it a new code ("US", "JP", ...).
#   2. Set enabled=True, tz/tzname, and list its sources:
#        type "rss"  -> {"name", "kind": "stock"|"geo", "url", "every"}
#        type "xxx"  -> write a fetch_xxx(src, market) and register it in FETCHERS
#   3. "impact" tells the UI which local sectors a geo tag affects, and
#      "home" is a regex of local terms that boosts a geo story's score.
# The UI market selector, filters and clock pick the new market up automatically.
MARKETS = {
    "IN": {
        "name": "India", "enabled": True, "tz": "Asia/Kolkata", "tzname": "IST",
        "home": re.compile(r"\b(india|indian|rupee|sensex|nifty|rbi|delhi|modi|mumbai|bse|nse|sebi)\b", re.I),
        "impact": {
            "OIL & ENERGY": "OMCs (BPCL, IOC, HPCL), aviation, paints, tyres, ONGC / Oil India",
            "WAR & CONFLICT": "Defence (HAL, BEL, BDL), oil & gas, gold, broad risk-off",
            "TRADE & TARIFFS": "Exporters: textiles, pharma, IT, auto parts, gems, seafood",
            "CENTRAL BANKS": "Banks, NBFCs, realty, IT, FII flows, rupee",
            "CURRENCY & FLOWS": "FII-heavy large caps, IT exporters, importers",
            "SANCTIONS": "OMCs, Reliance, shipping, fertilisers",
            "BORDER & NEIGHBOURS": "Defence, PSU banks, aviation, broad sentiment",
            "SHIPPING & SUPPLY": "Exporters, shipping, chemicals, auto, electronics",
            "GLOBAL MARKETS": "Nifty / Sensex, IT, FII flows",
        },
        "sources": [
            # ---- stocks: exchange filings + market news
            {"name": "BSE", "type": "bse", "kind": "stock", "every": 8},
            {"name": "Economic Times", "type": "rss", "kind": "stock", "every": 30,
             "url": "https://economictimes.indiatimes.com/markets/stocks/news/rssfeeds/2146842.cms"},
            {"name": "Moneycontrol", "type": "rss", "kind": "stock", "every": 30,
             "url": "https://www.moneycontrol.com/rss/latestnews.xml"},
            {"name": "Business Standard", "type": "rss", "kind": "stock", "every": 30,
             "url": "https://www.business-standard.com/rss/markets-106.rss"},
            {"name": "Livemint", "type": "rss", "kind": "stock", "every": 30,
             "url": "https://www.livemint.com/rss/markets"},
            # ---- geopolitics / macro that can move Indian markets
            {"name": "BBC World", "type": "rss", "kind": "geo", "every": 60,
             "url": "http://feeds.bbci.co.uk/news/world/rss.xml"},
            {"name": "BBC Business", "type": "rss", "kind": "geo", "every": 60,
             "url": "http://feeds.bbci.co.uk/news/business/rss.xml"},
            {"name": "Al Jazeera", "type": "rss", "kind": "geo", "every": 60,
             "url": "https://www.aljazeera.com/xml/rss/all.xml"},
            {"name": "ET Economy", "type": "rss", "kind": "geo", "every": 60,
             "url": "https://economictimes.indiatimes.com/news/economy/rssfeeds/1373380680.cms"},
            {"name": "GN Oil & OPEC", "type": "rss", "kind": "geo", "every": 300, "strip_pub": True,
             "url": gnews("crude oil OR Brent OR OPEC when:1d")},
            {"name": "GN Middle East", "type": "rss", "kind": "geo", "every": 300, "strip_pub": True,
             "url": gnews("Israel OR Iran OR Gaza OR Houthi OR Hormuz when:1d")},
            {"name": "GN Russia-Ukraine", "type": "rss", "kind": "geo", "every": 300, "strip_pub": True,
             "url": gnews("Russia Ukraine OR sanctions OR NATO when:1d")},
            {"name": "GN India Border", "type": "rss", "kind": "geo", "every": 300, "strip_pub": True,
             "url": gnews("India China OR Pakistan border OR LAC OR LoC when:2d")},
            {"name": "GN Tariffs", "type": "rss", "kind": "geo", "every": 300, "strip_pub": True,
             "url": gnews("tariff OR trade deal India US OR China when:2d")},
            {"name": "GN Fed & RBI", "type": "rss", "kind": "geo", "every": 300, "strip_pub": True,
             "url": gnews("Federal Reserve OR RBI rate decision when:2d")},
            {"name": "GN Rupee & FII", "type": "rss", "kind": "geo", "every": 300, "strip_pub": True,
             "url": gnews("rupee OR FII OR dollar index when:1d")},
        ],
    },
    # Placeholders: shown greyed-out in the selector until enabled and given sources.
    "US": {"name": "United States", "enabled": False, "tz": "America/New_York", "tzname": "ET",
           "home": re.compile(r"$^"), "impact": {}, "sources": []},
    "UK": {"name": "United Kingdom", "enabled": False, "tz": "Europe/London", "tzname": "UK",
           "home": re.compile(r"$^"), "impact": {}, "sources": []},
    "JP": {"name": "Japan", "enabled": False, "tz": "Asia/Tokyo", "tzname": "JST",
           "home": re.compile(r"$^"), "impact": {}, "sources": []},
}

# ------------------------------------------------------- stock classifier
# (label, sentiment, weight 1-10, [regex patterns])
RULES = [
    ("ORDER WIN", "bull", 9, [
        r"\b(bags?|bagged|wins?|won|secures?|secured|receives?|received|lands?|clinch\w*)\b.{0,60}\b(orders?|contracts?|projects?|tenders?)\b",
        r"\b(orders?|contracts?)\b.{0,40}\b(worth|valued|of rs|of ₹|crore|cr\b)",
        r"letter of (award|intent|acceptance)", r"\bLoA\b", r"\bLoI\b", r"work order",
        r"order book", r"empanel",
    ]),
    ("BROKERAGE TARGET", "bull", 8, [
        r"target price", r"price target", r"\btarget (of|at|to)\b.{0,10}(rs|₹)?\s?\d",
        r"initiates? coverage", r"\bupgrades?\b", r"\b(buy|outperform|overweight|accumulate) rating\b",
        r"\b(jefferies|goldman|morgan stanley|ubs|citi|nomura|jpmorgan|kotak|motilal|icici securities|hdfc securities|axis securities|cl?sa|macquarie|bernstein|elara|nuvama)\b.{0,50}\b(buy|target|upgrade|bullish)",
    ]),
    ("EXPANSION", "bull", 7, [
        r"\bcapex\b", r"capital expenditure", r"\bexpan(d|ds|sion|ding)\b",
        r"new (plant|facility|factory|unit|line)", r"capacity (addition|expansion|increase)",
        r"commission(s|ed|ing)?\b.{0,30}\b(plant|unit|facility)", r"greenfield|brownfield",
        r"\binvest(s|ing)?\b.{0,40}\b(crore|cr\b|billion|mn|million)",
    ]),
    ("M&A / STAKE", "neutral", 8, [
        r"\bacqui(re|res|red|sition|ring)\b", r"\bmerger\b|\bmerge(s|d)?\b|demerger",
        r"\bstake (sale|buy|purchase)\b|\bbuys? .{0,15}stake\b|\bsells? .{0,15}stake\b",
        r"open offer", r"block deal|bulk deal", r"promoter.{0,25}(buy|sell|pledge|stake)",
        r"\bpreferential (issue|allotment)\b|\bQIP\b|\brights issue\b",
    ]),
    ("RESULTS", "neutral", 6, [
        r"\bq[1-4]\s?(fy)?\d{0,4}\b.{0,30}(results?|profit|net profit|earnings|revenue)",
        r"\b(net profit|pat|ebitda|revenue)\b.{0,30}\b(rises?|jumps?|surges?|falls?|declines?|up|down|grows?)\b",
        r"financial results", r"\bdividend\b|\bbonus (issue|shares)\b|\bstock split\b|\bbuyback\b",
    ]),
    ("POSITIVE", "bull", 5, [
        r"\bapproval\b|\bapproved\b|usfda|\bnod\b", r"\brecord (high|profit|revenue|sales)\b",
        r"\bpartnership\b|\btie-?up\b|\bMoU\b|\bjoint venture\b|\bcollaborat\w+",
        r"\bupgrade[sd]? (to )?(buy|outperform)\b", r"\bcredit rating (upgrade|upgraded)\b",
    ]),
    ("NEGATIVE", "bear", 9, [
        r"\bdowngrades?\b|\bdowngraded\b", r"\bsell rating\b|\bunderperform\b|\bunderweight\b",
        r"\b(sebi|ed|cbi|income tax|gst)\b.{0,40}\b(order|notice|raid|probe|penalty|fine|search|summons|show[- ]cause)\b",
        r"\bfraud\b|\bscam\b|\bdefault(s|ed)?\b|\binsolvency\b|\bnclt\b|bankruptcy",
        r"\b(resigns?|resignation)\b.{0,30}\b(ceo|cfo|md|chairman|auditor|director)\b",
        r"\bauditor.{0,20}resign", r"\bprofit warning\b|\bguidance cut\b|\bloss widens\b",
        r"\bpenalty\b|\bfined\b|\bban(ned)?\b|\bplant (shut|closure|fire)\b|\brecall\b",
    ]),
]
_STOCK = [(l, s, w, re.compile("|".join(f"(?:{p})" for p in ps), re.I)) for l, s, w, ps in RULES]

BSE_NOISE = re.compile(
    r"trading window|newspaper publication|certificate under reg|"
    r"compliance certificate|loss of share certificate|shareholding pattern|"
    r"analyst\s*/\s*investor meet|intimation of (board meeting|record date)",
    re.I,
)


def classify(text):
    """Stock news -> (tags, sentiment, score)."""
    tags, best_w, sentiments = [], 0, []
    for label, sent, weight, rx in _STOCK:
        if rx.search(text):
            tags.append(label)
            sentiments.append(sent)
            if weight > best_w:
                best_w = weight
    if not tags:
        return [], "neutral", 0
    if "NEGATIVE" in tags:
        sentiment = "bear"
    elif "bull" in sentiments:
        sentiment = "bull"
    else:
        sentiment = "neutral"
    return tags, sentiment, min(10, best_w + len(tags) - 1)


# -------------------------------------------------------- geo classifier
# (label, weight, [patterns]).  Sentiment is from the home market's point of view:
# "bear" = escalation / risk (oil spike, war, tariffs), "bull" = relief (ceasefire, deal, oil falls).
GEO_RULES = [
    ("OIL & ENERGY", 8, [
        r"\b(crude|brent|wti|opec\+?|oil prices?|natural gas|lng)\b",
        r"\boil\b.{0,25}\b(jumps?|surges?|spikes?|soars?|falls?|drops?|slides?|plunges?|rallies|cuts?|output|supply)\b",
        r"energy (crisis|security|prices?)",
    ]),
    ("WAR & CONFLICT", 9, [
        r"\b(war|missiles?|air ?strikes?|invasion|invade[sd]?|ceasefire|truce|hostilities|drone attacks?|shelling|troops)\b",
        r"\bmilitary (strike|action|offensive|escalation)\b",
        r"\b(ukraine|gaza|hamas|hezbollah|houthis?|taiwan strait|north korea)\b",
        r"\b(israel|iran)\b.{0,40}\b(attack|strike|retaliat\w+|tension\w*|nuclear)\b",
    ]),
    ("TRADE & TARIFFS", 8, [
        r"\btariffs?\b", r"\btrade (deal|war|talks|pact|agreement|curbs?|barriers?)\b",
        r"\b(export|import) (curbs?|bans?|controls?|dut(y|ies)|restrictions?)\b",
        r"\b(wto|fta|anti-?dumping|reciprocal)\b|\bsection 232\b",
    ]),
    ("CENTRAL BANKS", 8, [
        r"\b(federal reserve|fomc|powell|ecb|boj|bank of japan|bank of england)\b",
        r"\bthe fed\b|\bfed (rate|cut|hike|holds?|minutes|chair)\b",
        r"\brate (cuts?|hikes?|decision|pause)\b",
        r"\b(rbi|repo rate|monetary policy committee)\b",
    ]),
    ("CURRENCY & FLOWS", 7, [
        r"\brupee\b", r"\bdollar index\b|\bdxy\b",
        r"\b(fii|fpi)s?\b|foreign (portfolio|institutional) (investors?|flows?|outflows?|inflows?)",
        r"\b(forex|foreign exchange) reserves\b",
        r"\b(10-?year|treasury) yields?\b|\bbond yields?\b",
    ]),
    ("SANCTIONS", 7, [
        r"\bsanctions?\b|\bembargo\b|\bprice cap\b|\brussian oil\b",
    ]),
    ("BORDER & NEIGHBOURS", 9, [
        r"\b(lac|line of actual control|line of control|loc)\b",
        r"\bborder (clash\w*|tensions?|standoff|firing|dispute)\b",
        r"\bindia\b.{0,40}\b(china|pakistan)\b.{0,40}\b(tensions?|clash\w*|talks|standoff|attack|ties|relations)\b",
        r"\b(terror(ist)? attack|kashmir|pahalgam)\b",
    ]),
    ("SHIPPING & SUPPLY", 7, [
        r"\b(red sea|suez|strait of hormuz|hormuz|bab el-?mandeb|malacca)\b",
        r"\b(shipping|freight|container) (rates?|disruptions?|costs?|crisis)\b",
        r"\bport (strike|closure|congestion)s?\b",
        r"\b(rare earths?|chip shortage|semiconductor (curbs?|export controls?))\b",
    ]),
    ("GLOBAL MARKETS", 5, [
        r"\b(wall street|nasdaq|dow jones|s&p 500|gift nifty)\b",
        r"\b(global|market) (selloff|sell-off|rout|crash|rally)\b", r"\brecession\b",
        r"\b(us|u\.s\.) (jobs|payrolls|inflation|cpi|gdp)\b",
        r"\bchina\b.{0,20}\b(stimulus|gdp|slowdown|property crisis)\b",
    ]),
]
_GEO = [(l, w, re.compile("|".join(f"(?:{p})" for p in ps), re.I)) for l, w, ps in GEO_RULES]
GEO_BEAR = re.compile(
    r"\b(attack\w*|strikes?|invad\w+|invasion|escalat\w+|war|missiles?|drones?|shelling|blockade|"
    r"sanctions?|tariffs?|retaliat\w+|crisis|clash\w*|tensions?|embargo|default|shutdown|collapse|"
    r"recession|selloff|sell-off|rout|crash\w*|rate hike|hikes?)\b"
    r"|\boil\b.{0,20}\b(jumps?|surges?|spikes?|soars?)\b", re.I)
GEO_BULL = re.compile(
    r"\b(ceasefire|truce|de-?escalat\w+|trade deal|peace (deal|talks)|deal reached|agreement signed|"
    r"rate cuts?|eases|easing|reopen\w*|stimulus)\b"
    r"|\blifts? (sanctions|ban|tariffs?)\b|\boil\b.{0,20}\b(falls?|drops?|slides?|plunges?|eases)\b", re.I)


def classify_geo(text, market):
    """Geo / macro news -> (tags, sentiment, score, impact) or None if not market-relevant."""
    cfg = MARKETS[market]
    tags, best = [], 0
    for label, w, rx in _GEO:
        if rx.search(text):
            tags.append(label)
            if w > best:
                best = w
    if not tags:
        return None
    bear, bull = GEO_BEAR.search(text), GEO_BULL.search(text)
    sentiment = "bear" if bear and not bull else "bull" if bull and not bear else "neutral"
    boost = 1 if cfg["home"].search(text) else 0
    score = min(10, best + len(tags) - 1 + boost)
    impact = "; ".join(cfg["impact"][t] for t in tags[:2] if t in cfg["impact"])
    return tags, sentiment, score, impact


# ------------------------------------------------------------------ store
ITEMS = {}
SEEN = set()                    # normalised-title keys (same story from many feeds = one row)
RECENT = deque(maxlen=1000)
STATUS = {}
COND = threading.Condition()
SEQ = [0]
VER = [0]
WL = [w.lower() for w in WATCHLIST]
_NORM = re.compile(r"[^a-z0-9]+")


def _bump():
    VER[0] += 1
    COND.notify_all()


def _set_status(src, ok, msg=""):
    with COND:
        STATUS[src] = {"ok": ok, "msg": msg, "time": dt.datetime.now(IST).strftime("%H:%M:%S")}
        _bump()


def add_item(source, market, kind, company, title, detail, link, ts, primary=False):
    uid = hashlib.md5(f"{source}|{title}|{link}".encode()).hexdigest()[:16]
    if uid in ITEMS:
        return
    nkey = f"{market}|{kind}|{company}|{_NORM.sub('', title.lower())[:70]}"
    if nkey in SEEN:
        return
    text = f"{company} {title} {detail}"
    impact = ""
    if kind == "geo":
        if time.time() - ts > GEO_MAX_AGE_H * 3600:
            return
        res = classify_geo(text, market)
        if not res:
            return
        tags, sentiment, score, impact = res
    else:
        if source == "BSE" and BSE_NOISE.search(f"{title} {detail}"):
            return
        if WL and not any(w in text.lower() for w in WL):
            return
        tags, sentiment, score = classify(text)
        if primary and score:
            score = min(10, score + 1)
    with COND:
        if uid in ITEMS or nkey in SEEN:
            return
        SEEN.add(nkey)
        SEQ[0] += 1
        item = {
            "id": uid, "seq": SEQ[0], "ts": ts, "market": market, "kind": kind,
            "source": source, "company": company, "title": title, "detail": detail[:300],
            "link": link, "tags": tags, "sentiment": sentiment, "score": score, "impact": impact,
        }
        ITEMS[uid] = item
        RECENT.append(item)
        if len(ITEMS) > MAX_ITEMS + 100:
            for k in sorted(ITEMS, key=lambda k: ITEMS[k]["ts"])[: len(ITEMS) - MAX_ITEMS]:
                del ITEMS[k]
        if len(SEEN) > 8000:
            SEEN.clear()
        _bump()


# ---------------------------------------------------------------- sources
SESSION = requests.Session()
_ETAGS = {}


def fetch_bse(src, market):
    today = dt.datetime.now(IST).strftime("%Y%m%d")      # IST date even on a UTC server
    url = ("https://api.bseindia.com/BseIndiaAPI/api/AnnGetData/w"
           f"?strCat=-1&strPrevDate={today}&strScrip=&strSearch=P&strToDate={today}&strType=C")
    r = SESSION.get(url, headers=BSE_HEADERS, timeout=10)
    r.raise_for_status()
    rows = r.json().get("Table") or []
    for row in rows:
        company = (row.get("SLONGNAME") or "").strip()
        subject = (row.get("NEWSSUB") or "").strip()
        head = (row.get("HEADLINE") or "").strip()
        att = row.get("ATTACHMENTNAME")
        link = (f"https://www.bseindia.com/xml-data/corpfiling/AttachLive/{att}"
                if att else "https://www.bseindia.com/corporates/ann.html")
        try:
            ts = dt.datetime.fromisoformat((row.get("NEWS_DT") or "").replace("T", " ")).replace(tzinfo=IST).timestamp()
        except Exception:
            ts = time.time()
        add_item("BSE", market, "stock", company, subject or head, head, link, ts, primary=True)
    _set_status("BSE", True, f"{len(rows)} filings")


def fetch_rss(src, market):
    name = src["name"]
    h = {"User-Agent": UA}
    c = _ETAGS.get(name, {})
    if c.get("etag"):
        h["If-None-Match"] = c["etag"]
    if c.get("mod"):
        h["If-Modified-Since"] = c["mod"]
    r = SESSION.get(src["url"], headers=h, timeout=10)
    if r.status_code == 304:
        _set_status(name, True, "no change")
        return
    r.raise_for_status()
    _ETAGS[name] = {"etag": r.headers.get("ETag"), "mod": r.headers.get("Last-Modified")}
    feed = feedparser.parse(r.content)
    if not feed.entries:
        raise RuntimeError("no entries returned")
    for e in feed.entries:
        # published_parsed is UTC -> timegm (mktime would shift it by the local timezone)
        ts = calendar.timegm(e.published_parsed) if getattr(e, "published_parsed", None) else time.time()
        title = e.get("title", "")
        if src.get("strip_pub") and " - " in title:
            title = title.rsplit(" - ", 1)[0]               # drop Google News "- Publisher"
            summary = ""
        else:
            summary = re.sub(r"<[^>]+>", " ", e.get("summary", ""))
        add_item(name, market, src["kind"], "", title, summary, e.get("link", ""), ts)
    _set_status(name, True, f"{len(feed.entries)} stories")


FETCHERS = {"bse": fetch_bse, "rss": fetch_rss}


def poll_loop(src, market, delay):
    time.sleep(delay)                                       # stagger start-up
    fn = FETCHERS[src["type"]]
    fails = 0
    while True:
        t0 = time.time()
        try:
            fn(src, market)
            fails = 0
        except Exception as ex:
            fails += 1
            _set_status(src["name"], False, str(ex)[:120])
            print(f"[poll] {src['name']} failed ({fails}x): {str(ex)[:100]}", flush=True)
        wait = src["every"]
        if fails:                                           # back off: 2x, 4x, 8x ... capped at 15 min
            wait = min(900, src["every"] * (2 ** min(fails, 6)))
        time.sleep(max(1, wait - (time.time() - t0)))


def start_pollers():
    n = 0
    for code, cfg in MARKETS.items():
        if not cfg["enabled"]:
            continue
        for src in cfg["sources"]:
            threading.Thread(target=poll_loop, args=(src, code, n * 0.4), daemon=True).start()
            n += 1
    print(f"[poll] started {n} pollers", flush=True)


# -------------------------------------------------------------------- web
app = Flask(__name__)


@app.route("/api/meta")
def api_meta():
    return jsonify({
        "app": APP_NAME,
        "markets": [{"code": c, "name": m["name"], "enabled": m["enabled"],
                     "tz": m["tz"], "tzname": m["tzname"]} for c, m in MARKETS.items()],
        "tags": {"stock": [r[0] for r in RULES], "geo": [r[0] for r in GEO_RULES]},
    })


@app.route("/api/items")
def api_items():
    with COND:
        items = sorted(ITEMS.values(), key=lambda i: i["ts"], reverse=True)[:400]
        return jsonify({"items": items, "status": dict(STATUS), "seq": SEQ[0]})


@app.route("/debug")
def debug():
    return jsonify({"items": len(ITEMS), "threads": threading.active_count(),
                    "pollers_started": _started_pid == os.getpid(), "pid": os.getpid(),
                    "status": dict(STATUS)})


@app.route("/stream")
def stream():
    try:
        since = int(request.args.get("since", 0))
    except ValueError:
        since = 0

    def gen():
        last_seq, last_ver = since, -1
        yield "retry: 2000\n\n"
        while True:
            with COND:
                if VER[0] == last_ver:
                    COND.wait(15)
                last_ver = VER[0]
                new = [i for i in RECENT if i["seq"] > last_seq]
                status = dict(STATUS)
            if new:
                last_seq = max(i["seq"] for i in new)
                yield "event: items\ndata: " + json.dumps(new) + "\n\n"
            yield "event: status\ndata: " + json.dumps(status) + "\n\n"

    return Response(gen(), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


PAGE = r"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>__APP__</title>
<style>
:root{--bg:#fff;--ink:#111;--mut:#6b7280;--line:#e5e7eb;--amber:#ff8c00;--bull:#00875a;--bear:#a61e3a;--neu:#b7791f;--zebra:#fafafa}
*{box-sizing:border-box}
html,body{height:100%}
body{margin:0;background:var(--bg);color:var(--ink);font:12px/1.4 "IBM Plex Mono",Consolas,"SF Mono",Menlo,monospace;display:flex;flex-direction:column}
.top{background:#000;color:var(--amber);display:flex;align-items:center;gap:14px;padding:0 12px;height:36px;flex:none}
.brand{font-weight:700;letter-spacing:.14em;font-size:15px}
.top select{font:inherit;background:#000;color:var(--amber);border:1px solid #444;padding:2px 6px;outline:0}
.clock{margin-left:auto;color:#fff;font-variant-numeric:tabular-nums}
.live{color:#22c55e}.live.off{color:#ef4444}
.cmd{display:flex;border-bottom:2px solid #000;flex:none;background:#fff;flex-wrap:wrap}
.cmd button{font:inherit;font-weight:700;background:#fff;color:var(--ink);border:0;border-right:1px solid var(--line);padding:8px 13px;cursor:pointer;text-transform:uppercase}
.cmd button b{color:var(--amber);margin-right:5px}
.cmd button:hover{background:#fff4e0}
.cmd button.on{background:var(--amber);color:#000}.cmd button.on b{color:#000}
.cmd .sep{width:6px;background:#000;flex:none}
.cmd button.sc2.on{background:#000;color:var(--amber)}.cmd button.sc2.on b{color:var(--amber)}
.cmd select,.cmd input{font:inherit;border:0;border-right:1px solid var(--line);padding:8px 11px;background:#fff;color:var(--ink);outline:0;text-transform:uppercase}
.cmd input{flex:1;min-width:140px}.cmd input:focus{background:#fff4e0}
.wrap{flex:1;overflow:auto}
table{width:100%;border-collapse:collapse;table-layout:fixed}
th{position:sticky;top:0;background:#f3f4f6;text-align:left;font-size:11px;letter-spacing:.1em;color:var(--mut);padding:6px 9px;border-bottom:1px solid #000;z-index:2}
td{padding:5px 9px;border-bottom:1px solid var(--line);white-space:nowrap;overflow:hidden;text-overflow:ellipsis;vertical-align:top}
tr:nth-child(even) td{background:var(--zebra)}
tr:hover td{background:#fff4e0!important}
.c-t{width:70px}.c-s{width:160px}.c-c{width:180px}.c-g{width:220px}.c-v{width:50px;text-align:right}
td.hd{white-space:normal}
td.hd a{color:var(--ink);text-decoration:none;font-weight:600}td.hd a:hover{color:#0b5fff;text-decoration:underline}
td.hd .d{color:var(--mut);font-weight:400;display:block;font-size:12px}
td.hd .imp{color:#92400e;font-weight:700;display:block;font-size:12px}
.co{font-weight:700}
.gb{display:inline-block;background:#000;color:var(--amber);font-size:10px;font-weight:700;padding:0 4px;margin-right:5px;letter-spacing:.06em}
.tag{display:inline-block;font-size:10px;font-weight:700;border:1px solid currentColor;padding:0 4px;margin:0 3px 2px 0;letter-spacing:.04em}
.bull .tag{color:var(--bull)}.bear .tag{color:var(--bear)}.neutral .tag{color:var(--neu)}
.sc{font-weight:700;text-align:right}
.bull .sc{color:var(--bull)}.bear .sc{color:var(--bear)}.neutral .sc{color:var(--neu)}
tr.bull td:first-child{box-shadow:inset 3px 0 var(--bull)}
tr.bear td:first-child{box-shadow:inset 3px 0 var(--bear)}
tr.neutral td:first-child{box-shadow:inset 3px 0 var(--neu)}
tr.hot .sc{background:#000;color:var(--amber);padding:0 4px}
tr.new td{animation:fl 2.2s}
@keyframes fl{from{background:#ffe0a3}to{background:transparent}}
.empty{color:var(--mut);text-align:center;padding:60px}
.stat{background:#000;color:#9ca3af;padding:5px 12px;font-size:12px;flex:none;display:flex;gap:16px;flex-wrap:wrap}
.stat .ok::before{content:"\25CF ";color:#22c55e}.stat .bad::before{content:"\25CF ";color:#ef4444}.stat .bad{color:#fca5a5}
.keys{margin-left:auto;color:#6b7280}
@media(max-width:760px){.c-s,.c-g,th.c-s,th.c-g{display:none}.c-c{width:110px}}
</style></head><body>
<div class="top"><span class="brand">__APP__</span><select id="mkt"></select><span>NEWS &middot; FILINGS &middot; GEOPOLITICS</span>
<span id="live" class="live off">&#9679; CONNECTING</span><span class="clock" id="clock"></span></div>
<div class="cmd" id="cmd">
<button data-s="all" class="sc2 on"><b>A</b>All</button>
<button data-s="stock" class="sc2"><b>S</b>Stocks</button>
<button data-s="geo" class="sc2"><b>G</b>Geo</button>
<span class="sep"></span>
<button data-f="all"><b>1</b>All</button>
<button data-f="imp" class="on"><b>2</b>Important</button>
<button data-f="hot"><b>3</b>Hot</button>
<button data-f="bull"><b>4</b>Bull</button>
<button data-f="bear"><b>5</b>Bear</button>
<select id="tag"></select>
<input id="q" placeholder="/ search company or headline" autocomplete="off">
<button id="snd"><b>M</b>Sound off</button>
</div>
<div class="wrap"><table><thead><tr><th class="c-t">TIME</th><th class="c-s">SOURCE</th><th class="c-c">COMPANY</th><th>HEADLINE</th><th class="c-g">TYPE</th><th class="c-v">SCR</th></tr></thead>
<tbody id="tb"></tbody></table><div id="empty" class="empty" style="display:none">No matching items. Press 1 for all news.</div></div>
<div class="stat"><span id="src"></span><span class="keys">A/S/G scope &middot; 1-5 filter &middot; / search &middot; M sound &middot; geo: green = relief, red = risk for the market</span></div>
<script>
const $=id=>document.getElementById(id);
const S={items:new Map(),f:"imp",scope:"all",mkt:"IN",tag:"",q:"",sound:false,seq:0,fresh:new Set(),meta:null,tz:"Asia/Kolkata",tzn:"IST"};
let ctx,raf=0,unread=0;const T0=document.title;
const esc=s=>(s||"").replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
const safe=u=>/^https?:\/\//i.test(u)?u:"#";
function hhmm(ts){const d=new Date(ts*1000),o={timeZone:S.tz};
 const same=d.toLocaleDateString("en-GB",o)===new Date().toLocaleDateString("en-GB",o);
 return same?d.toLocaleTimeString("en-GB",{hour:"2-digit",minute:"2-digit",timeZone:S.tz}):d.toLocaleDateString("en-GB",{day:"2-digit",month:"short",timeZone:S.tz});}
function pass(i){
 if(S.mkt!=="ALL"&&i.market!==S.mkt)return 0;
 if(S.scope!=="all"&&i.kind!==S.scope)return 0;
 switch(S.f){case"imp":if(i.score<5)return 0;break;case"hot":if(i.score<8)return 0;break;
  case"bull":if(i.sentiment!=="bull")return 0;break;case"bear":if(i.sentiment!=="bear")return 0;break;}
 if(S.tag&&!i.tags.includes(S.tag))return 0;
 if(S.q&&!((i.company+" "+i.title).toLowerCase().includes(S.q)))return 0;
 return 1;}
function row(i){
 const g=i.kind==="geo",isNew=S.fresh.has(i.id);
 return `<tr class="${i.sentiment}${g?" g":""}${i.score>=8?" hot":""}${isNew?" new":""}"><td>${hhmm(i.ts)}</td>
 <td>${g?'<span class="gb">GEO</span>':""}${esc(i.source)}</td>
 <td class="co">${g?"GLOBAL":(esc(i.company)||"&mdash;")}</td>
 <td class="hd"><a href="${esc(safe(i.link))}" target="_blank" rel="noopener">${esc(i.title)}</a>${g&&i.impact?`<span class="imp">WATCH: ${esc(i.impact)}</span>`:""}${!g&&i.detail&&i.detail!==i.title?`<span class="d">${esc(i.detail.slice(0,160))}</span>`:""}</td>
 <td>${i.tags.map(t=>`<span class="tag">${esc(t)}</span>`).join("")}</td><td class="sc">${i.score||""}</td></tr>`;}
function render(){
 raf=0;
 const arr=[...S.items.values()].sort((a,b)=>b.ts-a.ts);
 let out=[],n=0;
 for(const i of arr){if(pass(i)){out.push(row(i));if(++n>=300)break;}}
 $("tb").innerHTML=out.join("");$("empty").style.display=n?"none":"block";
 S.fresh.clear();}
const sched=()=>{if(!raf)raf=requestAnimationFrame(render)};
function beep(){if(!S.sound||!ctx)return;const o=ctx.createOscillator(),g=ctx.createGain();o.connect(g);g.connect(ctx.destination);
 o.frequency.value=880;g.gain.value=.08;o.start();o.stop(ctx.currentTime+.16);}
function status(st){
 const e=Object.entries(st),bad=e.filter(([k,v])=>!v.ok);
 $("src").innerHTML=`<span class="${bad.length?"bad":"ok"}">${e.length-bad.length}/${e.length} sources ok</span>`+
  bad.map(([k,v])=>`<span class="bad">${esc(k)}: ${esc(v.msg)}</span>`).join(" ");}
function onItems(list,live){
 let hot=false;
 for(const i of list){S.items.set(i.id,i);S.seq=Math.max(S.seq,i.seq);
  if(live){S.fresh.add(i.id);if(i.score>=8&&pass(i))hot=true;}}
 if(hot){beep();if(document.hidden){unread++;document.title=`(${unread}) `+T0;}}
 sched();}
function setMarket(code){
 S.mkt=code;const m=S.meta.markets.find(x=>x.code===code)||S.meta.markets.find(x=>x.enabled);
 S.tz=m.tz;S.tzn=m.tzname;$("mkt").value=code;sched();}
async function boot(){
 const m=await (await fetch("/api/meta")).json();S.meta=m;
 const en=m.markets.filter(x=>x.enabled);
 $("mkt").innerHTML=(en.length>1?'<option value="ALL">ALL MARKETS</option>':"")+
  m.markets.map(x=>`<option value="${x.code}" ${x.enabled?"":"disabled"}>${esc(x.code)} &middot; ${esc(x.name)}${x.enabled?"":" (soon)"}</option>`).join("");
 $("tag").innerHTML='<option value="">All types</option><optgroup label="Stocks">'+m.tags.stock.map(t=>`<option>${esc(t)}</option>`).join("")+
  '</optgroup><optgroup label="Geopolitics">'+m.tags.geo.map(t=>`<option>${esc(t)}</option>`).join("")+'</optgroup>';
 setMarket(en[0].code);
 const d=await (await fetch("/api/items")).json();
 onItems(d.items,false);status(d.status);S.seq=d.seq;
 const es=new EventSource("/stream?since="+S.seq);
 es.addEventListener("items",e=>onItems(JSON.parse(e.data),true));
 es.addEventListener("status",e=>status(JSON.parse(e.data)));
 es.onopen=()=>{$("live").className="live";$("live").innerHTML="&#9679; LIVE"};
 es.onerror=()=>{$("live").className="live off";$("live").innerHTML="&#9679; RECONNECTING"};}
document.querySelectorAll("#cmd button[data-f]").forEach(b=>b.onclick=()=>setF(b.dataset.f));
document.querySelectorAll("#cmd button[data-s]").forEach(b=>b.onclick=()=>setScope(b.dataset.s));
function setF(f){S.f=f;document.querySelectorAll("#cmd button[data-f]").forEach(b=>b.classList.toggle("on",b.dataset.f===f));sched();}
function setScope(s){S.scope=s;document.querySelectorAll("#cmd button[data-s]").forEach(b=>b.classList.toggle("on",b.dataset.s===s));sched();}
$("mkt").onchange=e=>setMarket(e.target.value);
$("tag").onchange=e=>{S.tag=e.target.value;sched();};
$("q").oninput=e=>{S.q=e.target.value.toLowerCase().trim();sched();};
function toggleSound(){S.sound=!S.sound;if(S.sound&&!ctx)ctx=new (window.AudioContext||window.webkitAudioContext)();
 $("snd").innerHTML=`<b>M</b>Sound ${S.sound?"on":"off"}`;$("snd").classList.toggle("on",S.sound);}
$("snd").onclick=toggleSound;
addEventListener("keydown",e=>{
 if(["INPUT","SELECT"].includes(e.target.tagName)){if(e.key==="Escape")e.target.blur();return;}
 const m={1:"all",2:"imp",3:"hot",4:"bull",5:"bear"},k=e.key.toLowerCase();
 if(m[e.key])setF(m[e.key]);else if(k==="/"){e.preventDefault();$("q").focus();}
 else if(k==="m")toggleSound();else if(k==="a")setScope("all");else if(k==="s")setScope("stock");else if(k==="g")setScope("geo");});
document.addEventListener("visibilitychange",()=>{if(!document.hidden){unread=0;document.title=T0;}});
setInterval(()=>{$("clock").textContent=new Date().toLocaleTimeString("en-GB",{timeZone:S.tz})+" "+S.tzn;},1000);
boot();
</script></body></html>""".replace("__APP__", APP_NAME)


@app.route("/")
def index():
    return Response(PAGE, mimetype="text/html")


_started_pid = None
_boot_lock = threading.Lock()


def boot_once():
    """Start the pollers once PER PROCESS. Threads do not survive gunicorn's fork,
    so this is called from the first request inside the worker (and from __main__)."""
    global _started_pid
    pid = os.getpid()
    if _started_pid == pid:
        return
    with _boot_lock:
        if _started_pid != pid:
            _started_pid = pid
            start_pollers()


@app.before_request
def _lazy_start():
    boot_once()


if __name__ == "__main__":
    boot_once()
    port = int(os.environ.get("PORT", 5001))
    host = os.environ.get("HOST", "127.0.0.1")
    print(f"{APP_NAME} running at http://localhost:{port}")
    app.run(host=host, port=port, debug=False, threaded=True)
