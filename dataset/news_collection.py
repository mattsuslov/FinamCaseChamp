#!/usr/bin/env python3
import argparse
import csv
import hashlib
import json
import re
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

import requests
import logging

try:
    import nltk
    from nltk.sentiment import SentimentIntensityAnalyzer
except Exception:
    nltk = None
    SentimentIntensityAnalyzer = None

CSV_FIELDS = [
    "news_id",
    "ticker",
    "timestamp",
    "title",
    "summary",
    "source",
    "url",
    "authors",
    "overall_sentiment_score",
    "ticker_relevance_score",
    "ticker_sentiment_score",
    "collection_method",
    "collection_timestamp",
    "days_old",
]

DEFAULT_TICKER_SYNONYMS = {
    "GOOGL": [
        "Google", "Alphabet", "Alphabet Inc.", "GOOGL", "Google LLC",
        "Google Search", "Google Ads", "YouTube owner", "Google Cloud", "Alphabet Class A"
    ],
    "SBER": [
        "Сбер", "Сбербанк", "Sberbank", "Sber Group", "Sberbank of Russia",
        "СберТех", "SberTech", "Сбербанк России", "Sberbank PJSC", "Сбер Банк"
    ],
    "GAZP": [
        "Газпром", "Gazprom", "Gazprom PJSC", "Gazprom Neft", "PAO Gazprom",
        "Газпром нефть", "Gazprom Neft", "Газпромбанк", "Gazprombank", "Газпром экспорт"
    ],
    "LKOH": [
        "Лукойл", "Lukoil", "LUKOIL", "Lukoil PJSC", "PAO LUKOIL",
        "Лукойл Нефть", "Lukoil Oil", "Lukoil Group", "ЛУКОЙЛ-Инжиниринг", "LUKOIL Russia"
    ],
    "ROSN": [
        "Роснефть", "Rosneft", "Rosneft PJSC", "PAO Rosneft", "Роснефть нефтяная",
        "Rosneft Oil", "Rosneft Group", "RN-Sakhalin", "РН-Газ", "Rosneft Russia"
    ],
    "NVTK": [
        "Новатэк", "Новатек", "Novatek", "Novatek PJSC", "PAO Novatek",
        "Novatek LNG", "Novatek Group", "НОВАТЭК", "Novatek Russia", "Novatek Energy"
    ],
    "GMKN": [
        "Норникель", "Норильский никель", "Nornickel", "Norilsk Nickel", "MMC Norilsk Nickel",
        "NorNickel", "Norilsk", "Норникель ПАО", "GMK Norilsk", "Norilsk Nickel PLC"
    ],
    "MGNT": [
        "Магнит", "Magnit", "Magnit PJSC", "PAO Magnit", "Magnit Retail",
        "Магнит сеть", "Magnit Stores", "Magnit Farma", "Magnit Cosmetics", "Magnit Russia"
    ],
    # "FIVE": [
    #     "X5 Group", "X5 Retail Group", "Пятёрочка", "Перекрёсток", "Pyaterochka",
    #     "Perekrestok", "X5", "X5 Group N.V.", "X5 Retail", "X5 Russia"
    # ],
    # "RUAL": [
    #     "Русал", "Rusal", "UC Rusal", "United Company RUSAL", "RUSAL",
    #     "Русал ПАО", "Rusal Aluminium", "Rusal Group", "RUSAL PLC", "Rusal Russia"
    # ],
    # "PLZL": [
    #     "Полюс", "Polyus", "Polyus Gold", "Polyus PJSC", "PAO Polyus",
    #     "Полюс Золото", "Polyus Gold International", "Polyus Russia", "Polyus Mining", "Polyus Group"
    # ],
    # "AFLT": [
    #     "Аэрофлот", "Aeroflot", "Aeroflot PJSC", "PJSC Aeroflot", "Aeroflot Russian Airlines",
    #     "Аэрофлот-Российские авиалинии", "Aeroflot Airlines", "Аэрофлот PJSC", "Aeroflot Group", "Aeroflot Russia"
    # ],
    # "SNGS": [
    #     "Сургутнефтегаз", "Surgutneftegas", "Surgut", "Surgutneftegas PJSC", "PAO Surgutneftegas",
    #     "SNGS Russia", "Surgut Oil", "Surgut Gas", "Surgutneftegas Group", "Surgutneftegas OAO"
    # ],
    # "ALRS": [
    #     "АЛРОСА", "Alrosa", "ALROSA", "Alrosa PJSC", "ALROSA Group",
    #     "Алроса бриллианты", "Alrosa Diamonds", "PAO ALROSA", "Alrosa Russia", "Alrosa Mining"
    # ],
    # "CHMF": [
    #     "Северсталь", "Severstal", "Severstal PAO", "Severstal Steel", "Severstal Russia",
    #     "ЧМК", "Severstal Group", "Severstal Steelworks", "Челябинский металл", "Severstal PJSC"
    # ],
    # "TATN": [
    #     "Татнефть", "Tatneft", "Tatneft PJSC", "PAO Tatneft", "Tatneft Oil",
    #     "Tatneft Group", "Татнефть АО", "Tatneft Russia", "Tatneft Nefte", "Tatneft Oil Company"
    # ],
    # "MOEX": [
    #     "Московская биржа", "MOEX", "Moscow Exchange", "Moscow Exchange MICEX", "MOEX Group",
    #     "Московская биржа ММВБ", "Moscow Exchange Group", "MOEX Russia", "MOEX Stock Exchange", "MICEX"
    # ],
    # "YNDX": [
    #     "Яндекс", "Yandex", "Yandex NV", "Yandex LLC", "Yandex Group",
    #     "Яндекс Такси", "Yandex Taxi", "Yandex Search", "Yandex Market", "Yandex Russia"
    # ],
    # # International / US tickers
    # "AAPL": [
    #     "Apple", "Apple Inc.", "AAPL", "Apple Corporation", "Apple Computer",
    #     "iPhone maker", "Cupertino Apple", "Apple iPhone", "Apple Services", "Apple Store"
    # ],
    # "TSLA": [
    #     "Tesla", "Tesla Inc.", "TSLA", "Tesla Motors", "Tesla, Inc.",
    #     "Elon Musk's Tesla", "Tesla EV", "Tesla Model", "Tesla Energy", "Tesla Motors Inc"
    # ],
    # "NVDA": [
    #     "NVIDIA", "Nvidia", "NVDA", "NVIDIA Corporation", "NVIDIA Corp",
    #     "Nvidia GPUs", "NVIDIA Graphics", "NVIDIA AI", "Nvidia Corporation", "Nvidia Technologies"
    # ],
    # "MSFT": [
    #     "Microsoft", "Microsoft Corp.", "MSFT", "Microsoft Corporation", "MSFT Corp",
    #     "Windows maker", "Microsoft Azure", "Microsoft Office", "Microsoft Teams", "Microsoft Cloud"
    # ],
    
    # "AMZN": [
    #     "Amazon", "Amazon.com", "AMZN", "Amazon Inc.", "Amazon Marketplace",
    #     "Amazon Web Services", "AWS", "Amazon Prime", "Amazon Retail", "Amazon Russia"
    # ],
    # "META": [
    #     "Meta", "Facebook", "Meta Platforms", "META", "Facebook Inc.",
    #     "Instagram owner", "WhatsApp owner", "Meta VR", "Oculus owner", "Meta Social"
    # ],
    # "NFLX": [
    #     "Netflix", "NFLX", "Netflix Inc.", "Netflix streaming", "Netflix Originals",
    #     "Netflix Service", "Netflix Inc", "Netflix Platform", "Netflix Media", "Netflix Entertainment"
    # ],
    # "AMD": [
    #     "AMD", "Advanced Micro Devices", "Advanced Micro Devices, Inc.", "AMD CPUs", "AMD GPUs",
    #     "Ryzen maker", "Radeon maker", "AMD Semiconductor", "AMD Inc.", "AMD Technologies"
    # ],
    # "BABA": [
    #     "Alibaba", "Alibaba Group", "BABA", "Alibaba Group Holding", "Alibaba.com",
    #     "Taobao owner", "Tmall owner", "Alibaba Cloud", "Alipay affiliate", "Alibaba China"
    # ],
    # # Additional Russian tickers
    # "VTBR": [
    #     "ВТБ", "VTB", "VTB Bank", "VTB PJSC", "VTB Group",
    #     "VTB Capital", "VTB Russia", "VTB Investments", "VTB Financial", "VTB Bank PJSC"
    # ],
    # "TCS": [
    #     "Тинькофф", "Tinkoff", "TCS Group", "Tinkoff Bank", "Tinkoff PJSC",
    #     "Tinkoff Investments", "Tinkoff Bank PJSC", "TCS Group Holding", "Tinkoff Russia", "Tinkoff Online"
    # ],
    # "PHOR": [
    #     "Фосагро", "PhosAgro", "Phosagro", "PhosAgro PJSC", "PhosAgro Group",
    #     "PhosAgro Fertilizers", "PhosAgro Russia", "PhosAgro Mining", "Фосфор", "PhosAgro PLC"
    # ],
}

USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"
HEADERS = {"User-Agent": USER_AGENT, "Accept": "application/json"}

def ensure_sia():
    if nltk is None or SentimentIntensityAnalyzer is None:
        return None
    try:
        nltk.data.find("sentiment/vader_lexicon.zip")
    except LookupError:
        nltk.download("vader_lexicon", quiet=True)
    try:
        return SentimentIntensityAnalyzer()
    except Exception:
        return None

def parse_args():
    p = argparse.ArgumentParser(description="Сбор новостей за период по тикерам через GDELT Doc API в CSV")
    p.add_argument("--out", default="ru_news.csv", help="Выходной CSV")
    p.add_argument("--start", default="2024-01-01", help="Начальная дата (YYYY-MM-DD)")
    p.add_argument("--end", default="2024-03-30", help="Конечная дата (YYYY-MM-DD)")
    p.add_argument("--tickers", default="", help="Список тикеров через запятую (иначе предустановленный набор)")
    p.add_argument("--langs", default="russian,english", help="Языки источников (через запятую), напр.: ru,en")
    p.add_argument("--chunk-days", type=int, default=30, help="Размер окна (дней) для запросов")
    p.add_argument("--sleep", type=float, default=0.3, help="Пауза между запросами (сек)")
    p.add_argument("--maxrecords", type=int, default=250, help="Лимит записей GDELT на запрос (<=250)")
    p.add_argument("--company-map", default="", help="JSON файл c синонимами {ticker: [names...]}")
    return p.parse_args()

def dt_utc_now():
    return datetime.now(timezone.utc)

def to_ymd(dt):
    return dt.strftime("%Y-%m-%d")

def parse_date(s):
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)

def chunk_range(start_dt, end_dt, step_days):
    cur = start_dt
    one = timedelta(days=1)
    step = timedelta(days=step_days)
    while cur <= end_dt:
        ed = min(end_dt, cur + step - one)
        yield cur, ed
        cur = ed + one

def gdelt_dt_fmt(dt):
    return dt.strftime("%Y%m%d%H%M%S")

def parse_gdelt_datetime(s):
    if not s:
        return None
    s = str(s).strip()
    fmts = ["%Y%m%d%H%M%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d"]
    for f in fmts:
        try:
            dt = datetime.strptime(s, f)
            return dt.replace(tzinfo=timezone.utc)
        except Exception:
            pass
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except Exception:
        return None

def domain_from_url(u):
    try:
        return urlparse(u).netloc
    except Exception:
        return ""

def clean_text(s):
    if not s:
        return ""
    return " ".join(str(s).split())

def build_query(ticker, names, langs):
    terms = [ticker] + list(names or [])
    q_terms = []
    for t in terms:
        t = t.strip()
        if not t:
            continue
        if " " in t or re.search(r"[А-Яа-я]", t):
            q_terms.append(f"\"{t}\"")
        else:
            q_terms.append(t)
    lang_parts = []
    for lang in langs:
        lang = lang.strip().lower()
        if not lang:
            continue
        lang_parts.append(f"sourcelang:{lang}")
    lang_filter = ""
    if lang_parts:
        lang_filter = "(" + " OR ".join(lang_parts) + ")"
    if lang_filter:
        return f"({ ' OR '.join(q_terms) }) {lang_filter}"
    return f"({ ' OR '.join(q_terms) })"

def fetch_gdelt(query, start_dt, end_dt, maxrecords=250, sleep=0.3, retries=2):
    url = "https://api.gdeltproject.org/api/v2/doc/doc"
    params = {
        "query": query,
        "mode": "ArtList",
        "format": "json",
        "maxrecords": max(1, min(250, int(maxrecords))),
        "startdatetime": gdelt_dt_fmt(start_dt),
        "enddatetime": gdelt_dt_fmt(end_dt.replace(hour=23, minute=59, second=59)),
    }
    for attempt in range(retries + 1):
        try:
            r = requests.get(url, params=params, headers=HEADERS, timeout=30)
            if r.status_code == 200:
                data = r.json()
                return data.get("articles", []) or []
            time.sleep(0.8 + attempt * 0.5)
        except Exception:
            time.sleep(0.8 + attempt * 0.5)
    return []

def sent_score(sia, text):
    if not sia or not text:
        return ""
    try:
        return round(sia.polarity_scores(text).get("compound", 0.0), 4)
    except Exception:
        return ""

def sentence_split(text):
    return re.split(r"(?<=[\.\!\?])\s+", text) if text else []

def relevance_and_ticker_sentiment(sia, ticker, names, title, summary):
    full = " ".join([title or "", summary or ""]).strip()
    if not full:
        return "", ""
    mentions = [ticker] + list(names or [])
    pattern = r"\b(" + "|".join(re.escape(m) for m in mentions if m) + r")\b"
    sents = sentence_split(full) or [full]
    sent_with = [s for s in sents if re.search(pattern, s, flags=re.I)]
    rel = len(sent_with) / max(1, len(sents))
    rel = round(min(1.0, rel), 4)
    if sia and sent_with:
        ts = sum(sia.polarity_scores(s).get("compound", 0.0) for s in sent_with) / len(sent_with)
        ts = round(ts, 4)
    else:
        ts = ""
    return rel, ts

def gen_news_id(url):
    return hashlib.md5(url.encode("utf-8")).hexdigest()

def load_company_map(path):
    if not path:
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
            out = {}
            for k, v in data.items():
                if isinstance(v, list):
                    out[k.upper()] = [str(x) for x in v]
                elif isinstance(v, str):
                    out[k.upper()] = [v]
            return out
    except Exception:
        return {}

def main():
    args = parse_args()
    start_dt = parse_date(args.start)
    end_dt = parse_date(args.end)
    langs = [x.strip() for x in args.langs.split(",") if x.strip()]
    user_map = load_company_map(args.company_map)
    base_map = DEFAULT_TICKER_SYNONYMS.copy()
    base_map.update(user_map)

    if args.tickers.strip():
        chosen = [t.strip().upper() for t in args.tickers.split(",") if t.strip()]
        ticker_map = {t: base_map.get(t, []) for t in chosen}
    else:
        ticker_map = base_map

    sia = ensure_sia()
    # Logger setup
    logger = logging.getLogger("news_collection")
    if not logger.handlers:
        handler = logging.StreamHandler()
        fmt = logging.Formatter("%(asctime)s %(levelname)s: %(message)s")
        handler.setFormatter(fmt)
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    now = dt_utc_now()
    rows = []
    seen_per_ticker = {t: set() for t in ticker_map.keys()}

    logger.info(f"🔄 Starting news collection from {start_dt.date()} to {end_dt.date()} for {len(ticker_map)} tickers")

    for tkr, names in ticker_map.items():
        query = build_query(tkr, names, langs)
        logger.info(f"🔎 Processing ticker {tkr} — query: {query}")
        per_ticker_added = 0
        per_ticker_skipped = 0
        for sdt, edt in chunk_range(start_dt, end_dt, args.chunk_days):
            logger.info(f"  ➤ Chunk {sdt.date()} -> {edt.date()} fetching...")
            arts = fetch_gdelt(query, sdt, edt, maxrecords=args.maxrecords, sleep=args.sleep)
            logger.info(f"    ↳ fetched {len(arts)} articles")
            if args.sleep > 0:
                time.sleep(args.sleep)
            for a in arts:
                try:
                    url = a.get("url") or ""
                    if not url or url in seen_per_ticker[tkr]:
                        per_ticker_skipped += 1
                        continue
                    title = clean_text(a.get("title") or "")
                    source = clean_text(a.get("sourceCommonName") or a.get("domain") or domain_from_url(url))
                    summary = clean_text(a.get("excerpt") or a.get("snippet") or "")
                    ts = parse_gdelt_datetime(a.get("date") or a.get("seendate"))
                    if not ts:
                        per_ticker_skipped += 1
                        continue
                    if ts < start_dt or ts > (end_dt.replace(hour=23, minute=59, second=59)):
                        per_ticker_skipped += 1
                        continue
                    overall = sent_score(sia, " ".join([title, summary]).strip())
                    rel, tkr_sent = relevance_and_ticker_sentiment(sia, tkr, names, title, summary)
                    days_old = ""
                    try:
                        days_old = round((now - ts).total_seconds() / 86400.0, 2)
                    except Exception:
                        pass
                    row = {
                        "news_id": gen_news_id(url),
                        "ticker": tkr,
                        "timestamp": ts.isoformat(),
                        "title": title,
                        "summary": summary,
                        "source": source,
                        "url": url,
                        "authors": "",
                        "overall_sentiment_score": overall,
                        "ticker_relevance_score": rel if rel != "" else "",
                        "ticker_sentiment_score": tkr_sent if tkr_sent != "" else "",
                        "collection_method": "gdelt_doc_api",
                        "collection_timestamp": now.isoformat(),
                        "days_old": days_old,
                    }
                    rows.append(row)
                    seen_per_ticker[tkr].add(url)
                    per_ticker_added += 1
                except Exception as e:
                    logger.debug(f"    ⚠️ Error processing article for {tkr}: {e}")
                    per_ticker_skipped += 1
                    continue
        logger.info(f"✅ Ticker {tkr}: added={per_ticker_added}, skipped={per_ticker_skipped}")

    with open(args.out, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        w.writeheader()
        for r in rows:
            w.writerow(r)

    logger.info(f"💾 Saved {len(rows)} rows to {args.out}")

if __name__ == "__main__":
    main()