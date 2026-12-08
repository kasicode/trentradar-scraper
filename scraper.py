from flask import Flask, jsonify, request
import requests
from bs4 import BeautifulSoup
from xml.etree import ElementTree as ET
import time
import random
from concurrent.futures import ThreadPoolExecutor, as_completed

app = Flask(__name__)

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Accept-Language": "nl-NL,nl;q=0.9,en;q=0.8",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Referer": "https://www.google.nl/",
    "DNT": "1",
}

def polite_get(url, timeout=8):
    """Fetch URL with a small random delay to be a polite scraper."""
    time.sleep(random.uniform(0.5, 1.5))
    try:
        r = requests.get(url, headers=HEADERS, timeout=timeout)
        r.raise_for_status()
        return r
    except Exception as e:
        print("[fetch] {} - {}".format(url, e))
        return None

def safe_soup(url, timeout=8):
    r = polite_get(url, timeout)
    if r:
        return BeautifulSoup(r.text, "html.parser")
    return None

# ── Dutch news scrapers ───────────────────────────────────────────────────────

def scrape_nu():
    items = []
    try:
        # NU.nl meest gelezen via their public RSS
        r = polite_get("https://www.nu.nl/rss/Algemeen")
        if r:
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:8]:
                title_el = item.find("title")
                link_el = item.find("link")
                title = (title_el.text or "").strip()
                link = (link_el.text or "").strip()
                if title and len(title) > 15:
                    items.append({"title": title, "url": link, "source": "NU.nl"})
    except Exception as e:
        print("[nu.nl] {}".format(e))

    # Fallback: scrape homepage
    if not items:
        try:
            soup = safe_soup("https://www.nu.nl")
            if soup:
                seen = set()
                for a in soup.select("h2 a, h3 a, .item__title a, [data-tc='article-title'] a")[:20]:
                    title = a.get_text(strip=True)
                    href = a.get("href", "")
                    if title and len(title) > 20 and title not in seen:
                        url = href if href.startswith("http") else "https://www.nu.nl" + href
                        items.append({"title": title, "url": url, "source": "NU.nl"})
                        seen.add(title)
        except Exception as e:
            print("[nu.nl fallback] {}".format(e))
    return items[:6]

def scrape_ad():
    items = []
    # Try RSS first
    try:
        r = polite_get("https://www.ad.nl/rss.xml")
        if r and r.status_code == 200:
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:8]:
                title_el = item.find("title")
                link_el = item.find("link")
                title = (title_el.text or "").strip()
                link = (link_el.text or "").strip()
                if title and len(title) > 15:
                    items.append({"title": title, "url": link, "source": "AD.nl"})
    except Exception as e:
        print("[ad.nl rss] {}".format(e))

    # Fallback: scrape with extra headers
    if not items:
        try:
            headers = dict(HEADERS)
            headers["Referer"] = "https://www.google.nl/search?q=ad+nieuws"
            r = requests.get("https://www.ad.nl", headers=headers, timeout=8)
            soup = BeautifulSoup(r.text, "html.parser")
            seen = set()
            for a in soup.select("h2 a, h3 a, .article__title a, .ankeiler__title a")[:20]:
                title = a.get_text(strip=True)
                href = a.get("href", "")
                if title and len(title) > 20 and title not in seen:
                    url = href if href.startswith("http") else "https://www.ad.nl" + href
                    items.append({"title": title, "url": url, "source": "AD.nl"})
                    seen.add(title)
        except Exception as e:
            print("[ad.nl fallback] {}".format(e))
    return items[:6]

def scrape_volkskrant():
    items = []
    try:
        r = polite_get("https://www.volkskrant.nl/rss.xml")
        if r and r.status_code == 200:
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:8]:
                title_el = item.find("title")
                link_el = item.find("link")
                title = (title_el.text or "").strip()
                link = (link_el.text or "").strip()
                if title and len(title) > 15:
                    items.append({"title": title, "url": link, "source": "de Volkskrant"})
    except Exception as e:
        print("[volkskrant rss] {}".format(e))

    if not items:
        try:
            soup = safe_soup("https://www.volkskrant.nl/meest-gelezen")
            if soup:
                seen = set()
                for a in soup.select("h2 a, h3 a, .teaser__title a, article a")[:20]:
                    title = a.get_text(strip=True)
                    href = a.get("href", "")
                    if title and len(title) > 20 and title not in seen:
                        url = href if href.startswith("http") else "https://www.volkskrant.nl" + href
                        items.append({"title": title, "url": url, "source": "de Volkskrant"})
                        seen.add(title)
        except Exception as e:
            print("[volkskrant fallback] {}".format(e))
    return items[:6]

def scrape_parool():
    items = []
    try:
        r = polite_get("https://www.parool.nl/rss.xml")
        if r and r.status_code == 200:
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:8]:
                title_el = item.find("title")
                link_el = item.find("link")
                title = (title_el.text or "").strip()
                link = (link_el.text or "").strip()
                if title and len(title) > 15:
                    items.append({"title": title, "url": link, "source": "Het Parool"})
    except Exception as e:
        print("[parool rss] {}".format(e))

    if not items:
        try:
            soup = safe_soup("https://www.parool.nl/meest-gelezen")
            if soup:
                seen = set()
                for a in soup.select("h2 a, h3 a, .teaser__title a, article a")[:20]:
                    title = a.get_text(strip=True)
                    href = a.get("href", "")
                    if title and len(title) > 20 and title not in seen:
                        url = href if href.startswith("http") else "https://www.parool.nl" + href
                        items.append({"title": title, "url": url, "source": "Het Parool"})
                        seen.add(title)
        except Exception as e:
            print("[parool fallback] {}".format(e))
    return items[:6]

def scrape_libelle():
    items = []
    try:
        soup = safe_soup("https://www.libelle.nl")
        if soup:
            seen = set()
            for a in soup.select("h2 a, h3 a, .article-title a, .card__title a, [class*='title'] a")[:20]:
                title = a.get_text(strip=True)
                href = a.get("href", "")
                if title and len(title) > 20 and title not in seen:
                    url = href if href.startswith("http") else "https://www.libelle.nl" + href
                    items.append({"title": title, "url": url, "source": "Libelle"})
                    seen.add(title)
    except Exception as e:
        print("[libelle] {}".format(e))
    return items[:6]

def scrape_linda():
    items = []
    try:
        soup = safe_soup("https://www.linda.nl")
        if soup:
            seen = set()
            for a in soup.select("h2 a, h3 a, .article__title a, .card-title a, [class*='title'] a")[:20]:
                title = a.get_text(strip=True)
                href = a.get("href", "")
                if title and len(title) > 20 and title not in seen:
                    url = href if href.startswith("http") else "https://www.linda.nl" + href
                    items.append({"title": title, "url": url, "source": "Linda.nl"})
                    seen.add(title)
    except Exception as e:
        print("[linda] {}".format(e))
    return items[:6]

def scrape_rtl():
    items = []
    try:
        # RTL Nieuws RSS
        r = polite_get("https://www.rtlnieuws.nl/rss.xml")
        if r and r.status_code == 200:
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:8]:
                title_el = item.find("title")
                link_el = item.find("link")
                title = (title_el.text or "").strip()
                link = (link_el.text or "").strip()
                if title and len(title) > 15:
                    items.append({"title": title, "url": link, "source": "RTL Nieuws"})
    except Exception as e:
        print("[rtl rss] {}".format(e))

    if not items:
        try:
            soup = safe_soup("https://www.rtlnieuws.nl")
            if soup:
                seen = set()
                for a in soup.select("h2 a, h3 a, .article-title a, .card__title a")[:20]:
                    title = a.get_text(strip=True)
                    href = a.get("href", "")
                    if title and len(title) > 20 and title not in seen:
                        url = href if href.startswith("http") else "https://www.rtlnieuws.nl" + href
                        items.append({"title": title, "url": url, "source": "RTL Nieuws"})
                        seen.add(title)
        except Exception as e:
            print("[rtl fallback] {}".format(e))
    return items[:6]

def scrape_nos():
    """NOS Nieuws - public broadcaster, good general news signal."""
    items = []
    try:
        r = polite_get("https://feeds.nos.nl/nosnieuwsalgemeen")
        if r and r.status_code == 200:
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:8]:
                title_el = item.find("title")
                link_el = item.find("link")
                title = (title_el.text or "").strip()
                link = (link_el.text or "").strip()
                if title and len(title) > 15:
                    items.append({"title": title, "url": link, "source": "NOS Nieuws"})
    except Exception as e:
        print("[nos] {}".format(e))
    return items[:5]

def scrape_rss_source(url, source_name, limit=5):
    """Generic RSS scraper for DPG and other sources."""
    items = []
    try:
        r = polite_get(url)
        if r and r.status_code == 200:
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:limit]:
                title_el = item.find("title")
                link_el = item.find("link")
                title = (title_el.text or "").strip()
                link = (link_el.text or "").strip()
                if title and len(title) > 15:
                    items.append({"title": title, "url": link, "source": source_name})
        else:
            print("[{}] status {}".format(source_name, r.status_code if r else 'None'))
    except Exception as e:
        print("[{}] {}".format(source_name, e))
    return items[:limit]

def zyte_get(url, use_browser=True):
    """Fetch URL via Zyte API — handles JS-rendered pages."""
    import os
    api_key = os.environ.get("ZYTE_API_KEY")
    if not api_key:
        print("[zyte] No ZYTE_API_KEY found")
        return None
    try:
        response = requests.post(
            "https://api.zyte.com/v1/extract",
            auth=(api_key, ""),
            json={
                "url": url,
                "browserHtml": use_browser,
                "httpResponseBody": not use_browser,
            },
            timeout=30
        )
        if response.status_code == 200:
            data = response.json()
            html = data.get("browserHtml") or data.get("httpResponseBody", "")
            if isinstance(html, bytes):
                html = html.decode("utf-8", errors="ignore")
            return html
        else:
            print("[zyte] {} status {}".format(url, response.status_code))
    except Exception as e:
        print("[zyte] {}".format(e))
    return None

def scrape_zyte(url, source_name, base_url=None):
    """Scrape a meest-gelezen page via Zyte API."""
    items = []
    html = zyte_get(url)
    if not html:
        return items
    try:
        from bs4 import BeautifulSoup as BS
        soup = BS(html, "html.parser")
        seen = set()
        # DPG Media regional sites use these selectors
        selectors = [
            "h2 a", "h3 a",
            ".article__title a",
            ".teaser__title a",
            ".card__title a",
            "[class*='title'] a",
            "[class*='heading'] a",
            "[class*='article'] a",
            "article a",
            "li a",
            "a[href*='/nieuws/']",
            "a[href*='/sport/']",
            "a[href*='/entertainment/']",
            "a[href*='/life/']",
        ]
        for selector in selectors:
            for a in soup.select(selector)[:25]:
                title = a.get_text(strip=True)
                href = a.get("href", "")
                if title and len(title) > 20 and title not in seen:
                    if href.startswith("http"):
                        link = href
                    elif href.startswith("/") and base_url:
                        link = base_url + href
                    else:
                        continue
                    items.append({"title": title, "url": link, "source": source_name})
                    seen.add(title)
            if len(items) >= 4:
                break
        print("[zyte/{}] {} items".format(source_name, len(items)))
        if not items:
            # Log a snippet to help debug selectors
            print("[zyte/{}] HTML snippet: {}".format(source_name, html[1000:1300]))
    except Exception as e:
        print("[zyte/{}] parse error: {}".format(source_name, e))
    return items[:6]

_gtrends_cache = {"data": [], "fetched_at": 0}

def scrape_google_news_nl():
    """Google News NL — reflects what Dutch people are actually reading across all publishers."""
    items = []
    feeds = [
        ("https://news.google.com/rss?hl=nl&gl=NL&ceid=NL:nl", "general"),
        ("https://news.google.com/rss/topics/CAAqIQgKIhtDQkFTRGdvSUwyMHZNRFZxYUdjU0FtNXNLQUFQAQ?hl=nl&gl=NL&ceid=NL:nl", "top stories"),
    ]
    for url, feed_type in feeds:
        try:
            r = requests.get(url, headers=HEADERS, timeout=8)
            if r.status_code == 200:
                root = ET.fromstring(r.content)
                seen = set()
                for item in root.findall(".//item")[:12]:
                    title_el = item.find("title")
                    link_el = item.find("link")
                    source_el = item.find("source")
                    title = (title_el.text or "").strip()
                    link = (link_el.text or "").strip()
                    source = source_el.text.strip() if source_el is not None and source_el.text else "Google News NL"
                    # Clean up title — Google News appends source name
                    if " - " in title:
                        title = title.rsplit(" - ", 1)[0].strip()
                    if title and len(title) > 15 and title not in seen:
                        items.append({
                            "title": title,
                            "url": link,
                            "source": "Google News NL",
                            "publisher": source
                        })
                        seen.add(title)
                if items:
                    print("[google news nl] {} items".format(len(items)))
                    break
            else:
                print("[google news nl] status {}".format(r.status_code))
        except Exception as e:
            print("[google news nl] {}".format(e))
    return items[:10]

def scrape_international_books():
    """International bestsellers as cultural signal — NYT Books RSS."""
    items = []
    feeds = [
        ("https://rss.nytimes.com/services/xml/rss/nyt/Books.xml", "NYT Books"),
        ("https://feeds.feedburner.com/goodreads/YkuY", "Goodreads"),
    ]
    for url, source in feeds:
        try:
            r = requests.get(url, headers=HEADERS, timeout=8)
            if r.status_code == 200:
                root = ET.fromstring(r.content)
                for item in root.findall(".//item")[:6]:
                    title_el = item.find("title")
                    link_el = item.find("link")
                    desc_el = item.find("description")
                    title = (title_el.text or "").strip()
                    link = (link_el.text or "").strip()
                    desc = ""
                    if desc_el is not None and desc_el.text:
                        import re as _re
                        desc = _re.sub(r"<[^>]+>", "", desc_el.text).strip()[:200]
                    if title and len(title) > 5:
                        # Combine title and description for richer signal
                        full_title = title if not desc else "{} — {}".format(title, desc[:100])
                        items.append({
                            "title": full_title,
                            "url": link,
                            "source": source,
                            "type": "books"
                        })
                if items:
                    print("[books/{}] {} items".format(source, len(items)))
                    break
        except Exception as e:
            print("[books/{}] {}".format(source, e))
    return items[:6]

def scrape_google_trends_nl():
    if time.time() - _gtrends_cache["fetched_at"] < 1800:
        return _gtrends_cache["data"]
    items = []
    trend_urls = [
        "https://trends.google.com/trending/rss?geo=NL",
        "https://trends.google.com/trends/trendingsearches/daily/rss?geo=NL",
    ]
    for trend_url in trend_urls:
        try:
            r = polite_get(trend_url)
            if r and r.status_code == 200:
                root = ET.fromstring(r.content)
                ns = {"ht": "https://trends.google.com/trending/rss"}
                for item in root.findall(".//item")[:12]:
                    title_el = item.find("title")
                    traffic_el = item.find("ht:approx_traffic", ns)
                    desc_el = item.find("description")
                    title = title_el.text.strip() if title_el is not None and title_el.text else ""
                    traffic = traffic_el.text.strip() if traffic_el is not None and traffic_el.text else ""

                    # Extract context from related news articles
                    context = ""
                    news_items = item.findall("ht:news_item", ns)
                    if news_items:
                        news_titles = []
                        for ni in news_items[:2]:
                            ni_title = ni.find("ht:news_item_title", ns)
                            ni_source = ni.find("ht:news_item_source", ns)
                            if ni_title is not None and ni_title.text:
                                src = " ({})".format(ni_source.text) if ni_source is not None and ni_source.text else ""
                                news_titles.append(ni_title.text.strip() + src)
                        if news_titles:
                            context = " — " + " / ".join(news_titles)

                    # Fallback: use description if no news items
                    if not context and desc_el is not None and desc_el.text:
                        import re as _re
                        clean = _re.sub(r"<[^>]+>", "", desc_el.text).strip()[:150]
                        if clean and clean.lower() != title.lower():
                            context = " — " + clean

                    if title:
                        search_url = "https://trends.google.com/trends/explore?q=" + requests.utils.quote(title) + "&geo=NL"
                        full_title = title
                        if traffic:
                            full_title += " ({} searches)".format(traffic)
                        if context:
                            full_title += context
                        items.append({
                            "title": full_title,
                            "url": search_url,
                            "source": "Google Trends NL",
                            "type": "trends"
                        })
                if items:
                    print("[google trends] {} items".format(len(items)))
                    break
            else:
                print("[google trends] {} status {}".format(trend_url, r.status_code if r else 'None'))
        except Exception as e:
            print("[google trends] {} - {}".format(trend_url, e))
    _gtrends_cache["data"] = items
    _gtrends_cache["fetched_at"] = time.time()
    return items

# ── Market config ─────────────────────────────────────────────────────────────
# Each market: Google Trends geo, Google News (hl, gl, ceid), national RSS feeds.
# Feeds are best-effort: a dead feed is skipped and reported in the /scrape response.
MARKETS = {
    "NO": {"geo": "NO", "news": [("no", "NO", "NO:no")], "feeds": [
        ("https://www.nrk.no/toppsaker.rss", "NRK"),
        ("https://www.vg.no/rss/feed", "VG"),
        ("https://www.dagbladet.no/?lang=da&random=rss", "Dagbladet")]},
    "SE": {"geo": "SE", "news": [("sv", "SE", "SE:sv")], "feeds": [
        ("https://www.svt.se/nyheter/rss.xml", "SVT Nyheter"),
        ("https://rss.aftonbladet.se/rss2/small/pages/sections/senastenytt/", "Aftonbladet"),
        ("https://feeds.expressen.se/nyheter/", "Expressen"),
        ("https://www.dn.se/rss/", "DN")]},
    "DK": {"geo": "DK", "news": [("da", "DK", "DK:da")], "feeds": [
        ("https://www.dr.dk/nyheder/service/feeds/allenyheder", "DR Nyheder"),
        ("https://politiken.dk/rss/senestenyt.rss", "Politiken"),
        ("https://www.bt.dk/bt/seneste/rss", "BT")]},
    "FI": {"geo": "FI", "news": [("fi", "FI", "FI:fi")], "feeds": [
        ("https://feeds.yle.fi/uutiset/v1/majorHeadlines/YLE_UUTISET.rss", "Yle Uutiset"),
        ("https://www.hs.fi/rss/tuoreimmat.xml", "Helsingin Sanomat"),
        ("https://www.is.fi/rss/tuoreimmat.xml", "Ilta-Sanomat"),
        ("https://www.iltalehti.fi/rss/uutiset.xml", "Iltalehti")]},
    "PL": {"geo": "PL", "news": [("pl", "PL", "PL:pl")], "feeds": [
        ("https://wiadomosci.onet.pl/.feed", "Onet"),
        ("https://wiadomosci.wp.pl/rss.xml", "WP"),
        ("https://fakty.interia.pl/feed", "Interia"),
        ("https://tvn24.pl/najnowsze.xml", "TVN24")]},
    "BE": {"geo": "BE", "news": [("nl", "BE", "BE:nl"), ("fr", "BE", "BE:fr")], "feeds": [
        ("https://www.vrt.be/vrtnws/nl.rss.articles.xml", "VRT NWS"),
        ("https://www.hln.be/home/rss.xml", "HLN"),
        ("https://rss.rtbf.be/article/rss/highlight_rtbf_info.xml", "RTBF"),
        ("https://www.lesoir.be/rss/81810/cible_principale_gratuit", "Le Soir")]},
}

def scrape_google_news(hl, gl, ceid, label):
    items = []
    try:
        r = requests.get("https://news.google.com/rss?hl={}&gl={}&ceid={}".format(hl, gl, ceid), headers=HEADERS, timeout=8)
        if r.status_code == 200:
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:12]:
                title = (item.findtext("title") or "").strip()
                link = (item.findtext("link") or "").strip()
                if " - " in title:
                    title = title.rsplit(" - ", 1)[0].strip()
                if len(title) > 15:
                    items.append({"title": title, "url": link, "source": label})
        else:
            print("[gnews {}] status {}".format(label, r.status_code))
    except Exception as e:
        print("[gnews {}] {}".format(label, e))
    return items[:10]

def scrape_google_trends_geo(geo):
    key = "gt_" + geo
    cached = _gtrends_geo_cache.get(key)
    if cached and time.time() - cached[0] < 1800:
        return cached[1]
    items = []
    ns = {"ht": "https://trends.google.com/trending/rss"}
    for u in ["https://trends.google.com/trending/rss?geo=" + geo,
              "https://trends.google.com/trends/trendingsearches/daily/rss?geo=" + geo]:
        try:
            r = polite_get(u)
            if r and r.status_code == 200:
                root = ET.fromstring(r.content)
                for item in root.findall(".//item")[:12]:
                    t = item.find("title")
                    title = t.text.strip() if t is not None and t.text else ""
                    tr = item.find("ht:approx_traffic", ns)
                    ctx = []
                    for ni in item.findall("ht:news_item", ns)[:2]:
                        nt = ni.find("ht:news_item_title", ns)
                        if nt is not None and nt.text:
                            ctx.append(nt.text.strip())
                    if title:
                        full = title
                        if tr is not None and tr.text:
                            full += " ({} searches)".format(tr.text.strip())
                        if ctx:
                            full += " — " + " / ".join(ctx)
                        items.append({"title": full, "type": "trends", "source": "Google Trends " + geo,
                                      "url": "https://trends.google.com/trends/explore?q=" + requests.utils.quote(title) + "&geo=" + geo})
                if items:
                    break
        except Exception as e:
            print("[gtrends {}] {}".format(geo, e))
    _gtrends_geo_cache[key] = (time.time(), items)
    return items

_gtrends_geo_cache = {}

def gather_market(market):
    cfg = MARKETS[market]
    jobs = []
    for url, name in cfg["feeds"]:
        jobs.append((name, lambda u=url, n=name: scrape_rss_source(u, n, 6)))
    for hl, gl, ceid in cfg["news"]:
        label = "Google News " + ceid.split(":")[1].upper() + ("-" + gl if market == "BE" else "")
        jobs.append((label, lambda a=(hl, gl, ceid), l=label: scrape_google_news(a[0], a[1], a[2], l)))
    jobs.append(("Google Trends " + cfg["geo"], lambda g=cfg["geo"]: scrape_google_trends_geo(g)))
    items, status = [], {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(fn): name for name, fn in jobs}
        try:
            for f in as_completed(futs, timeout=20):
                name = futs[f]
                try:
                    res = f.result() or []
                    status[name] = len(res)
                    items.extend(res)
                except Exception as e:
                    status[name] = "error: {}".format(e)
        except Exception as e:
            print("[gather_market timeout] {}".format(e))
    return items, status

def gather_all(region="nl"):
    """Run all scrapers in parallel with polite delays."""
    all_items = []

    scrapers = [
        scrape_nu, scrape_ad, scrape_volkskrant, scrape_parool,
        scrape_libelle, scrape_linda, scrape_rtl, scrape_nos,
        scrape_google_trends_nl, scrape_international_books,
        scrape_google_news_nl,
        lambda: scrape_rss_source("https://www.trouw.nl/rss.xml", "Trouw"),
    ]

    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = {executor.submit(fn): fn for fn in scrapers}
        for future in as_completed(futures, timeout=20):
            try:
                result = future.result()
                if result:
                    all_items.extend(result)
            except Exception as e:
                print("[parallel error] {}".format(e))

    return all_items

# ── Routes ────────────────────────────────────────────────────────────────────

@app.route("/")
def health():
    return jsonify({"status": "ok", "service": "trentradar-scraper"})

@app.route("/scrape", methods=["POST", "GET"])
def scrape():
    body = request.json or {}
    market = str(body.get("market") or body.get("region") or "NL").upper()
    status = {}
    if market in MARKETS:
        items, status = gather_market(market)
    else:
        items = gather_all("nl")
    print("[scrape] {} -> {} items {}".format(market, len(items), status))
    return jsonify({"items": items, "count": len(items), "market": market, "sources": status})

if __name__ == "__main__":
    import os
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8081)))
