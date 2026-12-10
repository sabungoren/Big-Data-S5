#!/usr/bin/env python3
"""1_scrape_news.py - Pengumpul data berita historis.

Sumber: GDELT 2.0 DOC, Google News RSS (ID+EN, irisan bulanan), Bing News RSS,
portal HTML: Detik, Kompas, Antara; Liputan6/Sindonews/Tempo/Detik/Kompas juga via Google News (operator site:),
YouTube tanpa API key (scrapetube + youtube_comment_downloader): video & komentar.

Contoh:
  python 1_scrape_news.py --topics topics_test.txt --raw-dir raw_data_test --audit crawl_audit_test.csv
  python 1_scrape_news.py
"""
import argparse
import csv
import hashlib
import json
import os
import re
import sys
import threading
import time
import xml.etree.ElementTree as ET
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from itertools import islice
from urllib.parse import parse_qs, parse_qsl, urlencode, urljoin, urlparse, urlunparse

import requests
from bs4 import BeautifulSoup

UTC = timezone.utc
START = datetime(2026, 6, 1, 0, 0, 0, tzinfo=UTC)
END = datetime(2026, 11, 30, 23, 59, 59, tzinfo=UTC)
MAX_PER_TOPIC = 8000
N_SLICES = 12
SLICE_DAYS = 15
GDELT_URL = "https://api.gdeltproject.org/api/v2/doc/doc"
GDELT_DELAY = 5.5
PORTAL_DELAY = 2.5
GNEWS_URL = "https://news.google.com/rss/search"
GNEWS_DELAY = 2.0
GNEWS_EDITIONS = [("id", "ID", "ID:id"), ("en", "US", "US:en")]   # (hl, gl, ceid)
GNEWS_CAP = 95                      # Google RSS maksimal ~100 item/query -> belah irisan bila mendekati
SITE_CLAUSE = "(site:detik.com OR site:kompas.com OR site:liputan6.com OR site:sindonews.com OR site:tempo.co)"
BING_URL = "https://www.bing.com/news/search"
BING_DELAY = 2.0
BING_MAX_PAGES = 20
BING_MARKETS = ["id-ID", "en-US"]
YT_TOP = 30             # video teratas per topik
YT_COMMENTS = 80       # maks komentar valid per video
YT_MAX_TOTAL = 1500     # batas total record YouTube (video + komentar) per topik
YT_SCAN = 150           # maks komentar dipindai per video (agar sempat menyaring rentang tanggal)
YT_DELAY = 1.5
YT_WORKERS = 4
ZERO_METRICS = {"views": 0, "likes": 0, "comments": 0}
MAX_PORTAL_PAGES = 15
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept-Language": "id-ID,id;q=0.9,en;q=0.8",
}
REQUIRED_KEYS = {"tema", "topic", "id", "content_hash", "source_domain", "title",
                 "snippet", "url", "published_at", "collected_at", "tone", "kind", "metrics"}

STATS = Counter()  # STATS["http_fail"] dipakai agar hasil kosong akibat error tidak di-checkpoint

# ----------------------------------------------------------------------------- util waktu
MONTHS = {
    "jan": 1, "januari": 1, "january": 1, "feb": 2, "februari": 2, "february": 2,
    "mar": 3, "maret": 3, "march": 3, "apr": 4, "april": 4, "mei": 5, "may": 5,
    "jun": 6, "juni": 6, "june": 6, "jul": 7, "juli": 7, "july": 7,
    "agu": 8, "agt": 8, "agustus": 8, "aug": 8, "august": 8,
    "sep": 9, "sept": 9, "september": 9, "okt": 10, "oct": 10, "oktober": 10, "october": 10,
    "nov": 11, "november": 11, "des": 12, "dec": 12, "desember": 12, "december": 12,
}
TZ_ABBR = {"WIB": 7, "WITA": 8, "WIT": 9}
ISO_RE = re.compile(r"(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?(?:\.\d+)?\s*(Z|[+-]\d{2}:?\d{2})?")
NUM_RE = re.compile(r"(\d{1,2})/(\d{1,2})/(\d{4})(?:[,\s-]+(\d{1,2})[:.](\d{2}))?")
TXT_RE = re.compile(r"(\d{1,2})\s+([A-Za-z]{3,9})\.?\s+(\d{4})(?:[,\s|\-–]+(?:pukul\s+)?(\d{1,2})[:.](\d{2}))?")


def fmt_ts(dt):
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def now_ts():
    return fmt_ts(datetime.now(UTC))  # hanya untuk collected_at, BUKAN published_at


def parse_gdelt_date(s):
    try:
        return datetime.strptime(str(s).strip(), "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
    except (ValueError, TypeError):
        return None


def parse_date_text(text):
    """Parse tanggal dari teks bebas -> datetime UTC, atau None. TANPA fallback ke now()."""
    if not text:
        return None
    text = str(text)
    tz_m = re.search(r"\b(WIB|WITA|WIT)\b", text)
    local_tz = timezone(timedelta(hours=TZ_ABBR[tz_m.group(1)] if tz_m else 7))
    try:
        m = ISO_RE.search(text)
        if m:
            y, mo, d, hh, mi, ss, tz = m.groups()
            if tz == "Z":
                tzi = UTC
            elif tz:
                sign = 1 if tz[0] == "+" else -1
                digits = tz[1:].replace(":", "")
                tzi = timezone(sign * timedelta(hours=int(digits[:2]), minutes=int(digits[2:])))
            else:
                tzi = local_tz
            return datetime(int(y), int(mo), int(d), int(hh), int(mi), int(ss or 0), tzinfo=tzi).astimezone(UTC)
        m = NUM_RE.search(text)
        if m:
            d, mo, y, hh, mi = m.groups()
            return datetime(int(y), int(mo), int(d), int(hh or 0), int(mi or 0), tzinfo=local_tz).astimezone(UTC)
        for m in TXT_RE.finditer(text):
            d, mon, y, hh, mi = m.groups()
            mo = MONTHS.get(mon.lower())
            if mo:
                return datetime(int(y), mo, int(d), int(hh or 0), int(mi or 0), tzinfo=local_tz).astimezone(UTC)
    except ValueError:
        return None
    return None


# ----------------------------------------------------------------------------- util teks/URL
TRACK_PREFIXES = ("utm_",)
TRACK_PARAMS = {"fbclid", "gclid", "dclid", "msclkid", "yclid", "igshid", "mc_cid", "mc_eid",
                "_ga", "gbraid", "wbraid", "ttclid", "twclid", "spm", "cmpid", "ref_src"}
SPAM_RE = re.compile(
    r"(slot\s*gacor|slot\s*\d{2,}|situs\s+slot|togel|bandar\s+(togel|bola|judi)|sbobet|maxwin|"
    r"rtp\s+slot|judi\s+bola\s+online|agen\s+(judi|slot|togel)|daftar\s+(slot|situs\s+judi)|"
    r"link\s+alternatif|casino\s+online|poker\s+online|toto\s+macau|\bgacor\b)", re.I)
POS_WORDS = set("naik menang sukses berhasil positif untung rekor apresiasi pulih membaik bangkit prestasi "
                "juara damai selamat win success record growth rise gain recover peace".split())
NEG_WORDS = set("tewas korban meninggal korupsi bencana banjir gempa erupsi kebakaran gagal turun rugi krisis "
                "demo ricuh ditangkap tersangka bocor gangguan error hoaks keracunan kecelakaan pencemaran "
                "dead death killed crisis crash fail loss fire flood quake arrest scandal".split())


def clean_url(url):
    try:
        p = urlparse((url or "").strip())
    except ValueError:
        return None
    if p.scheme not in ("http", "https") or not p.netloc:
        return None
    q = [(k, v) for k, v in parse_qsl(p.query, keep_blank_values=True)
         if not k.lower().startswith(TRACK_PREFIXES) and k.lower() not in TRACK_PARAMS]
    host = p.netloc.lower()
    if host.startswith("www."):
        host = host[4:]
    path = p.path.rstrip("/") or "/"
    return urlunparse((p.scheme, host, path, "", urlencode(q), ""))


def norm_text(s):
    return re.sub(r"\s+", " ", s or "").strip()


SLD = {"co", "com", "or", "go", "ac", "net", "org", "web", "my", "sch"}


def reg_domain(host):
    """news.detik.com -> detik.com ; www.bbc.co.uk -> bbc.co.uk (supaya domain seragam antar-sumber)."""
    host = (host or "").strip()
    if "://" in host:
        host = urlparse(host).netloc
    host = host.lower().split(":")[0].strip(".")
    if host.startswith("www."):
        host = host[4:]
    parts = host.split(".")
    if len(parts) >= 3 and parts[-2] in SLD and len(parts[-1]) == 2:
        return ".".join(parts[-3:])
    return ".".join(parts[-2:]) if len(parts) >= 2 else host


def title_key(title):
    return re.sub(r"\W+", " ", title.lower()).strip()


def strip_suffix(title, source=None):
    """Hapus akhiran nama media, mis. 'Judul - CNN Indonesia' -> 'Judul'."""
    t = norm_text(title)
    if source:
        for sep in (" - ", " | ", " – ", " — "):
            suf = sep + source.strip()
            if t.lower().endswith(suf.lower()):
                return t[: -len(suf)].rstrip()
        return t
    m = re.match(r"^(.*\S)\s[-|–—]\s([^-|–—]{2,40})$", t)
    return m.group(1) if m and len(m.group(1)) >= 15 and len(m.group(2).split()) <= 6 else t


def parse_rfc822(s):
    try:
        dt = parsedate_to_datetime((s or "").strip())
    except (TypeError, ValueError, IndexError):
        return None
    if dt is None:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def lexicon_tone(text):
    """Skor tone sederhana (-10..10) berbasis leksikon; ArtList GDELT tidak menyertakan tone per artikel."""
    words = re.findall(r"\w+", text.lower())
    if not words:
        return 0.0
    pos = sum(w in POS_WORDS for w in words)
    neg = sum(w in NEG_WORDS for w in words)
    return round(max(-10.0, min(10.0, 100.0 * (pos - neg) / len(words))), 2)


def keyword_tokens(kw):
    return [t for t in re.findall(r"\w+", kw.lower()) if t not in {"di", "dan", "yang", "ke", "dari", "the", "of"}]


# ----------------------------------------------------------------------------- koleksi per topik
class Collector:
    def __init__(self, tema, slug, keyword):
        self.tema, self.slug, self.keyword = tema, slug, keyword
        self.tokens = keyword_tokens(keyword)
        self.urls, self.hashes, self.records, self.n_news = set(), set(), [], 0
        self.lock = threading.RLock()

    def relevant(self, text):
        if not self.tokens:
            return True
        hit = 0
        for t in self.tokens:
            if len(t) <= 3:
                hit += bool(re.search(r"\b" + re.escape(t) + r"\b", text))
            else:
                hit += t in text
        return hit / len(self.tokens) >= 0.6

    @property
    def full(self):
        """Ceiling 8000 berlaku untuk berita saja; video/komentar YouTube punya batas sendiri."""
        return self.n_news >= MAX_PER_TOPIC

    def add(self, *args, **kwargs):
        with self.lock:                       # thread-safe: dedup + penghitung record
            return self._add(*args, **kwargs)

    def _add(self, title, snippet, url, published, domain=None, source_name=None,
             kind="news", metrics=None, extra=None, hash_key=None):
        if published is None or (kind == "news" and self.full):   # strict date: tanpa tanggal -> buang
            return False
        if not (START <= published <= END):
            return False
        title = strip_suffix(title, source_name) if kind == "news" else norm_text(title)
        snippet = norm_text(snippet)
        if len(title) < (3 if kind == "comment" else 10):
            return False
        cu = clean_url(url)
        if not cu:
            return False
        text = f"{title} {snippet}".lower()
        if SPAM_RE.search(text) or (kind != "comment" and not self.relevant(text)):
            return False
        dom = reg_domain(domain or urlparse(cu).netloc) if kind == "news" else norm_text(domain) or "youtube.com"
        chash = hashlib.md5((hash_key or f"{dom}|{title_key(title)}").encode("utf-8")).hexdigest()
        if cu in self.urls or chash in self.hashes:
            return False
        self.urls.add(cu)
        self.hashes.add(chash)
        self.n_news += kind == "news"
        rec = {
            "tema": self.tema, "topic": self.slug, "kind": kind,
            "id": hashlib.md5(cu.encode("utf-8")).hexdigest()[:16],
            "content_hash": chash, "source_domain": dom, "title": title[:300], "snippet": snippet[:500],
            "url": cu, "published_at": fmt_ts(published), "collected_at": now_ts(),
            "tone": lexicon_tone(text), "metrics": dict(metrics or ZERO_METRICS),
        }
        rec.update(extra or {})
        self.records.append(rec)
        return True


# ----------------------------------------------------------------------------- GDELT
_last_gdelt = [0.0]


def gdelt_request(session, params):
    for attempt in range(1, 7):
        wait = GDELT_DELAY - (time.time() - _last_gdelt[0])
        if wait > 0:
            time.sleep(wait)
        _last_gdelt[0] = time.time()
        try:
            r = session.get(GDELT_URL, params=params, timeout=60)
        except requests.RequestException as e:
            print(f"    [GDELT] error jaringan ({e.__class__.__name__}), retry {attempt}/6")
            time.sleep(5 * attempt)
            continue
        if r.status_code == 429:
            print(f"    [GDELT] HTTP 429, tunggu {20 * attempt}s")
            time.sleep(20 * attempt)
            continue
        if r.status_code != 200:
            time.sleep(5 * attempt)
            continue
        if not r.text.strip():
            return []
        try:
            return r.json().get("articles", []) or []
        except ValueError:
            time.sleep(10 * attempt)  # biasanya pesan "limit requests" berupa teks
    STATS["http_fail"] += 1
    return []


def make_slices():
    step = timedelta(days=SLICE_DAYS)
    out = []
    for i in range(N_SLICES):
        s = START + i * step
        e = END if i == N_SLICES - 1 else s + step - timedelta(seconds=1)
        out.append((s, e))
    return out


def gdelt_slice(session, col, s, e):
    if col.full:
        return
    params = {"query": f'"{col.keyword}"', "mode": "ArtList", "format": "json", "maxrecords": 250,
              "sort": "DateDesc", "startdatetime": s.strftime("%Y%m%d%H%M%S"),
              "enddatetime": e.strftime("%Y%m%d%H%M%S")}
    arts = gdelt_request(session, params)
    added = 0
    for a in arts:
        added += col.add(a.get("title", ""), "", a.get("url", ""), parse_gdelt_date(a.get("seendate")))
    print(f"    [GDELT] {s:%Y-%m-%d}..{e:%Y-%m-%d}: raw={len(arts)} baru={added}")
    if len(arts) >= 250 and (e - s) > timedelta(days=1):   # terpotong limit -> belah irisan
        mid = s + (e - s) / 2
        mid = mid.replace(microsecond=0)
        gdelt_slice(session, col, s, mid)
        gdelt_slice(session, col, mid + timedelta(seconds=1), e)


# ----------------------------------------------------------------------------- portal Indonesia
PORTALS = {
    "detik": ("https://www.detik.com/search/searchall",
              lambda kw, p: {"query": kw, "sortby": "time", "page": p,
                             "fromdatex": "01/06/2026", "todatex": "30/11/2026"}),
    "kompas": ("https://search.kompas.com/search",
               lambda kw, p: {"q": kw, "page": p}),
    "antara": ("https://www.antaranews.com/search",
               lambda kw, p: {"q": kw, "page": p}),
}


def http_get(session, url, params):
    for attempt in range(1, 4):
        try:
            r = session.get(url, params=params, timeout=30)
        except requests.RequestException:
            time.sleep(3 * attempt)
            continue
        if r.status_code == 429:
            time.sleep(30 * attempt)
            continue
        if r.status_code == 200:
            return r
        if r.status_code in (403, 404):
            break
        time.sleep(3 * attempt)
    STATS["http_fail"] += 1
    return None


def extract_date(box):
    tag = box.select_one("[d-time]")
    if tag:
        try:
            ts = int(tag["d-time"])
            if 1_000_000_000 < ts < 4_000_000_000:
                return datetime.fromtimestamp(ts, UTC)
        except (ValueError, TypeError):
            pass
    t = box.select_one("time[datetime]")
    if t:
        d = parse_date_text(t.get("datetime"))
        if d:
            return d
    return parse_date_text(box.get_text(" ", strip=True))


def extract_items(html, page_url):
    soup = BeautifulSoup(html, "html.parser")
    items, seen = [], set()
    for box in soup.select("article, div.articleItem, div.media, div.card__post, li, "
                           "div.list-content__item, div.latest__item"):
        a = box.select_one("h1 a, h2 a, h3 a, h4 a, a.media__link, a[class*=title]")
        if a is None or not a.get("href"):
            continue
        href = urljoin(page_url, a["href"])
        title = norm_text(a.get_text(" ", strip=True))
        if len(title) < 20 or href in seen:
            continue
        seen.add(href)
        p = box.select_one("p, .media__desc, .articleLead, .latest__subtitle")
        items.append((title, norm_text(p.get_text(" ", strip=True)) if p else "", href, extract_date(box)))
    return items


def _first_date(el, sels):
    for sel in sels:
        for node in el.select(sel):
            for attr in ("d-time", "title", "data-date"):
                v = node.get(attr)
                if not v:
                    continue
                if attr == "d-time":
                    try:
                        ts = int(v)
                        if 1_000_000_000 < ts < 4_000_000_000:
                            return datetime.fromtimestamp(ts, UTC)
                    except ValueError:
                        pass
                else:
                    d = parse_date_text(v)
                    if d:
                        return d
            d = parse_date_text(node.get_text(" ", strip=True))
            if d:
                return d
    return None


def _link_title(card, title_sel):
    t = card.select_one(title_sel)
    a = None
    if t is not None:
        a = t if t.name == "a" else (t.find("a") or t.find_parent("a"))
    if a is None or not a.get("href"):
        a = card.select_one("a[href]")
    return t, a


def extract_items_detik(html, page_url):
    soup = BeautifulSoup(html, "html.parser")
    items, seen = [], set()
    for card in soup.select("article"):
        t, a = _link_title(card, ".media__title a, .media__title")
        if t is None or a is None or not a.get("href"):
            continue
        href, title = urljoin(page_url, a["href"]), norm_text(t.get_text(" ", strip=True))
        if len(title) < 15 or href in seen:
            continue
        seen.add(href)
        p = card.select_one(".media__desc")
        items.append((title, norm_text(p.get_text(" ", strip=True)) if p else "", href,
                      _first_date(card, [".media__date span[title]", ".media__date span[d-time]",
                                         ".media__date span[data-date]", ".media__date"])))
    return items or extract_items(html, page_url)


def extract_items_kompas(html, page_url):
    soup = BeautifulSoup(html, "html.parser")
    items, seen = [], set()
    for card in soup.select(".articleList .articleItem"):
        t, a = _link_title(card, ".articleTitle")
        if t is None or a is None or not a.get("href"):
            continue
        href, title = urljoin(page_url, a["href"]), norm_text(t.get_text(" ", strip=True))
        if len(title) < 15 or href in seen:
            continue
        seen.add(href)
        p = card.select_one(".articleLead, p")
        items.append((title, norm_text(p.get_text(" ", strip=True)) if p else "", href,
                      _first_date(card, [".articlePost-date"])))
    return items or extract_items(html, page_url)


PARSERS = {"detik": extract_items_detik, "kompas": extract_items_kompas}


def crawl_portal(session, col, name):
    url, pf = PORTALS[name]
    empty_streak, undated_streak, seen_raw, total_added = 0, 0, set(), 0
    for page in range(1, MAX_PORTAL_PAGES + 1):
        if col.full:
            break
        time.sleep(PORTAL_DELAY)
        r = http_get(session, url, pf(col.keyword, page))
        items = PARSERS.get(name, extract_items)(r.text, r.url) if r is not None else []
        new_items = [it for it in items if it[2] not in seen_raw]
        seen_raw.update(it[2] for it in items)
        if not new_items:                   # batch kosong (tanpa item baru)
            empty_streak += 1
            if empty_streak >= 2:
                break
            continue
        empty_streak = 0
        dated = [it[3] for it in new_items if it[3]]
        if not dated:                       # ada item tapi tak satu pun tanggalnya terbaca
            undated_streak += 1
            if undated_streak >= 5:
                break
            continue
        undated_streak = 0
        for title, snip, href, dt in new_items:
            total_added += col.add(title, snip, href, dt)
        if max(dated) < START:              # sudah melewati batas bawah 1 Juni 2026
            break
    print(f"    [{name}] halaman={page} baru={total_added}")


# ----------------------------------------------------------------------------- RSS (Google News & Bing News)
def parse_rss(content):
    try:
        root = ET.fromstring(content)
    except ET.ParseError:
        return []
    out = []
    for it in root.iter("item"):
        d = {"title": "", "link": "", "pub": "", "desc": "", "source": "", "source_url": ""}
        for ch in it:
            tag = ch.tag.split("}")[-1].lower()
            if tag == "title":
                d["title"] = ch.text or ""
            elif tag == "link":
                d["link"] = (ch.text or "").strip()
            elif tag == "pubdate":
                d["pub"] = ch.text or ""
            elif tag == "description":
                d["desc"] = ch.text or ""
            elif tag == "source":
                d["source"] = (ch.text or "").strip()
                d["source_url"] = ch.get("url", "") or ""
        out.append(d)
    return out


def rss_snippet(desc, title, source):
    txt = norm_text(BeautifulSoup(desc or "", "html.parser").get_text(" "))
    for junk in (title, source):
        if junk and junk in txt:
            txt = txt.replace(junk, " ")
    txt = norm_text(txt)
    return txt if len(txt) >= 25 else ""


def gnews_months():
    edges = [date(2026, m, 1) for m in range(6, 12)] + [date(2026, 12, 1)]
    return list(zip(edges[:-1], edges[1:]))      # 6 irisan: [1 Jun,1 Jul) ... [1 Nov,1 Des)


def gnews_slice(session, col, ed, d0, d1, site=False, allow_split=True):
    if col.full:
        return
    hl, gl, ceid = ed
    time.sleep(GNEWS_DELAY)
    q = f"{col.keyword}{(' ' + SITE_CLAUSE) if site else ''} after:{d0:%Y-%m-%d} before:{d1:%Y-%m-%d}"
    r = http_get(session, GNEWS_URL, {"q": q, "hl": hl, "gl": gl, "ceid": ceid})
    items = parse_rss(r.content) if r is not None else []
    added = 0
    for it in items:
        added += col.add(it["title"], rss_snippet(it["desc"], it["title"], it["source"]), it["link"],
                         parse_rfc822(it["pub"]), domain=it["source_url"] or None, source_name=it["source"])
    print(f"    [{'GNews-5Portal' if site else 'GNews-' + hl}] {d0}..{d1}: raw={len(items)} baru={added}")
    span = (d1 - d0).days
    if allow_split and len(items) >= GNEWS_CAP and span > 1:     # mendekati cap 100 -> belah irisan
        mid = d0 + timedelta(days=span // 2)
        gnews_slice(session, col, ed, d0, mid, site, allow_split)
        gnews_slice(session, col, ed, mid, d1, site, allow_split)


def crawl_gnews(session, col):
    for ed in GNEWS_EDITIONS:
        for d0, d1 in gnews_months():
            gnews_slice(session, col, ed, d0, d1)
    for d0, d1 in gnews_months():          # GNews-5Portal: kueri site: khusus 5 portal nasional (edisi ID)
        gnews_slice(session, col, GNEWS_EDITIONS[0], d0, d1, site=True, allow_split=False)


def unwrap_bing(link):
    p = urlparse(link)
    if "bing.com" in p.netloc:
        u = parse_qs(p.query).get("url", [None])[0]
        if u:
            return u
    return link


def crawl_bing(session, col):
    for mkt in BING_MARKETS:
        first, empty, added, seen = 0, 0, 0, set()
        for _ in range(BING_MAX_PAGES):
            if col.full:
                break
            time.sleep(BING_DELAY)
            r = http_get(session, BING_URL, {"q": col.keyword, "format": "rss", "mkt": mkt, "setlang": mkt,
                                            "count": 50, "first": first, "qft": 'sortbydate="1"'})
            items = parse_rss(r.content) if r is not None else []
            new = [it for it in items if it["link"] and it["link"] not in seen]
            seen.update(it["link"] for it in new)
            if not new:
                empty += 1
                if empty >= 2:
                    break
                continue
            empty = 0
            first += len(items)
            for it in new:
                added += col.add(it["title"], rss_snippet(it["desc"], it["title"], it["source"]),
                                 unwrap_bing(it["link"]), parse_rfc822(it["pub"]), source_name=it["source"])
        print(f"    [Bing-{mkt}] baru={added}")


# ----------------------------------------------------------------------------- YouTube (tanpa API key)
scrapetube = None
YoutubeCommentDownloader = None
SORT_MAP = {}


def load_youtube_libs():
    global scrapetube, YoutubeCommentDownloader, SORT_MAP
    try:
        import scrapetube as _st
        from youtube_comment_downloader import YoutubeCommentDownloader as _dl, SORT_BY_POPULAR, SORT_BY_RECENT
    except ImportError:
        sys.exit("Library YouTube belum terpasang: pip install scrapetube youtube-comment-downloader")
    scrapetube, YoutubeCommentDownloader = _st, _dl
    SORT_MAP = {"popular": SORT_BY_POPULAR, "recent": SORT_BY_RECENT}


def parse_count(x):
    """'1.234' / '1,2 rb' / '3.4K' / '2 jt' -> int. Gagal -> 0."""
    m = re.match(r"\s*([\d.,]+)\s*(ribu|rb|k|juta|jt|m|miliar)?", str(x or "").lower())
    if not m:
        return 0
    num, suf = m.groups()
    try:
        if suf:
            mult = {"ribu": 1e3, "rb": 1e3, "k": 1e3, "juta": 1e6, "jt": 1e6, "m": 1e6, "miliar": 1e9}[suf]
            return int(float(num.replace(",", ".")) * mult)
        return int(re.sub(r"[.,]", "", num))
    except ValueError:
        return 0


def runs_text(x):
    if not isinstance(x, dict):
        return ""
    return x["simpleText"] if "simpleText" in x else "".join(r.get("text", "") for r in x.get("runs", []))


def extract_json_var(html, name):
    m = re.search(name + r"\s*=\s*", html)
    if not m:
        return None
    try:
        return json.JSONDecoder().raw_decode(html[m.end():])[0]
    except ValueError:
        return None


def walk(o):
    if isinstance(o, dict):
        yield o
        for v in o.values():
            yield from walk(v)
    elif isinstance(o, list):
        for v in o:
            yield from walk(v)


def video_published(pr):
    mf = ((pr or {}).get("microformat") or {}).get("playerMicroformatRenderer") or {}
    for k in ("publishDate", "uploadDate"):
        v = mf.get(k)
        if not v:
            continue
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", v):
            try:
                return datetime.strptime(v, "%Y-%m-%d").replace(tzinfo=UTC)
            except ValueError:
                continue
        d = parse_date_text(v)
        if d:
            return d
    return None


def yt_likes(html):
    for pat in (r'"likeCount":"?(\d+)"?', r"like this video along with ([\d.,]+) other people",
                r'"label":"([\d.,]+\s?(?:[KkMm]|rb|jt)?)\s+(?:likes?|suka)'):
        m = re.search(pat, html)
        if m:
            return parse_count(m.group(1))
    return 0


def yt_comment_count(data, html):
    for d in walk(data or {}):
        h = d.get("engagementPanelTitleHeaderRenderer")
        if h and runs_text(h.get("title")).strip().lower() in ("comments", "komentar"):
            t = runs_text(h.get("contextualInfo"))
            if t:
                return parse_count(t)
        ch = d.get("commentsEntryPointHeaderRenderer")
        if ch and runs_text(ch.get("commentCount")):
            return parse_count(runs_text(ch["commentCount"]))
    m = re.search(r'"commentCount":\{"simpleText":"([^"]+)"', html) or re.search(r'"commentCount":"(\d+)"', html)
    return parse_count(m.group(1)) if m else 0


def crawl_youtube(session, col, args):
    try:
        vids = list(scrapetube.get_search(col.keyword, limit=YT_TOP, sort_by=args.yt_sort))
    except Exception as e:
        print(f"    [YouTube] pencarian gagal ({e.__class__.__name__})")
        STATS["http_fail"] += 1
        return
    cands = [v for v in vids if v.get("videoId")
             and not any(w in runs_text(v.get("publishedTimeText")).lower() for w in ("year", "tahun"))]
    total = len(cands)
    lock = threading.Lock()
    state = {"yt": 0, "vid": 0, "com": 0}      # "yt" = video + komentar (termasuk reservasi komentar)

    def worker(v):
        vid = v["videoId"]
        with lock:
            if state["yt"] >= YT_MAX_TOTAL:
                return
        sess = requests.Session()
        sess.headers.update(HEADERS)
        sess.cookies.set("CONSENT", "YES+1", domain=".youtube.com")
        time.sleep(YT_DELAY)
        r = http_get(sess, "https://www.youtube.com/watch", {"v": vid, "hl": "en"})
        if r is None:
            return
        pr = extract_json_var(r.text, "ytInitialPlayerResponse")
        pub = video_published(pr)                              # strict: gagal parse -> buang
        if pub is None or not (START <= pub <= END):
            return
        vd = (pr or {}).get("videoDetails") or {}
        channel = vd.get("author") or runs_text(v.get("ownerText")) or runs_text(v.get("longBylineText"))
        title = vd.get("title") or runs_text(v.get("title"))
        snippet = (vd.get("shortDescription") or runs_text(v.get("descriptionSnippet")))[:300]
        metrics = {"views": parse_count(vd.get("viewCount", 0)), "likes": yt_likes(r.text),
                   "comments": yt_comment_count(extract_json_var(r.text, "ytInitialData"), r.text)}
        url = f"https://www.youtube.com/watch?v={vid}"
        with lock:
            if state["yt"] >= YT_MAX_TOTAL:
                return
            state["yt"] += 1                                   # reservasi 1 slot untuk video
        if not col.add(title, snippet, url, pub, domain=channel, kind="video", metrics=metrics,
                       extra={"video_id": vid}, hash_key=f"yt|{vid}"):
            with lock:
                state["yt"] -= 1
            return
        with lock:
            state["vid"] += 1
            limit = max(0, min(YT_COMMENTS, YT_MAX_TOTAL - state["yt"]))
            state["yt"] += limit                               # reservasi jatah komentar
        got = 0
        if limit:
            try:
                gen = YoutubeCommentDownloader().get_comments_from_url(url, sort_by=SORT_MAP[args.yt_comment_sort])
                for c in islice(gen, YT_SCAN):
                    cid = c.get("cid")
                    try:
                        cpub = datetime.fromtimestamp(float(c.get("time_parsed")), UTC)
                    except (TypeError, ValueError, OverflowError, OSError):
                        continue                               # tanpa time_parsed valid -> buang
                    if cid and col.add(c.get("text", ""), "", f"{url}&lc={cid}", cpub, domain=channel,
                                       kind="comment", metrics={"views": 0, "likes": parse_count(c.get("votes")),
                                                                "comments": 0},
                                       extra={"video_id": vid}, hash_key=f"ytc|{cid}"):
                        got += 1
                        if got >= limit:
                            break
            except Exception as e:
                print(f"    [YouTube] komentar {vid} gagal ({e.__class__.__name__})", flush=True)
        with lock:
            state["yt"] -= limit - got                         # kembalikan jatah yang tak terpakai
            state["com"] += got

    done = 0
    with ThreadPoolExecutor(max_workers=YT_WORKERS) as ex:
        for f in as_completed([ex.submit(worker, v) for v in cands]):
            try:
                f.result()
            except Exception as e:
                print(f"    [YouTube] worker error ({e.__class__.__name__}: {e})", flush=True)
            done += 1
            if done % 5 == 0 or done == total:
                print(f"    [YouTube] progres {done}/{total} video...", flush=True)
    print(f"    [YouTube] kandidat={len(vids)} video={state['vid']} komentar={state['com']}")


# ----------------------------------------------------------------------------- I/O
def read_topics(path):
    topics = []
    with open(path, encoding="utf-8") as f:
        for ln in f:
            ln = ln.strip()
            if not ln or ln.startswith("#"):
                continue
            parts = [x.strip() for x in ln.split("|")]
            if len(parts) < 3 or not all(parts[:3]):
                print(f"[WARN] baris dilewati: {ln}")
                continue
            topics.append((parts[0], re.sub(r"[^\w\-]", "_", parts[1]), parts[2]))
    return topics


def load_valid(path):
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return None
    if not isinstance(data, list) or (data and not REQUIRED_KEYS <= set(data[0])):
        return None
    return data


def save_json(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    os.replace(tmp, path)


def write_audit(topics, raw_dir, audit_path):
    data = {slug: (load_valid(os.path.join(raw_dir, f"{slug}.json")) or []) for _, slug, _ in topics}
    url_count = Counter(u for recs in data.values() for u in {r["url"] for r in recs})
    rows = []
    for tema, slug, _ in topics:
        recs = data[slug]
        dates = sorted(r["published_at"] for r in recs)
        active = len({d[:10] for d in dates})
        rows.append({
            "tema": tema, "topic": slug,
            "news_records": sum(r.get("kind", "news") == "news" for r in recs),
            "yt_video_records": sum(r.get("kind") == "video" for r in recs),
            "yt_comment_records": sum(r.get("kind") == "comment" for r in recs),
            "total_records": len(recs),
            "min_date": dates[0] if dates else "", "max_date": dates[-1] if dates else "",
            "active_days": active,
            "cross_topic_duplicate_urls": sum(1 for u in {r["url"] for r in recs} if url_count[u] > 1),
            "status": "LOW_DATA" if len(recs) < 25 or active < 4 else "OK",
        })
    with open(audit_path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()) if rows else ["tema"])
        w.writeheader()
        w.writerows(rows)
    print(f"\n[AUDIT] {audit_path}: {sum(r['status'] == 'OK' for r in rows)} OK, "
          f"{sum(r['status'] == 'LOW_DATA' for r in rows)} LOW_DATA dari {len(rows)} topik")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topics", default="topics.txt")
    ap.add_argument("--raw-dir", default="raw_data")
    ap.add_argument("--audit", default="crawl_audit.csv")
    ap.add_argument("--skip-gdelt", action="store_true")
    ap.add_argument("--skip-google", action="store_true")
    ap.add_argument("--skip-bing", action="store_true")
    ap.add_argument("--skip-portals", action="store_true")
    ap.add_argument("--skip-youtube", action="store_true")
    ap.add_argument("--yt-sort", default="relevance", choices=["relevance", "upload_date", "view_count", "rating"])
    ap.add_argument("--yt-comment-sort", default="popular", choices=["popular", "recent"])
    args = ap.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    os.makedirs(args.raw_dir, exist_ok=True)
    if not args.skip_youtube:
        load_youtube_libs()
    topics = read_topics(args.topics)
    session = requests.Session()
    session.headers.update(HEADERS)
    print(f"{len(topics)} topik dari {args.topics}")
    try:
        for i, (tema, slug, kw) in enumerate(topics, 1):
            path = os.path.join(args.raw_dir, f"{slug}.json")
            if load_valid(path) is not None:
                print(f"[{i}/{len(topics)}] SKIP {slug} (checkpoint valid)")
                continue
            print(f"[{i}/{len(topics)}] {tema} | {slug} | '{kw}'")
            STATS["http_fail"] = 0
            col = Collector(tema, slug, kw)
            if not args.skip_gdelt:
                for s, e in make_slices():
                    gdelt_slice(session, col, s, e)
            if not args.skip_google:
                crawl_gnews(session, col)
            if not args.skip_bing:
                crawl_bing(session, col)
            if not args.skip_portals:
                for name in PORTALS:
                    crawl_portal(session, col, name)
            if not args.skip_youtube:
                crawl_youtube(session, col, args)
            if not col.records and STATS["http_fail"]:
                print(f"    [GAGAL] 0 artikel + {STATS['http_fail']} request gagal -> TIDAK disimpan (agar bisa diulang)")
                continue
            recs = sorted(col.records, key=lambda r: r["published_at"])
            save_json(path, recs)
            print(f"    -> {len(recs)} artikel disimpan ke {path}")
    except KeyboardInterrupt:
        print("\n[STOP] dihentikan pengguna; checkpoint topik selesai tetap aman.")
    finally:
        write_audit(topics, args.raw_dir, args.audit)


if __name__ == "__main__":
    main()