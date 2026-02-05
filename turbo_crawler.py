import asyncio
import aiohttp
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urlparse, urlunparse
import re
import json
import os
import time
import sys
import random
from datetime import datetime

# Random User Agents
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Edge/120.0.0.0",
]

# --- KONFIGURACE ---
OUTPUT_FILE = "articles.jsonl"
MAX_SIZE = 3 * 1024 ** 3  # 3 GB

# Vice subdomen vcetne regionalnich pro lepsi pokryti
ALLOWED_DOMAINS = (
    "www.idnes.cz", "idnes.cz",
    "zpravy.idnes.cz", "ekonomika.idnes.cz", "sport.idnes.cz",
    "technet.idnes.cz", "kultura.idnes.cz", "revue.idnes.cz",
    "bydleni.idnes.cz", "auto.idnes.cz", "ona.idnes.cz",
    "cestovani.idnes.cz", "hobby.idnes.cz", "xman.idnes.cz",
    # Regionalni
    "brno.idnes.cz", "hradec.idnes.cz", "olomouc.idnes.cz",
    "pardubice.idnes.cz", "plzen.idnes.cz", "liberec.idnes.cz",
    "vary.idnes.cz", "budejovice.idnes.cz", "jihlava.idnes.cz",
    "zlin.idnes.cz", "usti.idnes.cz", "ostrava.idnes.cz", "praha.idnes.cz"
)

ARTICLE_RE = re.compile(r"A\d{6}_\d{6}")
LINK_RE = re.compile(r'href=["\']([^"\']+)["\']')

# TURBO - optimalizovano pro stabilitu
NUM_WORKERS = 400
CONNECTION_LIMIT = 400
TIMEOUT = 15
RETRY_DELAY = 0.3
REQUEST_DELAY = 0

COOKIES = {
    "dCMP": "mafra=1111,all=1,reklama=1,part=0,cpex=1,google=1,gemius=1,id5=1,next=0000,onlajny=0000,jenzeny=0000,"
            "databazeknih=0000,autojournal=0000,skodahome=0000,skodaklasik=0000,groupm=1,piano=1,seznam=1,geozo=0,"
            "czaid=1,click=1,verze=2"
}

# Globalni
visited_urls = set()
stored_urls = set()
article_queue = asyncio.Queue()  # Prioritni - clanky
list_queue = asyncio.Queue()     # Sekundarni - seznamy
saved_count = 0
total_fetched = 0
error_count = 0
write_lock = asyncio.Lock()
running = True
start_time = None


def log(msg):
    print(msg, flush=True)


def normalize(url: str) -> str:
    p = urlparse(url)
    return urlunparse((p.scheme or "https", p.netloc, p.path.rstrip('/'), "", "", ""))


def is_article(url: str) -> bool:
    if not ARTICLE_RE.search(url):
        return False
    path = urlparse(url).path.lower()
    if any(x in path for x in ["/foto", "/diskuse", "/video", "/hry/", "/serialy/", "/premium/", "/epaper", "/galerie"]):
        return False
    return True


def extract_links_fast(html: str, base_url: str) -> list:
    """Rychla extrakce linku pomoci regex - bez BeautifulSoup"""
    links = []
    base_domain = urlparse(base_url).netloc
    
    for match in LINK_RE.finditer(html):
        href = match.group(1)
        if href.startswith('/'):
            # Pouzit stejnou domenu jako base_url
            full = f"https://{base_domain}{href}"
        elif href.startswith('http'):
            full = href
        else:
            continue
        
        norm = normalize(full)
        parsed = urlparse(norm)
        # Akceptovat vsechny idnes.cz domeny
        if parsed.netloc.endswith('idnes.cz') and norm not in visited_urls:
            links.append(norm)
    return links


def parse_article(url: str, html: str) -> dict | None:
    soup = BeautifulSoup(html, "lxml")

    title_tag = soup.find("h1")
    if not title_tag:
        return None

    path_parts = urlparse(url).path.split('/')
    kategorie = path_parts[1] if len(path_parts) > 1 else "zpravy"

    komentare = 0
    disc = soup.select_one("a.btndsc span")
    if disc:
        m = re.search(r"(\d+)", disc.get_text())
        if m:
            komentare = int(m.group(1))

    foto_count = len(soup.select("div#art-text img, div.art-full img"))
    
    paragraphs = [p.get_text(" ", strip=True) for p in soup.select("div#art-text p, div.art-text p")]
    obsah = "\n".join(paragraphs).strip()
    if not obsah:
        return None

    datum = datetime.now().isoformat()
    meta_date = soup.find("meta", {"property": "article:published_time"})
    if meta_date and meta_date.get("content"):
        datum = meta_date["content"]

    return {
        "nadpis": title_tag.get_text(strip=True),
        "kategorie": kategorie,
        "pocet_komentaru": komentare,
        "pocet_fotek": foto_count,
        "obsah": obsah,
        "datum_vytvoreni": datum,
        "url": url
    }


async def save_article(data):
    global saved_count
    async with write_lock:
        with open(OUTPUT_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(data, ensure_ascii=False) + "\n")
        saved_count += 1
        
        if saved_count % 50 == 0:
            size_mb = os.path.getsize(OUTPUT_FILE) / (1024**2)
            elapsed = time.time() - start_time
            speed = size_mb / elapsed * 60 if elapsed > 0 else 0
            eta_mins = (3072 - size_mb) / speed if speed > 0 else 999999
            log(f"[{saved_count}] {size_mb:.1f} MB | {speed:.1f} MB/min | ETA: {eta_mins:.0f} min | Q: {article_queue.qsize()}+{list_queue.qsize()}")


async def fetch(session, url: str, is_article_url: bool, retry=0):
    global total_fetched, error_count, running
    
    if not running or url in visited_urls:
        return
    visited_urls.add(url)

    try:
        headers = {"User-Agent": random.choice(USER_AGENTS)}
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=TIMEOUT), headers=headers) as resp:
            total_fetched += 1
            
            if resp.status == 429:
                # Rate limited - backoff
                await asyncio.sleep(2)
                if retry < 2:
                    visited_urls.discard(url)
                    if is_article_url:
                        await article_queue.put(url)
                    else:
                        await list_queue.put(url)
                return
                
            if resp.status != 200:
                return

            raw = await resp.read()
            try:
                html = raw.decode("utf-8")
            except:
                html = raw.decode("windows-1250", errors="ignore")

            # Clanek - plny parsing
            if is_article_url and url not in stored_urls:
                data = parse_article(url, html)
                if data:
                    stored_urls.add(url)
                    await save_article(data)

            # Extrakce linku - rychly regex
            new_links = extract_links_fast(html, url)
            for link in new_links:
                if link not in visited_urls:
                    if is_article(link):
                        await article_queue.put(link)
                    else:
                        await list_queue.put(link)
                        
    except asyncio.TimeoutError:
        error_count += 1
        # Retry pro clanky
        if is_article_url and retry < 1:
            await asyncio.sleep(RETRY_DELAY)
            visited_urls.discard(url)
            await article_queue.put(url)
    except Exception:
        error_count += 1


async def worker(session, worker_id):
    global running
    idle_count = 0
    
    while running:
        if os.path.exists(OUTPUT_FILE) and os.path.getsize(OUTPUT_FILE) >= MAX_SIZE:
            running = False
            break
            
        try:
            # Priorita: clanky pred seznamy
            try:
                url = article_queue.get_nowait()
                is_article_url = True
            except asyncio.QueueEmpty:
                try:
                    url = list_queue.get_nowait()
                    is_article_url = False
                except asyncio.QueueEmpty:
                    await asyncio.sleep(0.1)
                    idle_count += 1
                    if idle_count > 300:  # 30s bez prace
                        break
                    continue
            
            idle_count = 0
            await fetch(session, url, is_article_url)
            await asyncio.sleep(REQUEST_DELAY)  # Mala pauza
            
        except Exception:
            pass


async def status_reporter():
    global running
    
    while running:
        await asyncio.sleep(10)
        
        if os.path.exists(OUTPUT_FILE):
            size_mb = os.path.getsize(OUTPUT_FILE) / (1024**2)
        else:
            size_mb = 0
            
        elapsed = time.time() - start_time
        art_per_sec = saved_count / elapsed if elapsed > 0 else 0
        speed = size_mb / elapsed * 60 if elapsed > 0 else 0
        
        log(f"STATUS: {saved_count} art, {size_mb:.1f} MB, {art_per_sec:.1f}/s, {speed:.1f} MB/min, "
            f"AQ:{article_queue.qsize()} LQ:{list_queue.qsize()} V:{len(visited_urls)} E:{error_count}")


async def main():
    global start_time, running
    
    # Load history
    if os.path.exists(OUTPUT_FILE):
        log("Loading history...")
        with open(OUTPUT_FILE, "r", encoding="utf-8") as f:
            for line in f:
                try:
                    stored_urls.add(json.loads(line)["url"])
                except:
                    continue
        log(f"History: {len(stored_urls)} articles, {os.path.getsize(OUTPUT_FILE) / 1024**2:.1f} MB")

    # Seed URLs - hodne archivu vcetne date-based
    start_urls = [
        "https://www.idnes.cz/",
    ]
    
    # Sekce
    sections = ["zpravy", "ekonomika", "sport", "technet", "kultura", "revue", "xman", "bydleni", "auto", "ona", "cestovani", "hobby"]
    
    # Subdomeny - prime pristupy
    subdomains = [
        "zpravy.idnes.cz", "ekonomika.idnes.cz", "sport.idnes.cz",
        "technet.idnes.cz", "kultura.idnes.cz", "auto.idnes.cz",
        "ona.idnes.cz", "cestovani.idnes.cz", "bydleni.idnes.cz"
    ]
    
    # REGIONALNI MUTACE - hodne noveho obsahu!
    regional = [
        "brno.idnes.cz", "hradec.idnes.cz", "olomouc.idnes.cz",
        "pardubice.idnes.cz", "plzen.idnes.cz", "liberec.idnes.cz",
        "vary.idnes.cz", "budejovice.idnes.cz", "jihlava.idnes.cz",
        "zlin.idnes.cz", "usti.idnes.cz", "ostrava.idnes.cz",
        "praha.idnes.cz"
    ]
    
    for subdomain in subdomains + regional:
        start_urls.append(f"https://{subdomain}/")
        # Archiv na subdomenach
        for page in range(1, 1000):
            start_urls.append(f"https://{subdomain}/archiv/{page}")
    
    # Hlavni domena - archivy po sekcich
    for section in sections:
        for page in range(1, 1000):
            start_urls.append(f"https://www.idnes.cz/{section}/archiv/{page}")
    
    # Date-based archivy - 1999 az 2026 (vsechny roky)
    for year in range(1999, 2027):
        for month in range(1, 13):
            for section in sections[:6]:  # vice sekci
                start_urls.append(f"https://www.idnes.cz/{section}/archiv/{year}/{month:02d}")
            # Take regionalni archivy po datech
            for reg in regional[:5]:
                start_urls.append(f"https://{reg}/archiv/{year}/{month:02d}")
    
    # Subsekce zprav
    zpravy_sub = ["domaci", "zahranicni", "cernakronika", "krimi"]
    for sub in zpravy_sub:
        for page in range(1, 500):
            start_urls.append(f"https://www.idnes.cz/zpravy/{sub}/archiv/{page}")
    
    for url in start_urls:
        await list_queue.put(url)

    log("=" * 60)
    log("  IDNES.CZ ULTRA TURBO CRAWLER")
    log("=" * 60)
    log(f"Workers: {NUM_WORKERS}, Connections: {CONNECTION_LIMIT}")
    log(f"Target: 3 GB, Timeout: {TIMEOUT}s")
    log(f"Archive pages seeded: {list_queue.qsize()}")
    log("")

    start_time = time.time()

    conn = aiohttp.TCPConnector(
        limit=CONNECTION_LIMIT,
        limit_per_host=100,
        ttl_dns_cache=300,
        enable_cleanup_closed=True,
    )

    async with aiohttp.ClientSession(
        connector=conn,
        cookies=COOKIES,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "text/html",
            "Accept-Language": "cs",
        }
    ) as session:
        
        log("Testing connection...")
        try:
            async with session.get("https://www.idnes.cz/", timeout=aiohttp.ClientTimeout(total=10)) as resp:
                log(f"Connection OK! Status: {resp.status}")
        except Exception as e:
            log(f"Connection FAILED: {e}")
            return
        
        status_task = asyncio.create_task(status_reporter())
        workers = [asyncio.create_task(worker(session, i)) for i in range(NUM_WORKERS)]
        
        log(f"Started {NUM_WORKERS} workers...")
        
        try:
            await asyncio.gather(*workers)
        except KeyboardInterrupt:
            running = False
        finally:
            running = False
            status_task.cancel()

    elapsed = time.time() - start_time
    if os.path.exists(OUTPUT_FILE):
        final_size = os.path.getsize(OUTPUT_FILE)
        log(f"\nDONE! {saved_count} articles, {final_size/1024**2:.1f} MB in {elapsed:.0f}s")
        log(f"Speed: {final_size/1024**2/elapsed*60:.1f} MB/min")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log("\nStopped.")
