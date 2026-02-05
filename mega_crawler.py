import asyncio
import aiohttp
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urlparse, urlunparse
import re
import json
import os
import time
import random
from datetime import datetime

# Random User Agents
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15",
]

# --- CONFIG ---
OUTPUT_FILE = "articles.jsonl"
MAX_SIZE = 3 * 1024 ** 3  # 3 GB

# All allowed domains
ALLOWED_DOMAINS = [
    # iDNES
    "idnes.cz",
    # Novinky
    "novinky.cz",
    # Aktualne
    "aktualne.cz",
    # Lidovky
    "lidovky.cz",
    # Denik
    "denik.cz",
    # Blesk
    "blesk.cz",
    # CeskeNoviny (CTK)
    "ceskenoviny.cz",
    # iRozhlas
    "irozhlas.cz", "rozhlas.cz",
    # Info.cz
    "info.cz",
    # E15
    "e15.cz",
]

# Article patterns per site
IDNES_RE = re.compile(r"A\d{6}_\d{6}")
LINK_RE = re.compile(r'href=["\']([^"\']+)["\']')

# Tuning
NUM_WORKERS = 300
CONNECTION_LIMIT = 300
TIMEOUT = 20
RETRY_DELAY = 0.5

# Globals
visited_urls = set()
stored_urls = set()
article_queue = asyncio.Queue()
list_queue = asyncio.Queue()
saved_count = 0
error_count = 0
write_lock = asyncio.Lock()
running = True
start_time = None
site_stats = {}  # Track per-site saves


def log(msg):
    print(msg, flush=True)


def normalize(url: str) -> str:
    p = urlparse(url)
    path = p.path.rstrip('/') or '/'
    return urlunparse((p.scheme or "https", p.netloc.lower(), path, "", "", ""))


def get_site(url: str) -> str:
    """Get base site name from URL"""
    host = urlparse(url).netloc.lower()
    for domain in ALLOWED_DOMAINS:
        if host.endswith(domain):
            return domain.split('.')[0]  # idnes, novinky, etc
    return "other"


def is_allowed(url: str) -> bool:
    """Check if URL is from allowed domains"""
    host = urlparse(url).netloc.lower()
    return any(host.endswith(d) for d in ALLOWED_DOMAINS)


def is_article(url: str) -> bool:
    """Detect if URL is an article based on site-specific patterns"""
    parsed = urlparse(url)
    host = parsed.netloc.lower()
    path = parsed.path.lower()
    
    # Skip common non-article patterns
    bad = ["/foto", "/video", "/galerie", "/diskuse", "/komentare", "/premium/", 
           "/epaper", "/hry/", "/serialy/", "/podcast/", "/reklama/", "/inzerce/",
           "/tag/", "/tema/", "/autor/", "/login", "/registrace", "/predplatne",
           "/o-nas", "/kontakt", "/rss", "/newsletter", ".pdf", ".jpg", ".png"]
    if any(x in path for x in bad):
        return False
    
    # === IDNES ===
    if "idnes.cz" in host:
        return bool(IDNES_RE.search(url))
    
    # === NOVINKY ===
    if "novinky.cz" in host:
        # Pattern: /clanek/ or long path with numbers/dashes
        if "/clanek/" in path:
            return True
        # Article URLs typically end with numbers or have complex paths
        if len(path) > 30 and "-" in path and path.count("/") >= 2:
            return True
        return False
    
    # === AKTUALNE ===
    if "aktualne.cz" in host:
        # Pattern: .html suffix, long paths
        if path.endswith(".html") or path.endswith(".htm"):
            return True
        if len(path) > 35 and "-" in path:
            return True
        return False
    
    # === LIDOVKY ===
    if "lidovky.cz" in host:
        # Same as iDNES (same publisher)
        if IDNES_RE.search(url):
            return True
        # Or long paths with dashes
        if len(path) > 30 and "-" in path and path.count("/") >= 2:
            return True
        return False
    
    # === DENIK ===
    if "denik.cz" in host:
        # Pattern: /clanek/ or long paths
        if "/clanek/" in path:
            return True
        if len(path) > 35 and "-" in path:
            return True
        return False
    
    # === BLESK ===
    if "blesk.cz" in host:
        # Pattern: /clanek/ or long paths with numbers
        if "/clanek/" in path:
            return True
        if re.search(r"-\d+$", path):  # ends with -number
            return True
        if len(path) > 30 and "-" in path:
            return True
        return False
    
    # === CESKENOVINY (CTK) ===
    if "ceskenoviny.cz" in host:
        # Pattern: /zpravy/..., long paths
        if "/zpravy/" in path and len(path) > 25:
            return True
        if len(path) > 35 and "-" in path:
            return True
        return False
    
    # === IROZHLAS ===
    if "irozhlas.cz" in host or "rozhlas.cz" in host:
        # Pattern: URLs ending with _NUMBERS_abc
        if re.search(r"_\d{10}_[a-z]{3}$", path):
            return True
        if "/zpravy-svet/" in path or "/zpravy-domov/" in path:
            if len(path) > 30:
                return True
        return False
    
    # === INFO.CZ ===
    if "info.cz" in host:
        if len(path) > 25 and "-" in path:
            return True
        return False
    
    # === E15 ===
    if "e15.cz" in host:
        if len(path) > 25 and "-" in path:
            return True
        return False
    
    return False


def extract_links_fast(html: str, base_url: str) -> list:
    """Fast link extraction using regex"""
    links = []
    base_parsed = urlparse(base_url)
    base_domain = base_parsed.netloc
    
    for match in LINK_RE.finditer(html):
        href = match.group(1)
        if href.startswith('//'):
            full = f"https:{href}"
        elif href.startswith('/'):
            full = f"https://{base_domain}{href}"
        elif href.startswith('http'):
            full = href
        else:
            continue
        
        norm = normalize(full)
        if is_allowed(norm) and norm not in visited_urls:
            links.append(norm)
    return links


def parse_article_generic(url: str, html: str) -> dict | None:
    """Generic article parser that works for most sites"""
    soup = BeautifulSoup(html, "lxml")
    
    # Find title - try multiple patterns
    title = None
    for selector in ["h1", "h1.title", "h1.article-title", ".article-header h1"]:
        el = soup.select_one(selector)
        if el:
            title = el.get_text(strip=True)
            break
    
    if not title or len(title) < 5:
        return None
    
    # Find content - try multiple patterns
    content_selectors = [
        "div#art-text", "div.art-text", "article .content", 
        "div.article-content", "div.article-body", "div.clanek-text",
        "div.entry-content", "div.post-content", ".article__content",
        "div[itemprop='articleBody']", "article", "main article"
    ]
    
    paragraphs = []
    for selector in content_selectors:
        container = soup.select_one(selector)
        if container:
            paragraphs = [p.get_text(" ", strip=True) for p in container.find_all("p")]
            paragraphs = [p for p in paragraphs if len(p) > 20]  # Filter short/empty
            if paragraphs:
                break
    
    # Fallback - all p tags in body
    if not paragraphs:
        paragraphs = [p.get_text(" ", strip=True) for p in soup.find_all("p")]
        paragraphs = [p for p in paragraphs if len(p) > 50]
    
    content = "\n".join(paragraphs).strip()
    if len(content) < 100:  # Too short
        return None
    
    # Extract date
    datum = datetime.now().isoformat()
    for meta in ["article:published_time", "datePublished", "publish_date"]:
        el = soup.find("meta", {"property": meta}) or soup.find("meta", {"name": meta})
        if el and el.get("content"):
            datum = el["content"]
            break
    
    # Extract category from path
    path_parts = urlparse(url).path.strip("/").split("/")
    kategorie = path_parts[0] if path_parts else "zpravy"
    
    site = get_site(url)
    
    return {
        "nadpis": title,
        "kategorie": kategorie,
        "zdroj": site,
        "obsah": content,
        "datum_vytvoreni": datum,
        "url": url
    }


async def save_article(data):
    global saved_count, site_stats
    site = data.get("zdroj", "other")
    
    async with write_lock:
        with open(OUTPUT_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(data, ensure_ascii=False) + "\n")
        saved_count += 1
        site_stats[site] = site_stats.get(site, 0) + 1


async def fetch(session, url: str, is_article_url: bool, retry=0):
    global error_count, running
    
    if not running or url in visited_urls:
        return
    visited_urls.add(url)

    try:
        headers = {"User-Agent": random.choice(USER_AGENTS)}
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=TIMEOUT), headers=headers) as resp:
            if resp.status == 429:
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

            # Parse article
            if is_article_url and url not in stored_urls:
                data = parse_article_generic(url, html)
                if data:
                    stored_urls.add(url)
                    await save_article(data)

            # Extract links
            new_links = extract_links_fast(html, url)
            for link in new_links:
                if link not in visited_urls:
                    if is_article(link):
                        await article_queue.put(link)
                    else:
                        await list_queue.put(link)
                        
    except asyncio.TimeoutError:
        error_count += 1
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
            # Priority: articles first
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
                    if idle_count > 300:
                        break
                    continue
            
            idle_count = 0
            await fetch(session, url, is_article_url)
            
        except Exception:
            pass


async def status_reporter():
    global running
    last_saved = 0
    
    while running:
        await asyncio.sleep(10)
        
        if os.path.exists(OUTPUT_FILE):
            size_mb = os.path.getsize(OUTPUT_FILE) / (1024**2)
        else:
            size_mb = 0
            
        elapsed = time.time() - start_time
        new_saved = saved_count - last_saved
        last_saved = saved_count
        
        # Per-site stats
        stats_str = " ".join([f"{k}:{v}" for k, v in sorted(site_stats.items())])
        
        log(f"STATUS: {saved_count} art, {size_mb:.1f} MB, +{new_saved}/10s, "
            f"AQ:{article_queue.qsize()} LQ:{list_queue.qsize()} E:{error_count}")
        log(f"  Sites: {stats_str}")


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

    # === SEED URLs ===
    seeds = []
    
    # NOVINKY.CZ
    novinky_sections = ["domaci", "zahranicni", "ekonomika", "krimi", "koktejl", "kultura", "sport", "auto", "zena", "veda"]
    for sec in novinky_sections:
        seeds.append(f"https://www.novinky.cz/{sec}")
        for page in range(1, 500):
            seeds.append(f"https://www.novinky.cz/{sec}?strana={page}")
    
    # AKTUALNE.CZ
    aktualne_sections = ["domaci", "zahranici", "ekonomika", "sport", "kultura", "wiki"]
    for sec in aktualne_sections:
        seeds.append(f"https://zpravy.aktualne.cz/{sec}/")
        for page in range(1, 200):
            seeds.append(f"https://zpravy.aktualne.cz/{sec}/?offset={page*20}")
    seeds.append("https://sport.aktualne.cz/")
    seeds.append("https://magazin.aktualne.cz/")
    
    # LIDOVKY.CZ
    lidovky_sections = ["domov", "svet", "byznys", "kultura", "nazory", "relax", "sport"]
    for sec in lidovky_sections:
        seeds.append(f"https://www.lidovky.cz/{sec}")
        for page in range(1, 300):
            seeds.append(f"https://www.lidovky.cz/{sec}/archiv/{page}")
    
    # DENIK.CZ (regional!)
    denik_regions = [
        "prazsky", "stredocesky", "jihocesky", "plzensky", "karlovarsky", 
        "ustecky", "liberecky", "kralovehradecky", "pardubicky", "vysocina",
        "jihomoravsky", "olomoucky", "moravskoslezsky", "zlinsky"
    ]
    for reg in denik_regions:
        seeds.append(f"https://{reg}.denik.cz/")
        for page in range(1, 100):
            seeds.append(f"https://{reg}.denik.cz/archiv/?stranka={page}")
    
    # BLESK.CZ  
    blesk_sections = ["zpravy", "celebrity", "sport", "pro-zeny", "hobby", "cestovani"]
    for sec in blesk_sections:
        seeds.append(f"https://www.blesk.cz/{sec}")
        for page in range(1, 200):
            seeds.append(f"https://www.blesk.cz/{sec}/?strana={page}")
    
    # CESKENOVINY (CTK)
    cn_sections = ["zpravy", "ekonomika", "domov", "svet", "kultura", "sport", "veda"]
    for sec in cn_sections:
        seeds.append(f"https://www.ceskenoviny.cz/{sec}/")
        for page in range(1, 200):
            seeds.append(f"https://www.ceskenoviny.cz/{sec}/?strana={page}")
    
    # IROZHLAS
    irozhlas_sections = ["zpravy-domov", "zpravy-svet", "zpravy-ekonomika", "sport"]
    for sec in irozhlas_sections:
        seeds.append(f"https://www.irozhlas.cz/{sec}")
        for page in range(1, 300):
            seeds.append(f"https://www.irozhlas.cz/{sec}?strana={page}")
    
    # INFO.CZ
    seeds.append("https://www.info.cz/")
    for page in range(1, 100):
        seeds.append(f"https://www.info.cz/vsechny-clanky?page={page}")
    
    # E15.CZ
    e15_sections = ["domaci", "zahranicni", "byznys", "finance"]
    for sec in e15_sections:
        seeds.append(f"https://www.e15.cz/{sec}")
        for page in range(1, 100):
            seeds.append(f"https://www.e15.cz/{sec}?page={page}")

    # Add all to queue
    for url in seeds:
        await list_queue.put(url)

    log("=" * 60)
    log("  MEGA MULTI-SOURCE CRAWLER")
    log("=" * 60)
    log(f"Sites: {', '.join(ALLOWED_DOMAINS[:8])}...")
    log(f"Workers: {NUM_WORKERS}, Connections: {CONNECTION_LIMIT}")
    log(f"Target: 3 GB, Seeds: {len(seeds)}")
    log("")

    start_time = time.time()

    conn = aiohttp.TCPConnector(
        limit=CONNECTION_LIMIT,
        limit_per_host=50,  # Limit per host to avoid rate limiting
        ttl_dns_cache=300,
        enable_cleanup_closed=True,
    )

    async with aiohttp.ClientSession(
        connector=conn,
        headers={
            "Accept": "text/html,application/xhtml+xml",
            "Accept-Language": "cs,en;q=0.9",
        }
    ) as session:
        
        # Test connections
        log("Testing connections...")
        test_urls = [
            ("novinky", "https://www.novinky.cz/domaci"),
            ("aktualne", "https://zpravy.aktualne.cz/domaci/"),
            ("lidovky", "https://www.lidovky.cz/domov"),
            ("denik", "https://prazsky.denik.cz/"),
            ("blesk", "https://www.blesk.cz/zpravy"),
            ("ceskenoviny", "https://www.ceskenoviny.cz/zpravy/"),
            ("irozhlas", "https://www.irozhlas.cz/zpravy-domov"),
        ]
        for name, url in test_urls:
            try:
                headers = {"User-Agent": random.choice(USER_AGENTS)}
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=10), headers=headers) as resp:
                    log(f"  {name}: {resp.status}")
            except Exception as e:
                log(f"  {name}: FAILED - {type(e).__name__}")
        
        status_task = asyncio.create_task(status_reporter())
        workers = [asyncio.create_task(worker(session, i)) for i in range(NUM_WORKERS)]
        
        log(f"\nStarted {NUM_WORKERS} workers...")
        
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
        log(f"\nDONE! {saved_count} new articles, {final_size/1024**2:.1f} MB in {elapsed:.0f}s")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log("\nStopped.")
