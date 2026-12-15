import re
import asyncio
import logging
from base64 import b64encode
from urllib.parse import urlparse, parse_qs

import aiohttp
from media_engine.config_bridge import DEFAULT_USER_AGENT, COOKIES_FILE

logger = logging.getLogger(__name__)

_SHORTENER_DOMAINS = ("ouo.io", "ouo.press")


def is_shortener_host(netloc: str) -> bool:
    nl = (netloc or "").lower()
    return any(d in nl for d in _SHORTENER_DOMAINS)


def _extract_ouo_sync(url: str) -> str:
    """Bypasses ouo.io / ouo.press shortlinks using curl_cffi Chrome TLS impersonation."""
    from curl_cffi import requests as cffi_requests

    normalized = url.replace("ouo.press", "ouo.io")
    parsed = urlparse(normalized)
    short_id = parsed.path.rsplit("/", 1)[-1]
    if not short_id:
        raise RuntimeError("ouo.io: invalid short link ID")

    csrf_pattern = (
        r'<input[^>]*\bname="_token"[^>]*\bvalue="([^"]*)"'
        r'|<input[^>]*\bvalue="([^"]*)"[^>]*\bname="_token"'
    )

    def _get_tok(html_text: str) -> str:
        m = re.search(csrf_pattern, html_text)
        return next((g for g in m.groups() if g), "") if m else ""

    base = f"{parsed.scheme}://{parsed.netloc}"
    go_url = f"{base}/go/{short_id}"
    final_url = f"{base}/xreallcygo/{short_id}"

    with cffi_requests.Session(impersonate="chrome124", timeout=30) as s:
        r1 = s.get(normalized, allow_redirects=True)
        tok1 = _get_tok(r1.text)
        if not tok1:
            raise RuntimeError(f"ouo.io token not found (HTTP {r1.status_code})")

        r2 = s.post(
            go_url,
            data={"_token": tok1, "x-token": "", "v-token": "vm"},
            headers={"Origin": "https://ouo.io", "Referer": normalized},
            allow_redirects=False,
        )
        tok2 = _get_tok(r2.text)
        if not tok2:
            raise RuntimeError("ouo.io /go/ token missing")

        r3 = s.post(
            final_url,
            data={"_token": tok2, "x-token": ""},
            headers={"Origin": "https://ouo.io", "Referer": go_url},
            allow_redirects=False,
        )
        loc = r3.headers.get("Location", "")
        if r3.status_code == 302 and loc and "ouo." not in loc:
            return loc
        raise RuntimeError("ouo.io bypass did not yield a target redirect")


async def bypass_url_shortener(url: str) -> str:
    """Async wrapper for URL shortener bypassing."""
    return await asyncio.to_thread(_extract_ouo_sync, url)


async def _resolve_buzzheavier(url: str) -> dict:
    """Resolves buzzheavier.com direct download URL via Hx-Redirect header."""
    from curl_cffi.requests import AsyncSession

    clean_url = url.split("?")[0].rstrip("/")
    dl_url = clean_url if clean_url.endswith("/download") else f"{clean_url}/download"
    base_ref = clean_url.removesuffix("/download")
    headers = {
        "Referer": base_ref,
        "Hx-Current-Url": base_ref,
        "Hx-Request": "true",
        "User-Agent": DEFAULT_USER_AGENT,
    }
    async with AsyncSession(impersonate="chrome124", timeout=20) as s:
        page_resp = await s.get(base_ref, allow_redirects=True)
        title = "buzzheavier_file"
        tm = re.search(r"<title[^>]*>([^<]+)</title>", page_resp.text, re.I)
        if tm:
            t_cand = tm.group(1).strip().split(" - ")[0].strip()
            if t_cand and "buzzheavier" not in t_cand.lower():
                title = t_cand

        resp = await s.get(dl_url, headers=headers, allow_redirects=False)
        direct_url = resp.headers.get("Hx-Redirect") or resp.headers.get("Location")
        if direct_url:
            if direct_url.startswith("/"):
                parsed = urlparse(base_ref)
                direct_url = f"{parsed.scheme}://{parsed.netloc}{direct_url}"
            return {
                "type": "direct",
                "url": direct_url,
                "title": title,
                "headers": {"Referer": base_ref, "User-Agent": DEFAULT_USER_AGENT},
            }
    return None


def _resolve_mediafire_sync(url: str) -> dict:
    """Resolves mediafire.com file links (supporting optional ::password)."""
    from cloudscraper import create_scraper
    from lxml.etree import HTML

    password = ""
    if "::" in url:
        url, password = url.rsplit("::", 1)

    if re.match(r"https?://download\d+\.mediafire\.com/", url):
        return {"type": "direct", "url": url, "title": url.split("/")[-1], "headers": {}}

    parsed = urlparse(url)
    clean_url = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
    with create_scraper() as session:
        resp = session.get(clean_url, timeout=20)
        tree = HTML(resp.text)
        err = tree.xpath('//p[@class="notranslate"]/text()')
        if err:
            raise RuntimeError(f"MediaFire error: {err[0]}")

        if tree.xpath("//div[@class='passwordPrompt']"):
            if not password:
                raise RuntimeError("MediaFire link is password protected (append ::password to URL).")
            resp = session.post(clean_url, data={"downloadp": password}, timeout=20)
            tree = HTML(resp.text)
            if tree.xpath("//div[@class='passwordPrompt']"):
                raise RuntimeError("Wrong MediaFire password.")

        dl_links = tree.xpath('//a[@aria-label="Download file"]/@href')
        if not dl_links:
            dl_links = tree.xpath('//a[@id="downloadButton"]/@href')
        if dl_links:
            direct = dl_links[0]
            if not direct.startswith("http"):
                cont = tree.xpath('//a[@id="continue-btn"]/@href')
                if cont:
                    return _resolve_mediafire_sync(f"https://mediafire.com/{cont[0]}")
                return None
            fname = direct.split("/")[-1].split("?")[0] or "mediafire_file"
            return {"type": "direct", "url": direct, "title": fname, "headers": {}}
    return None


async def _resolve_yandex_disk(url: str) -> dict:
    """Resolves Yandex.Disk (yadi.sk / disk.yandex.*) public shares via Yandex Cloud API."""
    api_url = "https://cloud-api.yandex.net/v1/disk/public/resources/download"
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as session:
        async with session.get(api_url, params={"public_key": url}) as resp:
            if resp.status == 200:
                data = await resp.json()
                href = data.get("href")
                if href:
                    return {"type": "direct", "url": href, "title": "yandex_disk_file", "headers": {}}
            elif resp.status == 404:
                raise RuntimeError("Yandex.Disk file not found (HTTP 404).")
            elif resp.status == 429:
                raise RuntimeError("Yandex.Disk download limit reached.")
    return None


def _resolve_1fichier_sync(url: str) -> dict:
    """Resolves 1fichier.com links via cloudscraper."""
    from cloudscraper import create_scraper
    from lxml.etree import HTML

    password = None
    if "::" in url:
        url, password = url.rsplit("::", 1)

    with create_scraper() as session:
        if password:
            resp = session.post(url, data={"pass": password}, timeout=20)
        else:
            resp = session.post(url, data={"submit": "Download"}, timeout=20)
        tree = HTML(resp.text)
        links = tree.xpath('//a[@class="ok btn-general btn-orange"]/@href')
        if not links:
            links = tree.xpath('//a[contains(@href, "1fichier.com/") and contains(text(), "Click here")]/@href')
        if links:
            direct = links[0]
            return {"type": "direct", "url": direct, "title": direct.split("/")[-1].split("?")[0] or "1fichier_file", "headers": {}}
        ct_warn = tree.xpath('//div[@class="ct_warn"]/text()')
        if ct_warn:
            msg = " ".join(x.strip() for x in ct_warn if x.strip())
            if msg:
                raise RuntimeError(f"1Fichier: {msg[:150]}")
    return None


async def _resolve_swisstransfer(url: str) -> dict:
    """Resolves swisstransfer.com download link via official JSON endpoints."""
    password = ""
    if "::" in url:
        url, password = url.rsplit("::", 1)

    m = re.match(r"https?://(?:www\.)?swisstransfer\.com/d/([a-zA-Z0-9-]+)", url)
    if not m:
        return None
    transfer_id = m.group(1)

    enc_pw = b64encode(password.encode("utf-8")).decode("utf-8") if password else ""
    headers = {
        "User-Agent": DEFAULT_USER_AGENT,
        "Authorization": enc_pw,
        "Content-Type": "" if password else "application/json",
    }

    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
        async with session.get(f"https://www.swisstransfer.com/api/links/{transfer_id}", headers=headers) as resp:
            if resp.status != 200:
                return None
            data = await resp.json()

        data_obj = data.get("data", {})
        container_uuid = data_obj.get("containerUUID")
        files = data_obj.get("container", {}).get("files", [])
        if not container_uuid or not files:
            return None

        first_file = files[0]
        file_uuid = first_file.get("UUID")
        file_name = first_file.get("fileName") or "swisstransfer_file"
        dl_host = data_obj.get("downloadHost")

        token_payload = {
            "password": password,
            "containerUUID": container_uuid,
            "fileUUID": file_uuid,
        }
        async with session.post(
            "https://www.swisstransfer.com/api/generateDownloadToken",
            json=token_payload,
            headers={"User-Agent": DEFAULT_USER_AGENT, "Content-Type": "application/json"}
        ) as t_resp:
            if t_resp.status != 200:
                return None
            token = (await t_resp.text()).strip().strip('"')

        direct = f"https://{dl_host}/api/download/{transfer_id}/{file_uuid}?token={token}"
        return {"type": "direct", "url": direct, "title": file_name, "headers": {"User-Agent": DEFAULT_USER_AGENT}}


def _resolve_pcloud_sync(url: str) -> dict:
    """Resolves u.pcloud.link public share URLs."""
    from cloudscraper import create_scraper

    with create_scraper() as session:
        resp = session.get(url, timeout=20)
        m = re.search(r'"downloadlink"\s*:\s*"(https:[^"]+)"', resp.text)
        if m:
            direct = m.group(1).replace(r"\/", "/")
            fname = direct.split("/")[-1].split("?")[0] or "pcloud_file"
            return {"type": "direct", "url": direct, "title": fname, "headers": {}}
    return None


def _resolve_uploadhaven_sync(url: str) -> dict:
    """Resolves uploadhaven.com download link after hidden timer."""
    from curl_cffi import requests as cffi_requests
    from lxml.etree import HTML
    import time

    with cffi_requests.Session(impersonate="chrome124", timeout=30) as s:
        res = s.get(url, headers={"Referer": "http://steamunlocked.net/"})
        tree = HTML(res.text)
        inputs = tree.xpath('//form[@method="POST"]//input')
        if not inputs:
            return None
        data = {i.get("name"): i.get("value") for i in inputs if i.get("name")}
        time.sleep(15)
        res2 = s.post(url, data=data, headers={"Referer": url})
        tree2 = HTML(res2.text)
        links = tree2.xpath('//div[@class="alert alert-success mb-0"]//a/@href')
        if links:
            direct = links[0]
            return {"type": "direct", "url": direct, "title": direct.split("/")[-1].split("?")[0] or "uploadhaven_file", "headers": {}}
    return None


async def _resolve_qiwi(url: str) -> dict:
    """Resolves qiwi.gg file links."""
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15), headers={"User-Agent": DEFAULT_USER_AGENT}) as session:
        async with session.get(url) as resp:
            if resp.status != 200:
                return None
            html_text = await resp.text()
            m_slug = url.rstrip("/").split("/")[-1]
            # Qiwi stores CDN links on spyderrock.com
            m = re.search(r'<h1[^>]*class="[^"]*page_TextHeading[^"]*"[^>]*>([^<]+)</h1>', html_text)
            fname = m.group(1).strip() if m else f"{m_slug}.mp4"
            if "." in fname:
                ext = fname.rsplit(".", 1)[-1]
                return {"type": "direct", "url": f"https://spyderrock.com/{m_slug}.{ext}", "title": fname, "headers": {}}
    return None


async def _resolve_terabox(url: str) -> dict:
    """Resolves TeraBox & mirror links when Netscape cookies.txt with BDUSS/ndus is provided."""
    if "/file/" in url:
        return {"type": "direct", "url": url, "title": url.split("/")[-1].split("?")[0], "headers": {}}

    if not COOKIES_FILE:
        return None

    cookie_domains = (
        "terabox", "1024tera", "freeterabox", "nephobox", "4funbox",
        "mirrobox", "momerybox", "gibibox", "goaibox", "teraboxapp",
        "terasharelink", "teraboxlink", "teraboxshare", "terafileshare"
    )
    cookies = {}
    try:
        with open(COOKIES_FILE, encoding="utf-8", errors="ignore") as f:
            for line in f:
                line = line.rstrip("\r\n")
                if line.startswith("#HttpOnly_"):
                    line = line[len("#HttpOnly_"):]
                if not line or line.startswith("#"):
                    continue
                parts = line.split("\t")
                if len(parts) >= 7 and any(d in parts[0].lower() for d in cookie_domains):
                    cookies[parts[5]] = parts[6]
    except Exception:
        return None

    if not cookies.get("BDUSS") and not cookies.get("ndus"):
        return None

    parsed = urlparse(url)
    qs = parse_qs(parsed.query)
    surl = qs.get("surl", [""])[0]
    if not surl and "/s/" in parsed.path:
        surl = parsed.path.split("/s/", 1)[1].split("/", 1)[0]
    if surl.startswith("1") and len(surl) > 20:
        surl = surl[1:]
    if not surl:
        return None

    cookie_hdr = "; ".join(f"{k}={v}" for k, v in cookies.items())
    req_headers = {
        "User-Agent": DEFAULT_USER_AGENT,
        "Cookie": cookie_hdr,
        "Referer": url,
    }
    api = f"https://{parsed.netloc}/share/list"
    params = {"app_id": "250528", "web": "1", "channel": "dubox", "clienttype": "0", "shorturl": surl, "root": "1"}
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20), headers=req_headers) as session:
        async with session.get(api, params=params) as resp:
            if resp.status != 200:
                return None
            data = await resp.json()
            items = data.get("list") or []
            if items and items[0].get("dlink"):
                item = items[0]
                return {
                    "type": "direct",
                    "url": item["dlink"],
                    "title": item.get("server_filename", "terabox_file"),
                    "headers": req_headers,
                }
    return None


async def extract_from_direct_hosts(url: str) -> dict:
    """
    Tier-0.5 Router: Direct file-hosting resolvers inspired by MLTB's direct_link_generator.
    Handles Buzzheavier, MediaFire, Yandex.Disk, 1Fichier, SwissTransfer, pCloud, Qiwi, TeraBox, UploadHaven.
    """
    netloc = (urlparse(url).hostname or "").lower()
    if not netloc:
        return None

    try:
        if "buzzheavier.com" in netloc:
            return await _resolve_buzzheavier(url)
        if "mediafire.com" in netloc:
            return await asyncio.to_thread(_resolve_mediafire_sync, url)
        if "yadi.sk" in netloc or "disk.yandex." in netloc:
            return await _resolve_yandex_disk(url)
        if "1fichier.com" in netloc:
            return await asyncio.to_thread(_resolve_1fichier_sync, url)
        if "swisstransfer.com" in netloc:
            return await _resolve_swisstransfer(url)
        if "u.pcloud.link" in netloc:
            return await asyncio.to_thread(_resolve_pcloud_sync, url)
        if "uploadhaven" in netloc:
            return await asyncio.to_thread(_resolve_uploadhaven_sync, url)
        if "qiwi.gg" in netloc:
            return await _resolve_qiwi(url)
        if any(d in netloc for d in ("terabox", "1024tera", "freeterabox", "nephobox", "mirrobox", "teraboxapp", "terasharelink", "teraboxshare")):
            return await _resolve_terabox(url)
    except Exception as e:
        logger.debug(f"Direct host extractor failed for {url}: {e}")
        raise

    return None
