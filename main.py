# main.py — FUN BOT (v6, aggressive retry-until-clean)
# Render ready. Python 3.12 recommended (`.python-version` = 3.12.7)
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
API_TIMEOUT     = int(os.environ.get("API_TIMEOUT", "60"))

CONCURRENCY        = int(os.environ.get("CONCURRENCY", "60"))
RETRY_CONCURRENCY  = int(os.environ.get("RETRY_CONCURRENCY", "50"))

# Retry-until-clean policy
MAX_ROUNDS        = int(os.environ.get("MAX_ROUNDS", "40"))
MAX_ATTEMPTS      = int(os.environ.get("MAX_ATTEMPTS", "15"))
RETRY_DELAY       = float(os.environ.get("RETRY_DELAY", "0.3"))
MAX_SESSION_SEC   = int(os.environ.get("MAX_SESSION_SEC", "3600"))

# Hard abort if the whole API is dead (protects from wasting 15 rounds)
BAD_API_ERROR_RATE = float(os.environ.get("BAD_API_ERROR_RATE", "0.95"))

PROXY_TIMEOUT   = float(os.environ.get("PROXY_TIMEOUT", "10"))
PROXY_HQ_MS     = float(os.environ.get("PROXY_HQ_MS", "6.0"))

DATA_DIR = Path("data"); DATA_DIR.mkdir(exist_ok=True)
STATE_FILE = DATA_DIR / "state.json"

# ═══════════════════════════════════════════════════════════════
# STATE
# ═══════════════════════════════════════════════════════════════
DEFAULT_STATE = {
    "keys": {},
    "apis": [],
    "proxies": [],
    "alive_proxies": [],
    "welcome_image": None,
    "admin_gc": None,
    "users": {},
}

def load_state():
    if STATE_FILE.exists():
        try:
            s = json.loads(STATE_FILE.read_text())
            for k, v in DEFAULT_STATE.items():
                s.setdefault(k, v)
            return s
        except Exception:
            log.exception("state load failed")
    return json.loads(json.dumps(DEFAULT_STATE))

def save_state():
    try:
        STATE_FILE.write_text(json.dumps(STATE, indent=2))
    except Exception:
        log.exception("state save failed")

STATE = load_state()
SESSIONS = {}
API_STATS = {}

# ═══════════════════════════════════════════════════════════════
# HELPERS
# ═══════════════════════════════════════════════════════════════
CARD_RE = re.compile(r"^(\d{15,16})\|(\d{1,2})\|(\d{2,4})\|(\d{3,4})$")

def is_admin(uid: int) -> bool:
    return uid == ADMIN_ID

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
    if "://" in raw:
        scheme, raw = raw.split("://", 1)
    is_socks = scheme in ("socks4", "socks5", "socks5h")
    if "@" in raw:
        return f"{scheme}://{raw}", is_socks
    parts = raw.split(":")
    if len(parts) == 2:
        return f"{scheme}://{parts[0]}:{parts[1]}", is_socks
    if len(parts) == 4:
        return f"{scheme}://{parts[2]}:{parts[3]}@{parts[0]}:{parts[1]}", is_socks
    return None, False

def proxy_url(raw: str) -> str | None:
    u, _ = parse_proxy(raw)
    return u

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
            except Exception:
                continue
    return False

async def validate_proxy(raw: str) -> dict | None:
    pu, is_socks = parse_proxy(raw)
    if not pu: return None
    if is_socks and not SOCKS_AVAILABLE:
        return None
    t0 = time.time()
    for url in PROXY_CHECK_URLS:
        try:
            if is_socks:
                connector = ProxyConnector.from_url(pu)
                async with aiohttp.ClientSession(connector=connector) as s:
                    async with s.get(url, timeout=aiohttp.ClientTimeout(total=PROXY_TIMEOUT)) as r:
                        if r.status == 200:
                            elapsed = time.time() - t0
                            if elapsed > PROXY_HQ_MS: return None
                            return {"proxy": raw, "time": round(elapsed, 2)}
            else:
                async with aiohttp.ClientSession() as s:
                    async with s.get(url, proxy=pu, timeout=aiohttp.ClientTimeout(total=PROXY_TIMEOUT)) as r:
                        if r.status == 200:
                            elapsed = time.time() - t0
                            if elapsed > PROXY_HQ_MS: return None
                            return {"proxy": raw, "time": round(elapsed, 2)}
        except Exception:
            continue
    return None

async def check_proxies_batch(raw_list: list[str]) -> dict:
    alive, dead, bad_format = [], [], []
    sem = asyncio.Semaphore(30)
    async def one(p):
        async with sem:
            if not proxy_url(p):
                bad_format.append(p); return
            r = await validate_proxy(p)
            if r: alive.append(p)
            else: dead.append(p)
    await asyncio.gather(*[one(p) for p in raw_list], return_exceptions=True)
    return {"alive": alive, "dead": dead, "bad_format": bad_format}

# ═══════════════════════════════════════════════════════════════
# API RESPONSE PARSING
# ═══════════════════════════════════════════════════════════════
RESPONSE_KEYWORDS = {
    "ORDER_PLACED":       "CHARGED",
    "ORDER_CONFIRMED":    "CHARGED",
    "ORDER_SUCCESS":      "CHARGED",
    "CHARGE_SUCCESS":     "CHARGED",
    "INSUFFICIENT_FUNDS": "LIVE",
    "INSUFFICIENTFUNDS":  "LIVE",
    "INSUFFICIENT":       "LIVE",
    "OTP_REQUIRED":       "3D",
    "3DS_REQUIRED":       "3D",
    "3D_SECURE":          "3D",
    "3DSECURE":           "3D",
    "AUTHENTICATION_REQUIRED": "3D",
    "CARD_DECLINED":      "DECLINED",
    "GENERIC_DECLINE":    "DECLINED",
    "DO_NOT_HONOR":       "DECLINED",
    "DECLINED":           "DECLINED",
    "INVALID_CARD":       "DECLINED",
    "EXPIRED_CARD":       "DECLINED",
}

def scan_response_keyword(text: str) -> tuple[str, str]:
    up = (text or "").upper()
    for kw in sorted(RESPONSE_KEYWORDS.keys(), key=len, reverse=True):
        if kw in up:
            return kw, RESPONSE_KEYWORDS[kw]
    return "", ""

def find_ci_value(obj, keys: set, default=None):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k.lower() in keys and v not in (None, "", "None", "null"):
                return v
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
        "gateway": "", "bin": card[:6], "bank": "", "brand": "",
        "country": "", "proxy": proxy, "time": round(elapsed, 2),
        "category": "ERROR", "error": True, "raw_debug": "",
    }
    if data is None: return base
    try:
        raw = json.dumps(data, ensure_ascii=False)
    except Exception:
        raw = str(data)
    base["raw_debug"] = raw[:300]

    resp_str, category = scan_response_keyword(raw)
    if not resp_str:
        v = find_ci_value(data, {"response", "result", "message", "msg", "res",
                                 "reason", "detail", "outcome", "state", "status"})
        if v and isinstance(v, (str, int)):
            resp_str = str(v)
            _, category = scan_response_keyword(resp_str)
            if not category:
                category = "DECLINED"

    err_v = find_ci_value(data, {"error", "err", "errors", "error_message", "error_msg"})
    if err_v and not resp_str:
        base["response"] = f"API_ERR: {str(err_v)[:80]}"
        base["category"] = "ERROR"
        return base
    if not resp_str:
        return base

    price_v = find_ci_value(data, {"price", "amount", "amt", "cost", "value"})
    if price_v in (None, "", "None", "null", "?", 0, "0"):
        price = "?"
    else:
        price = str(price_v)

    currency = str(find_ci_value(data, {"currency", "curr", "cur"}) or "")
    gateway  = str(find_ci_value(data, {"gateway", "gtw", "gateway_name", "shop", "merchant", "site", "processor"}) or "Shopify Payments")
    bin_num  = str(find_ci_value(data, {"bin", "card_bin", "bin_number"}) or card[:6])
    bank     = str(find_ci_value(data, {"bank", "bank_name", "issuer"}) or "")
    brand    = str(find_ci_value(data, {"brand", "card_brand", "level", "card_level", "scheme", "card_type"}) or "")
    country  = str(find_ci_value(data, {"country", "card_country", "country_code", "iso"}) or "")

    return {
        "card": card, "response": resp_str, "price": price, "currency": currency,
        "gateway": gateway, "bin": bin_num, "bank": bank, "brand": brand,
        "country": country, "proxy": proxy, "time": round(elapsed, 2),
        "category": category or "DECLINED", "error": False, "raw_debug": raw[:300],
    }

# ═══════════════════════════════════════════════════════════════
# API CALL
# ═══════════════════════════════════════════════════════════════
async def call_api(http: aiohttp.ClientSession, card: str, proxy: str) -> dict:
    parts = card.split("|")
    if len(parts) != 4:
        return {"card": card, "response": "BAD_CARD", "price": "?", "currency": "",
                "gateway": "", "bin": "", "bank": "", "brand": "", "country": "",
                "proxy": proxy, "time": 0, "category": "ERROR", "error": True, "raw_debug": ""}

    apis = list(STATE["apis"])
    if not apis:
        return {"card": card, "response": "NO_API", "price": "?", "currency": "",
                "gateway": "", "bin": card[:6], "bank": "", "brand": "", "country": "",
                "proxy": proxy, "time": 0, "category": "ERROR", "error": True, "raw_debug": ""}

    random.shuffle(apis)
    cc, mm, yy, cvv = parts
    t0 = time.time()

    for endpoint in apis:
        st = API_STATS.get(endpoint)
        if st and time.time() < st.get("cooldown_until", 0):
            continue
        base = endpoint.rstrip("/")
        url = f"{base}/?{cc}|{mm}|{yy}|{cvv}&proxy={proxy}"
        try:
            async with http.get(url, timeout=aiohttp.ClientTimeout(total=API_TIMEOUT)) as r:
                if r.status == 200:
                    try:
                        data = await r.json(content_type=None)
                    except Exception:
                        txt = await r.text()
                        resp_str, cat = scan_response_keyword(txt)
                        if resp_str:
                            return {"card": card, "response": resp_str, "price": "?",
                                    "currency": "", "gateway": "Shopify Payments",
                                    "bin": card[:6], "bank": "", "brand": "", "country": "",
                                    "proxy": proxy, "time": round(time.time() - t0, 2),
                                    "category": cat, "error": False, "raw_debug": txt[:300]}
                        continue
                    return parse_response(data, card, proxy, time.time() - t0)
                elif r.status == 429:
                    API_STATS[endpoint] = {"cooldown_until": time.time() + 30}
                    log.warning(f"API 429: {endpoint}")
                    continue
                else:
                    continue
        except asyncio.TimeoutError:
            continue
        except Exception as e:
            log.debug(f"api err {endpoint}: {e}")
            continue

    return {"card": card, "response": "API_ERROR", "price": "?", "currency": "",
            "gateway": "", "bin": card[:6], "bank": "", "brand": "", "country": "",
            "proxy": proxy, "time": round(time.time() - t0, 2),
            "category": "ERROR", "error": True, "raw_debug": ""}

# ═══════════════════════════════════════════════════════════════
# UI
# ═══════════════════════════════════════════════════════════════
def welcome_text() -> str:
    return (
        "🎁 <b>WELCOME TO FUN BOT</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━\n"
        "🦋 <i>Enjoy blazing speeds\n   smart retries, Accuracy</i>\n"
        "━━━━━━━━━━━━━━━━━━━━━\n"
        "🖋 Dev ➡️ <b>Not found</b>"
    )

def welcome_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="👤 Profile", callback_data="menu_profile"),
         InlineKeyboardButton(text="🔍 Commands", callback_data="menu_commands")],
        [InlineKeyboardButton(text="⭐ Pricing", callback_data="menu_pricing")],
        [InlineKeyboardButton(text="🛡️ Dev", callback_data="menu_dev"),
         InlineKeyboardButton(text="💬 Support", callback_data="menu_support")],
        [InlineKeyboardButton(text="🛡️ Admin Panel", callback_data="admin_panel")],
        [InlineKeyboardButton(text="❌ Close", callback_data="close")],
    ])

def needs_retry(res: dict | None) -> bool:
    if not res: return True
    if res.get("error"): return True
    p = str(res.get("price", "?")).strip()
    if p in ("", "?", "None", "null", "0", "0.0"): return True
    return False

def unresolved_count(session: dict) -> int:
    return sum(1 for r in session["results"].values() if needs_retry(r))

def status_text(session: dict, status: str = "Processing") -> str:
    total = len(session["cards"])
    done = len(session["results"])
    results = list(session["results"].values())
    charged  = sum(1 for r in results if r.get("category") == "CHARGED")
    live     = sum(1 for r in results if r.get("category") == "LIVE")
    three    = sum(1 for r in results if r.get("category") == "3D")
    declined = sum(1 for r in results if r.get("category") == "DECLINED")
    errors   = sum(1 for r in results if r.get("category") == "ERROR")
    unresolved = unresolved_count(session)
    pct = int(done / total * 100) if total else 0
    elapsed = int(time.time() - session["start"])
    m, s = divmod(elapsed, 60)

    if status == "Processing":
        emoji, header = "⚙️", "[ Status ➡️ ⚙️ Processing ]"
    elif status == "Retrying":
        emoji = "🔄"
        header = f"[ Status ➡️ 🔄 Retry {session.get('round', 0)}/{MAX_ROUNDS} ]"
    else:
        emoji, header = "✅", "[ Status ➡️ ✅ Completed ]"

    username = session.get("username") or "Unknown"
    extra = ""
    if status == "Retrying":
        extra = f"🔁 Retry queue ⇨ <b>{unresolved}</b>\n"

    return (
        f"{header}\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"Gateway ➡️ ⚡ Shopify\n"
        f"Total ➡️ {done}/{total} ({pct}%)\n"
        f"💎 Hit Detected ⇨ {charged}\n"
        f"✅ Live Card ⇨ {live}\n"
        f"⛨ 3D Card ⇨ {three}\n"
        f"❌ Declined ⇨ {declined}\n"
        f"⚠️ Errors ⇨ {errors}\n"
        f"{extra}"
        f"⏱ Time ⇨ {m}m {s}s\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"🔍 User ⇨ <b>{username}</b>\n"
        f"💻 Dev ➡️ <b>Not found</b>"
    )

def status_kb(session: dict) -> InlineKeyboardMarkup:
    total = len(session["cards"])
    results = list(session["results"].values())
    charged = sum(1 for r in results if r.get("category") == "CHARGED")
    approved = charged + sum(1 for r in results if r.get("category") == "LIVE")
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"👁 All ({total})", callback_data="sess_all")],
        [InlineKeyboardButton(text=f"✅ Charged ({charged})", callback_data="sess_charged"),
         InlineKeyboardButton(text=f"✅ Approved ({approved})", callback_data="sess_approved")],
        [InlineKeyboardButton(text="❌ Stop", callback_data="sess_stop")],
    ])

def card_status_text(r: dict, username: str) -> str:
    cat = r["category"]
    if cat == "CHARGED":
        head = "💎 <b>STATUS ➡️ Hit Detected</b>"
    elif cat == "LIVE":
        head = "✅ <b>STATUS ➡️ Live Card</b>"
    elif cat == "3D":
        head = "🔐 <b>STATUS ➡️ 3D Card</b>"
    else:
        head = "❌ <b>STATUS ➡️ Declined</b>"
    price_disp = f"{r['price']} {r['currency']}".strip() if r["price"] != "?" else "N/A"
    quote = (
        f"🛡️ BIN: {r.get('bin') or 'N/A'}\n"
        f"🐱 Bank: {r.get('bank') or 'N/A'}\n"
        f"⚡ Brand: {r.get('brand') or 'N/A'}\n"
        f"✅ Country: {r.get('country') or 'N/A'}\n"
        f"⏱ Time ➡️ {r.get('time', 0)}s | 📶 Proxy ➡️ {proxy_display(r.get('proxy', ''))}"
    )
    return (
        f"{head}\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"💳 Card ➡️ <code>{r['card']}</code>\n"
        f"📄 Response ➡️ <b>{r['response']}</b>\n"
        f"⚡ Gateway ➡️ <b>{r['gateway']} • ${price_disp}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"<blockquote>{quote}</blockquote>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"🔍 By ➡️ <b>{username}</b> | 💎 Dev ➡️ <b>Not found</b>"
    )

def proxy_report_text(alive: int, dead: int, ok: bool) -> str:
    action = "✅ All healthy" if ok else "⚠️ Some dead"
    alive_chk = "✅" if alive > 0 else "⚠️"
    dead_chk  = "✅" if dead == 0 else "⚠️"
    act_chk   = "✅" if ok else "⚠️"
    return (
        f"🛡️ <b>Proxy Preflight</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"<blockquote>"
        f"◯ Alive ➔ {alive_chk} <b>{alive}</b>\n"
        f"◯ Dead ➔ {dead_chk} <b>{dead}</b>\n"
        f"◯ Action ➔ {act_chk} <b>{action}</b>"
        f"</blockquote>"
    )

# ═══════════════════════════════════════════════════════════════
# SESSION FILES
# ═══════════════════════════════════════════════════════════════
def fmt_price_part(r: dict) -> str:
    price = str(r.get("price", "?") or "?").strip()
    cur = str(r.get("currency", "") or "").strip()
    if price in ("", "?", "None", "null", "0", "0.0"):
        return f"? {cur}".strip() if cur else "?"
    return f"{price} {cur}".strip()

def fmt_card_line(r: dict) -> str:
    card = r["card"]
    resp = r["response"] or "NO_RESPONSE"
    gateway = r["gateway"] or "Unknown"
    attempts = r.get("attempts", 1)
    suffix = f" (try {attempts})" if attempts > 1 else ""
    return f"{card} ➔ {resp} • {fmt_price_part(r)} | Gtw: {gateway}{suffix}"

def build_session_file(session: dict) -> str:
    sid = session["sid"]
    username = session.get("username") or "Unknown"
    results = list(session["results"].values())
    stats = {
        "charged": sum(1 for r in results if r.get("category") == "CHARGED"),
        "live": sum(1 for r in results if r.get("category") == "LIVE"),
        "3d": sum(1 for r in results if r.get("category") == "3D"),
        "declined": sum(1 for r in results if r.get("category") == "DECLINED"),
        "error": sum(1 for r in results if r.get("category") == "ERROR"),
        "unresolved": sum(1 for r in results if needs_retry(r)),
    }
    lines = [
        f"SESSION_{sid} CARDS",
        f"USER: {username}",
        f"STATS: {stats['charged']} charged, {stats['live']} live, "
        f"{stats['3d']} 3d, {stats['declined']} declined, {stats['error']} errors",
        f"UNRESOLVED (? price): {stats['unresolved']}",
        "=" * 50,
        "",
    ]
    cats = [
        ("CHARGED",  "💎 HIT DETECTED",   "=" * 40),
        ("LIVE",     "✅ LIVE CARD",      "=" * 40),
        ("3D",       "🔐 3D CARD",        "=" * 40),
        ("DECLINED", "❌ DECLINED CARDS", "=" * 40),
        ("ERROR",    "⚠️ ERRORS",         "=" * 40),
    ]
    for cat, header, sep in cats:
        group = [r for r in results if r.get("category") == cat]
        if not group: continue
        lines.append(header)
        lines.append(sep)
        for r in group:
            lines.append(fmt_card_line(r))
        lines.append("")
    return "\n".join(lines)

def build_sub_file(session: dict, cat: str) -> str:
    results = [r for r in session["results"].values() if r.get("category") == cat]
    return "\n".join(r["card"] for r in results) + ("\n" if results else "")

# ═══════════════════════════════════════════════════════════════
# CHECKER ENGINE — aggressive retry-until-clean
# ═══════════════════════════════════════════════════════════════
async def process_one(http, session, card, sem, proxy_list, bot, chat_id, username,
                      attempt_map, round_num):
    async with sem:
        if session.get("cancel"): return
        attempt_map[card] = attempt_map.get(card, 0) + 1
        prev = session["results"].get(card)
        last_proxy = prev.get("proxy") if prev else None

        if len(proxy_list) > 1 and last_proxy:
            choices = [p for p in proxy_list if p != last_proxy]
            proxy = random.choice(choices) if choices else random.choice(proxy_list)
        else:
            proxy = random.choice(proxy_list)

        r = await call_api(http, card, proxy)
        if not r: return
        r["attempts"] = attempt_map[card]
        session["results"][card] = r

        # Status update throttle
        now = time.time()
        if now - session.get("last_update", 0) > 3:
            session["last_update"] = now
            label = "Processing" if round_num == 0 else "Retrying"
            text = status_text(session, label)
            if session.get("last_text") != text:
                session["last_text"] = text
                try:
                    await bot.edit_message_text(
                        chat_id=chat_id,
                        message_id=session["status_msg_id"],
                        text=text,
                        reply_markup=status_kb(session),
                        parse_mode=ParseMode.HTML,
                    )
                except Exception:
                    pass

        # Notify only for resolved good cards
        if r["category"] in ("CHARGED", "LIVE", "3D") and r.get("price") != "?":
            try:
                msg = await bot.send_message(
                    chat_id=chat_id,
                    text=card_status_text(r, username),
                    parse_mode=ParseMode.HTML,
                )
                if r["category"] == "CHARGED":
                    try:
                        await bot.pin_chat_message(chat_id, msg.message_id, disable_notification=True)
                    except Exception:
                        pass
                    gc = STATE.get("admin_gc")
                    if gc:
                        try:
                            await bot.copy_message(int(gc), chat_id, msg.message_id)
                        except Exception:
                            pass
            except Exception:
                pass

async def run_mass_check(bot: Bot, user_id: int, chat_id: int, cards: list[str], reply_to: Message):
    if SESSIONS.get(user_id, {}).get("running"):
        await reply_to.reply("⚠️ Session already running. Send /stop to cancel.")
        return
    proxies = STATE.get("alive_proxies", [])
    if not proxies:
        await reply_to.reply("⚠️ No alive proxies. Add via /proxy and validate with /chkpxy.")
        return
    if not STATE.get("apis"):
        await reply_to.reply("⚠️ No API endpoints. Admin must add via /addapi.")
        return

    full_name = (reply_to.from_user.full_name or "").strip()
    username = (reply_to.from_user.username
                or (full_name if full_name else None)
                or f"user_{user_id}")

    session = {
        "running": True, "cancel": False,
        "cards": cards, "results": {},
        "chat_id": chat_id, "user_id": user_id,
        "username": username,
        "start": time.time(),
        "sid": gen_session_id(),
        "last_update": 0, "last_text": None,
        "round": 0, "pending_now": len(cards),
    }
    SESSIONS[user_id] = session

    status_msg = await reply_to.reply(
        text=status_text(session, "Processing"),
        reply_markup=status_kb(session),
        parse_mode=ParseMode.HTML,
    )
    session["status_msg_id"] = status_msg.message_id

    attempt_map = {c: 0 for c in cards}

    try:
        async with aiohttp.ClientSession() as http:
            pending = list(cards)
            round_idx = 0

            while pending and round_idx < MAX_ROUNDS:
                if session["cancel"]:
                    log.info("cancelled by user")
                    break
                if time.time() - session["start"] > MAX_SESSION_SEC:
                    log.warning("session wall-time cap hit")
                    break

                session["round"] = round_idx
                session["pending_now"] = len(pending)
                conc = CONCURRENCY if round_idx == 0 else RETRY_CONCURRENCY
                sem = asyncio.Semaphore(conc)

                log.info(f"=== ROUND {round_idx} START — {len(pending)} cards (conc={conc}) ===")

                tasks = [
                    process_one(http, session, c, sem, proxies, bot, chat_id,
                                username, attempt_map, round_idx)
                    for c in pending
                ]
                await asyncio.gather(*tasks, return_exceptions=True)

                # Force final status update for this round
                try:
                    label = "Processing" if round_idx == 0 else "Retrying"
                    session["last_update"] = 0  # bypass throttle
                    text = status_text(session, label)
                    await bot.edit_message_text(
                        chat_id=chat_id,
                        message_id=session["status_msg_id"],
                        text=text,
                        reply_markup=status_kb(session),
                        parse_mode=ParseMode.HTML,
                    )
                    session["last_text"] = text
                except Exception:
                    pass

                # Hard abort if this round was dominated by API errors
                round_results = [session["results"].get(c, {}) for c in pending]
                err_count = sum(1 for r in round_results if r.get("error"))
                if (len(pending) > 3
                        and err_count >= len(pending) * BAD_API_ERROR_RATE):
                    log.warning(f"Round {round_idx}: API error rate {err_count}/{len(pending)} — aborting")
                    await bot.send_message(
                        chat_id,
                        f"⚠️ <b>Session aborted</b> — {err_count}/{len(pending)} cards "
                        f"returned API errors on round {round_idx}. Check API/proxies.",
                        parse_mode=ParseMode.HTML,
                    )
                    break

                # Compute next pending: ONLY cards that still need retry
                next_pending = []
                for c in pending:
                    if attempt_map.get(c, 0) >= MAX_ATTEMPTS:
                        continue
                    if needs_retry(session["results"].get(c)):
                        next_pending.append(c)

                log.info(f"=== ROUND {round_idx} END — {len(pending)} → {len(next_pending)} need retry ===")

                if not next_pending:
                    log.info("clean — 0 unresolved, stopping")
                    break

                pending = next_pending
                round_idx += 1

                if round_idx > 0:
                    await asyncio.sleep(RETRY_DELAY)

    finally:
        session["running"] = False
        completed_text = status_text(session, "Completed")
        try:
            await bot.edit_message_text(
                chat_id=chat_id,
                message_id=session["status_msg_id"],
                text=completed_text,
                reply_markup=status_kb(session),
                parse_mode=ParseMode.HTML,
            )
        except Exception as e:
            log.warning(f"final edit failed: {e}")
            try:
                await bot.send_message(chat_id, completed_text,
                                       reply_markup=status_kb(session),
                                       parse_mode=ParseMode.HTML)
            except Exception:
                log.exception("final send failed")

        results = list(session["results"].values())
        unresolved = [r for r in results if needs_retry(r)]
        if unresolved:
            sample_attempts = [r.get("attempts", 1) for r in unresolved]
            max_try = max(sample_attempts) if sample_attempts else 1
            await bot.send_message(
                chat_id,
                f"⚠️ <b>{len(unresolved)} card(s) unresolved</b>\n"
                f"Tried up to <b>{max_try}</b> times each. API kept returning "
                f"<code>?</code> price for these cards.\n"
                f"They're in the session file — look for <code>(try N)</code> suffix.",
                parse_mode=ParseMode.HTML,
            )

        await finalize_session(bot, session)

async def finalize_session(bot: Bot, session: dict):
    chat_id = session["chat_id"]
    sid = session["sid"]

    body = build_session_file(session).encode("utf-8")
    await bot.send_document(
        chat_id=chat_id,
        document=BufferedInputFile(body, filename=f"SESSION_{sid}_CARDS.txt"),
        caption=f"📄 <b>Session overview</b>",
        parse_mode=ParseMode.HTML,
    )

    for name, cat, emoji in [
        ("Charged.txt",      "CHARGED",  "💼"),
        ("Insufficient.txt", "LIVE",     "📥"),
        ("3D.txt",           "3D",       "🔐"),
        ("Declined.txt",     "DECLINED", "📤"),
        ("Errors.txt",       "ERROR",    "⚠️"),
    ]:
        content = build_sub_file(session, cat)
        count = len([r for r in session["results"].values() if r.get("category") == cat])
        if count == 0 and cat in ("3D", "ERROR"):
            continue
        await bot.send_document(
            chat_id=chat_id,
            document=BufferedInputFile(content.encode("utf-8"), filename=name),
            caption=f"{emoji} <code>{name}</code> ➔ <b>{count}</b>",
            parse_mode=ParseMode.HTML,
        )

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
            await m.answer_photo(photo=img, caption=welcome_text(), reply_markup=welcome_kb())
            return
        except Exception:
            pass
    await m.answer(welcome_text(), reply_markup=welcome_kb())

@router.message(Command("cmd"))
async def cmd_help(m: Message):
    if not has_access(m.from_user.id):
        await m.reply("❌ No access. Use /redeem &lt;key&gt; to get access.")
        return
    text = (
        "📖 <b>Commands</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━\n"
        "🔹 <code>/sh cc|mm|yy|cvv</code> — single CC check\n"
        "🔹 <code>/msh</code> — mass check (reply to .txt or send lines)\n"
        "🔹 <code>/proxy</code> — add proxies (one per line, reply to .txt or args)\n"
        "🔹 <code>/chkpxy</code> — validate &amp; keep live HQ proxies\n"
        "🔹 <code>/rmpxy</code> — wipe all proxies\n"
        "🔹 <code>/redeem &lt;key&gt;</code> — redeem access key\n"
        "🔹 <code>/stop</code> — stop running session\n"
        "━━━━━━━━━━━━━━━━━━━━━\n"
        "🖋 Dev ➡️ <b>Not found</b>"
    )
    await m.reply(text)

@router.message(Command("redeem"))
async def cmd_redeem(m: Message):
    args = m.text.split(maxsplit=1)
    if len(args) < 2:
        await m.reply("Usage: <code>/redeem FUN-BOT-XXXXXXXX</code>")
        return
    key = args[1].strip()
    kdata = STATE["keys"].get(key)
    if not kdata:
        await m.reply("❌ Invalid key."); return
    if kdata.get("used"):
        await m.reply("❌ Key already used."); return
    kdata["used"] = True
    kdata["owner"] = m.from_user.id
    uid = str(m.from_user.id)
    STATE["users"].setdefault(uid, {"access": False, "key": None, "username": ""})
    STATE["users"][uid]["access"] = True
    STATE["users"][uid]["key"] = key
    STATE["users"][uid]["username"] = m.from_user.username or STATE["users"][uid].get("username", "")
    save_state()
    await m.reply("✅ Key redeemed. You now have access. Use /cmd.")

@router.message(Command("proxy"))
async def cmd_proxy(m: Message):
    if not has_access(m.from_user.id):
        await m.reply("❌ No access."); return
    lines = []
    if m.reply_to_message and m.reply_to_message.document:
        try:
            file = await bot.get_file(m.reply_to_message.document.file_id)
            content = await bot.download_file(file.file_path)
            lines = content.read().decode("utf-8", errors="ignore").splitlines()
        except Exception as e:
            await m.reply(f"❌ Failed to read file: {e}"); return
    elif len(m.text.split(maxsplit=1)) > 1:
        lines = m.text.split(maxsplit=1)[1].splitlines()
    else:
        await m.reply("Send proxies one per line, or reply to a .txt file."); return
    proxies = [p.strip() for p in lines if p.strip()]
    if not proxies:
        await m.reply("❌ No proxies found."); return
    STATE["proxies"] = proxies
    save_state()
    await m.reply(f"📥 Saved <b>{len(proxies)}</b> proxies. Running preflight...")
    asyncio.create_task(proxy_preflight_and_report(bot, m.chat.id, proxies))

async def proxy_preflight_and_report(bot: Bot, chat_id: int, proxies: list[str]):
    try:
        if not await check_egress():
            await bot.send_message(
                chat_id,
                "⚠️ <b>Preflight aborted</b>\n"
                "Render cannot reach validation endpoints (ipify / httpbin / ifconfig).\n"
                "Proxies were <b>not checked</b> — this is a network problem.",
            )
            return
        result = await check_proxies_batch(proxies)
        alive, dead, bad = result["alive"], result["dead"], result["bad_format"]
        STATE["alive_proxies"] = alive
        save_state()
        body = proxy_report_text(len(alive), len(dead), dead == 0 and bad == 0)
        if bad:
            sample = "\n".join(f"<code>{p[:60]}</code>" for p in bad[:3])
            body += f"\n\n⚠️ <b>Bad format ({len(bad)})</b>\n{sample}"
        if len(dead) == len(proxies) and not alive and not bad:
            sample = "\n".join(f"<code>{p[:60]}</code>" for p in proxies[:3])
            body += (
                f"\n\n🔍 <b>Debug — sample tested:</b>\n{sample}\n"
                f"<i>If these look right, proxies are genuinely dead.</i>"
            )
        await bot.send_message(chat_id=chat_id, text=body)
    except Exception:
        log.exception("preflight failed")
        await bot.send_message(chat_id, "❌ Preflight crashed — check Render logs.")

@router.message(Command("chkpxy"))
async def cmd_chkpxy(m: Message):
    if not has_access(m.from_user.id):
        await m.reply("❌ No access."); return
    if not STATE["proxies"]:
        await m.reply("❌ No proxies stored."); return
    await m.reply("🛡️ Checking proxies...")
    await proxy_preflight_and_report(bot, m.chat.id, STATE["proxies"])

@router.message(Command("rmpxy"))
async def cmd_rmpxy(m: Message):
    if not has_access(m.from_user.id):
        await m.reply("❌ No access."); return
    STATE["proxies"] = []; STATE["alive_proxies"] = []
    save_state()
    await m.reply("🗑 All proxies removed.")

@router.message(Command("stop"))
async def cmd_stop(m: Message):
    sess = SESSIONS.get(m.from_user.id)
    if sess and sess.get("running"):
        sess["cancel"] = True
        await m.reply("🛑 Stopping session...")
    else:
        await m.reply("Nothing running.")

@router.message(Command("sh"))
async def cmd_sh(m: Message):
    if not has_access(m.from_user.id):
        await m.reply("❌ No access."); return
    args = m.text.split(maxsplit=1)
    if len(args) < 2:
        await m.reply("Usage: <code>/sh cc|mm|yy|cvv</code>"); return
    card = normalize_card(args[1].strip())
    if not card:
        await m.reply("❌ Invalid card format."); return
    await run_mass_check(bot, m.from_user.id, m.chat.id, [card], m)

@router.message(Command("msh"))
async def cmd_msh(m: Message):
    if not has_access(m.from_user.id):
        await m.reply("❌ No access."); return
    lines = []
    if m.reply_to_message and m.reply_to_message.document:
        try:
            file = await bot.get_file(m.reply_to_message.document.file_id)
            content = await bot.download_file(file.file_path)
            lines = content.read().decode("utf-8", errors="ignore").splitlines()
        except Exception as e:
            await m.reply(f"❌ Failed to read file: {e}"); return
    elif len(m.text.split(maxsplit=1)) > 1:
        lines = m.text.split(maxsplit=1)[1].splitlines()
    else:
        await m.reply("Send cards one per line, or reply to a .txt file."); return
    cards = []
    for l in lines:
        c = normalize_card(l)
        if c: cards.append(c)
    if not cards:
        await m.reply("❌ No valid cards found."); return
    await run_mass_check(bot, m.from_user.id, m.chat.id, cards, m)

# ─── ADMIN ────────────────────────────────────────────────────
@router.message(Command("panel"))
async def cmd_panel(m: Message):
    if not is_admin(m.from_user.id): return
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔑 Gen Key", callback_data="admin_genkey"),
         InlineKeyboardButton(text="📋 List Keys", callback_data="admin_listkeys")],
        [InlineKeyboardButton(text="🌐 Add API", callback_data="admin_addapi"),
         InlineKeyboardButton(text="📋 List APIs", callback_data="admin_listapis")],
        [InlineKeyboardButton(text="🚀 Set Admin GC", callback_data="admin_setgc"),
         InlineKeyboardButton(text="🖼 Set Image", callback_data="admin_setimage")],
        [InlineKeyboardButton(text="👥 Users", callback_data="admin_users")],
        [InlineKeyboardButton(text="💾 Backup", callback_data="admin_backup")],
        [InlineKeyboardButton(text="❌ Close", callback_data="close")],
    ])
    await m.answer("🛡️ <b>Admin Panel</b>", reply_markup=kb)

@router.message(Command("genkey"))
async def cmd_genkey(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    count = 1
    if len(args) > 1 and args[1].isdigit():
        count = min(int(args[1]), 50)
    keys = []
    for _ in range(count):
        k = gen_key()
        STATE["keys"][k] = {"used": False, "owner": None, "created": int(time.time())}
        keys.append(k)
    save_state()
    out = "\n".join(f"<code>{k}</code>" for k in keys)
    await m.reply(f"🔑 <b>Generated {count} key(s)</b>\n{out}")

@router.message(Command("addapi"))
async def cmd_addapi(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2:
        await m.reply("Usage: <code>/addapi https://endpoint.url/</code>"); return
    url = args[1].strip()
    if url not in STATE["apis"]:
        STATE["apis"].append(url); save_state()
    await m.reply(f"✅ API added. Total: <b>{len(STATE['apis'])}</b>")

@router.message(Command("api"))
async def cmd_api(m: Message):
    if not is_admin(m.from_user.id): return
    if not STATE["apis"]:
        await m.reply("No APIs."); return
    lines = [f"{i+1}. <code>{u}</code>" for i, u in enumerate(STATE["apis"])]
    await m.reply("🌐 <b>API Endpoints</b>\n" + "\n".join(lines))

@router.message(Command("rmapi"))
async def cmd_rmapi(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2:
        await m.reply("Usage: <code>/rmapi &lt;index or url&gt;</code>"); return
    arg = args[1].strip()
    if arg.isdigit():
        idx = int(arg) - 1
        if 0 <= idx < len(STATE["apis"]):
            removed = STATE["apis"].pop(idx); save_state()
            await m.reply(f"🗑 Removed <code>{removed}</code>")
        else:
            await m.reply("❌ Index out of range.")
    else:
        if arg in STATE["apis"]:
            STATE["apis"].remove(arg); save_state()
            await m.reply(f"🗑 Removed <code>{arg}</code>")
        else:
            await m.reply("❌ URL not found.")

@router.message(Command("laudapromax"))
async def cmd_gc(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2:
        await m.reply("Usage: <code>/laudapromax -100xxxxxxxxxx</code>"); return
    try:
        gc_id = int(args[1].strip())
    except ValueError:
        await m.reply("❌ Invalid chat id."); return
    STATE["admin_gc"] = gc_id; save_state()
    await m.reply(f"✅ Admin GC set: <code>{gc_id}</code>")

@router.message(Command("setimage"))
async def cmd_setimage(m: Message):
    if not is_admin(m.from_user.id): return
    if not m.reply_to_message or not m.reply_to_message.photo:
        await m.reply("Reply to a photo with /setimage"); return
    STATE["welcome_image"] = m.reply_to_message.photo[-1].file_id
    save_state()
    await m.reply("✅ Welcome image set.")

@router.message(Command("rmimage"))
async def cmd_rmimage(m: Message):
    if not is_admin(m.from_user.id): return
    STATE["welcome_image"] = None; save_state()
    await m.reply("🗑 Welcome image removed.")

@router.message(Command("users"))
async def cmd_users(m: Message):
    if not is_admin(m.from_user.id): return
    users = STATE.get("users", {})
    if not users:
        await m.reply("No users."); return
    lines = []
    for uid, info in list(users.items())[:50]:
        lines.append(f"<code>{uid}</code> — access={info.get('access')} — @{info.get('username','')}")
    await m.reply("👥 <b>Users</b>\n" + "\n".join(lines))

@router.message(Command("apiprobe"))
async def cmd_apiprobe(m: Message):
    if not is_admin(m.from_user.id): return
    args = m.text.split(maxsplit=1)
    if len(args) < 2:
        await m.reply("Usage: <code>/apiprobe cc|mm|yy|cvv</code>"); return
    card = normalize_card(args[1].strip())
    if not card:
        await m.reply("❌ Invalid card format."); return
    if not STATE["apis"]:
        await m.reply("❌ No API configured."); return
    if not STATE["alive_proxies"]:
        await m.reply("❌ No alive proxies."); return
    proxy = random.choice(STATE["alive_proxies"])
    cc, mm, yy, cvv = card.split("|")
    url = f"{STATE['apis'][0].rstrip('/')}/?{cc}|{mm}|{yy}|{cvv}&proxy={proxy}"
    await m.reply(f"🔍 Probing...\n<code>{url}</code>")
    try:
        async with aiohttp.ClientSession() as http:
            async with http.get(url, timeout=aiohttp.ClientTimeout(total=API_TIMEOUT)) as r:
                status = r.status
                txt = await r.text()
                await m.reply(
                    f"<b>Status:</b> {status}\n"
                    f"<b>Raw response:</b>\n<code>{txt[:1000]}</code>"
                )
    except Exception as e:
        await m.reply(f"❌ Probe error: <code>{e}</code>")

# ─── BACKUP / RESTORE ────────────────────────────────────────
def build_backup_payload() -> dict:
    return {
        "bot": "FUN BOT",
        "version": 6,
        "exported_at": datetime.utcnow().isoformat() + "Z",
        "admin_id": ADMIN_ID,
        "state": {
            "apis": STATE.get("apis", []),
            "keys": STATE.get("keys", {}),
            "proxies": STATE.get("proxies", []),
            "alive_proxies": STATE.get("alive_proxies", []),
            "welcome_image": STATE.get("welcome_image"),
            "admin_gc": STATE.get("admin_gc"),
            "users": STATE.get("users", {}),
        },
    }

@router.message(Command("backup"))
async def cmd_backup(m: Message):
    if not is_admin(m.from_user.id): return
    payload = build_backup_payload()
    blob = json.dumps(payload, indent=2).encode("utf-8")
    stamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    filename = f"funbot_backup_{stamp}.json"
    summary = (
        f"💾 <b>FUN BOT Backup</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"🌐 APIs: <b>{len(payload['state']['apis'])}</b>\n"
        f"🔑 Keys: <b>{len(payload['state']['keys'])}</b>\n"
        f"📡 Proxies: <b>{len(payload['state']['proxies'])}</b>\n"
        f"✅ Alive: <b>{len(payload['state']['alive_proxies'])}</b>\n"
        f"👥 Users: <b>{len(payload['state']['users'])}</b>\n"
        f"🚀 Admin GC: <code>{payload['state']['admin_gc'] or '—'}</code>\n"
        f"🖼 Image: <b>{'set' if payload['state']['welcome_image'] else '—'}</b>"
    )
    await m.answer_document(
        document=BufferedInputFile(blob, filename=filename),
        caption=summary,
        parse_mode=ParseMode.HTML,
    )

@router.message(Command("restore"))
async def cmd_restore(m: Message):
    if not is_admin(m.from_user.id): return
    if not m.reply_to_message or not m.reply_to_message.document:
        await m.reply("Reply to a backup JSON file with <code>/restore</code>")
        return
    doc = m.reply_to_message.document
    if not doc.file_name or not doc.file_name.endswith(".json"):
        await m.reply("❌ Backup must be a .json file.")
        return
    try:
        file = await bot.get_file(doc.file_id)
        content = await bot.download_file(file.file_path)
        data = json.loads(content.read().decode("utf-8"))
    except Exception as e:
        await m.reply(f"❌ Failed to read backup: <code>{e}</code>")
        return

    if not isinstance(data, dict) or "state" not in data:
        await m.reply("❌ Invalid backup structure."); return
    st = data["state"]
    if not isinstance(st, dict):
        await m.reply("❌ Corrupt backup state."); return

    restored = []
    if "apis" in st and isinstance(st["apis"], list):
        STATE["apis"] = st["apis"]; restored.append(f"apis({len(st['apis'])})")
    if "keys" in st and isinstance(st["keys"], dict):
        STATE["keys"] = st["keys"]; restored.append(f"keys({len(st['keys'])})")
    if "proxies" in st and isinstance(st["proxies"], list):
        STATE["proxies"] = st["proxies"]; restored.append(f"proxies({len(st['proxies'])})")
    if "alive_proxies" in st and isinstance(st["alive_proxies"], list):
        STATE["alive_proxies"] = st["alive_proxies"]; restored.append(f"alive({len(st['alive_proxies'])})")
    if "welcome_image" in st:
        STATE["welcome_image"] = st["welcome_image"]
    if "admin_gc" in st:
        STATE["admin_gc"] = st["admin_gc"]
    if "users" in st and isinstance(st["users"], dict):
        STATE["users"] = st["users"]; restored.append(f"users({len(st['users'])})")

    save_state()
    await m.reply(
        "✅ <b>Restore complete</b>\n"
        f"Restored: {', '.join(restored) or 'nothing'}\n"
        f"🖼 Image: {'restored' if STATE.get('welcome_image') else '—'}\n"
        f"🚀 Admin GC: <code>{STATE.get('admin_gc') or '—'}</code>",
    )

# ─── CALLBACKS ───────────────────────────────────────────────
@router.callback_query(F.data == "menu_profile")
async def cb_profile(c: CallbackQuery):
    uid = c.from_user.id
    info = STATE["users"].get(str(uid), {})
    text = (
        "👤 <b>Profile</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━\n"
        f"🆔 ID: <code>{uid}</code>\n"
        f"🔑 Access: <b>{'✅ Yes' if info.get('access') else '❌ No'}</b>\n"
        f"🗝 Key: <code>{info.get('key') or '—'}</code>\n"
        f"📡 Proxies saved: <b>{len(STATE.get('proxies', []))}</b>\n"
        f"🔧 APIs available: <b>{len(STATE.get('apis', []))}</b>"
    )
    await c.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔙 Back", callback_data="menu_back")]
    ]))
    await c.answer()

@router.callback_query(F.data == "menu_commands")
async def cb_commands(c: CallbackQuery):
    text = (
        "📖 <b>Commands</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━\n"
        "🔹 /cmd — list all commands\n"
        "🔹 /sh cc|mm|yy|cvv — single CC\n"
        "🔹 /msh — mass check\n"
        "🔹 /proxy — add proxies\n"
        "🔹 /chkpxy — validate proxies\n"
        "🔹 /rmpxy — remove all proxies\n"
        "🔹 /redeem &lt;key&gt; — redeem access\n"
        "🔹 /stop — stop running session"
    )
    await c.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔙 Back", callback_data="menu_back")]
    ]))
    await c.answer()

@router.callback_query(F.data == "menu_pricing")
async def cb_pricing(c: CallbackQuery):
    await c.message.edit_text(
        "⭐ <b>Pricing</b>\n━━━━━━━━━━━━━━━━━━━━━\n📦 Contact admin for plans.\n🖋 Dev ➡️ <b>Not found</b>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🔙 Back", callback_data="menu_back")]
        ]),
    )
    await c.answer()

@router.callback_query(F.data == "menu_dev")
async def cb_dev(c: CallbackQuery):
    await c.message.edit_text(
        "🛡️ <b>Dev</b>\n━━━━━━━━━━━━━━━━━━━━━\n<i>Not found.</i>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🔙 Back", callback_data="menu_back")]
        ]),
    )
    await c.answer()

@router.callback_query(F.data == "menu_support")
async def cb_support(c: CallbackQuery):
    await c.message.edit_text(
        "💬 <b>Support</b>\n━━━━━━━━━━━━━━━━━━━━━\n<i>Contact admin.</i>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🔙 Back", callback_data="menu_back")]
        ]),
    )
    await c.answer()

@router.callback_query(F.data == "menu_back")
async def cb_back(c: CallbackQuery):
    try:
        if c.message.photo:
            await c.message.edit_caption(caption=welcome_text(), reply_markup=welcome_kb())
        else:
            await c.message.edit_text(welcome_text(), reply_markup=welcome_kb())
    except Exception:
        await c.message.answer(welcome_text(), reply_markup=welcome_kb())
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
        sess["cancel"] = True
        await c.answer("🛑 Stopping...")
    else:
        await c.answer("Nothing running.")

@router.callback_query(F.data.startswith("sess_"))
async def cb_sess_view(c: CallbackQuery):
    sess = SESSIONS.get(c.from_user.id)
    if not sess:
        await c.answer("No active session."); return
    data = c.data
    results = list(sess["results"].values())
    if data == "sess_all":
        group, label = results, "All"
    elif data == "sess_charged":
        group = [r for r in results if r["category"] == "CHARGED"]; label = "Charged"
    elif data == "sess_approved":
        group = [r for r in results if r["category"] in ("CHARGED", "LIVE")]; label = "Approved"
    else:
        await c.answer(); return
    if not group:
        await c.answer(f"No {label} cards yet."); return
    lines = [f"<b>{label} ({len(group)})</b>", ""]
    for r in group[:40]:
        lines.append(f"<code>{r['card']}</code> ➔ {r['response']}")
    text = "\n".join(lines)
    if len(text) > 3800: text = text[:3800] + "\n..."
    await c.message.answer(text)
    await c.answer()

@router.callback_query(F.data == "admin_panel")
async def cb_admin_panel(c: CallbackQuery):
    if not is_admin(c.from_user.id):
        await c.answer("Not available.", show_alert=False); return
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔑 Gen Key", callback_data="admin_genkey"),
         InlineKeyboardButton(text="📋 List Keys", callback_data="admin_listkeys")],
        [InlineKeyboardButton(text="🌐 Add API", callback_data="admin_addapi"),
         InlineKeyboardButton(text="📋 List APIs", callback_data="admin_listapis")],
        [InlineKeyboardButton(text="🚀 Set Admin GC", callback_data="admin_setgc"),
         InlineKeyboardButton(text="🖼 Set Image", callback_data="admin_setimage")],
        [InlineKeyboardButton(text="👥 Users", callback_data="admin_users")],
        [InlineKeyboardButton(text="💾 Backup", callback_data="admin_backup")],
        [InlineKeyboardButton(text="❌ Close", callback_data="close")],
    ])
    try:
        await c.message.edit_text("🛡️ <b>Admin Panel</b>", reply_markup=kb)
    except Exception:
        await c.message.answer("🛡️ <b>Admin Panel</b>", reply_markup=kb)
    await c.answer()

@router.callback_query(F.data == "admin_genkey")
async def cb_admin_genkey(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    k = gen_key()
    STATE["keys"][k] = {"used": False, "owner": None, "created": int(time.time())}
    save_state()
    await c.message.answer(f"🔑 <code>{k}</code>")
    await c.answer()

@router.callback_query(F.data == "admin_listkeys")
async def cb_admin_listkeys(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    keys = STATE.get("keys", {})
    if not keys:
        await c.answer("No keys yet."); return
    lines = [f"{'✅' if v.get('used') else '🟢'} <code>{k}</code>" for k, v in list(keys.items())[-30:]]
    await c.message.answer("🔑 <b>Keys</b>\n" + "\n".join(lines))
    await c.answer()

@router.callback_query(F.data == "admin_addapi")
async def cb_admin_addapi(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    await c.message.answer("Send <code>/addapi https://endpoint.url/</code>")
    await c.answer()

@router.callback_query(F.data == "admin_listapis")
async def cb_admin_listapis(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    if not STATE["apis"]:
        await c.answer("No APIs."); return
    lines = [f"{i+1}. <code>{u}</code>" for i, u in enumerate(STATE["apis"])]
    await c.message.answer("🌐 <b>APIs</b>\n" + "\n".join(lines))
    await c.answer()

@router.callback_query(F.data == "admin_setgc")
async def cb_admin_setgc(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    await c.message.answer("Send <code>/laudapromax -100xxxxxxxxxx</code>")
    await c.answer()

@router.callback_query(F.data == "admin_setimage")
async def cb_admin_setimage(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    await c.message.answer("Reply to a photo with <code>/setimage</code>")
    await c.answer()

@router.callback_query(F.data == "admin_users")
async def cb_admin_users(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    users = STATE.get("users", {})
    if not users:
        await c.answer("No users."); return
    lines = [f"<code>{uid}</code> — {'✅' if info.get('access') else '❌'} — @{info.get('username','')}"
             for uid, info in list(users.items())[:50]]
    await c.message.answer("👥 <b>Users</b>\n" + "\n".join(lines))
    await c.answer()

@router.callback_query(F.data == "admin_backup")
async def cb_admin_backup(c: CallbackQuery):
    if not is_admin(c.from_user.id): return await c.answer()
    payload = build_backup_payload()
    blob = json.dumps(payload, indent=2).encode("utf-8")
    stamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    filename = f"funbot_backup_{stamp}.json"
    await c.message.answer_document(
        document=BufferedInputFile(blob, filename=filename),
        caption="💾 <b>Backup</b> — reply to this file with /restore to restore config.",
        parse_mode=ParseMode.HTML,
    )
    await c.answer()

# ═══════════════════════════════════════════════════════════════
# HEALTH & MAIN
# ═══════════════════════════════════════════════════════════════
async def health(request):
    return web.json_response({"status": "ok", "uptime": int(time.time())})

async def start_health_server():
    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    log.info(f"Health server on :{PORT}")

async def main():
    if not BOT_TOKEN:
        raise SystemExit("BOT_TOKEN env required")
    await start_health_server()
    log.info(f"Starting bot polling... socks_support={SOCKS_AVAILABLE}")
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())

if __name__ == "__main__":
    asyncio.run(main())
