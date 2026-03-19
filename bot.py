"""
Shopify Hunter Bot — Telegram Bot
Two modules: /findstores (dork search) + /fetchstores (product checker)
Plus /proxy (scrape & validate proxies)
"""

import os
import re
import time
import asyncio
import logging
import threading
import requests
from io import BytesIO
from datetime import datetime
from urllib.parse import unquote, urlparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Set, Optional

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, InputFile
from telegram.ext import (
    Application, CommandHandler, CallbackQueryHandler,
    ContextTypes, MessageHandler, filters
)
from telegram.constants import ParseMode

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# ─── CONFIG ──────────────────────────────────────────────────────────────────

BOT_TOKEN = os.getenv("BOT_TOKEN", "YOUR_BOT_TOKEN_HERE")

SHOPIFY_DORKS = [
    "inurl:myshopify.com",
    'intext:"powered by Shopify"',
    'inurl:myshopify.com intext:"Add to cart"',
    'inurl:myshopify.com intext:"Free shipping"',
    'site:myshopify.com',
    'inurl:myshopify.com -www',
    'intext:"Shopify" inurl:".myshopify.com/products"',
    'inurl:myshopify.com intext:"checkout"',
]

PROXY_SOURCES = [
    "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/http/data.txt",
    "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/all/data.txt",
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/socks5.txt",
    "https://api.proxyscrape.com/v2/?request=getproxies&protocol=http",
    "https://api.proxyscrape.com/v2/?request=getproxies&protocol=socks5",
    "https://www.proxy-list.download/api/v1/get?type=http",
    "https://raw.githubusercontent.com/mmpx12/proxy-list/master/http.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
]

PROXY_TEST_URL = "http://httpbin.org/ip"
PROXY_TIMEOUT = 8

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/123.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

# ─── GLOBAL STATE ─────────────────────────────────────────────────────────────

class BotState:
    def __init__(self):
        self.proxies: List[str] = []           # validated proxies in db
        self.stop_flags: dict = {}             # chat_id -> threading.Event
        self.active_tasks: dict = {}           # chat_id -> task name

state = BotState()

# ─── HELPERS ─────────────────────────────────────────────────────────────────

def get_proxy_dict() -> Optional[dict]:
    if state.proxies:
        p = state.proxies[0]
        return {"http": f"http://{p}", "https": f"http://{p}"}
    return None

def extract_shopify_domains(html: str) -> Set[str]:
    domains = set()
    patterns = [
        r'([\w\-]+\.myshopify\.com)',
        r'href="(https?://[\w\-]+\.myshopify\.com[^"]*)"',
        r'RU=([^/&"]+myshopify\.com[^/&"]*)',
    ]
    for pattern in patterns:
        for match in re.findall(pattern, html, re.IGNORECASE):
            url = unquote(match).strip()
            parsed = urlparse(url if url.startswith("http") else "https://" + url)
            host = parsed.netloc or parsed.path
            host = host.split("/")[0].lower()
            if host.endswith(".myshopify.com") and len(host) > 14:
                domains.add(host)
    return domains

def yahoo_search_page(dork: str, page: int, session: requests.Session) -> str:
    start = (page - 1) * 10 + 1
    url = f"https://search.yahoo.com/search?p={requests.utils.quote(dork)}&b={start}&pz=10"
    try:
        r = session.get(url, timeout=12, proxies=get_proxy_dict())
        r.raise_for_status()
        return r.text
    except Exception as e:
        logger.warning(f"Yahoo page {page} error: {e}")
        return ""

def fetch_shopify_products(domain: str, cheap_threshold: float = 999999) -> dict:
    """Fetch products from a Shopify store."""
    url = f"https://{domain}/products.json?limit=250"
    try:
        r = requests.get(url, headers=HEADERS, timeout=12, proxies=get_proxy_dict())
        if r.status_code != 200:
            return {"domain": domain, "error": f"HTTP {r.status_code}", "products": []}
        data = r.json()
        products = data.get("products", [])
        
        cheap = []
        min_price = None
        total_variants = 0
        
        for p in products:
            for v in p.get("variants", []):
                try:
                    price = float(v.get("price", 0))
                    total_variants += 1
                    if min_price is None or price < min_price:
                        min_price = price
                    if price <= cheap_threshold:
                        cheap.append({
                            "title": p.get("title", "Unknown"),
                            "variant": v.get("title", ""),
                            "price": price,
                            "handle": p.get("handle", ""),
                        })
                except (ValueError, TypeError):
                    pass
        
        cheap.sort(key=lambda x: x["price"])
        return {
            "domain": domain,
            "error": None,
            "total_products": len(products),
            "total_variants": total_variants,
            "cheap": cheap[:10],
            "min_price": min_price,
        }
    except requests.exceptions.ConnectionError:
        return {"domain": domain, "error": "Connection refused / not a Shopify store", "products": []}
    except Exception as e:
        return {"domain": domain, "error": str(e), "products": []}

def validate_proxy(proxy: str) -> bool:
    try:
        r = requests.get(
            PROXY_TEST_URL,
            proxies={"http": f"http://{proxy}", "https": f"http://{proxy}"},
            timeout=PROXY_TIMEOUT
        )
        return r.status_code == 200
    except Exception:
        return False

def scrape_proxies_from_source(url: str) -> List[str]:
    try:
        r = requests.get(url, timeout=15, headers=HEADERS)
        r.raise_for_status()
        text = r.text
        # Match ip:port pattern
        return re.findall(r'\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}:\d{2,5}\b', text)
    except Exception as e:
        logger.warning(f"Proxy source {url} failed: {e}")
        return []

# ─── /start ───────────────────────────────────────────────────────────────────

async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    text = (
        "🛍️ *Shopify Hunter Bot*\n\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "📡 `/findstores` — Dork search for Shopify stores\n"
        "🔍 `/fetchstores` — Check stores & find cheap products\n"
        "🔒 `/proxy` — Scrape & validate proxies\n"
        "ℹ️ `/status` — Bot status & proxy count\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        "Use `/findstores` to discover stores, then `/fetchstores` to analyze them."
    )
    await update.message.reply_text(text, parse_mode=ParseMode.MARKDOWN)

# ─── /status ──────────────────────────────────────────────────────────────────

async def cmd_status(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    active = state.active_tasks.get(chat_id, "None")
    proxy_count = len(state.proxies)
    text = (
        f"📊 *Bot Status*\n\n"
        f"🔄 Active task: `{active}`\n"
        f"🔒 Proxies in DB: `{proxy_count}`\n"
        f"🕐 Time: `{datetime.now().strftime('%H:%M:%S')}`"
    )
    await update.message.reply_text(text, parse_mode=ParseMode.MARKDOWN)

# ─── /findstores ──────────────────────────────────────────────────────────────

async def cmd_findstores(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    
    if state.active_tasks.get(chat_id):
        await update.message.reply_text("⚠️ A task is already running. Use /stop first.")
        return

    # Parse args: /findstores [pages] [threads]
    args = ctx.args
    pages = int(args[0]) if args and args[0].isdigit() else 5
    threads = int(args[1]) if len(args) > 1 and args[1].isdigit() else 3

    msg = await update.message.reply_text(
        f"🔍 *Starting Shopify Dork Search*\n"
        f"📄 Pages per dork: `{pages}`\n"
        f"⚡ Threads: `{threads}`\n"
        f"🎯 Dorks: `{len(SHOPIFY_DORKS)}`\n\n"
        f"_Searching Yahoo..._",
        parse_mode=ParseMode.MARKDOWN
    )

    stop_event = threading.Event()
    state.stop_flags[chat_id] = stop_event
    state.active_tasks[chat_id] = "findstores"

    # Stop button
    keyboard = [[InlineKeyboardButton("🛑 Stop", callback_data=f"stop_{chat_id}")]]
    await msg.edit_reply_markup(InlineKeyboardMarkup(keyboard))

    loop = asyncio.get_event_loop()

    def run_search():
        found_domains: Set[str] = set()
        session = requests.Session()
        session.headers.update(HEADERS)
        start_time = time.time()

        for dork_idx, dork in enumerate(SHOPIFY_DORKS):
            if stop_event.is_set():
                break

            dork_domains: Set[str] = set()

            with ThreadPoolExecutor(max_workers=threads) as executor:
                futures = {
                    executor.submit(yahoo_search_page, dork, p, session): p
                    for p in range(1, pages + 1)
                }
                for future in as_completed(futures):
                    if stop_event.is_set():
                        break
                    html = future.result()
                    new = extract_shopify_domains(html)
                    dork_domains.update(new)
                    found_domains.update(new)

            elapsed = time.time() - start_time

            # Progress update
            status_text = (
                f"🔍 *Shopify Dork Search*\n\n"
                f"📌 Dork `{dork_idx+1}/{len(SHOPIFY_DORKS)}`:\n`{dork[:50]}`\n\n"
                f"🛍️ *Stores Found:* `{len(found_domains)}`\n"
                f"⏱️ *Time:* `{elapsed:.0f}s`"
            )
            keyboard = [[InlineKeyboardButton("🛑 Stop", callback_data=f"stop_{chat_id}")]]
            asyncio.run_coroutine_threadsafe(
                msg.edit_text(status_text, parse_mode=ParseMode.MARKDOWN,
                              reply_markup=InlineKeyboardMarkup(keyboard)),
                loop
            )
            time.sleep(1.2)  # Polite delay between dorks

        elapsed = time.time() - start_time
        stopped = stop_event.is_set()

        # Final message
        final_text = (
            f"{'🛑 Stopped' if stopped else '✅ Done'}  — *Shopify Dork Search*\n\n"
            f"🛍️ *Stores Found:* `{len(found_domains)}`\n"
            f"⏱️ *Time Taken:* `{elapsed:.0f}s`\n\n"
            f"_Tap Get Sites to download the list_"
        )

        # Save to file
        txt_bytes = BytesIO()
        txt_bytes.write("\n".join(sorted(found_domains)).encode())
        txt_bytes.seek(0)
        txt_bytes.name = "shopify_stores.txt"

        keyboard = [
            [InlineKeyboardButton("📥 Get Sites", callback_data=f"getsites_{chat_id}"),
             InlineKeyboardButton("🔍 Fetch Now", callback_data=f"fetchnow_{chat_id}")]
        ]

        # Store file in context for callback
        ctx.bot_data[f"sites_{chat_id}"] = (txt_bytes.getvalue(), len(found_domains))
        ctx.bot_data[f"domains_{chat_id}"] = list(found_domains)

        asyncio.run_coroutine_threadsafe(
            msg.edit_text(final_text, parse_mode=ParseMode.MARKDOWN,
                          reply_markup=InlineKeyboardMarkup(keyboard)),
            loop
        )

        state.active_tasks.pop(chat_id, None)
        state.stop_flags.pop(chat_id, None)

    thread = threading.Thread(target=run_search, daemon=True)
    thread.start()

# ─── /fetchstores ─────────────────────────────────────────────────────────────

async def cmd_fetchstores(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id

    if state.active_tasks.get(chat_id):
        await update.message.reply_text("⚠️ A task is already running. Use /stop first.")
        return

    # Check for attached file or stored domains
    domains = ctx.bot_data.get(f"domains_{chat_id}", [])

    if update.message.document:
        await update.message.reply_text("📂 Send the .txt file with domains and I'll analyze them.")
        return

    if not domains:
        await update.message.reply_text(
            "⚠️ No stores loaded.\n\n"
            "Either:\n"
            "• Run `/findstores` first\n"
            "• Send a `.txt` file with one domain per line",
            parse_mode=ParseMode.MARKDOWN
        )
        return

    args = ctx.args
    threshold = float(args[0]) if args and args[0].replace(".", "").isdigit() else 20.0

    msg = await update.message.reply_text(
        f"🔍 *Fetching {len(domains)} Shopify Stores*\n"
        f"💰 Cheap threshold: `${threshold}`\n\n"
        f"_Starting..._",
        parse_mode=ParseMode.MARKDOWN
    )

    stop_event = threading.Event()
    state.stop_flags[chat_id] = stop_event
    state.active_tasks[chat_id] = "fetchstores"

    keyboard = [[InlineKeyboardButton("🛑 Stop", callback_data=f"stop_{chat_id}")]]
    await msg.edit_reply_markup(InlineKeyboardMarkup(keyboard))

    loop = asyncio.get_event_loop()

    def run_fetch():
        results = []
        start_time = time.time()
        total = len(domains)

        for idx, domain in enumerate(domains):
            if stop_event.is_set():
                break

            result = fetch_shopify_products(domain, threshold)
            results.append(result)

            ok = [r for r in results if not r.get("error")]
            cheap_total = sum(len(r.get("cheap", [])) for r in ok)
            elapsed = time.time() - start_time

            status_text = (
                f"🔍 *Fetching Stores*\n\n"
                f"⚙️ Progress: `{idx+1}/{total}`\n"
                f"✅ Success: `{len(ok)}`\n"
                f"💰 Cheap Products: `{cheap_total}`\n"
                f"📦 Current: `{domain}`\n"
                f"⏱️ Time: `{elapsed:.0f}s`"
            )
            keyboard = [[InlineKeyboardButton("🛑 Stop", callback_data=f"stop_{chat_id}")]]
            asyncio.run_coroutine_threadsafe(
                msg.edit_text(status_text, parse_mode=ParseMode.MARKDOWN,
                              reply_markup=InlineKeyboardMarkup(keyboard)),
                loop
            )

        elapsed = time.time() - start_time
        stopped = stop_event.is_set()
        ok_results = [r for r in results if not r.get("error")]
        all_cheap = []
        for r in ok_results:
            for item in r.get("cheap", []):
                all_cheap.append({**item, "store": r["domain"]})
        all_cheap.sort(key=lambda x: x["price"])

        # Build report
        lines = []
        for r in ok_results:
            mp = f"${r['min_price']:.2f}" if r.get("min_price") is not None else "N/A"
            lines.append(
                f"🛍️ {r['domain']}\n"
                f"   📦 Products: {r['total_products']} | 💰 Cheap: {len(r['cheap'])} | Min: {mp}"
            )
            for item in r["cheap"][:3]:
                lines.append(f"   └─ ${item['price']:.2f} — {item['title'][:40]}")

        report_bytes = BytesIO("\n".join(lines).encode())
        report_bytes.name = "fetch_results.txt"
        report_bytes.seek(0)

        # Top 5 cheapest
        top5 = "\n".join(
            f"  `${i['price']:.2f}` — {i['title'][:30]} @ {i['store']}"
            for i in all_cheap[:5]
        ) or "_None found_"

        final_text = (
            f"{'🛑 Stopped' if stopped else '✅ Done'}  — *Store Fetch*\n\n"
            f"✅ *Stores OK:* `{len(ok_results)}`\n"
            f"❌ *Errors:* `{len(results)-len(ok_results)}`\n"
            f"💰 *Cheap Products:* `{len(all_cheap)}`\n"
            f"⏱️ *Time:* `{elapsed:.0f}s`\n\n"
            f"*Top Cheapest:*\n{top5}"
        )

        ctx.bot_data[f"report_{chat_id}"] = report_bytes.getvalue()

        keyboard = [[InlineKeyboardButton("📥 Get Report", callback_data=f"getreport_{chat_id}")]]
        asyncio.run_coroutine_threadsafe(
            msg.edit_text(final_text, parse_mode=ParseMode.MARKDOWN,
                          reply_markup=InlineKeyboardMarkup(keyboard)),
            loop
        )
        state.active_tasks.pop(chat_id, None)
        state.stop_flags.pop(chat_id, None)

    thread = threading.Thread(target=run_fetch, daemon=True)
    thread.start()

# ─── Handle .txt file uploads ─────────────────────────────────────────────────

async def handle_document(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    doc = update.message.document
    if not doc.file_name.endswith(".txt"):
        return
    file = await doc.get_file()
    data = await file.download_as_bytearray()
    text = data.decode(errors="ignore")
    domains = [
        line.strip().replace("https://", "").replace("http://", "").rstrip("/")
        for line in text.splitlines()
        if line.strip() and "." in line.strip()
    ]
    ctx.bot_data[f"domains_{chat_id}"] = domains
    await update.message.reply_text(
        f"✅ Loaded `{len(domains)}` domains from file.\n"
        f"Now run `/fetchstores` to analyze them.",
        parse_mode=ParseMode.MARKDOWN
    )

# ─── /proxy ───────────────────────────────────────────────────────────────────

async def cmd_proxy(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id

    if state.active_tasks.get(chat_id):
        await update.message.reply_text("⚠️ A task is already running. Use /stop first.")
        return

    msg = await update.message.reply_text(
        "🔒 *Proxy Scraper & Validator*\n\n"
        f"📡 Sources: `{len(PROXY_SOURCES)}`\n"
        "_Scraping proxy lists..._",
        parse_mode=ParseMode.MARKDOWN
    )

    stop_event = threading.Event()
    state.stop_flags[chat_id] = stop_event
    state.active_tasks[chat_id] = "proxy"

    keyboard = [[InlineKeyboardButton("🛑 Stop", callback_data=f"stop_{chat_id}")]]
    await msg.edit_reply_markup(InlineKeyboardMarkup(keyboard))

    loop = asyncio.get_event_loop()

    def run_proxy():
        start_time = time.time()
        all_proxies: Set[str] = set()

        # Scrape
        for i, source in enumerate(PROXY_SOURCES):
            if stop_event.is_set():
                break
            found = scrape_proxies_from_source(source)
            all_proxies.update(found)

            asyncio.run_coroutine_threadsafe(
                msg.edit_text(
                    f"🔒 *Proxy Scraper*\n\n"
                    f"📡 Source `{i+1}/{len(PROXY_SOURCES)}`\n"
                    f"📋 Raw Proxies: `{len(all_proxies)}`\n"
                    f"_Scraping..._",
                    parse_mode=ParseMode.MARKDOWN,
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🛑 Stop", callback_data=f"stop_{chat_id}")]])
                ),
                loop
            )

        # Validate
        proxy_list = list(all_proxies)
        valid: List[str] = []
        tested = 0

        asyncio.run_coroutine_threadsafe(
            msg.edit_text(
                f"🔒 *Proxy Validator*\n\n"
                f"📋 Found: `{len(proxy_list)}` proxies\n"
                f"🧪 Testing... `0/{len(proxy_list)}`",
                parse_mode=ParseMode.MARKDOWN,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🛑 Stop", callback_data=f"stop_{chat_id}")]])
            ),
            loop
        )

        with ThreadPoolExecutor(max_workers=50) as executor:
            futures = {executor.submit(validate_proxy, p): p for p in proxy_list}
            for future in as_completed(futures):
                if stop_event.is_set():
                    break
                proxy = futures[future]
                tested += 1
                if future.result():
                    valid.append(proxy)

                if tested % 50 == 0 or tested == len(proxy_list):
                    elapsed = time.time() - start_time
                    asyncio.run_coroutine_threadsafe(
                        msg.edit_text(
                            f"🔒 *Proxy Validator*\n\n"
                            f"📋 Raw: `{len(proxy_list)}`\n"
                            f"✅ Valid: `{len(valid)}`\n"
                            f"🧪 Tested: `{tested}/{len(proxy_list)}`\n"
                            f"⏱️ Time: `{elapsed:.0f}s`",
                            parse_mode=ParseMode.MARKDOWN,
                            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🛑 Stop", callback_data=f"stop_{chat_id}")]])
                        ),
                        loop
                    )

        elapsed = time.time() - start_time
        stopped = stop_event.is_set()
        ctx.bot_data[f"fresh_proxies_{chat_id}"] = valid

        final_text = (
            f"{'🛑 Stopped' if stopped else '✅ Done'}  — *Proxy Scan*\n\n"
            f"📋 *Proxies Found:* `{len(proxy_list)}`\n"
            f"✅ *Valid Proxies:* `{len(valid)}`\n"
            f"⏱️ *Time:* `{elapsed:.0f}s`\n\n"
            f"_Tap Use Proxies to add them to the bot's database_"
        )
        keyboard = [
            [InlineKeyboardButton("✅ Use Proxies", callback_data=f"useproxies_{chat_id}"),
             InlineKeyboardButton("📥 Download", callback_data=f"dlproxies_{chat_id}")]
        ]
        asyncio.run_coroutine_threadsafe(
            msg.edit_text(final_text, parse_mode=ParseMode.MARKDOWN,
                          reply_markup=InlineKeyboardMarkup(keyboard)),
            loop
        )
        state.active_tasks.pop(chat_id, None)
        state.stop_flags.pop(chat_id, None)

    thread = threading.Thread(target=run_proxy, daemon=True)
    thread.start()

# ─── /stop ────────────────────────────────────────────────────────────────────

async def cmd_stop(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    ev = state.stop_flags.get(chat_id)
    if ev:
        ev.set()
        await update.message.reply_text("🛑 Stop signal sent. Finishing current task...")
    else:
        await update.message.reply_text("ℹ️ No active task to stop.")

# ─── CALLBACKS ────────────────────────────────────────────────────────────────

async def handle_callback(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    data = query.data
    chat_id = update.effective_chat.id

    if data.startswith("stop_"):
        target = int(data.split("_")[1])
        ev = state.stop_flags.get(target)
        if ev:
            ev.set()
            await query.answer("🛑 Stop signal sent!", show_alert=True)

    elif data.startswith("getsites_"):
        payload = ctx.bot_data.get(f"sites_{chat_id}")
        if payload:
            raw, count = payload
            bio = BytesIO(raw)
            bio.name = "shopify_stores.txt"
            bio.seek(0)
            await ctx.bot.send_document(
                chat_id=chat_id,
                document=InputFile(bio, filename="shopify_stores.txt"),
                caption=f"🛍️ {count} Shopify stores found"
            )
        else:
            await query.answer("No sites data available.", show_alert=True)

    elif data.startswith("getreport_"):
        raw = ctx.bot_data.get(f"report_{chat_id}")
        if raw:
            bio = BytesIO(raw)
            bio.name = "fetch_report.txt"
            bio.seek(0)
            await ctx.bot.send_document(
                chat_id=chat_id,
                document=InputFile(bio, filename="fetch_report.txt"),
                caption="📊 Fetch results report"
            )
        else:
            await query.answer("No report available.", show_alert=True)

    elif data.startswith("useproxies_"):
        proxies = ctx.bot_data.get(f"fresh_proxies_{chat_id}", [])
        state.proxies = proxies
        await query.answer(f"✅ {len(proxies)} proxies added to DB!", show_alert=True)
        await ctx.bot.send_message(chat_id, f"✅ *{len(proxies)} proxies* are now active in the bot.", parse_mode=ParseMode.MARKDOWN)

    elif data.startswith("dlproxies_"):
        proxies = ctx.bot_data.get(f"fresh_proxies_{chat_id}", [])
        if proxies:
            bio = BytesIO("\n".join(proxies).encode())
            bio.name = "valid_proxies.txt"
            bio.seek(0)
            await ctx.bot.send_document(
                chat_id=chat_id,
                document=InputFile(bio, filename="valid_proxies.txt"),
                caption=f"🔒 {len(proxies)} valid proxies"
            )

    elif data.startswith("fetchnow_"):
        domains = ctx.bot_data.get(f"domains_{chat_id}", [])
        if domains:
            await ctx.bot.send_message(chat_id, f"✅ {len(domains)} stores loaded. Run /fetchstores to analyze.")
        else:
            await query.answer("No domains stored.", show_alert=True)

# ─── MAIN ─────────────────────────────────────────────────────────────────────

def main():
    app = Application.builder().token(BOT_TOKEN).build()

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("findstores", cmd_findstores))
    app.add_handler(CommandHandler("fetchstores", cmd_fetchstores))
    app.add_handler(CommandHandler("proxy", cmd_proxy))
    app.add_handler(CommandHandler("stop", cmd_stop))
    app.add_handler(CallbackQueryHandler(handle_callback))
    app.add_handler(MessageHandler(filters.Document.FileExtension("txt"), handle_document))

    logger.info("Bot started.")
    app.run_polling(drop_pending_updates=True)

if __name__ == "__main__":
    main()
