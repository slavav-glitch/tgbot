#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Beautiful Signals Bot — expanded production-ready single-file

Features:
- Telegram bot (python-telegram-bot v20+) with commands:
  /start, /help, /language, /news, /btc, /ton, /signals, /stats (admin)
- SQLite persistence: users, subscriptions, image_cache, signals_history
- DeliveryQueue rate-limited sender
- TradingView webhook (Flask) running in separate thread: /tradingview
- In-memory TTL cache for Binance/CoinGecko to reduce requests
- OG image async extractor with DB caching
- Periodic background tasks (cache cleanup)
- Configurable via environment variables (TG_BOT_TOKEN, ADMIN_ID, etc.)
Run:
  TG_BOT_TOKEN="123:ABC..." python bot.py
or:
  python bot.py --token "123:ABC..."
Dependencies:
  pip install python-telegram-bot requests aiohttp flask
"""

from __future__ import annotations
import matplotlib.pyplot as plt
import asyncio
import aiohttp
import requests
import io
import logging
import os
import re
import sys
import html
import json
import sqlite3
import threading
import argparse
import time
from typing import Any, Dict, List, Optional, Callable, Tuple
from datetime import datetime, timezone, timedelta

# Flask for webhook
from flask import Flask, request

# Telegram imports
try:
    from telegram import (
        Update,
        InlineKeyboardButton,
        InlineKeyboardMarkup,
        KeyboardButton,
        ReplyKeyboardMarkup,
        constants as tg_constants,
    )
    from telegram.ext import (
        ApplicationBuilder,
        CommandHandler,
        CallbackQueryHandler,
        ContextTypes,
    )
except Exception:
    print("Install python-telegram-bot: pip install python-telegram-bot")
    raise

# ----------------------------
# Configuration (env / defaults)
# ----------------------------
TG_BOT_TOKEN = os.getenv(
    # or pass --token
    "7978830662:AAGYbqArOkNInMwlCJE5o0UNDhKHokCtM8E", "").strip()
ADMIN_ID = int(os.getenv("ADMIN_ID", "0")) if os.getenv("ADMIN_ID") else None
DB_PATH = os.getenv("DB_PATH", "By14_tradingbot.sqlite")
LOG_FILE = os.getenv("LOG_FILE", "By14_tradingbot.log")
RATE_PER_MIN = int(os.getenv("RATE_PER_MIN", "30"))
DEFAULT_LANGUAGE = os.getenv("DEFAULT_LANGUAGE", "en").lower()
HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "9.0"))
# cache for binance/cg
CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", "60"))
IMAGE_CACHE_TTL = int(os.getenv("IMAGE_CACHE_TTL", str(24 * 3600)))  # 1 day

RSS_SOURCES = [
    "https://www.coindesk.com/arc/outboundfeeds/rss/",
    "https://cointelegraph.com/rss",
    "https://cryptonews.com/news/feed",
]

SYMBOLS = {
    "btc": {"binance": "BTCUSDT", "coingecko": "bitcoin", "display": "BTC"},
    "ton": {"binance": "TONUSDT", "coingecko": "toncoin", "display": "TON"},
}

LANGUAGES = {"en": "English", "ru": "Русский"}

TRANSLATIONS = {
    "welcome_title": {"en": "Welcome to By14_tradingbot ✨", "ru": "Добро пожаловать в By14_tradingbot ✨"},
    "welcome_body": {
        "en": (
            "👋 Hi {name}! Welcome to *By14 Trading Signals* ✨\n\n"
            "Stay on top of crypto markets with real-time signals for BTC and TON!\n\n"
            "🔥 What you can do here:\n"
            "• Subscribe to /btc or /ton and receive signals every 5 minutes\n"
            "• Toggle your subscriptions anytime\n"
            "• Check your active signals with /signals\n"
            "• Change language with /language en|ru\n"
            "• Explore the latest crypto news with /news\n\n"
            "• Use /autonews on|off for enable or disable autonews"

            "All data is updated automatically, stored securely, and delivered only to subscribed users.\n\n"
            "⚠️ *Important:* This bot provides educational signals only. Not financial advice. Trading crypto involves high risk — you are responsible for your own decisions."
        ),
        "ru": (
            "👋 Привет, {name}! Добро пожаловать в *By14 Trading Signals* ✨\n\n"
            "Будьте в курсе рынка криптовалют с актуальными сигналами для BTC и TON!\n\n"
            "🔥 Что можно делать:\n"
            "• Подписаться на /btc или /ton и получать сигналы каждые 5 минут\n"
            "• Легко переключать подписки\n"
            "• Проверять активные сигналы через /signals\n"
            "• Менять язык через /language en|ru\n"
            "• Читать свежие крипто-новости через /news\n\n"
            "•Используйте /autonews on|off, чтобы включить или отключить авто-новости."

            "Все данные обновляются автоматически, безопасно сохраняются и отправляются только подписчикам.\n\n"
            "⚠️ *Важно:* Бот предоставляет сигналы исключительно для обучения. Не является финансовым советом. Торговля криптовалютой связана с высоким риском — ответственность за решения лежит на вас."
        )
    },

    "help": {"en": "Available: /start /help /language <en|ru> /news /btc /ton /signals", "ru": "Доступные: /start /help /language <en|ru> /news /btc /ton /signals"},
    "language_set": {"en": "Interface language set to {lang_name}.", "ru": "Язык интерфейса установлен: {lang_name}."},
    "unsupported_language": {"en": "Unsupported language. Supported: {langs}.", "ru": "Язык не поддерживается. Поддерживаемые: {langs}."},
    "subscribed": {"en": "✅ You are now subscribed to {symbol} signals.", "ru": "✅ Вы подписаны на сигналы {symbol}."},
    "unsubscribed": {"en": "❌ You have been unsubscribed from {symbol}.", "ru": "❌ Вы отписаны от сигналов {symbol}."},
    "signals_list_none": {"en": "You have no subscriptions.", "ru": "У вас нет подписок."},
    "signals_list_some": {"en": "Your subscriptions: {list}", "ru": "Ваши подписки: {list}"},
    "fetching_news": {"en": "Fetching latest news...", "ru": "Получаю последние новости..."},
    "no_news": {"en": "No recent news found.", "ru": "Свежих новостей не найдено."},
    "signal_caption": {"en": "{emoji} *{pair}*\nPrice: `{price}` USD\n24h: `{chg_pct}%` ({chg_abs})\n{extra}",
                       "ru": "{emoji} *{pair}*\nЦена: `{price}` USD\n24ч: `{chg_pct}%` ({chg_abs})\n{extra}"},
}

# ----------------------------
# Logging
# ----------------------------
_console_stream = io.TextIOWrapper(
    sys.stdout.buffer, encoding="utf-8", errors="replace", line_buffering=True)
console_handler = logging.StreamHandler(_console_stream)
console_handler.setFormatter(logging.Formatter(
    "%(asctime)s %(levelname)-7s %(message)s"))
logger = logging.getLogger("beautiful_signals_bot")
logger.setLevel(logging.INFO)
logger.addHandler(console_handler)
try:
    fh = logging.FileHandler(LOG_FILE, encoding="utf-8")
    fh.setFormatter(logging.Formatter(
        "%(asctime)s %(levelname)-7s %(message)s"))
    fh.setLevel(logging.INFO)
    logger.addHandler(fh)
except Exception:
    logger.warning(
        "Cannot create log file handler, continuing without file logging.")

# ----------------------------
# Helpers
# ----------------------------


def tr(key: str, lang: str = DEFAULT_LANGUAGE, **kwargs) -> str:
    if key not in TRANSLATIONS:
        return key
    lang = lang if lang in LANGUAGES else DEFAULT_LANGUAGE
    template = TRANSLATIONS[key].get(
        lang, TRANSLATIONS[key].get(DEFAULT_LANGUAGE, ""))
    if kwargs:
        try:
            return template.format(**kwargs)
        except Exception:
            return template
    return template


def escape_markdown(text: str) -> str:
    return re.sub(r"([\[_\*`])", r"\\\1", text)

# ----------------------------
# Database (SQLite)
# ----------------------------


# ----------------------------
# Database (SQLite)
# ----------------------------

class Database:
    def __init__(self, path: str = DB_PATH):
        self.path = path
        self.conn = sqlite3.connect(self.path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self):
        cur = self.conn.cursor()
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                language TEXT NOT NULL DEFAULT '{DEFAULT_LANGUAGE}',
                auto_news INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS subscriptions (
                user_id INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (user_id, symbol)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS image_cache (
                url TEXT PRIMARY KEY,
                content_type TEXT,
                fetched_at TEXT,
                attempts INTEGER DEFAULT 0
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS signals_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                received_at TEXT NOT NULL,
                pair TEXT,
                signal TEXT,
                payload TEXT
            )
        """)
        self.conn.commit()

    def ensure_user(self, user_id: int, language: Optional[str] = None):
        now = datetime.now(timezone.utc).isoformat()
        lc = language if language and language in LANGUAGES else DEFAULT_LANGUAGE
        cur = self.conn.cursor()
        cur.execute(
            "INSERT OR IGNORE INTO users (user_id, language, auto_news, created_at) VALUES (?, ?, 0, ?)",
            (int(user_id), lc, now)
        )
        self.conn.commit()

    def set_user_language(self, user_id: int, language: str):
        cur = self.conn.cursor()
        cur.execute("UPDATE users SET language=? WHERE user_id=?",
                    (language, int(user_id)))
        if cur.rowcount == 0:
            self.ensure_user(user_id, language)
        else:
            self.conn.commit()

    def get_user_language(self, user_id: int) -> str:
        cur = self.conn.cursor()
        cur.execute("SELECT language FROM users WHERE user_id=?",
                    (int(user_id),))
        r = cur.fetchone()
        if r and r["language"] in LANGUAGES:
            return r["language"]
        return DEFAULT_LANGUAGE

    # ----------------------------
    # AUTO NEWS METHODS (исправлено)
    # ----------------------------
    def set_auto_news(self, user_id: int, enabled: bool):
        cur = self.conn.cursor()
        cur.execute(
            "UPDATE users SET auto_news=? WHERE user_id=?",
            (1 if enabled else 0, int(user_id))
        )
        self.conn.commit()

    def get_auto_news(self, user_id: int) -> bool:
        cur = self.conn.cursor()
        cur.execute("SELECT auto_news FROM users WHERE user_id=?",
                    (int(user_id),))
        row = cur.fetchone()
        if not row:
            return False
        return bool(row["auto_news"])

    # ----------------------------

    def add_subscription(self, user_id: int, symbol: str):
        now = datetime.now(timezone.utc).isoformat()
        cur = self.conn.cursor()
        cur.execute(
            "INSERT OR IGNORE INTO subscriptions (user_id, symbol, created_at) VALUES (?, ?, ?)",
            (int(user_id), symbol.upper(), now)
        )
        self.conn.commit()

    def remove_subscription(self, user_id: int, symbol: str):
        cur = self.conn.cursor()
        cur.execute(
            "DELETE FROM subscriptions WHERE user_id=? AND symbol=?",
            (int(user_id), symbol.upper())
        )
        self.conn.commit()

    def is_subscribed(self, user_id: int, symbol: str) -> bool:
        cur = self.conn.cursor()
        cur.execute(
            "SELECT 1 FROM subscriptions WHERE user_id=? AND symbol=? LIMIT 1",
            (int(user_id), symbol.upper())
        )
        return cur.fetchone() is not None

    def list_subscriptions(self, user_id: int) -> List[str]:
        cur = self.conn.cursor()
        cur.execute(
            "SELECT symbol FROM subscriptions WHERE user_id=?", (int(user_id),))
        return [r["symbol"] for r in cur.fetchall()]

    def cache_image_record(self, url: str, content_type: Optional[str]):
        now = datetime.now(timezone.utc).isoformat()
        cur = self.conn.cursor()
        cur.execute(
            "INSERT OR REPLACE INTO image_cache (url, content_type, fetched_at, attempts) VALUES (?, ?, ?, COALESCE((SELECT attempts FROM image_cache WHERE url=?), 0)+1)",
            (url, content_type, now, url)
        )
        self.conn.commit()

    def get_image_record(self, url: str):
        cur = self.conn.cursor()
        cur.execute("SELECT * FROM image_cache WHERE url=?", (url,))
        return cur.fetchone()

    def save_signal_history(self, pair: str, signal: str, payload: str):
        now = datetime.now(timezone.utc).isoformat()
        cur = self.conn.cursor()
        cur.execute(
            "INSERT INTO signals_history (received_at, pair, signal, payload) VALUES (?, ?, ?, ?)",
            (now, pair, signal, payload)
        )
        self.conn.commit()

    def get_stats(self) -> Dict[str, int]:
        cur = self.conn.cursor()
        cur.execute("SELECT COUNT(*) as cnt FROM users")
        users_cnt = cur.fetchone()["cnt"]
        cur.execute("SELECT COUNT(*) as cnt FROM subscriptions")
        subs_cnt = cur.fetchone()["cnt"]
        cur.execute("SELECT COUNT(*) as cnt FROM signals_history")
        hist_cnt = cur.fetchone()["cnt"]
        return {"users": users_cnt, "subscriptions": subs_cnt, "signals": hist_cnt}


db = Database()

# ----------------------------
# In-memory TTL cache helpers
# ----------------------------


class TTLCache:
    def __init__(self):
        # key -> (expiry_ts, value)
        self.store: Dict[str, Tuple[float, Any]] = {}
        self.lock = asyncio.Lock()

    async def get(self, key: str):
        async with self.lock:
            v = self.store.get(key)
            if not v:
                return None
            expiry, val = v
            if time.time() >= expiry:
                del self.store[key]
                return None
            return val

    async def set(self, key: str, value: Any, ttl: int):
        async with self.lock:
            self.store[key] = (time.time() + ttl, value)

    async def clear_expired(self):
        async with self.lock:
            now = time.time()
            keys = [k for k, (exp, _) in self.store.items() if exp <= now]
            for k in keys:
                del self.store[k]

                # ----------------------------------------
# AUTO NEWS COMMANDS
# ----------------------------------------


async def autonews_on_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user:
        return

    db.ensure_user(user.id)
    db.set_auto_news(user.id, True)

    await update.message.reply_text(
        "🔔 Авто-новости включены!\n"
        "Каждый час буду присылать свежий крипто-дайджест."
    )


async def autonews_off_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user:
        return

    db.ensure_user(user.id)
    db.set_auto_news(user.id, False)

    await update.message.reply_text("🔕 Авто-новости выключены.")


api_cache = TTLCache()

# ----------------------------
# DeliveryQueue (rate-limited)
# ----------------------------


class DeliveryQueue:
    def __init__(self, app, rate_per_min: int = RATE_PER_MIN):
        self.app = app
        self.rate_per_min = max(1, int(rate_per_min))
        self.delay_seconds = 60.0 / float(self.rate_per_min)
        self._q: asyncio.Queue = asyncio.Queue()
        self._task: Optional[asyncio.Task] = None
        self._stopped = False

    async def start(self):
        if self._task is None:
            self._task = asyncio.create_task(self._worker())
            logger.info("DeliveryQueue started, rate=%d/min (delay=%.2fs)",
                        self.rate_per_min, self.delay_seconds)

    async def stop(self):
        self._stopped = True
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        logger.info("DeliveryQueue stopped")

    async def push(self, coro_callable: Callable[[], Any]):
        await self._q.put(coro_callable)

    async def _worker(self):
        while not self._stopped:
            try:
                coro_callable = await self._q.get()
                try:
                    await coro_callable()
                except Exception:
                    logger.exception("DeliveryQueue worker - send failed")
                await asyncio.sleep(self.delay_seconds)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("DeliveryQueue worker exception, sleeping 1s")
                await asyncio.sleep(1.0)


delivery_queue: Optional[DeliveryQueue] = None
tg_app = None  # set on startup

# ----------------------------
# Networking helpers (sync wrappers inside threads)
# ----------------------------


def fetch_binance_24h_sync(symbol: str) -> Optional[Dict[str, Any]]:
    try:
        url = "https://api.binance.com/api/v3/ticker/24hr"
        resp = requests.get(url, params={"symbol": symbol}, timeout=HTTP_TIMEOUT, headers={
                            "User-Agent": "Mozilla/5.0"})
        resp.raise_for_status()
        return resp.json()
    except Exception:
        logger.debug("fetch_binance_24h failed for %s", symbol, exc_info=True)
        return None


def fetch_coingecko_coin_sync(coin_id: str) -> Optional[Dict[str, Any]]:
    try:
        url = f"https://api.coingecko.com/api/v3/coins/{coin_id}"
        resp = requests.get(url, params={"localization": "false", "tickers": "false",
                            "market_data": "true"}, timeout=HTTP_TIMEOUT, headers={"User-Agent": "Mozilla/5.0"})
        resp.raise_for_status()
        return resp.json()
    except Exception:
        logger.debug("fetch_coingecko_coin failed for %s",
                     coin_id, exc_info=True)
        return None


async def get_binance_cached(symbol: str) -> Optional[Dict[str, Any]]:
    key = f"binance:{symbol}"
    cached = await api_cache.get(key)
    if cached:
        return cached
    # call sync function in thread
    res = await asyncio.to_thread(fetch_binance_24h_sync, symbol)
    if res:
        await api_cache.set(key, res, CACHE_TTL_SECONDS)
    return res


async def get_coingecko_cached(coin_id: str) -> Optional[Dict[str, Any]]:
    key = f"cg:{coin_id}"
    cached = await api_cache.get(key)
    if cached:
        return cached
    res = await asyncio.to_thread(fetch_coingecko_coin_sync, coin_id)
    if res:
        await api_cache.set(key, res, CACHE_TTL_SECONDS)
    return res


async def extract_og_image_async(url: str) -> Optional[str]:
    if not url:
        return None
    url_clean = re.sub(r"<!\[CDATA\[|\]\]>", "", url).strip()
    if not (url_clean.startswith("http://") or url_clean.startswith("https://")):
        return None
    # check DB image cache first
    rec = db.get_image_record(url_clean)
    if rec:
        # fetched_at in isoformat; try to respect TTL
        try:
            fetched_at = datetime.fromisoformat(rec["fetched_at"])
            age = (datetime.now(timezone.utc) - fetched_at).total_seconds()
            if age <= IMAGE_CACHE_TTL:
                return url_clean
        except Exception:
            pass
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url_clean, timeout=HTTP_TIMEOUT, headers={"User-Agent": "Mozilla/5.0"}) as r:
                if r.status != 200:
                    return None
                txt = await r.text()
                m = re.search(
                    r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)["\']', txt, flags=re.I)
                if not m:
                    m = re.search(
                        r'<meta[^>]+name=["\']twitter:image["\'][^>]+content=["\']([^"\']+)["\']', txt, flags=re.I)
                if not m:
                    m = re.search(
                        r'content=["\']([^"\']+)["\'][^>]+property=["\']og:image["\']', txt, flags=re.I)
                if m:
                    url_found = m.group(1).strip()
                    # save into DB cache
                    db.cache_image_record(url_found, "image")
                    return url_found
    except Exception:
        logger.debug("extract_og_image_async failed for %s",
                     url, exc_info=True)
    return None

# ----------------------------
# Flask webhook (TradingView)
# ----------------------------
flask_app = Flask("tradingview_webhook")


@flask_app.route("/tradingview", methods=["POST"])
def tradingview_webhook():
    data = request.get_json(silent=True)
    if not data:
        return "No JSON payload", 400

    pair = str(data.get("pair", data.get("symbol", "UNKNOWN")))
    price = data.get("price", data.get("close", "N/A"))
    signal_type = data.get("signal", data.get("action", ""))
    # store raw payload
    payload_text = json.dumps(data, ensure_ascii=False)
    # try to extract small usable pair and signal for DB
    try:
        pair_short = pair.split()[0] if isinstance(pair, str) else str(pair)
    except Exception:
        pair_short = str(pair)

    # Save signal history in DB (sync)
    try:
        db.save_signal_history(pair_short, str(signal_type), payload_text)
    except Exception:
        logger.exception("Failed to save signal history")

    msg_text = f"📢 TradingView Alert\nPair: {pair}\nPrice: {price}\nSignal: {signal_type}\n\n{payload_text}"

    async def send_to_subscribers():
        # determine symbol display
        symbol_local = None
        for key, info in SYMBOLS.items():
            try:
                if info["binance"].lower() in pair.lower():
                    symbol_local = info["display"]
                    break
            except Exception:
                continue
        if not symbol_local:
            m = re.match(r"([A-Za-z]+)", pair)
            symbol_local = (m.group(1)[:3].upper() if m else "BTC")

        try:
            cur = db.conn.cursor()
            cur.execute(
                "SELECT user_id FROM subscriptions WHERE symbol=?", (symbol_local,))
            rows = cur.fetchall()
        except Exception:
            logger.exception(
                "Failed to query subscriptions for symbol %s", symbol_local)
            rows = []

        # push messages
        for r in rows:
            try:
                user_id = int(r["user_id"])
            except Exception:
                continue
            if tg_app and delivery_queue:
                async def _send(uid=user_id, text=msg_text):
                    try:
                        # async send
                        await tg_app.bot.send_message(chat_id=uid, text=text)
                    except Exception:
                        try:
                            tg_app.bot.send_message(chat_id=uid, text=text)
                        except Exception:
                            logger.exception(
                                "Failed to send webhook message to %s", uid)
                # push callable to queue
                await delivery_queue.push(_send)

    if delivery_queue:
        try:
            asyncio.create_task(send_to_subscribers())
        except Exception:
            logger.exception("Failed to schedule send_to_subscribers")
            return "Internal Error", 500
    else:
        logger.warning("Received webhook but delivery_queue isn't ready")
        return "Service not ready", 503

    return "OK", 200


def start_flask():
    # bind to 0.0.0.0:5000
    flask_app.run(host="0.0.0.0", port=5000, debug=False, use_reloader=False)


def start_flask_in_thread():
    t = threading.Thread(target=start_flask, daemon=True)
    t.start()
    logger.info("Flask webhook thread started on port 5000")

# ----------------------------
# Telegram command handlers
# ----------------------------


async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    user_id = user.id if user else 0
    db.ensure_user(user_id)
    lang = db.get_user_language(user_id)
    name = user.full_name if user else "friend"
    body = tr("welcome_body", lang, name=name)
    reply_text = f"*{tr('welcome_title', lang)}*\n\n{body}"
    keyboard = [
        [KeyboardButton("/news"), KeyboardButton("/btc"),
         KeyboardButton("/ton")],
        [KeyboardButton("/signals"), KeyboardButton("/language en"),
         KeyboardButton("/language ru")],
    ]
    try:
        await update.message.reply_markdown(reply_text, reply_markup=ReplyKeyboardMarkup(keyboard, resize_keyboard=True))
    except Exception:
        await update.message.reply_text(html.unescape(reply_text))


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    user_id = user.id if user else 0
    lang = db.get_user_language(user_id)
    await update.message.reply_text(tr("help", lang))


async def language_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user:
        return
    db.ensure_user(user.id)
    lang_requested = None
    if context.args:
        lang_requested = context.args[0].strip().lower()
    else:
        current = db.get_user_language(user.id)
        lang_requested = "ru" if current == "en" else "en"
    if lang_requested not in LANGUAGES:
        await update.message.reply_text(tr("unsupported_language", db.get_user_language(user.id), langs=", ".join(LANGUAGES.keys())))
        return
    db.set_user_language(user.id, lang_requested)
    await update.message.reply_text(tr("language_set", lang=lang_requested, lang_name=LANGUAGES[lang_requested]))


async def signals_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user:
        return
    db.ensure_user(user.id)
    lang = db.get_user_language(user.id)
    subs = db.list_subscriptions(user.id)
    if not subs:
        await update.message.reply_text(tr("signals_list_none", lang))
    else:
        await update.message.reply_text(tr("signals_list_some", lang, list=", ".join(subs)))


async def _send_signal_message(chat_id: int, text: str, photo_url: Optional[str] = None, reply_markup=None):
    # Helper used by webhook via DeliveryQueue
    async def _inner():
        try:
            if photo_url:
                await tg_app.bot.send_photo(chat_id=chat_id, photo=photo_url, caption=text, parse_mode=tg_constants.ParseMode.MARKDOWN, reply_markup=reply_markup)
            else:
                await tg_app.bot.send_message(chat_id=chat_id, text=text, parse_mode=tg_constants.ParseMode.MARKDOWN, reply_markup=reply_markup)
        except Exception:
            try:
                tg_app.bot.send_message(chat_id=chat_id, text=text)
            except Exception:
                logger.exception(
                    "Failed to send _send_signal_message to %s", chat_id)
    return _inner


async def symbol_handler(update: Update, context: ContextTypes.DEFAULT_TYPE, symbol_key: str):
    user = update.effective_user
    if not user:
        return
    db.ensure_user(user.id)
    lang = db.get_user_language(user.id)
    sym_info = SYMBOLS.get(symbol_key.lower())
    if not sym_info:
        await update.message.reply_text("Unknown symbol")
        return
    display_sym = sym_info["display"]
    symbol_market = sym_info["binance"]
    coin_id = sym_info["coingecko"]

    # toggle subscription
    already = db.is_subscribed(user.id, display_sym)
    if already:
        db.remove_subscription(user.id, display_sym)
        await update.message.reply_text(tr("unsubscribed", lang, symbol=display_sym))
    else:
        db.add_subscription(user.id, display_sym)
        await update.message.reply_text(tr("subscribed", lang, symbol=display_sym))

    # fetch price (cached)
    bin_data = await get_binance_cached(symbol_market)
    price = None
    change_pct = None
    change_abs = None
    if bin_data:
        try:
            price = bin_data.get("lastPrice") or bin_data.get("lastClose")
            change_pct = float(bin_data.get("priceChangePercent")) if bin_data.get(
                "priceChangePercent") is not None else None
            change_abs = bin_data.get("priceChange")
        except Exception:
            logger.debug("Error parsing binance data for %s",
                         symbol_market, exc_info=True)
    else:
        cg = await get_coingecko_cached(coin_id)
        if cg:
            try:
                md = cg.get("market_data", {})
                price_usd = md.get("current_price", {}).get("usd")
                if price_usd is not None:
                    price = f"{price_usd:.6f}" if price_usd < 1 else f"{price_usd:,.2f}"
                change_pct_raw = md.get("price_change_percentage_24h")
                if change_pct_raw is not None:
                    change_pct = float(change_pct_raw)
            except Exception:
                logger.debug("Error parsing coingecko for %s",
                             coin_id, exc_info=True)

    price_display = price if price is not None else "N/A"
    extra = "Tap the button to toggle subscription." if lang == "en" else "Нажмите кнопку, чтобы переключиться."
    text = format_signal_text(
        display_sym, price_display, change_pct, change_abs, lang, extra=extra)

    image_url = None
    try:
        cg = await get_coingecko_cached(coin_id)
        if cg:
            image_url = cg.get("image", {}).get(
                "large") or cg.get("image", {}).get("thumb")
    except Exception:
        logger.debug("Failed to get coingecko image for %s", coin_id)

    kb = InlineKeyboardMarkup([[InlineKeyboardButton(("Unsubscribe" if db.is_subscribed(
        user.id, display_sym) else "Subscribe"), callback_data=f"toggle:{display_sym}")]])

    async def do_send():
        try:
            if image_url:
                await context.bot.send_photo(chat_id=update.effective_chat.id, photo=image_url, caption=text, parse_mode=tg_constants.ParseMode.MARKDOWN, reply_markup=kb)
            else:
                await context.bot.send_message(chat_id=update.effective_chat.id, text=text, parse_mode=tg_constants.ParseMode.MARKDOWN, reply_markup=kb)
        except Exception:
            logger.exception(
                "Failed to send signal message, falling back to text-only")
            try:
                await context.bot.send_message(chat_id=update.effective_chat.id, text=text, parse_mode=tg_constants.ParseMode.MARKDOWN)
            except Exception:
                logger.exception("Failed fallback send as well")

    if delivery_queue:
        await delivery_queue.push(do_send)
    else:
        await do_send()


def format_signal_text(pair: str, price: str, change_pct: Optional[float], change_abs: Optional[str], lang: str, extra: str = "") -> str:
    emoji = choose_emoji_for_change(change_pct)
    chg_pct_display = f"{change_pct:.2f}" if (
        change_pct is not None) else "N/A"
    chg_abs_display = change_abs if change_abs is not None else "N/A"
    template = tr("signal_caption", lang)
    try:
        text = template.format(emoji=emoji, pair=pair, price=price,
                               chg_pct=chg_pct_display, chg_abs=chg_abs_display, extra=extra)
    except Exception:
        text = f"{emoji} {pair}\nPrice: {price}\n24h: {chg_pct_display}% ({chg_abs_display})\n{extra}"
    return text


async def btc_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await symbol_handler(update, context, "btc")


async def ton_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await symbol_handler(update, context, "ton")


async def news_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user:
        return
    db.ensure_user(user.id)
    lang = db.get_user_language(user.id)
    try:
        await update.message.reply_text(tr("fetching_news", lang))
    except Exception:
        pass

    news_items: List[Dict[str, str]] = []
    headers = {"User-Agent": "Mozilla/5.0"}

    def fetch_feed(feed_url: str) -> str:
        try:
            resp = requests.get(
                feed_url, timeout=HTTP_TIMEOUT, headers=headers)
            resp.raise_for_status()
            return resp.text
        except Exception:
            return ""

    for feed in RSS_SOURCES:
        text = await asyncio.to_thread(fetch_feed, feed)
        if not text:
            continue
        items = re.findall(r"<item>(.*?)</item>", text, flags=re.S | re.I)
        for item in items[:6]:
            title_match = re.search(
                r"<title>(.*?)</title>", item, flags=re.S | re.I)
            link_match = re.search(r"<link>(.*?)</link>",
                                   item, flags=re.S | re.I)
            desc_match = re.search(
                r"<description>(.*?)</description>", item, flags=re.S | re.I)
            title = re.sub(r"<.*?>", "", title_match.group(1)
                           ).strip() if title_match else ""
            link = link_match.group(1).strip() if link_match else ""
            link = re.sub(r"<!\[CDATA\[|\]\]>", "", link).strip()
            desc = re.sub(r"<.*?>", "", desc_match.group(1)
                          ).strip() if desc_match else ""
            news_items.append({"title": title, "link": link, "summary": desc})

    filtered = []
    for it in news_items:
        txt = (it.get("title", "") + " " + it.get("summary", "")).lower()
        if "bitcoin" in txt or "btc" in txt or "ton" in txt:
            filtered.append(it)
    if not filtered:
        filtered = news_items[:10]

    if not filtered:
        await update.message.reply_text(tr("no_news", lang))
        return

    to_send = filtered[:5]
    for it in to_send:
        title = it.get("title", "")
        summary = it.get("summary", "")
        link = it.get("link", "")
        cap = f"*{escape_markdown(title)}*\n{escape_markdown(summary[:300] + ('...' if len(summary) > 300 else ''))}\n{link}"

        image_url = None
        if link:
            try:
                image_url = await extract_og_image_async(link)
            except Exception:
                logger.debug("extract_og_image_async failed for %s",
                             link, exc_info=True)

        async def _send_news(chat_id=update.effective_chat.id, caption=cap, image=image_url):
            try:
                if image:
                    await context.bot.send_photo(chat_id=chat_id, photo=image, caption=caption, parse_mode=tg_constants.ParseMode.MARKDOWN)
                else:
                    await context.bot.send_message(chat_id=chat_id, text=caption, parse_mode=tg_constants.ParseMode.MARKDOWN)
            except Exception:
                logger.exception("Failed to send news item")
                try:
                    await context.bot.send_message(chat_id=chat_id, text=f"{title}\n{link}")
                except Exception:
                    logger.exception("Failed fallback news send")

        if delivery_queue:
            await delivery_queue.push(_send_news)
        else:
            await _send_news()

# ----------------------------
# /history — график цены
# ----------------------------


async def history_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user:
        return

    db.ensure_user(user.id)

    if not context.args:
        await update.message.reply_text("Usage: /history <btc|ton>")
        return

    symbol = context.args[0].lower()
    if symbol not in SYMBOLS:
        await update.message.reply_text("Supported: btc, ton")
        return

    coin_id = SYMBOLS[symbol]["coingecko"]

    # Получаем историю за сутки
    url = f"https://api.coingecko.com/api/v3/coins/{coin_id}/market_chart"
    params = {"vs_currency": "usd", "days": 1}

    try:
        resp = requests.get(url, params=params, timeout=10)
        data = resp.json()
    except Exception:
        await update.message.reply_text("❌ Failed to fetch history data.")
        return

    prices = data.get("prices", [])
    if not prices:
        await update.message.reply_text("❌ No history available.")
        return

    xs = [p[0] / 1000 for p in prices]
    ys = [p[1] for p in prices]

    # Генерация графика
    plt.figure(figsize=(8, 4))
    plt.plot(xs, ys)
    plt.title(f"{symbol.upper()} — 24h chart")
    plt.xlabel("Time")
    plt.ylabel("Price (USD)")
    plt.grid(True)

    buf = io.BytesIO()
    plt.savefig(buf, format="png")
    buf.seek(0)
    plt.close()

    await update.message.reply_photo(photo=buf, caption=f"{symbol.upper()} — 24h chart")


async def callback_query_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.data:
        return
    await query.answer()
    data = query.data
    if data.startswith("toggle:"):
        symbol = data.split(":", 1)[1]
        uid = query.from_user.id
        if db.is_subscribed(uid, symbol):
            db.remove_subscription(uid, symbol)
            try:
                await query.edit_message_caption(caption=f"Unsubscribed from {symbol}")
            except Exception:
                try:
                    await query.edit_message_text(text=f"Unsubscribed from {symbol}")
                except Exception:
                    pass
        else:
            db.add_subscription(uid, symbol)
            try:
                await query.edit_message_caption(caption=f"Subscribed to {symbol}")
            except Exception:
                try:
                    await query.edit_message_text(text=f"Subscribed to {symbol}")
                except Exception:
                    pass

# ----------------------------
# Admin / stats command
# ----------------------------


async def stats_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user:
        return
    uid = user.id
    if ADMIN_ID and uid != ADMIN_ID:
        await update.message.reply_text("You are not authorized to use this command.")
        return
    stats = db.get_stats()
    last_signals = []
    try:
        cur = db.conn.cursor()
        cur.execute(
            "SELECT id, received_at, pair, signal FROM signals_history ORDER BY id DESC LIMIT 5")
        rows = cur.fetchall()
        for r in rows:
            last_signals.append(
                f"{r['received_at']} {r['pair']} {r['signal']}")
    except Exception:
        logger.exception("Failed to fetch recent signals")
    text = f"Users: {stats['users']}\nSubscriptions: {stats['subscriptions']}\nSignals received: {stats['signals']}\n\nRecent signals:\n" + (
        "\n".join(last_signals) if last_signals else "none")
    await update.message.reply_text(text)

# ----------------------------
# Utilities & periodic tasks
# ----------------------------


def choose_emoji_for_change(change_pct: Optional[float]) -> str:
    try:
        if change_pct is None:
            return "⚪"
        if change_pct >= 5:
            return "🚀"
        if change_pct > 0:
            return "📈"
        if change_pct == 0:
            return "➡️"
        if change_pct <= -5:
            return "💥"
        return "📉"
    except Exception:
        return "📊"


async def cache_cleaner_task():
    while True:
        try:
            await api_cache.clear_expired()
            # Optionally purge old image_cache DB rows (older than 7 days)
            try:
                cutoff = (datetime.now(timezone.utc) -
                          timedelta(days=7)).isoformat()
                cur = db.conn.cursor()
                cur.execute(
                    "DELETE FROM image_cache WHERE fetched_at < ?", (cutoff,))
                db.conn.commit()
            except Exception:
                pass
        except Exception:
            logger.exception("cache_cleaner_task exception")
        await asyncio.sleep(60)  # run every minute

# ----------------------------
# Startup and application build
# ----------------------------


async def on_startup(app):
    global tg_app, delivery_queue
    tg_app = app
    delivery_queue = DeliveryQueue(app, rate_per_min=RATE_PER_MIN)
    await delivery_queue.start()
    # start flask webhook in separate thread
    start_flask_in_thread()
    # start cache cleaner background task
    try:
        asyncio.create_task(cache_cleaner_task())
    except Exception:
        logger.exception("Failed to start cache_cleaner_task")
    logger.info("Startup complete: delivery queue and webhook started.")


def build_application(token: str):
    app = ApplicationBuilder().token(token).build()
    app.add_handler(CommandHandler("start", start_cmd))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("language", language_cmd))
    app.add_handler(CommandHandler("signals", signals_cmd))
    app.add_handler(CommandHandler("btc", btc_cmd))
    app.add_handler(CommandHandler("ton", ton_cmd))
    app.add_handler(CommandHandler("news", news_cmd))
    app.add_handler(CommandHandler("stats", stats_cmd))
    app.add_handler(CallbackQueryHandler(callback_query_handler))
    app.add_handler(CommandHandler("autonews_on", autonews_on_cmd))
    app.add_handler(CommandHandler("autonews_off", autonews_off_cmd))
    app.add_handler(CommandHandler("history", history_cmd))
    return app


# ----------------------------
# Main
# ----------------------------


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--token", type=str, default="",
                        help="Telegram token (overrides env TG_BOT_TOKEN)")
    args = parser.parse_args()
    token = args.token.strip() if args.token else TG_BOT_TOKEN
    if not token:
        logger.error(
            "No TG_BOT_TOKEN provided. Set env TG_BOT_TOKEN or pass --token")
        sys.exit(2)

    app = build_application(token)

    # run startup tasks synchronously before polling
    loop = asyncio.get_event_loop()
    loop.run_until_complete(on_startup(app))

    # start polling (this blocks)
    try:
        logger.info("Starting bot polling...")
        app.run_polling()
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    except Exception:
        logger.exception("Unexpected exception in run_polling")
    finally:
        # graceful shutdown
        try:
            loop.run_until_complete(
                delivery_queue.stop() if delivery_queue else asyncio.sleep(0))
        except Exception:
            pass
        logger.info("Bot exited")

# ---------------------------------------------------------------------
# Автоматический тестовый сигнал после старта
# ---------------------------------------------------------------------


async def send_test_signal_to_all():
    """
    Отправляет тестовый сигнал всем пользователям в базе сразу после старта.
    """
    if not tg_app or not delivery_queue:
        logger.warning(
            "Bot или DeliveryQueue не готовы, тестовый сигнал не отправлен.")
        return

    test_text = "🚀 TEST SIGNAL! Проверка очереди сообщений после старта бота."

    cur = db.conn.cursor()
    cur.execute("SELECT user_id FROM users")
    rows = cur.fetchall()

    if not rows:
        logger.info("Нет пользователей для тестового сигнала.")
        return

    for r in rows:
        user_id = r["user_id"]
        await delivery_queue.push(
            lambda user_id=user_id, text=test_text: tg_app.bot.send_message(
                chat_id=user_id,
                text=text
            )
        )

    logger.info(
        "Тестовый сигнал поставлен в очередь для %d пользователей.", len(rows))

# ---------------------------------------------------------------------
# В on_startup добавляем запуск тестового сигнала
# ---------------------------------------------------------------------


async def on_startup(app):
    global delivery_queue, tg_app
    tg_app = app
    delivery_queue = DeliveryQueue(app, rate_per_min=RATE_PER_MIN)
    await delivery_queue.start()
    logger.info("Bot startup complete. Delivery queue started.")

    # Старт Flask после инициализации delivery_queue
    start_flask_in_thread()

    # Отправка тестового сигнала всем пользователям
    asyncio.create_task(send_test_signal_to_all())


async def on_shutdown(app):
    global delivery_queue
    if delivery_queue:
        try:
            await delivery_queue.stop()  # <- обязательно await
        except Exception:
            logger.exception("Error stopping delivery queue")
    logger.info("Bot shutdown complete.")

if __name__ == "__main__":
    main()
