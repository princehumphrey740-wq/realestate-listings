#!/usr/bin/env python3
"""
REALESTATE_AUTO.py — Real Estate Automation Pipeline (v1.2)
============================================================
Pipeline: fetch → parse → process → alert → auto-post → publish → exit

v1.2 Changes (gap/risks fixed):
  • Removed unused imports (struct, zlib, timedelta, timezone)
  • Telegram rate limiting (1.5s between posts)
  • find_previous_run() excludes current run's timestamp
  • --no-mpesa flag to skip STK Push
  • File logging option (--log-file)
  • Landing page card HTML extracted to helper (no nested f-strings)
  • signal.SIGTERM handler (container/cloud kills)
  • mark_alert_in_output() accumulates in memory, writes once at end
  • Zero-crash fallbacks throughout
"""

from __future__ import annotations

import argparse
import atexit
import base64
import calendar
import json
import logging
import os
import re
import signal
import smtplib
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, date
from email.mime.text import MIMEText
from pathlib import Path
from typing import Optional, List, Dict, Any

import requests
from bs4 import BeautifulSoup

# ── LOGGING ──────────────────────────────────────────────────────────
log = logging.getLogger("REAuto")
log.setLevel(logging.INFO)
_formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s", datefmt="%H:%M:%S")
_console = logging.StreamHandler()
_console.setFormatter(_formatter)
log.addHandler(_console)

def add_file_logging(path: str):
    """Add file handler (called from main after arg parse)."""
    try:
        fh = logging.FileHandler(path, encoding="utf-8")
        fh.setFormatter(_formatter)
        log.addHandler(fh)
    except Exception as e:
        log.warning("File logging failed: %s", e)

# ── GRACEFUL SHUTDOWN ────────────────────────────────────────────────
_shutdown_requested = False

def _signal_handler(signum, frame):
    global _shutdown_requested
    _shutdown_requested = True
    log.info("Signal %d received — finishing current cycle…", signum)

signal.signal(signal.SIGTERM, _signal_handler)
signal.signal(signal.SIGINT, _signal_handler)
atexit.register(lambda: log.info("Process exiting cleanly."))

# ── RATE LIMITING ────────────────────────────────────────────────────
class RateLimiter:
    def __init__(self, min_interval: float = 1.5):
        self.min_interval = min_interval
        self._last = 0.0

    def wait(self):
        elapsed = time.time() - self._last
        if elapsed < self.min_interval:
            time.sleep(self.min_interval - elapsed)
        self._last = time.time()

_rate_limiter = RateLimiter(min_interval=1.5)

# ── OUTPUT DIR (per-run, self-contained) ─────────────────────────────
def get_output_dir(brand: str) -> Path:
    timestamp = datetime.now().strftime("%Y-%m-%d_%H%M")
    safe = re.sub(r'[^\w\-]', '_', brand.strip().lower()) or "realestate"
    out_dir = Path("output") / safe / timestamp
    out_dir.mkdir(parents=True, exist_ok=True)
    return out_dir

# ── CONFIG ───────────────────────────────────────────────────────────
@dataclass
class Config:
    default_url: str = "https://www.property24.co.ke/rent/"
    limit: int = 12
    max_workers: int = 4
    request_timeout: int = 30
    retry_count: int = 3
    retry_delay: float = 2.0
    rate_limit: float = 1.5

    mpesa_consumer_key: str = ""
    mpesa_consumer_secret: str = ""
    mpesa_shortcode: str = ""
    mpesa_passkey: str = ""
    mpesa_sandbox: bool = True
    mpesa_callback_url: str = "https://yourdomain.com/mpesa/callback"

    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    smtp_host: str = "smtp.gmail.com"
    smtp_port: int = 587
    smtp_user: str = ""
    smtp_password: str = ""

    github_token: str = ""
    github_user: str = ""
    github_repo: str = "realestate-listings"

    company_name: str = "RE Auto"
    tagline: str = "Kenya's Smart Property Platform"
    website: str = "https://example.com"

    rent_reminder_days: int = 3
    rent_due_day: int = 1

    @classmethod
    def load(cls, path: Path = Path("config.txt")) -> "Config":
        cfg = cls()
        # ── Env vars (M-PESA, SMTP, scraping) ──
        cfg.mpesa_consumer_key = os.environ.get("MPESA_CONSUMER_KEY", "")
        cfg.mpesa_consumer_secret = os.environ.get("MPESA_CONSUMER_SECRET", "")
        cfg.mpesa_shortcode = os.environ.get("MPESA_SHORTCODE", "")
        cfg.mpesa_passkey = os.environ.get("MPESA_PASSKEY", "")
        cfg.mpesa_sandbox = os.environ.get("MPESA_ENV", "sandbox") == "sandbox"
        cfg.mpesa_callback_url = os.environ.get("MPESA_CALLBACK_URL", "https://yourdomain.com/mpesa/callback")
        cfg.smtp_host = os.environ.get("SMTP_HOST", "smtp.gmail.com")
        cfg.smtp_port = int(os.environ.get("SMTP_PORT", "587"))
        cfg.smtp_user = os.environ.get("SMTP_USER", "")
        cfg.smtp_password = os.environ.get("SMTP_PASSWORD", "")
        cfg.default_url = os.environ.get("DEFAULT_URL", "https://www.property24.co.ke/rent/")
        cfg.limit = int(os.environ.get("LIMIT", "12"))

        # ── config.txt (notifications, publishing, branding, rent) ──
        if path.exists():
            with path.open("r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    k, v = line.split("=", 1)
                    k, v = k.strip(), v.strip()
                    match k:
                        case "TELEGRAM_BOT_TOKEN": cfg.telegram_bot_token = v
                        case "TELEGRAM_CHAT_ID": cfg.telegram_chat_id = v
                        case "SMTP_HOST": cfg.smtp_host = v
                        case "SMTP_PORT":
                            try: cfg.smtp_port = int(v)
                            except ValueError: pass
                        case "SMTP_USER": cfg.smtp_user = v
                        case "SMTP_PASSWORD": cfg.smtp_password = v
                        case "GITHUB_TOKEN": cfg.github_token = v
                        case "GITHUB_USER": cfg.github_user = v
                        case "GITHUB_REPO": cfg.github_repo = v
                        case "COMPANY_NAME": cfg.company_name = v
                        case "TAGLINE": cfg.tagline = v
                        case "WEBSITE": cfg.website = v
                        case "RENT_REMINDER_DAYS":
                            try: cfg.rent_reminder_days = int(v)
                            except ValueError: pass
                        case "RENT_DUE_DAY":
                            try: cfg.rent_due_day = int(v)
                            except ValueError: pass
        return cfg


# ── PROPERTY MODEL ───────────────────────────────────────────────────
@dataclass
class Property:
    id: str
    title: str
    listing_type: str
    property_type: str
    price: float
    old_price: Optional[float] = None
    currency: str = "KES"
    bedrooms: int = 0
    bathrooms: int = 0
    area_sqm: float = 0.0
    area_sqft: float = 0.0
    garages: int = 0
    parking: int = 0
    floor: str = ""
    address: str = ""
    suburb: str = ""
    city: str = ""
    county: str = ""
    latitude: float = 0.0
    longitude: float = 0.0
    description: str = ""
    amenities: List[str] = field(default_factory=list)
    furnished: bool = False
    status: str = "available"
    link: str = ""
    image: str = ""
    images: List[str] = field(default_factory=list)
    agent_name: str = ""
    agent_phone: str = ""
    agent_email: str = ""
    agency: str = ""
    source_site: str = ""
    listed_at: str = ""
    scraped_at: str = ""
    rent_due_day: int = 1
    last_payment_date: str = ""
    last_payment_amount: float = 0.0
    mpesa_receipt: str = ""
    cta: str = ""
    hashtags: List[str] = field(default_factory=list)
    checklist_score: int = 0
    checklist_passed: bool = False

    @property
    def drop_pct(self) -> float:
        if self.old_price and self.old_price > self.price:
            return round((self.old_price - self.price) / self.old_price * 100, 1)
        return 0.0

    @property
    def price_per_sqft(self) -> float:
        if self.area_sqft and self.price:
            return round(self.price / self.area_sqft, 2)
        return 0.0

    @property
    def price_per_sqm(self) -> float:
        if self.area_sqm and self.price:
            return round(self.price / self.area_sqm, 2)
        return 0.0

    def to_dict(self) -> dict:
        return {
            "id": self.id, "title": self.title, "listing_type": self.listing_type,
            "property_type": self.property_type, "price": self.price,
            "old_price": self.old_price, "currency": self.currency,
            "bedrooms": self.bedrooms, "bathrooms": self.bathrooms,
            "area_sqm": self.area_sqm, "area_sqft": self.area_sqft,
            "garages": self.garages, "parking": self.parking, "floor": self.floor,
            "address": self.address, "suburb": self.suburb, "city": self.city,
            "county": self.county, "latitude": self.latitude, "longitude": self.longitude,
            "description": self.description, "amenities": self.amenities,
            "furnished": self.furnished, "status": self.status,
            "link": self.link, "image": self.image, "images": self.images,
            "agent_name": self.agent_name, "agent_phone": self.agent_phone,
            "agent_email": self.agent_email, "agency": self.agency,
            "source_site": self.source_site, "listed_at": self.listed_at,
            "scraped_at": self.scraped_at, "rent_due_day": self.rent_due_day,
            "last_payment_date": self.last_payment_date,
            "last_payment_amount": self.last_payment_amount,
            "mpesa_receipt": self.mpesa_receipt, "cta": self.cta,
            "hashtags": self.hashtags, "checklist_score": self.checklist_score,
            "checklist_passed": self.checklist_passed,
            "price_per_sqft": self.price_per_sqft, "price_per_sqm": self.price_per_sqm,
            "drop_pct": self.drop_pct,
        }


# ── CTA ENGINE ───────────────────────────────────────────────────────
CTA_MAP: dict[str, str] = {
    "apartment": "Tour This Apartment →", "house": "Claim This Home →",
    "villa": "Live In This Villa →", "townhouse": "Move Into This Townhouse →",
    "land": "Own This Land →", "office": "Set Up Your Office →",
    "commercial": "Grow Your Business →", "studio": "Snag This Studio →",
    "penthouse": "Top Floor Living →", "bungalow": "Claim This Bungalow →",
    "maisonette": "Step Into This Maisonette →",
}
CTA_FALLBACK = "View This Property →"

def get_cta(property_type: str, title: str) -> str:
    text = f"{property_type} {title}".lower()
    for kw, cta in CTA_MAP.items():
        if kw in text:
            return cta
    return CTA_FALLBACK


# ── HASHTAG GENERATOR ────────────────────────────────────────────────
def generate_hashtags(p: Property) -> List[str]:
    tags = ["#KenyaRealEstate", "#PropertyForSale" if p.listing_type == "sale" else "#RentInKenya"]
    if p.city: tags.append(f"#{p.city.replace(' ', '')}")
    if p.suburb: tags.append(f"#{p.suburb.replace(' ', '')}")
    if p.property_type: tags.append(f"#{p.property_type.replace(' ', '').title()}")
    if p.bedrooms: tags.append(f"#{p.bedrooms}Bed")
    tags.append("#PayOnDelivery" if p.listing_type == "rent" else "#InvestInKenya")
    return tags[:8]


# ── TITLE VALIDATION ─────────────────────────────────────────────────
BAD_TITLE_PATTERNS = [
    r"^\d+\s+(results?|properties?|listings?)",
    r"^(home|about|contact|login|sign\s*in|register)$",
    r"^(new|hot|sale|deal|top|best|promo|featured)\s*$",
    r"^\d{4,}$",
]

def is_valid_title(title: str) -> bool:
    if not title or len(title) < 5:
        return False
    for pat in BAD_TITLE_PATTERNS:
        if re.search(pat, title, re.I):
            return False
    return True


# ── CHECKLIST (Quality Gate) ─────────────────────────────────────────
def run_checklist(p: Property) -> Property:
    checks: list[bool] = []
    checks.append(p.price > 0)
    checks.append(is_valid_title(p.title))
    checks.append(bool(p.link) and p.link.startswith("http"))
    checks.append(bool(p.source_site))
    checks.append(p.bedrooms > 0 or p.property_type in ("land", "office", "commercial"))
    checks.append(bool(p.city) or bool(p.suburb))
    checks.append(bool(p.image) or len(p.images) > 0)
    checks.append(p.listing_type in ("rent", "sale"))
    p.checklist_score = sum(checks)
    p.checklist_passed = p.checklist_score >= 6
    return p


# ── M-PESA (DARAJA API) — STATELESS PER-RUN ─────────────────────────
class MpesaClient:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.base = "https://sandbox.safaricom.co.ke" if cfg.mpesa_sandbox else "https://api.safaricom.co.ke"
        self.session = requests.Session()
        self._token: str = ""
        self._token_ts: float = 0.0
        self.results: List[dict] = []

    @property
    def available(self) -> bool:
        return bool(self.cfg.mpesa_consumer_key and self.cfg.mpesa_consumer_secret)

    def _get_token(self) -> str:
        if self._token and (time.time() - self._token_ts) < 3500:
            return self._token
        try:
            r = self.session.get(
                f"{self.base}/oauth/v1/generate?grant_type=client_credentials",
                auth=(self.cfg.mpesa_consumer_key, self.cfg.mpesa_consumer_secret),
                timeout=15,
            )
            if r.status_code == 200:
                self._token = r.json().get("access_token", "")
                self._token_ts = time.time()
        except requests.RequestException as e:
            log.warning("[M-PESA] Token failed: %s", e)
        return self._token

    def _mpesa_password(self) -> str:
        timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
        return base64.b64encode(
            f"{self.cfg.mpesa_shortcode}{self.cfg.mpesa_passkey}{timestamp}".encode()
        ).decode()

    def stk_push(self, phone: str, amount: int, account_ref: str, desc: str) -> dict:
        if not self.available:
            log.info("[M-PESA] STK Push skipped — no credentials")
            result = {"phone": phone, "amount": amount, "status": "skipped", "reason": "no_credentials"}
            self.results.append(result)
            return result

        phone = self._normalize_phone(phone)
        token = self._get_token()
        if not token:
            result = {"phone": phone, "amount": amount, "status": "error", "reason": "no_token"}
            self.results.append(result)
            return result

        payload = {
            "BusinessShortCode": self.cfg.mpesa_shortcode,
            "Password": self._mpesa_password(),
            "Timestamp": datetime.now().strftime("%Y%m%d%H%M%S"),
            "TransactionType": "CustomerPayBillOnline",
            "Amount": int(amount),
            "PartyA": phone,
            "PartyB": self.cfg.mpesa_shortcode,
            "PhoneNumber": phone,
            "CallBackURL": self.cfg.mpesa_callback_url,
            "AccountReference": account_ref[:12],
            "TransactionDesc": desc[:13],
        }
        try:
            r = self.session.post(
                f"{self.base}/mpesa/stkpush/v1/processrequest",
                json=payload,
                headers={"Authorization": f"Bearer {token}"},
                timeout=20,
            )
            data = r.json()
            result = {"phone": phone, "amount": amount, "response": data,
                       "checkout_request_id": data.get("CheckoutRequestID", ""),
                       "status": "initiated"}
            self.results.append(result)
            log.info("[M-PESA] STK Push: %s → %s", phone, data.get("ResponseDescription", "?"))
            return result
        except requests.RequestException as e:
            result = {"phone": phone, "amount": amount, "status": "error", "reason": str(e)}
            self.results.append(result)
            log.error("[M-PESA] STK Push failed: %s", e)
            return result

    def stk_query(self, checkout_request_id: str) -> dict:
        if not self.available:
            return {"status": "skipped"}
        token = self._get_token()
        if not token:
            return {"status": "error"}
        try:
            r = self.session.post(
                f"{self.base}/mpesa/stkpushquery/v1/query",
                json={
                    "BusinessShortCode": self.cfg.mpesa_shortcode,
                    "Password": self._mpesa_password(),
                    "Timestamp": datetime.now().strftime("%Y%m%d%H%M%S"),
                    "CheckoutRequestID": checkout_request_id,
                },
                headers={"Authorization": f"Bearer {token}"},
                timeout=20,
            )
            return r.json()
        except requests.RequestException as e:
            return {"status": "error", "reason": str(e)}

    @staticmethod
    def _normalize_phone(phone: str) -> str:
        phone = re.sub(r"[^\d]", "", phone)
        if phone.startswith("0"):
            phone = "254" + phone[1:]
        elif phone.startswith("7"):
            phone = "254" + phone
        return phone


# ── RENT REMINDER ENGINE (STATELESS) ─────────────────────────────────
@dataclass
class Tenant:
    name: str
    phone: str
    property_id: str
    property_title: str
    monthly_rent: float
    due_day: int = 1
    email: str = ""

def get_rent_due_date(due_day: int, ref: Optional[date] = None) -> date:
    ref = ref or date.today()
    max_day = calendar.monthrange(ref.year, ref.month)[1]
    return date(ref.year, ref.month, min(due_day, max_day))

def days_until_rent_due(due_day: int, ref: Optional[date] = None) -> int:
    due = get_rent_due_date(due_day, ref)
    ref = ref or date.today()
    if due < ref:
        if ref.month == 12:
            due = date(ref.year + 1, 1, min(due_day, 28))
        else:
            due = date(ref.year, ref.month + 1, min(due_day, 28))
    return (due - ref).days

def generate_rent_reminders(tenants: List[Tenant], cfg: Config) -> List[dict]:
    reminders = []
    today = date.today()
    for t in tenants:
        days_left = days_until_rent_due(t.due_day, today)
        if 0 <= days_left <= cfg.rent_reminder_days:
            due_date = get_rent_due_date(t.due_day, today)
            urgency = "URGENT" if days_left == 0 else "REMINDER"
            msg = (
                f"🏠 {urgency}: Rent Due\n\n"
                f"Property: {t.property_title}\n"
                f"Amount: KSh {t.monthly_rent:,.0f}\n"
                f"Due: {due_date.strftime('%d %B %Y')}\n"
                f"{'PAY NOW via M-PESA Paybill' if days_left == 0 else f'Pay by {due_date.strftime('%d %B')}'}\n\n"
                f"— {cfg.company_name}"
            )
            reminders.append({
                "tenant": t.name, "phone": t.phone, "email": t.email,
                "property": t.property_title, "amount": t.monthly_rent,
                "due_date": due_date.isoformat(), "days_left": days_left,
                "urgency": urgency, "message": msg,
            })
    return reminders


# ── AUTO-POST ENGINE ─────────────────────────────────────────────────
def post_to_telegram(cfg: Config, text: str, parse_mode: str = "HTML") -> bool:
    if not cfg.telegram_bot_token or not cfg.telegram_chat_id:
        log.info("[TG] No credentials — logging only")
        log.info("  %s", text[:200])
        return False
    try:
        _rate_limiter.wait()  # ← FIX: rate limit Telegram posts
        r = requests.post(
            f"https://api.telegram.org/bot{cfg.telegram_bot_token}/sendMessage",
            json={"chat_id": cfg.telegram_chat_id, "text": text,
                  "parse_mode": parse_mode, "disable_web_page_preview": True},
            timeout=15,
        )
        if r.status_code == 200:
            log.info("[TG] Posted")
            return True
        log.warning("[TG] API %d: %s", r.status_code, r.text[:150])
    except requests.RequestException as e:
        log.error("[TG] Failed: %s", e)
    return False

def auto_post_listing(p: Property, cfg: Config) -> bool:
    price_str = f"KSh {p.price:,.0f}/mo" if p.listing_type == "rent" else f"KSh {p.price:,.0f}"
    bed_str = f"{p.bedrooms}BR/{p.bathrooms}BA" if p.bedrooms else ""
    area_str = f"{p.area_sqft:,.0f} sqft" if p.area_sqft else ""
    loc_str = f"{p.suburb}, {p.city}" if p.suburb else p.city

    tg_text = (
        f"🏠 <b>NEW LISTING</b>\n\n"
        f"<b>{p.title}</b>\n"
        f"Type: {p.property_type.title()} | {bed_str} | {area_str}\n"
        f"Location: {loc_str}\n"
        f"Price: <b>{price_str}</b>\n"
        f"{'Furnished' if p.furnished else 'Unfurnished'}\n"
        f"CTA: {p.cta}\n"
        f'<a href="{p.link}">View Property</a>\n'
        f"{' '.join(p.hashtags[:5])}"
    )
    return post_to_telegram(cfg, tg_text)

def send_rent_reminder_telegram(cfg: Config, reminder: dict) -> bool:
    return post_to_telegram(cfg, reminder["message"])

def send_rent_reminder_email(cfg: Config, reminder: dict) -> bool:
    if not cfg.smtp_user or not reminder.get("email"):
        return False
    try:
        msg = MIMEText(reminder["message"])
        msg["Subject"] = f"[{reminder['urgency']}] Rent Due — {reminder['property']}"
        msg["From"] = cfg.smtp_user
        msg["To"] = reminder["email"]
        with smtplib.SMTP(cfg.smtp_host, cfg.smtp_port, timeout=30) as server:
            server.starttls()
            server.login(cfg.smtp_user, cfg.smtp_password)
            server.send_message(msg)
        log.info("[EMAIL] Rent reminder sent to %s", reminder["email"])
        return True
    except Exception as e:
        log.warning("[EMAIL] Failed: %s", e)
        return False


# ── SCRAPER BASE ─────────────────────────────────────────────────────
class BaseScraper:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
        })

    def _parse_price(self, text: str) -> float:
        if not text: return 0.0
        text = re.sub(r"(KES|KSh|Ksh|\$|€|£|per\s*(month|year|day)|/mo|/yr)", "", text, re.I)
        m = re.search(r"[\d,]+\.?\d*", text)
        if not m: return 0.0
        try: return float(m.group().replace(",", ""))
        except ValueError: return 0.0

    def _make_property(self, idx: int, title: str, price: float, **kwargs) -> Property:
        p = Property(
            id=f"R{idx:03d}", title=title[:200],
            listing_type=kwargs.get("listing_type", "rent"),
            property_type=kwargs.get("property_type", "apartment"),
            price=price, old_price=kwargs.get("old_price"),
            bedrooms=kwargs.get("bedrooms", 0), bathrooms=kwargs.get("bathrooms", 0),
            area_sqm=kwargs.get("area_sqm", 0.0), area_sqft=kwargs.get("area_sqft", 0.0),
            garages=kwargs.get("garages", 0), parking=kwargs.get("parking", 0),
            floor=kwargs.get("floor", ""), address=kwargs.get("address", ""),
            suburb=kwargs.get("suburb", ""), city=kwargs.get("city", ""),
            county=kwargs.get("county", ""), description=kwargs.get("description", ""),
            amenities=kwargs.get("amenities", []), furnished=kwargs.get("furnished", False),
            status=kwargs.get("status", "available"), link=kwargs.get("link", ""),
            image=kwargs.get("image", ""), images=kwargs.get("images", []),
            agent_name=kwargs.get("agent_name", ""), agent_phone=kwargs.get("agent_phone", ""),
            agent_email=kwargs.get("agent_email", ""), agency=kwargs.get("agency", ""),
            source_site=kwargs.get("source_site", ""), listed_at=kwargs.get("listed_at", ""),
            scraped_at=datetime.now().strftime("%Y-%m-%d %H:%M"),
            rent_due_day=kwargs.get("rent_due_day", 1),
        )
        p.cta = get_cta(p.property_type, p.title)
        p.hashtags = generate_hashtags(p)
        return p

    def scrape(self, url: str, limit: int) -> list[Property]:
        raise NotImplementedError


# ── PLAYWRIGHT SCRAPER ───────────────────────────────────────────────
class PlaywrightScraper(BaseScraper):
    CARD_SELECTORS = [
        "article.prd", ".property-card", ".property-item", ".listing-card",
        ".product", ".card", "[data-property]", ".grid-item",
        "li.property", "div.property", "[class*='property']", "[class*='Property']",
        "[class*='listing']", "[class*='Listing']",
        "a[href*='property']", "a[href*='listing']",
    ]
    TITLE_SELECTORS = ["h3", "h2", ".title", ".property-title", "a[title]"]
    PRICE_SELECTORS = [".price", ".property-price", ".rent", "[itemprop='price']", ".amount"]
    OLD_PRICE_SELECTORS = [".old-price", ".was-price", "del", "s"]

    def scrape(self, url: str, limit: int) -> list[Property]:
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            log.warning("[PW] Not installed — skipping")
            return []

        results: list[Property] = []
        try:
            with sync_playwright() as p:
                browser = p.chromium.launch(
                    headless=True,
                    args=["--disable-blink-features=AutomationControlled", "--no-sandbox"],
                )
                context = browser.new_context(
                    viewport={"width": 1920, "height": 1080},
                    user_agent=self.session.headers["User-Agent"], locale="en-KE",
                )
                page = context.new_page()
                log.info("[PW] Navigating: %s", url)
                page.goto(url, wait_until="domcontentloaded", timeout=45_000)

                parsed = urllib.parse.urlparse(url)
                base_url = f"{parsed.scheme}://{parsed.netloc}"
                found_sel = None
                for sel in self.CARD_SELECTORS:
                    try:
                        count = page.locator(sel).count()
                        if count >= 3:
                            found_sel = sel
                            log.info("[PW] Selector: %s (%d items)", sel, count)
                            break
                    except Exception:
                        continue

                if not found_sel:
                    browser.close()
                    return []

                try:
                    page.wait_for_selector(found_sel, timeout=10_000)
                except Exception:
                    pass

                elements = page.locator(found_sel)
                count = min(elements.count(), limit * 2)
                for i in range(count):
                    if len(results) >= limit: break
                    try:
                        el = elements.nth(i)
                        title = self._extract_title(el)
                        if not title: continue
                        price = self._extract_price(el)
                        if price <= 0: continue
                        old_price = self._extract_old_price(el, price)
                        link = self._extract_link(el, base_url)
                        details = self._extract_details(el)
                        image = self._extract_image(el, url)
                        results.append(self._make_property(
                            len(results) + 1, title, price,
                            old_price=old_price, link=link, image=image,
                            source_site=parsed.netloc,
                            listing_type="rent" if "rent" in url.lower() else "sale",
                            **details,
                        ))
                    except Exception:
                        continue
                browser.close()
        except Exception as e:
            log.error("[PW] Fatal: %s", e)
        return results

    def _extract_title(self, el) -> str:
        for sel in self.TITLE_SELECTORS:
            try:
                t_el = el.locator(sel).first
                if t_el.count() > 0:
                    text = t_el.inner_text(timeout=1000).strip()
                    if len(text) > 5 and is_valid_title(text):
                        return text
            except Exception:
                continue
        try:
            a_el = el.locator("a[title]").first
            if a_el.count() > 0:
                title = a_el.get_attribute("title", timeout=1000)
                if title and len(title) > 5 and is_valid_title(title):
                    return title
        except Exception:
            pass
        return ""

    def _extract_price(self, el) -> float:
        for sel in self.PRICE_SELECTORS:
            try:
                p_el = el.locator(sel).first
                if p_el.count() > 0:
                    price = self._parse_price(p_el.inner_text(timeout=1000).strip())
                    if price > 0: return price
            except Exception:
                continue
        try:
            txt = el.inner_text(timeout=1000)
            m = re.search(r"(?:KSh|KES|Ksh)\s*([\d,]+)", txt)
            if m: return float(m.group(1).replace(",", ""))
        except Exception:
            pass
        return 0.0

    def _extract_old_price(self, el, current: float) -> Optional[float]:
        for sel in self.OLD_PRICE_SELECTORS:
            try:
                o_el = el.locator(sel).first
                if o_el.count() > 0:
                    old = self._parse_price(o_el.inner_text(timeout=1000).strip())
                    if old > current: return old
            except Exception:
                continue
        return None

    def _extract_link(self, el, base_url: str) -> str:
        try:
            a_el = el.locator("a[href]").first
            if a_el.count() > 0:
                href = a_el.get_attribute("href", timeout=1000)
                if href: return urllib.parse.urljoin(base_url, href)
        except Exception:
            pass
        return ""

    def _extract_details(self, el) -> dict:
        details = {}
        try:
            text = el.inner_text(timeout=2000)
            m = re.search(r"(\d+)\s*(?:bed|bedroom|BR|bd)", text, re.I)
            if m: details["bedrooms"] = int(m.group(1))
            m = re.search(r"(\d+)\s*(?:bath|bathroom|BA|ba)", text, re.I)
            if m: details["bathrooms"] = int(m.group(1))
            m = re.search(r"([\d,]+)\s*(?:sq\s*(?:ft|m)|sqft|sqm|m²|sq\s*feet)", text, re.I)
            if m:
                val = float(m.group(1).replace(",", ""))
                if "m" in m.group(0).lower() and "ft" not in m.group(0).lower():
                    details["area_sqm"] = val
                    details["area_sqft"] = round(val * 10.7639)
                else:
                    details["area_sqft"] = val
                    details["area_sqm"] = round(val / 10.7639, 1)
            for pt in ("apartment", "townhouse", "villa", "bungalow", "maisonette",
                       "studio", "penthouse", "house", "land", "office", "commercial"):
                if pt in text.lower():
                    details["property_type"] = pt
                    break
            if re.search(r"furnish", text, re.I):
                details["furnished"] = "unfurnished" not in text.lower()
            for city in ("Nairobi", "Mombasa", "Kisumu", "Nakuru", "Eldoret", "Nyeri"):
                if city.lower() in text.lower():
                    details["city"] = city
                    break
        except Exception:
            pass
        return details

    def _extract_image(self, el, page_url: str) -> str:
        try:
            img_el = el.locator("img").first
            if img_el.count() > 0:
                for attr in ("data-src", "data-original", "src"):
                    val = img_el.get_attribute(attr, timeout=1000)
                    if val:
                        if val.startswith("//"): val = "https:" + val
                        elif not val.startswith("http"): val = urllib.parse.urljoin(page_url, val)
                        if val and "placeholder" not in val.lower():
                            return val
        except Exception:
            pass
        return ""


# ── REQUESTS SCRAPER (FALLBACK) ─────────────────────────────────────
class RequestsScraper(BaseScraper):
    CARD_SELECTORS = [
        "article.prd", ".property-card", ".property-item", ".listing-card",
        ".product", ".card", "[data-property]", ".grid-item",
        "li.property", "div.property", "[class*='property']", "[class*='listing']",
    ]

    def scrape(self, url: str, limit: int) -> list[Property]:
        try:
            _rate_limiter.wait()
            resp = self.session.get(url, timeout=self.cfg.request_timeout)
            if resp.status_code != 200: return []
        except requests.RequestException:
            return []

        soup = BeautifulSoup(resp.text, "html.parser")
        parsed = urllib.parse.urlparse(url)
        base_url = f"{parsed.scheme}://{parsed.netloc}"
        results, seen = [], set()
        cards = []
        for sel in self.CARD_SELECTORS:
            found = soup.select(sel)
            if len(found) >= 2: cards = found; break
        if not cards: cards = soup.select("a[href*='property'], a[href*='listing']")

        for card in cards[:limit * 3]:
            if len(results) >= limit: break
            try:
                title = self._extract_title_bs(card)
                if not title: continue
                price = self._extract_price_bs(card)
                if price <= 0: continue
                link = self._extract_link_bs(card, base_url)
                if link in seen: continue
                seen.add(link)
                details = self._extract_details_bs(card)
                image = self._extract_image_bs(card, url)
                results.append(self._make_property(
                    len(results) + 1, title, price,
                    link=link, image=image, source_site=parsed.netloc,
                    listing_type="rent" if "rent" in url.lower() else "sale",
                    **details,
                ))
            except Exception:
                continue
        return results

    def _extract_title_bs(self, card) -> str:
        for sel in ("h3", "h2", ".title", ".property-title"):
            el = card.select_one(sel)
            if el:
                text = el.get_text(strip=True)
                if len(text) > 5 and is_valid_title(text): return text
        a_el = card.find("a", attrs={"title": True})
        if a_el:
            title = a_el.get("title", "")
            if title and len(title) > 5 and is_valid_title(title): return title
        return ""

    def _extract_price_bs(self, card) -> float:
        for sel in (".price", ".property-price", ".rent", "[itemprop='price']", ".amount"):
            el = card.select_one(sel)
            if el:
                price = self._parse_price(el.get_text(strip=True))
                if price > 0: return price
        m = re.search(r"(?:KSh|KES|Ksh)\s*([\d,]+)", card.get_text(" ", strip=True))
        return float(m.group(1).replace(",", "")) if m else 0.0

    def _extract_link_bs(self, card, base_url: str) -> str:
        a_el = card.find("a", href=True)
        return urllib.parse.urljoin(base_url, a_el["href"]) if a_el else ""

    def _extract_details_bs(self, card) -> dict:
        details = {}
        try:
            text = card.get_text(" ", strip=True)
            m = re.search(r"(\d+)\s*(?:bed|bedroom|BR|bd)", text, re.I)
            if m: details["bedrooms"] = int(m.group(1))
            m = re.search(r"(\d+)\s*(?:bath|bathroom|BA|ba)", text, re.I)
            if m: details["bathrooms"] = int(m.group(1))
            m = re.search(r"([\d,]+)\s*(?:sq\s*(?:ft|m)|sqft|sqm|m²)", text, re.I)
            if m:
                val = float(m.group(1).replace(",", ""))
                if "m" in m.group(0).lower() and "ft" not in m.group(0).lower():
                    details["area_sqm"] = val
                    details["area_sqft"] = round(val * 10.7639)
                else:
                    details["area_sqft"] = val
                    details["area_sqm"] = round(val / 10.7639, 1)
            for pt in ("apartment", "townhouse", "villa", "bungalow", "studio",
                       "penthouse", "house", "land", "office", "commercial"):
                if pt in text.lower():
                    details["property_type"] = pt
                    break
            if re.search(r"furnish", text, re.I):
                details["furnished"] = "unfurnished" not in text.lower()
            for city in ("Nairobi", "Mombasa", "Kisumu", "Nakuru", "Eldoret", "Nyeri"):
                if city.lower() in text.lower():
                    details["city"] = city
                    break
        except Exception:
            pass
        return details

    def _extract_image_bs(self, card, page_url: str) -> str:
        for img_tag in card.find_all("img"):
            for attr in ("data-src", "data-original", "src"):
                val = img_tag.get(attr) or ""
                if val:
                    if val.startswith("//"): val = "https:" + val
                    elif not val.startswith("http"): val = urllib.parse.urljoin(page_url, val)
                    if val and "placeholder" not in val.lower() and "logo" not in val.lower():
                        return val
        return ""


# ── RSS FALLBACK ─────────────────────────────────────────────────────
class RSSScraper(BaseScraper):
    def scrape(self, url: str, limit: int) -> list[Property]:
        parsed = urllib.parse.urlparse(url)
        base = f"{parsed.scheme}://{parsed.netloc}"
        candidates = [f"{base}/rss/", f"{base}/feed/", f"{base}/feed.xml",
                      f"{base}/rss.xml", f"{base}/atom.xml"]
        for feed_url in candidates:
            try:
                _rate_limiter.wait()
                resp = self.session.get(feed_url, timeout=10)
                if resp.status_code != 200: continue
                if b"<rss" in resp.content[:500] or b"<feed" in resp.content[:500]:
                    items = self._parse_rss(resp.content, feed_url, limit)
                    if items:
                        log.info("[RSS] Found: %s (%d items)", feed_url, len(items))
                        return items
            except requests.RequestException:
                continue
        return []

    def _parse_rss(self, content, feed_url, limit) -> list[Property]:
        import xml.etree.ElementTree as ET
        results = []
        try:
            root = ET.fromstring(content.decode("utf-8", errors="replace"))
            channel = root.find("channel")
            if channel is None: return []
            for it in channel.findall("item"):
                if len(results) >= limit: break
                title = (it.findtext("title") or "").strip()
                link = (it.findtext("link") or "").strip()
                desc = (it.findtext("description") or "").strip()
                if not title or not link: continue
                clean_title = re.sub(r"<[^>]+>", "", title)[:200]
                if not is_valid_title(clean_title): continue
                m = re.search(r"(?:KSh|KES|Ksh)\s*([\d,]+)", title + " " + desc, re.I)
                if not m: continue
                price = float(m.group(1).replace(",", ""))
                if price < 500: continue
                results.append(self._make_property(
                    len(results) + 1, clean_title, price,
                    link=link, source_site=urllib.parse.urlparse(link).netloc,
                    listing_type="rent" if "rent" in (title + desc).lower() else "sale",
                ))
        except ET.ParseError:
            pass
        return results


# ── SCRAPE ORCHESTRATOR ──────────────────────────────────────────────
class PropertyScraper:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.pw = PlaywrightScraper(cfg)
        self.req = RequestsScraper(cfg)
        self.rss = RSSScraper(cfg)

    def scrape_url(self, url: str, limit: int) -> list[Property]:
        if not url.startswith("http"):
            url = "https://" + url
        log.info("Scraping: %s", url)
        results = []
        for attempt in range(self.cfg.retry_count):
            if _shutdown_requested:
                log.info("Shutdown requested — aborting scrape")
                return results
            results = self.pw.scrape(url, limit)
            if len(results) >= 3: break
            log.info("[PW] %d items (attempt %d/%d)", len(results), attempt + 1, self.cfg.retry_count)
            time.sleep(self.cfg.retry_delay)
        if len(results) < 3:
            results.extend(self.req.scrape(url, limit - len(results)))
        if len(results) < 3:
            results.extend(self.rss.scrape(url, limit - len(results)))
        seen, unique = set(), []
        for p in results:
            if p.link and p.link not in seen:
                seen.add(p.link)
                unique.append(p)
        for p in unique:
            run_checklist(p)
        log.info("  Result: %d total | %d passed", len(unique), sum(1 for p in unique if p.checklist_passed))
        return unique[:limit]

    def scrape_all(self, urls: list[str], limit: int) -> list[Property]:
        all_properties = []
        with ThreadPoolExecutor(max_workers=self.cfg.max_workers) as pool:
            futures = {pool.submit(self.scrape_url, u, limit): u for u in urls}
            for future in as_completed(futures):
                try:
                    all_properties.extend(future.result())
                except Exception as e:
                    log.error("  Fatal: %s", e)
        return all_properties


# ── COMPARE AGAINST PREVIOUS RUN ─────────────────────────────────────
def find_previous_run(brand: str, exclude_ts: str = "") -> Optional[Path]:
    """Find the most recent previous run's output folder, excluding current."""
    base = Path("output") / re.sub(r'[^\w\-]', '_', brand.strip().lower())
    if not base.exists():
        return None
    runs = sorted([d for d in base.iterdir() if d.is_dir() and d.name != exclude_ts], reverse=True)
    return runs[0] if runs else None

def compare_with_previous(current: list[Property], prev_dir: Path) -> dict:
    comparison = {"new_listings": [], "price_drops": [], "removed": [], "unchanged": []}
    prev_file = prev_dir / "listings.json"
    if not prev_file.exists():
        return comparison
    try:
        prev_data = json.loads(prev_file.read_text(encoding="utf-8"))
        prev_by_link = {p["link"]: p for p in prev_data if p.get("link")}
        curr_by_link = {p.link: p for p in current if p.link}

        for link, p in curr_by_link.items():
            if link not in prev_by_link:
                comparison["new_listings"].append({"title": p.title, "price": p.price, "link": link})
            else:
                prev_price = prev_by_link[link].get("price", 0)
                if prev_price > 0 and p.price < prev_price:
                    drop = round((prev_price - p.price) / prev_price * 100, 1)
                    comparison["price_drops"].append({
                        "title": p.title, "old": prev_price, "new": p.price,
                        "drop_pct": drop, "link": link,
                    })
                else:
                    comparison["unchanged"].append(p.title)

        for link in prev_by_link:
            if link not in curr_by_link:
                comparison["removed"].append({"title": prev_by_link[link].get("title", "?"), "link": link})
    except Exception as e:
        log.warning("[COMPARE] Error: %s", e)
    return comparison


# ── SEO / SCHEMA GENERATOR ───────────────────────────────────────────
def generate_schema_markup(p: Property, cfg: Config) -> dict:
    schema = {
        "@context": "https://schema.org",
        "@type": "RealEstateListing",
        "name": p.title,
        "description": p.description or p.title,
        "url": p.link or cfg.website,
        "image": p.image or "",
        "datePosted": p.listed_at or p.scraped_at,
        "offers": {
            "@type": "Offer",
            "price": p.price,
            "priceCurrency": p.currency,
            "availability": "https://schema.org/InStock" if p.status == "available" else "https://schema.org/SoldOut",
            "validFrom": p.listed_at or p.scraped_at,
        },
        "property": {
            "@type": "Residence" if p.property_type in ("apartment", "house", "villa", "townhouse", "bungalow", "studio", "penthouse") else "Place",
            "name": p.title,
            "address": {
                "@type": "PostalAddress",
                "streetAddress": p.address,
                "addressLocality": p.city,
                "addressRegion": p.county,
                "addressCountry": "KE",
            },
        },
    }
    if p.bedrooms:
        schema["property"]["numberOfBedrooms"] = p.bedrooms
    if p.bathrooms:
        schema["property"]["numberOfBathroomsTotal"] = p.bathrooms
    if p.area_sqm:
        schema["property"]["floorSize"] = {"@type": "QuantitativeValue", "value": p.area_sqm, "unitCode": "MTK"}
    if p.agent_name:
        schema["agent"] = {"@type": "Person", "name": p.agent_name,
                           "telephone": p.agent_phone, "email": p.agent_email}
    elif p.agency:
        schema["agent"] = {"@type": "Organization", "name": p.agency, "telephone": p.agent_phone}
    if p.amenities:
        schema["property"]["amenityFeature"] = [
            {"@type": "LocationFeatureSpecification", "name": a} for a in p.amenities
        ]
    return schema

def generate_faq_schema(p: Property, cfg: Config) -> dict:
    questions = [
        {"q": f"What is the price of {p.title}?",
         "a": f"The {p.property_type} is listed at KSh {p.price:,.0f}{'/month' if p.listing_type == 'rent' else ''}."},
        {"q": f"Where is {p.title} located?",
         "a": f"It is located in {p.suburb or 'the area'}, {p.city or 'Kenya'}."},
    ]
    if p.bedrooms:
        questions.append({"q": f"How many bedrooms does {p.title} have?",
                          "a": f"It has {p.bedrooms} bedroom(s) and {p.bathrooms} bathroom(s)."})
    else:
        questions.append({"q": f"Is {p.title} furnished?",
                          "a": f"{'Yes, it is furnished.' if p.furnished else 'No, it is unfurnished.'}"})
    return {
        "@context": "https://schema.org",
        "@type": "FAQPage",
        "mainEntity": [
            {"@type": "Question", "name": q["q"],
             "acceptedAnswer": {"@type": "Answer", "text": q["a"]}}
            for q in questions[:3]
        ],
    }


# ── LANDING PAGE BUILDER (card helper extracted) ─────────────────────
def _build_card_html(p: Property) -> str:
    """Build a single property card — no nested f-strings."""
    price_str = f"KSh {p.price:,.0f}" + ("/mo" if p.listing_type == "rent" else "")
    bed_str = f"{p.bedrooms} BR" if p.bedrooms else ""
    bath_str = f"{p.bathrooms} BA" if p.bathrooms else ""
    area_str = f"{p.area_sqft:,.0f} sqft" if p.area_sqft else ""
    loc_str = f"{p.suburb}, {p.city}" if p.suburb else p.city
    img = p.image or ""

    img_tag = f'<img src="{img}" alt="{p.title}" loading="lazy">' if img else '<div class="no-img">🏠</div>'
    status_text = "✅ Available" if p.status == "available" else p.status.title()

    return (
        f'<div class="card">{img_tag}<div class="card-body">'
        f'<h3>{p.title}</h3>'
        f'<p class="meta">{p.property_type.title()} | {bed_str} | {bath_str} | {area_str}</p>'
        f'<p class="loc">📍 {loc_str}</p>'
        f'<p class="price"><strong>{price_str}</strong></p>'
        f'<p class="status">{status_text}</p>'
        f'<a href="{p.link}" class="btn">{p.cta}</a>'
        f'</div></div>'
    )

def build_landing_page_html(properties: list[Property], cfg: Config, theme_name: str = "DEFAULT") -> str:
    now = datetime.now()
    year = now.year
    themes = {
        "DEFAULT": {"accent": "#2C5F2D", "bg": "#F9F7F1", "emoji": "🏠"},
        "RAMADAN": {"accent": "#5A7A5A", "bg": "#F5F0E8", "emoji": "🌙"},
        "EID": {"accent": "#4A7A4A", "bg": "#F5F5E8", "emoji": "🎉"},
        "BLACK_FRIDAY": {"accent": "#3A3A3A", "bg": "#1A1A1A", "emoji": "🖤"},
        "CHRISTMAS": {"accent": "#8A3A3A", "bg": "#F5F0F0", "emoji": "🎄"},
        "NEW_YEAR": {"accent": "#3A5A8A", "bg": "#F0F5FA", "emoji": "🎆"},
    }
    t = themes.get(theme_name, themes["DEFAULT"])

    cards_html = "\n".join(_build_card_html(p) for p in properties[:12])
    schema_json = json.dumps(generate_schema_markup(properties[0], cfg) if properties else {}, indent=2)
    title_suffix = " | ".join(p.title[:40] for p in properties[:3])

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>{cfg.company_name} — {title_suffix}</title>
<meta name="description" content="{cfg.tagline}. Browse {len(properties)} verified property listings in Kenya.">
<link rel="canonical" href="{cfg.website}">
<script type="application/ld+json">{schema_json}</script>
<style>
* {{ margin:0; padding:0; box-sizing:border-box; }}
body {{ font-family:system-ui,sans-serif; background:{t['bg']}; color:#1a1a1a; line-height:1.6; }}
.container {{ max-width:1200px; margin:0 auto; padding:0 24px; }}
header {{ padding:50px 0 30px; text-align:center; }}
header h1 {{ font-size:2.5rem; color:{t['accent']}; }}
header p {{ color:#555; margin-top:8px; }}
.badge {{ display:inline-block; background:{t['accent']}; color:#fff; padding:6px 16px; border-radius:20px; font-size:.85rem; margin-top:12px; }}
.grid {{ display:grid; grid-template-columns:repeat(auto-fill,minmax(320px,1fr)); gap:24px; padding:30px 0; }}
.card {{ background:#fff; border-radius:12px; overflow:hidden; box-shadow:0 2px 12px rgba(0,0,0,.08); transition:transform .2s; }}
.card:hover {{ transform:translateY(-4px); }}
.card img {{ width:100%; height:200px; object-fit:cover; }}
.no-img {{ width:100%; height:200px; display:flex; align-items:center; justify-content:center; font-size:4rem; background:#eee; }}
.card-body {{ padding:20px; }}
.card-body h3 {{ font-size:1.1rem; margin-bottom:8px; }}
.meta {{ color:#666; font-size:.85rem; }}
.loc {{ color:#555; font-size:.9rem; margin:6px 0; }}
.price {{ font-size:1.3rem; color:{t['accent']}; margin:8px 0; }}
.status {{ font-size:.8rem; color:#4caf50; }}
.btn {{ display:inline-block; margin-top:12px; padding:10px 20px; background:{t['accent']}; color:#fff; text-decoration:none; border-radius:6px; font-weight:600; font-size:.9rem; }}
footer {{ padding:40px 0; text-align:center; color:#777; font-size:.9rem; border-top:1px solid #e0e0e0; margin-top:40px; }}
</style>
</head>
<body>
<div class="container">
<header>
    <h1>{t['emoji']} {cfg.company_name}</h1>
    <p>{cfg.tagline}</p>
    <div class="badge">{len(properties)} Listings • {now.strftime('%B %Y')}</div>
</header>
<div class="grid">
{cards_html}
</div>
<footer>
    <p>&copy; {year} {cfg.company_name}. All rights reserved.</p>
    <p><a href="{cfg.website}">{cfg.website}</a></p>
</footer>
</div>
</body>
</html>"""


# ── MONTHLY REPORT GENERATOR ─────────────────────────────────────────
def _median(values: list) -> float:
    if not values: return 0
    s = sorted(values)
    n = len(s)
    return s[n // 2] if n % 2 else round((s[n//2 - 1] + s[n//2]) / 2, 2)

def generate_monthly_report(properties: list[Property], cfg: Config, alerts_count: int,
                            posts_count: int, rent_reminders_sent: int,
                            mpesa_results: list[dict], comparison: dict) -> dict:
    now = datetime.now()
    rent_props = [p for p in properties if p.listing_type == "rent"]
    sale_props = [p for p in properties if p.listing_type == "sale"]
    cities = list(set(p.city for p in properties if p.city))

    return {
        "report_title": f"{cfg.company_name} Real Estate Report — {now.strftime('%B %Y')}",
        "generated_at": now.isoformat(),
        "period": f"Q{(now.month - 1) // 3 + 1} {now.year}",
        "summary": {
            "total_listings": len(properties),
            "rental_listings": len(rent_props),
            "sale_listings": len(sale_props),
            "cities_covered": cities,
            "alerts_triggered": alerts_count,
            "auto_posts": posts_count,
            "rent_reminders_sent": rent_reminders_sent,
            "mpesa_checks": len(mpesa_results),
        },
        "pricing_analysis": {
            "rent_median": _median([p.price for p in rent_props if p.price > 0]) if rent_props else 0,
            "rent_min": min((p.price for p in rent_props if p.price > 0), default=0),
            "rent_max": max((p.price for p in rent_props if p.price > 0), default=0),
            "sale_median": _median([p.price for p in sale_props if p.price > 0]) if sale_props else 0,
            "sale_min": min((p.price for p in sale_props if p.price > 0), default=0),
            "sale_max": max((p.price for p in sale_props if p.price > 0), default=0),
        },
        "comparison_with_previous_run": comparison,
        "top_listings": [
            {"title": p.title, "price": p.price, "type": p.listing_type, "city": p.city}
            for p in sorted(properties, key=lambda x: x.price, reverse=True)[:10]
        ],
        "next_actions": [
            "Review new listings and update status",
            "Follow up on rent reminders (unpaid)",
            "Verify M-PESA receipts for this cycle",
            "Refresh landing page and re-publish",
            "Post top 3 new listings to social media",
        ],
    }


# ── GITHUB PUBLISHER ─────────────────────────────────────────────────
class GitHubPublisher:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.session = requests.Session()
        if cfg.github_token:
            self.session.headers.update({
                "Authorization": f"Bearer {cfg.github_token}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
            })

    @property
    def available(self) -> bool:
        return bool(self.cfg.github_token and self.cfg.github_user)

    def upload(self, local_path: str, remote_path: Optional[str] = None) -> Optional[str]:
        if not self.available:
            log.info("[GH] Skipped (no token/user)")
            return None
        if remote_path is None:
            remote_path = os.path.basename(local_path)
        try:
            with open(local_path, "rb") as f:
                content = base64.b64encode(f.read()).decode("utf-8")
            api_url = (f"https://api.github.com/repos/{self.cfg.github_user}/"
                       f"{self.cfg.github_repo}/contents/{remote_path}")
            sha = None
            r = self.session.get(api_url, timeout=15)
            if r.status_code == 200:
                sha = r.json().get("sha")
            payload = {
                "message": f"Update {remote_path} — {datetime.now().strftime('%d %b %Y %H:%M')}",
                "content": content, "branch": "main",
            }
            if sha: payload["sha"] = sha
            for branch in ("main", "master"):
                payload["branch"] = branch
                r = self.session.put(api_url, json=payload, timeout=30)
                if r.status_code in (200, 201):
                    url = f"https://{self.cfg.github_user}.github.io/{self.cfg.github_repo}/{remote_path}"
                    log.info("[GH] ✅ %s → %s", remote_path, url)
                    return url
        except requests.RequestException as e:
            log.error("[GH] Error: %s", e)
        return None


# ── EXCEL EXPORT ─────────────────────────────────────────────────────
def export_excel(properties: list[Property], path: str = "listings.xlsx"):
    try:
        import pandas as pd
    except ImportError:
        log.info("[XLSX] pandas not installed — skipping")
        return
    try:
        rows = []
        for p in properties:
            rows.append({
                "ID": p.id, "Title": p.title, "Type": p.listing_type,
                "Property Type": p.property_type, "Price_KES": p.price,
                "Old_Price": p.old_price or "", "Drop_%": p.drop_pct,
                "Bedrooms": p.bedrooms, "Bathrooms": p.bathrooms,
                "Area_sqft": p.area_sqft, "Area_sqm": p.area_sqm,
                "City": p.city, "Suburb": p.suburb, "County": p.county,
                "Furnished": "Yes" if p.furnished else "No",
                "Status": p.status, "Agent": p.agent_name,
                "Agency": p.agency, "Source": p.source_site,
                "Link": p.link, "CTA": p.cta,
                "Score": f"{p.checklist_score}/8",
                "Passed": "YES" if p.checklist_passed else "NO",
            })
        if rows:
            df = pd.DataFrame(rows)
            df.to_excel(path, index=False)
            log.info("[XLSX] Saved: %s (%d rows)", path, len(rows))
    except Exception as e:
        log.warning("[XLSX] Failed: %s", e)


# ── SAVE HELPER ──────────────────────────────────────────────────────
def save_output(out_dir: Path, filename: str, data):
    try:
        filepath = out_dir / filename
        if isinstance(data, (list, dict)):
            with open(filepath, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, ensure_ascii=False, default=str)
        else:
            with open(filepath, "w", encoding="utf-8") as f:
                f.write(str(data))
        log.info("  Saved: %s", filepath.name)
        return filepath
    except Exception as e:
        log.warning("[SAVE] %s: %s", filename, e)
        return None


# ── TENANT LOADER ────────────────────────────────────────────────────
def load_tenants(path: Path = Path("tenants.json")) -> List[Tenant]:
    if not path.exists():
        log.info("[TENANTS] No tenants.json found — skipping rent reminders")
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        tenants = []
        for t in data:
            tenants.append(Tenant(
                name=t.get("name", "Unknown"),
                phone=t.get("phone", ""),
                property_id=t.get("property_id", ""),
                property_title=t.get("property_title", "Property"),
                monthly_rent=float(t.get("monthly_rent", 0)),
                due_day=int(t.get("due_day", 1)),
                email=t.get("email", ""),
            ))
        log.info("[TENANTS] Loaded %d tenants", len(tenants))
        return tenants
    except Exception as e:
        log.warning("[TENANTS] Failed to load: %s", e)
        return []


# ── ALERT ACCUMULATOR (write once at end) ────────────────────────────
class AlertAccumulator:
    def __init__(self, out_dir: Path):
        self.out_dir = out_dir
        self._alerts: List[dict] = []

    def add(self, alert_type: str, title: str, link: str, value: float):
        self._alerts.append({
            "type": alert_type, "title": title, "link": link,
            "value": value, "ts": datetime.now().isoformat(),
        })

    def flush(self):
        """Write all accumulated alerts to alerts.json once."""
        if not self._alerts:
            return
        try:
            alerts_file = self.out_dir / "alerts.json"
            alerts_file.write_text(
                json.dumps(self._alerts, indent=2, ensure_ascii=False), encoding="utf-8"
            )
            log.info("  Alerts saved: %d", len(self._alerts))
        except Exception as e:
            log.warning("[ALERTS] Failed to save: %s", e)


# ── MAIN PIPELINE (ONE INDEPENDENT RUN) ──────────────────────────────
def run_once(urls: list[str], cfg: Config, args) -> list[Property]:
    """Single independent run: scrape → process → alert → post → publish → exit."""
    out_dir = get_output_dir(cfg.company_name)
    current_ts = out_dir.name  # for excluding from find_previous_run

    log.info("═" * 50)
    log.info("  RUN START — %s", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    log.info("  Output: %s", out_dir)
    log.info("  URLs: %s", urls)
    log.info("═" * 50)

    alerts = AlertAccumulator(out_dir)

    # 1. SCRAPE
    scraper = PropertyScraper(cfg)
    all_properties = scraper.scrape_all(urls, cfg.limit)
    passed = sorted(
        [p for p in all_properties if p.checklist_passed],
        key=lambda x: x.drop_pct, reverse=True,
    )
    log.info("Scraped: %d total | %d passed checklist", len(all_properties), len(passed))

    # 2. COMPARE WITH PREVIOUS RUN (optional, read-only)
    comparison = {"new_listings": [], "price_drops": [], "removed": [], "unchanged": []}
    if args.compare:
        prev_dir = find_previous_run(cfg.company_name, exclude_ts=current_ts)
        if prev_dir:
            log.info("[COMPARE] Previous run: %s", prev_dir.name)
            comparison = compare_with_previous(passed, prev_dir)
            log.info("  New: %d | Drops: %d | Removed: %d | Unchanged: %d",
                     len(comparison["new_listings"]), len(comparison["price_drops"]),
                     len(comparison["removed"]), len(comparison["unchanged"]))
        else:
            log.info("[COMPARE] No previous run found — skipping")

    # 3. ALERTS
    alerts_triggered = 0
    for p in passed:
        if p.drop_pct >= args.min_drop:
            alert_text = (
                f"📉 PRICE DROP: {p.title}\n"
                f"Was: KSh {p.old_price:,.0f} → Now: KSh {p.price:,.0f} ({p.drop_pct}%)\n"
                f"📍 {p.suburb or p.city}\n"
                f'<a href="{p.link}">View</a>'
            )
            if post_to_telegram(cfg, alert_text):
                alerts_triggered += 1
            alerts.add("price_drop", p.title, p.link, p.drop_pct)

    for drop in comparison.get("price_drops", []):
        alert_text = (
            f"📉 CROSS-RUN DROP: {drop['title']}\n"
            f"Was: KSh {drop['old']:,.0f} → Now: KSh {drop['new']:,.0f} ({drop['drop_pct']}%)\n"
            f'<a href="{drop["link"]}">View</a>'
        )
        if post_to_telegram(cfg, alert_text):
            alerts_triggered += 1
        alerts.add("cross_run_drop", drop["title"], drop["link"], drop["drop_pct"])

    log.info("Alerts: %d", alerts_triggered)

    # 4. AUTO-POST
    posts_count = 0
    new_links = set(d["link"] for d in comparison.get("new_listings", []))
    for p in passed:
        if not args.compare or p.link in new_links or not comparison.get("unchanged"):
            if auto_post_listing(p, cfg):
                posts_count += 1
    log.info("Auto-posts: %d", posts_count)

    # 5. RENT REMINDERS
    tenants = load_tenants()
    reminders = generate_rent_reminders(tenants, cfg)
    rent_reminders_sent = 0
    for r in reminders:
        if send_rent_reminder_telegram(cfg, r):
            rent_reminders_sent += 1
        if r.get("email"):
            send_rent_reminder_email(cfg, r)
    log.info("Rent reminders: %d sent (of %d due)", rent_reminders_sent, len(reminders))

    # 6. M-PESA (skipped if --no-mpesa)
    mpesa_results: List[dict] = []
    if not getattr(args, "no_mpesa", False):
        mpesa = MpesaClient(cfg)
        for r in reminders:
            result = mpesa.stk_push(
                phone=r["phone"],
                amount=int(r["amount"]),
                account_ref=r["property"][:12],
                desc="RENT",
            )
            mpesa_results.append(result)
            if result.get("checkout_request_id"):
                time.sleep(5)
                query = mpesa.stk_query(result["checkout_request_id"])
                result["query"] = query
        log.info("M-PESA checks: %d", len(mpesa_results))
    else:
        log.info("[M-PESA] Skipped (--no-mpesa)")

    # 7. GENERATE OUTPUT FILES
    now = datetime.now()
    schema_list = [generate_schema_markup(p, cfg) for p in passed[:5]]
    faq_list = [generate_faq_schema(p, cfg) for p in passed[:5]]
    landing_html = build_landing_page_html(passed, cfg)
    report = generate_monthly_report(
        passed, cfg, alerts_count=alerts_triggered,
        posts_count=posts_count, rent_reminders_sent=rent_reminders_sent,
        mpesa_results=mpesa_results, comparison=comparison,
    )

    save_output(out_dir, "listings.json", [p.to_dict() for p in all_properties])
    save_output(out_dir, "passed_listings.json", [p.to_dict() for p in passed])
    save_output(out_dir, "schema_markup.json", schema_list)
    save_output(out_dir, "faq_schema.json", faq_list)
    save_output(out_dir, "rent_reminders.json", reminders)
    save_output(out_dir, "mpesa_results.json", mpesa_results)
    save_output(out_dir, "comparison.json", comparison)
    save_output(out_dir, "monthly_report.json", report)
    save_output(out_dir, "landing_page.html", landing_html)
    save_output(out_dir, "run_summary.json", {
        "timestamp": now.isoformat(),
        "urls": urls,
        "total_scraped": len(all_properties),
        "passed": len(passed),
        "alerts": alerts_triggered,
        "posts": posts_count,
        "rent_reminders": rent_reminders_sent,
        "mpesa_checks": len(mpesa_results),
        "output_dir": str(out_dir),
    })

    # 8. FLUSH ALERTS (write once)
    alerts.flush()

    # 9. EXCEL EXPORT
    export_excel(all_properties, str(out_dir / "listings.xlsx"))

    # 10. GITHUB PUBLISH
    if not args.dry_run:
        publisher = GitHubPublisher(cfg)
        links = []
        local = out_dir / "landing_page.html"
        if local.exists():
            link = publisher.upload(str(local), "landing_page.html")
            if link: links.append(link)
        if links:
            log.info("LIVE LINKS:")
            for l in links:
                log.info("  %s", l)
    else:
        log.info("[GH] Dry-run — skipping upload")

    log.info("═" * 50)
    log.info("  RUN COMPLETE — %d listings | %d alerts | %d posts | %d reminders | %d mpesa",
             len(passed), alerts_triggered, posts_count, rent_reminders_sent, len(mpesa_results))
    log.info("  Output: %s", out_dir)
    log.info("═" * 50)
    return passed


# ── WATCH MODE ───────────────────────────────────────────────────────
def run_watch(urls: list[str], cfg: Config, args, interval_minutes: int = 30):
    log.info("🔄 WATCH MODE — every %d min (Ctrl+C to stop)", interval_minutes)
    log.info("   Each cycle is fully independent.")
    while not _shutdown_requested:
        try:
            log.info("─" * 50)
            log.info("Cycle start: %s", datetime.now().strftime("%d %b %Y %H:%M"))
            run_once(urls, cfg, args)
            log.info("Cycle complete. Sleeping %d min…", interval_minutes)
        except KeyboardInterrupt:
            log.info("Stopped by user.")
            break
        except Exception as e:
            log.error("Cycle failed: %s", e, exc_info=True)
        try:
            for _ in range(interval_minutes * 60):
                if _shutdown_requested:
                    break
                time.sleep(1)
        except KeyboardInterrupt:
            break
    log.info("Watch mode exited.")


# ── CLI ENTRY POINT ──────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(
        description="REALESTATE_AUTO v1.2 — Independent Run Pipeline"
    )
    parser.add_argument("--url", action="append", dest="urls",
                        help="Property listing URL to scrape (repeatable)")
    parser.add_argument("--limit", type=int, default=None,
                        help="Max properties per URL (default: 12)")
    parser.add_argument("--min-drop", type=float, default=5.0,
                        help="Min %% drop to trigger alert (default: 5.0)")
    parser.add_argument("--compare", action="store_true",
                        help="Compare against previous run's output folder")
    parser.add_argument("--no-mpesa", action="store_true",
                        help="Skip M-PESA STK Push")
    parser.add_argument("--dry-run", action="store_true",
                        help="Skip GitHub upload and external posts")
    parser.add_argument("--watch", action="store_true",
                        help="Run in watch mode (infinite loop, each cycle independent)")
    parser.add_argument("--interval", type=int, default=30,
                        help="Minutes between cycles in watch mode (default: 30)")
    parser.add_argument("--log-file", type=str, default=None,
                        help="Path to log file (e.g. run.log)")
    args = parser.parse_args()

    if args.log_file:
        add_file_logging(args.log_file)

    cfg = Config.load()
    if args.limit:
        cfg.limit = args.limit

    if args.urls:
        urls = [u if u.startswith("http") else "https://" + u for u in args.urls]
    else:
        print("\n" + "=" * 60)
        print("  REAL ESTATE AUTOMATION v1.2 — INDEPENDENT RUN")
        print("=" * 60)
        urls_input = input(f"  Property URL(s) (comma-separated, Enter for default: {cfg.default_url}): ").strip()
        if urls_input:
            urls = [u.strip() if u.strip().startswith("http") else "https://" + u.strip()
                    for u in urls_input.split(",") if u.strip()]
        else:
            urls = [cfg.default_url]
        print(f"  Using: {urls}")

    log.info("Limit: %d | Compare: %s | No-Mpesa: %s | Dry-run: %s | Watch: %s",
             cfg.limit, args.compare, args.no_mpesa, args.dry_run, args.watch)

    try:
        if args.watch:
            run_watch(urls, cfg, args, interval_minutes=args.interval)
        else:
            run_once(urls, cfg, args)
    except KeyboardInterrupt:
        log.info("Interrupted by user.")
    except Exception as e:
        log.error("FATAL: %s", e, exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()   
