from __future__ import annotations

import base64
import asyncio
import binascii
import hashlib
import hmac
import html as html_lib
import json
import os
import re
import secrets
import sqlite3
import string
import struct
import time
import unicodedata
import urllib.request
from collections import defaultdict, deque
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from threading import Lock, Thread
from typing import Any
from urllib.parse import urlencode, urlsplit
from urllib.error import HTTPError

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding
from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse


ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")


def default_data_dir() -> Path:
    configured = os.getenv("KICKBOT_DATA_DIR", "").strip()
    if configured:
        return Path(configured).expanduser().resolve()
    if os.name == "nt":
        base = Path(os.getenv("LOCALAPPDATA", str(Path.home()))).expanduser()
        return (base / "Kickbot").resolve()
    base = Path(os.getenv("XDG_DATA_HOME", str(Path.home() / ".local" / "share"))).expanduser()
    return (base / "kickbot").resolve()


DATA_DIR = default_data_dir()
DATA_DIR.mkdir(parents=True, exist_ok=True)


def data_path(env_name: str, default_name: str) -> Path:
    configured = os.getenv(env_name, default_name).strip()
    path = Path(configured).expanduser()
    return path.resolve() if path.is_absolute() else (DATA_DIR / path).resolve()


DB_PATH = data_path("DATABASE_PATH", "kickbot.sqlite3")
CONFIG_PATH = data_path("CONFIG_PATH", "config.json")
KICK_TOKEN = os.getenv("KICK_ACCESS_TOKEN", "").strip()
BROADCASTER_ID = os.getenv("KICK_BROADCASTER_USER_ID", "").strip()
KICK_CHANNEL_SLUG = os.getenv("KICK_CHANNEL_SLUG", "your-channel").strip().lower()
KICK_STREAMER_USERNAME = os.getenv("KICK_STREAMER_USERNAME", KICK_CHANNEL_SLUG).strip().casefold().lstrip("@")
KICK_BOT_USERNAME = os.getenv("KICK_BOT_USERNAME", "kickbot").strip().casefold().lstrip("@")
KICK_CLIENT_ID = os.getenv("KICK_CLIENT_ID", "").strip()
KICK_CLIENT_SECRET = os.getenv("KICK_CLIENT_SECRET", "").strip()
KICK_REDIRECT_URI = os.getenv("KICK_REDIRECT_URI", "http://localhost:8000/oauth/callback").strip()
TOKEN_PATH = data_path("KICK_TOKEN_PATH", ".kick_tokens.json")
try:
    TOKEN_DATA: dict[str, Any] = json.loads(TOKEN_PATH.read_text(encoding="utf-8"))
except (OSError, json.JSONDecodeError):
    TOKEN_DATA = {}
if not KICK_TOKEN:
    KICK_TOKEN = str(TOKEN_DATA.get("access_token", ""))
if not BROADCASTER_ID:
    BROADCASTER_ID = str(TOKEN_DATA.get("broadcaster_user_id", ""))
KICK_REFRESH_TOKEN = str(TOKEN_DATA.get("refresh_token", ""))
KICK_TOKEN_EXPIRES_AT = int(TOKEN_DATA.get("expires_at", 0) or 0)
CHAT_TYPE = os.getenv("KICK_CHAT_TYPE", "user").strip()
ADMIN_SESSION_SECRET = os.getenv("ADMIN_SESSION_SECRET", "")
ADMIN_COOKIE_SECURE = os.getenv("ADMIN_COOKIE_SECURE", "true").lower() == "true"
ADMIN_KICK_USER_IDS = {
    value.strip() for value in os.getenv("ADMIN_KICK_USER_IDS", "").split(",") if value.strip()
}
DB_LOCK = Lock()
TIMER_LOCK = Lock()
TOKEN_LOCK = Lock()
TIMER_MIN_SEND_INTERVAL_SECONDS = 60
OAUTH_PENDING: dict[str, tuple[str, float]] = {}
VIEWER_OAUTH_PENDING: dict[str, tuple[str, float]] = {}
PUBLIC_KEY: Any = None
PUBLIC_KEY_LOCK = Lock()
STREAM_IS_LIVE = False
STREAM_LIVE_SINCE: float | None = None
STREAM_SESSION_SINCE: float | None = None
STREAM_RECONNECT_GRACE_SECONDS = 900
STREAM_LAST_CHECK = 0.0
STREAM_STATUS_KNOWN = False
IGNORED_POINT_USER_IDS = {
    value.strip()
    for value in (
        os.getenv("KICK_BOT_USER_ID", ""),
        os.getenv("KICK_BROADCASTER_USER_ID", ""),
        *os.getenv("KICK_IGNORED_USER_IDS", "").split(","),
    )
    if value.strip()
}
IGNORED_POINT_USERNAMES = {
    value.strip().casefold().lstrip("@")
    for value in (KICK_BOT_USERNAME, KICK_STREAMER_USERNAME, *os.getenv("KICK_IGNORED_USERNAMES", "").split(","))
    if value.strip()
}
IGNORED_POINT_USERNAMES.add("botrix")
BOTRIX_DONATION_TOKEN = os.getenv("BOTRIX_DONATION_TOKEN", "").strip()
BOTRIX_VIEWER_ID = "botrix:service"
DEFAULT_EVENT_MESSAGES = {
    "follow": "Thanks for following, @{username}! 💛",
    "subscription": "Thanks for subscribing, @{username}! 💛",
    "renewal": "Thanks for renewing, @{username}! You have been subscribed for {months} {month_word}. You received {points} {points_word}. 💛",
    "giftedSubscription": "Thanks @{username} for gifting {count_label} to {recipient}! You received {points} {points_word}. 💛",
    "kicks": "Thanks @{username} for {count} Kicks! 💛",
    "donation": "Thanks for supporting the stream, @{username}! You received {points} {points_word} for your {amount} donation. 💛",
    "anonymousDonation": "Thank you for the anonymous {amount} donation! 💛",
    "unlinkedDonation": "Thanks for your support, @{username}! Points were not awarded because your account is not linked to the community leaderboard. 💛",
    "channelReward": "Thanks @{username} for redeeming {reward}! You received {points} {points_word}. 💛",
}
EVENT_MESSAGE_FIELDS = {
    "follow": {"username"},
    "subscription": {"username"},
    "renewal": {"username", "months", "month_word", "points", "points_word"},
    "giftedSubscription": {"username", "recipient", "count_label", "points", "points_word"},
    "kicks": {"username", "count"},
    "donation": {"username", "points", "amount"},
    "anonymousDonation": {"amount"},
    "unlinkedDonation": {"username", "amount"},
    "channelReward": {"username", "reward", "points"},
}
DEFAULT_MODERATION = {
    "linksEnabled": True,
    "spamEnabled": True,
    "spamMessageLimit": 5,
    "spamWindowSeconds": 8,
    "timeoutSeconds": 60,
    "linkMessage": "@{username}, only subscribers may post links. You have been timed out for {seconds} seconds.",
    "spamMessage": "@{username}, please slow down. You have been timed out for {seconds} seconds.",
}
DEFAULT_MINIGAMES = {
    "duel": {"challengeCooldownSeconds": 60, "acceptTimeoutSeconds": 60, "maxStake": 100, "restCooldownSeconds": 600},
    "dice": {"cooldownSeconds": 900, "minStake": 1, "maxStake": 50, "minNumber": 2, "maxNumber": 12},
    "roulette": {"betWindowSeconds": 60, "globalCooldownSeconds": 3600, "insufficientPlayersCooldownSeconds": 300, "minPlayers": 3, "maxPlayers": 10, "minStake": 1, "maxStake": 100},
    "heist": {"intervalSeconds": 5400, "joinWindowSeconds": 60, "minPrize": 50, "maxPrize": 100, "minPlayers": 4, "maxPlayers": 10},
}
DEFAULT_HEIST_MESSAGES = {
    "started": "🦹 The vault contains {prize} points! Join the heist with !heist. You have {join_seconds} seconds. {min_players} to {max_players} viewers can join.",
    "joined": "🦹 @{username} joined the heist ({players}/{max_players}).",
    "alreadyJoined": "@{username}, you have already joined this heist.",
    "full": "@{username}, the heist has reached its player limit.",
    "noOpen": "@{username}, there is no heist accepting players right now.",
    "offline": "Heists are available only while the stream is live.",
    "offlineCancelled": "🦹 The heist ended because the stream went offline. No loot was distributed.",
    "cancelled": "🦹 The heist did not start because only {players} players joined. The points remain in the vault.",
    "success": "🦹 The heist succeeded! {winners} split {prize} points.",
    "failure": "🦹 The heist failed. The vault held and the prize was lost.",
    "usage": "Usage: !heist",
    "restricted": "@{username}, you cannot join this heist.",
}
HOMEPAGE_UPLOAD_DIR = DATA_DIR / "homepage_uploads"
HOMEPAGE_BACKGROUND_PATH = HOMEPAGE_UPLOAD_DIR / "background.png"
HOMEPAGE_FAVICON_PATH = HOMEPAGE_UPLOAD_DIR / "favicon.png"
HOMEPAGE_MIN_BACKGROUND_SIZE = (1920, 1080)
HOMEPAGE_MAX_BACKGROUND_BYTES = 12 * 1024 * 1024
HOMEPAGE_MIN_FAVICON_SIZE = (64, 64)
HOMEPAGE_MAX_FAVICON_BYTES = 2 * 1024 * 1024
DEFAULT_POINTS_NAMING = {"one": "point", "few": "points", "many": "points"}
DEFAULT_WEB_CONTENT = {
    "title": "Your Stream",
    "subtitle": "Community points, mini-games, and stream information in one place.",
    "siteTitle": "Your Stream · Community Dashboard",
    "panelLabels": {
        "points": "How to Earn Points",
        "games": "Mini-Games",
        "setup": "Stream Setup",
        "commands": "Commands",
    },
    "panelContent": {
        "points": "Configure how viewers earn and redeem points in the administration panel. Kick channel reward redemptions and supported stream events can award points automatically.",
        "games": "Play duels, dice, roulette, and heists with the chat. Rules, limits, and cooldowns are configurable in administration.",
        "setup": "Add your streaming PC and network details in the administration panel.",
    },
    "visibility": {"points": True, "games": True, "setup": True, "ranks": True, "commands": True, "shop": True},
    "panelColor": "#111827",
    "accentColor": "#f4bd55",
}


ADMIN_PERMISSION_SECTIONS = {
    "commands": "Chat Commands",
    "minigames": "Mini-games",
    "votes": "Polls",
    "commands-info": "Available Commands",
    "messages": "Thank-You Messages",
    "moderation": "Chat Moderation",
    "timers": "Automatic Messages",
    "points": "Points Management",
    "points_name": "Point Name",
    "ranks": "Ranks",
    "shop": "Shop",
    "web_content": "Homepage",
    "history": "Change History",
    "discord": "Discord Notifications",
    "stream_rewards": "Stream Rewards",
}
FULL_ADMIN_PERMISSIONS = {section: ("view" if section == "history" else "edit") for section in ADMIN_PERMISSION_SECTIONS}
MODERATION_MESSAGE_FIELDS = {"username", "seconds", "minutes"}
CHAT_MODERATION_LOCK = Lock()
CHAT_MESSAGE_TIMES: dict[str, deque[float]] = defaultdict(deque)
MODERATION_RECENT_ACTIONS: dict[str, float] = {}
LINK_PERMITS: dict[str, float] = {}

app = FastAPI(title="Kickbot", version="0.1.0")

ADMIN_NAV_GROUPS = [
    ("Bot Settings", [
        ("commands", "Chat Commands", "/admin/commands"),
        ("minigames", "Mini-games", "/admin/minigames"),
        ("votes", "Polls", "/admin/votes"),
        ("commands-info", "Available Commands", "/admin/commands-info"),
        ("messages", "Thank-You Messages", "/admin/messages"),
        ("moderation", "Chat Moderation", "/admin/moderation"),
        ("timers", "Timery", "/admin/timers"),
    ]),
    ("Community", [
        ("points", "Points", "/admin/points"),
        ("points_name", "Point Name", "/admin/points-name"),
        ("ranks", "Ranks", "/admin/ranks"),
        ("shop", "Shop", "/admin/shop"),
        ("web_content", "Homepage", "/admin/web-content"),
    ]),
    ("Kick Account", [
        ("stream_rewards", "Stream Rewards", "/admin/kick/rewards"),
        ("discord", "Discord", "/admin/discord"),
        ("history", "Change History", "/admin/kick/history"),
    ]),
]


def admin_return_bar(request: Request) -> str:
    if request.url.path.rstrip("/") == "/admin":
        return ""
    return (
        '<div class="admin-returnbar"><div>'
        '<a href="/admin"><span aria-hidden="true">←</span> Back to Admin Dashboard</a>'
        '<span>Streamer · Administration</span>'
        '</div></div>'
    )


def admin_global_nav(request: Request) -> str:
    viewer = viewer_session(request)
    owner = bool(viewer and is_owner_session(viewer))
    bot_connect = bool(viewer and is_bot_connect_session(viewer))
    permissions = admin_permissions(viewer["id"], viewer["username"]) if viewer and not bot_connect else {}
    groups_html = []
    if owner:
        permissions = FULL_ADMIN_PERMISSIONS
    for group_name, items in ADMIN_NAV_GROUPS:
        links = []
        for key, label, href in items:
            if owner or permissions.get(key) in {"view", "edit"}:
                active = ' class="active"' if request.url.path == href else ""
                links.append(f'<a{active} href="{href}">{html_lib.escape(label)}</a>')
        if group_name == "Kick Account":
            if owner:
                for label, href in (("Connect bot account", "/admin/kick/connect"), ("Manage access", "/admin/kick/moderation")):
                    active = ' class="active"' if request.url.path == href else ""
                    links.append(f'<a{active} href="{href}">{label}</a>')
            elif bot_connect:
                active = ' class="active"' if request.url.path == "/admin/kick/connect" else ""
                links.append(f'<a{active} href="/admin/kick/connect">Propojit Kickbot</a>')
        if links:
            group_class = "nav-group kick-group" if group_name == "Kick Account" else "nav-group"
            groups_html.append(f'<div class="{group_class}"><span>{html_lib.escape(group_name)}</span><div>{"".join(links)}</div></div>')
    active = ' class="active"' if request.url.path == "/admin" else ""
    return (
        '<div class="admin-global-nav"><div class="admin-nav-inner">'
        '<a class="admin-nav-brand" href="/admin"><i>K</i><span>KICKBOT <b>ADMIN</b></span></a>'
        '<nav class="admin-nav-content"><a class="admin-overview' + active + '" href="/admin">Overview</a>'
        + "".join(groups_html)
        + '</nav><div class="admin-nav-tools"><a href="/">Public Website</a><a href="/logout">Log Out</a></div>'
        '</div></div>'
    )


ADMIN_GLOBAL_CSS = r"""
<style id="kickbot-admin-theme">
:root{color-scheme:dark;--adm-bg:#080d16;--adm-panel:#101a29;--adm-panel2:#142236;--adm-line:#25374d;--adm-text:#ecf2fb;--adm-muted:#9aabc2;--adm-gold:#f4bd55;--adm-cyan:#54dce8;--adm-red:#fa777d}
html:has(.admin-global-nav){background:var(--adm-bg)!important}
body{background:radial-gradient(ellipse at 12% -10%,#183247 0,transparent 35%),radial-gradient(ellipse at 92% 6%,#3a2b1e 0,transparent 28%),linear-gradient(145deg,#080d16,#0b1220 55%,#090e17)!important;color:var(--adm-text)!important;font-family:Inter,Segoe UI,system-ui,sans-serif!important;min-height:100vh}
body *{scrollbar-color:#43566d #0c1420}
main,.shell,.wrap{color:var(--adm-text)}
main{position:relative}
h1,h2,h3,h4,.brand,.account-name{color:#f3f6fc!important}
p,.lead,.intro,.hint,.muted,.note,.footer,.help-intro,.status{color:var(--adm-muted)!important}
a{color:var(--adm-cyan)!important;text-decoration:none}
a:hover{color:#fff!important}
.card,.box,.tile,.panel,.permission-group,.account-card,.command,.timer,.event-message,.command-help,.setup-card,.shop-card,.vote-card{background:linear-gradient(145deg,rgba(17,28,44,.97),rgba(12,20,32,.97))!important;border-color:var(--adm-line)!important;color:var(--adm-text)!important;box-shadow:0 14px 36px rgba(0,0,0,.2)!important}
.tile{transition:transform .16s,border-color .16s,box-shadow .16s!important}
.tile:hover{border-color:#b68c42!important;box-shadow:0 14px 32px rgba(0,0,0,.35),0 0 0 1px #f4bd5525!important}
.tile span,.account-id{color:var(--adm-muted)!important}
th{background:#152236!important;color:#b8c8dc!important;border-color:var(--adm-line)!important}
.mg-panel,.overlay-link{background:linear-gradient(145deg,rgba(17,28,44,.98),rgba(12,20,32,.98))!important;color:var(--adm-text)!important;border-color:var(--adm-line)!important}
.mg-panel h3,.mg-panel label{color:var(--adm-text)!important}
td,th,table,tr{border-color:var(--adm-line)!important}
input:not([type=checkbox]):not([type=radio]),select,textarea{background:#0b1422!important;color:var(--adm-text)!important;border:1px solid #354a63!important;border-radius:8px!important}
input::placeholder,textarea::placeholder{color:#72849c!important}
input:focus,select:focus,textarea:focus{outline:2px solid #54dce866!important;border-color:var(--adm-cyan)!important}
input[type=checkbox],input[type=radio]{accent-color:var(--adm-gold)}
button,.btn{background:linear-gradient(135deg,#f3c15d,#db9b35)!important;color:#19150d!important;border:1px solid #ffd77e!important;border-radius:8px!important;box-shadow:0 4px 14px #0003!important}
button:hover,.btn:hover{filter:brightness(1.08)}
button.secondary,.btn.alt,.pager button,.tabs button{background:#1a2a40!important;color:#e5edf8!important;border:1px solid #344a65!important}
button.danger,.btn.danger,.danger{background:#4a2028!important;color:#ffc3c3!important;border:1px solid #813943!important}
.warning,.notice,.empty,.help-note,.help-example{background:#121f30!important;color:#b5c5d9!important;border-color:#30445d!important}
.badge,.status-badge{border-color:var(--adm-line)!important}
.pager span,.status,.empty{color:var(--adm-muted)!important}
.tabs button.active{background:#bd842d!important;color:#fff!important;border-color:#e3b750!important}
tr:hover td{background:#18263a!important}
dialog{background:#101a29!important;color:var(--adm-text)!important;border:1px solid var(--adm-line)!important}
main > header > a[href="/admin"]{display:none!important}.account-head,.account-card header,.access-account-head{background:linear-gradient(135deg,#172941,#111d2d)!important;color:var(--adm-text)!important;border-color:var(--adm-line)!important}.account-head .account-name,.account-card header .account-name{color:#f3f6fc!important}.account-head .account-id,.account-card header .account-id{color:#a9bbd2!important}.admin-returnbar{max-width:1320px;margin:0 auto;padding:12px 18px 0}.admin-returnbar>div{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:10px 13px;border:1px solid #30445d;border-radius:9px;background:linear-gradient(110deg,#142338,#101a29);box-shadow:0 6px 18px #0002}.admin-returnbar a{display:inline-flex;align-items:center;gap:8px;color:#ffd477!important;font-size:13px;font-weight:750}.admin-returnbar a:hover{color:#fff!important}.admin-returnbar span{color:#8294ab;font-size:11px;letter-spacing:.1em;text-transform:uppercase}@media(max-width:680px){.admin-returnbar{padding:9px 12px 0}.admin-returnbar>div{align-items:flex-start;flex-direction:column;gap:5px}}
.admin-global-nav{position:sticky;top:0;z-index:10000;background:rgba(7,12,20,.94);border-bottom:1px solid #26384f;box-shadow:0 8px 30px #0005;backdrop-filter:blur(14px);color:var(--adm-text)}
.admin-nav-inner{max-width:1320px;margin:auto;display:grid;grid-template-columns:minmax(0,1fr) auto;grid-template-rows:auto auto;align-items:center;gap:7px 16px;padding:10px 18px}
.admin-nav-brand{grid-column:1;grid-row:1;display:flex;align-items:center;gap:9px;white-space:nowrap;color:#f2f5fa!important;font-weight:900;letter-spacing:.06em}
.admin-nav-brand i{font-style:normal;display:grid;place-items:center;width:32px;height:32px;border-radius:9px;background:linear-gradient(140deg,#f6c65e,#d8932f);color:#111827;font-size:19px}
.admin-nav-brand b{color:var(--adm-gold)}
.admin-nav-content{grid-column:1/-1;grid-row:2;display:flex;align-items:center;align-content:center;gap:8px;min-width:0;overflow:visible;flex-wrap:wrap;scrollbar-width:thin}
.admin-overview,.nav-group>div>a{display:inline-flex;align-items:center;min-height:31px;padding:6px 9px;border:1px solid transparent;border-radius:7px;color:#becbdb!important;white-space:nowrap;font-size:12px;font-weight:650}
.admin-overview{background:#152236;border-color:#2b3e56}
.admin-overview.active,.nav-group>div>a.active{background:#f4bd551c;border-color:#9b7538;color:#ffd67a!important}
.nav-group{display:flex;align-items:center;gap:5px;border-left:1px solid #2b3b50;padding-left:10px}
.nav-group>span{font-size:9px;letter-spacing:.1em;text-transform:uppercase;color:#73849a;white-space:nowrap}
.nav-group>div{display:flex;gap:2px;flex-wrap:wrap}
.nav-group>div>a:hover,.admin-overview:hover{background:#24344a;color:#fff!important}
.admin-nav-tools{grid-column:2;grid-row:1;display:flex;align-items:center;gap:10px;white-space:nowrap;font-size:11px}
.admin-nav-tools a:last-child{color:#b0bdd0!important}
@media(max-width:1000px){.admin-nav-inner{gap:7px 10px}.admin-nav-tools{display:none}.admin-nav-content{gap:6px}.nav-group{gap:3px;padding-left:7px}}
@media(max-width:680px){.admin-nav-inner{display:flex;align-items:flex-start;flex-direction:column;padding:9px 12px;gap:8px}.admin-nav-brand i{width:28px;height:28px}.admin-nav-content{width:100%;align-items:flex-start;flex-wrap:nowrap;overflow-x:auto;padding-bottom:4px}.nav-group{align-items:flex-start;flex-direction:column;gap:3px;flex:0 0 auto}.nav-group>div{flex-wrap:nowrap;gap:2px}.admin-overview,.nav-group>div>a{font-size:11px;padding:5px 8px}}
</style>
"""


@app.middleware("http")
async def apply_admin_theme(request: Request, call_next):
    response = await call_next(request)
    if not request.url.path.startswith("/admin") or response.status_code != 200 or "text/html" not in response.headers.get("content-type", ""):
        return response
    try:
        body = b"".join([chunk async for chunk in response.body_iterator])
        page = body.decode("utf-8")
        page = page.replace("Kickbot", "Kickbot")
        nav = admin_global_nav(request)
        return_bar = admin_return_bar(request)
        page_navigation = nav + return_bar
        body_match = re.search(r"<body\b[^>]*>", page, flags=re.IGNORECASE)
        main_match = re.search(r"<main\b", page, flags=re.IGNORECASE)
        if "</head>" in page:
            page = page.replace("</head>", ADMIN_GLOBAL_CSS + "</head>", 1)
        elif body_match:
            insert_at = body_match.end()
            page = page[:insert_at] + ADMIN_GLOBAL_CSS + page[insert_at:]
        elif main_match:
            insert_at = main_match.start()
            page = page[:insert_at] + ADMIN_GLOBAL_CSS + page[insert_at:]
        else:
            page = ADMIN_GLOBAL_CSS + page
        body_match = re.search(r"<body\b[^>]*>", page, flags=re.IGNORECASE)
        if body_match:
            insert_at = body_match.end()
        else:
            main_match = re.search(r"<main\b", page, flags=re.IGNORECASE)
            if main_match:
                insert_at = main_match.start()
            else:
                html_match = re.search(r"<html\b[^>]*>", page, flags=re.IGNORECASE)
                insert_at = html_match.end() if html_match else 0
        page = page[:insert_at] + page_navigation + page[insert_at:]
        headers = dict(response.headers)
        headers.pop("content-length", None)
        content_type = headers.pop("content-type", "text/html; charset=utf-8")
        return Response(
            content=page.encode("utf-8"),
            status_code=response.status_code,
            headers=headers,
            media_type=content_type,
            background=response.background,
        )
    except Exception:
        return response

FAVICON_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64"><rect width="64" height="64" rx="15" fill="#f4bd55"/><path fill="#101827" d="M18 50V14h17c10 0 16 5 16 14S45 42 35 42h-7v8zm10-17h7c4 0 6-2 6-5s-2-5-6-5h-7z"/></svg>"""


@app.get("/favicon.svg")
def favicon_svg() -> Response:
    return Response(FAVICON_SVG, media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/favicon.ico")
def favicon_ico() -> RedirectResponse:
    return RedirectResponse("/site-favicon", status_code=307, headers={"Cache-Control": "no-cache"})


@app.get("/site-favicon")
def site_favicon() -> Response:
    if HOMEPAGE_FAVICON_PATH.is_file():
        return FileResponse(HOMEPAGE_FAVICON_PATH, media_type="image/png", headers={"Cache-Control": "no-cache, must-revalidate"})
    return favicon_svg()


@app.get("/wallpaper.svg")
def wallpaper() -> Response:
    try:
        artwork = (ROOT / "wallpaper.svg").read_text(encoding="utf-8")
    except OSError as exc:
        raise HTTPException(404, "Wallpaper not found") from exc
    return Response(artwork, media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/wallpaper-games.png")
def games_wallpaper() -> Response:
    try:
        artwork = (ROOT / "wallpaper-games.png").read_bytes()
    except OSError as exc:
        raise HTTPException(404, "Wallpaper not found") from exc
    return Response(artwork, media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


def homepage_settings(settings: dict[str, Any] | None = None) -> dict[str, Any]:
    source = settings if settings is not None else config()
    saved = source.get("webContent", {}) if isinstance(source, dict) else {}
    if not isinstance(saved, dict):
        saved = {}
    result = {**DEFAULT_WEB_CONTENT, **saved}
    labels = saved.get("panelLabels", {})
    if not isinstance(labels, dict):
        labels = {}
    result["panelLabels"] = {**DEFAULT_WEB_CONTENT["panelLabels"], **labels}
    content = saved.get("panelContent", {})
    if not isinstance(content, dict):
        content = {}
    result["panelContent"] = {**DEFAULT_WEB_CONTENT["panelContent"], **content}
    visibility = saved.get("visibility", {})
    if not isinstance(visibility, dict):
        visibility = {}
    result["visibility"] = {**DEFAULT_WEB_CONTENT["visibility"], **{key: bool(value) for key, value in visibility.items() if key in DEFAULT_WEB_CONTENT["visibility"]}}
    return result


def public_dialog_html(dialog_id: str, title: str, content: str) -> str:
    dialog_title_id = f"{dialog_id}-title"
    safe_title = html_lib.escape(title)
    paragraphs = []
    for paragraph in re.split(r"\n\s*\n", str(content).strip()):
        safe_paragraph = html_lib.escape(paragraph.strip()).replace("\n", "<br>")
        if safe_paragraph:
            paragraphs.append(f"<p>{safe_paragraph}</p>")
    body = "".join(paragraphs)
    return (
        f'<dialog class="info-dialog" id="{dialog_id}" aria-labelledby="{dialog_title_id}">'
        f'<header class="dialog-head"><h2 id="{dialog_title_id}">{safe_title}</h2>'
        '<button class="dialog-close" type="button" data-close-dialog aria-label="Close">×</button></header>'
        f'<div class="dialog-body">{body}</div></dialog>'
    )


@app.get("/homepage-background")
def homepage_background() -> Response:
    if HOMEPAGE_BACKGROUND_PATH.is_file():
        return FileResponse(HOMEPAGE_BACKGROUND_PATH, media_type="image/png", headers={"Cache-Control": "no-cache, must-revalidate"})
    return games_wallpaper()


def config() -> dict[str, Any]:
    if not CONFIG_PATH.exists():
        example = ROOT / "config.example.json"
        return json.loads(example.read_text(encoding="utf-8"))
    return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))


def minigame_settings() -> dict[str, dict[str, int]]:
    configured = config().get("minigames", {})
    result: dict[str, dict[str, int]] = {}
    for game, defaults in DEFAULT_MINIGAMES.items():
        values = configured.get(game, {}) if isinstance(configured, dict) else {}
        values = values if isinstance(values, dict) else {}
        result[game] = {key: int(values.get(key, value)) for key, value in defaults.items()}
    return result


def heist_messages() -> dict[str, str]:
    configured = config().get("minigameMessages", {})
    configured = configured.get("heist", {}) if isinstance(configured, dict) else {}
    configured = configured if isinstance(configured, dict) else {}
    return {key: str(configured.get(key, value)) for key, value in DEFAULT_HEIST_MESSAGES.items()}


def render_heist_message(key: str, **values: Any) -> str:
    template = heist_messages().get(key, DEFAULT_HEIST_MESSAGES[key])
    try:
        return template.format(**values)[:500]
    except (KeyError, ValueError, IndexError):
        return DEFAULT_HEIST_MESSAGES[key].format(**values)[:500]


def save_config(settings: dict[str, Any]) -> None:
    temporary = CONFIG_PATH.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(settings, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, CONFIG_PATH)


def render_event_message(key: str, **values: Any) -> str:
    template = config().get("eventMessages", {}).get(key, DEFAULT_EVENT_MESSAGES[key])
    try:
        return str(template).format(**values)[:500]
    except (KeyError, ValueError, IndexError):
        return DEFAULT_EVENT_MESSAGES[key].format(**values)[:500]


def english_month_word(value: int) -> str:
    return "month" if value == 1 else "months"


def points_word(value: int) -> str:
    names = points_naming()
    if value % 100 != 11 and value % 10 == 1:
        return names["one"]
    if value % 100 not in {12, 13, 14} and value % 10 in {2, 3, 4}:
        return names["few"]
    return names["many"]


def points_naming(settings: dict[str, Any] | None = None) -> dict[str, str]:
    source = settings if settings is not None else config()
    saved = source.get("pointsNaming", {}) if isinstance(source, dict) else {}
    if not isinstance(saved, dict):
        saved = {}
    result = dict(DEFAULT_POINTS_NAMING)
    for key in result:
        value = str(saved.get(key, result[key])).strip()
        if value and len(value) <= 40:
            result[key] = value
    return result


def replace_points_terms(value: str) -> str:
    names = points_naming()
    replacements = {"points": names["many"], "point": names["one"]}
    pattern = re.compile(r"points|point", re.IGNORECASE)

    def replace(match: re.Match[str]) -> str:
        original = match.group(0)
        replacement = replacements[original.lower()]
        return replacement[:1].upper() + replacement[1:] if original[:1].isupper() else replacement

    return pattern.sub(replace, value)


@app.middleware("http")
async def apply_configured_points_name(request: Request, call_next: Any) -> Response:
    response = await call_next(request)
    content_type = response.headers.get("content-type", "").lower()
    if not any(kind in content_type for kind in ("text/html", "application/json", "text/plain")):
        return response
    try:
        body = b"".join([chunk async for chunk in response.body_iterator])
        text = body.decode("utf-8")
    except (AttributeError, UnicodeDecodeError):
        return response
    renamed = replace_points_terms(text)
    output = body if renamed == text else renamed.encode("utf-8")
    result = Response(content=output, status_code=response.status_code, background=response.background)
    result.raw_headers = [
        (key, val) for key, val in response.raw_headers
        if key.lower() not in {b"content-length", b"content-encoding", b"transfer-encoding"}
    ]
    result.raw_headers.append((b"content-length", str(len(output)).encode("ascii")))
    return result


def format_watchtime(minutes: int) -> str:
    days, remainder = divmod(max(0, int(minutes)), 1440)
    hours, mins = divmod(remainder, 60)
    parts = []
    if days:
        parts.append(f"{days} {'day' if days == 1 else 'days'}")
    if hours:
        parts.append(f"{hours} {'hour' if hours == 1 else 'hours'}")
    if mins or not parts:
        parts.append(f"{mins} {'minute' if mins == 1 else 'minutes'}")
    if len(parts) > 1:
        return ", ".join(parts[:-1]) + " and " + parts[-1]
    return parts[0]


DEFAULT_RANKS = [
    {"rank": 1, "name": "Legend", "description": "The highest community rank.", "threshold": 10000},
    {"rank": 2, "name": "Champion", "description": "A leading member of the community.", "threshold": 5000},
    {"rank": 3, "name": "Veteran", "description": "A long-time community member.", "threshold": 2500},
    {"rank": 4, "name": "Expert", "description": "An experienced community member.", "threshold": 1200},
    {"rank": 5, "name": "Regular", "description": "A familiar face in chat.", "threshold": 600},
    {"rank": 6, "name": "Contributor", "description": "An active community contributor.", "threshold": 300},
    {"rank": 7, "name": "Member", "description": "A valued community member.", "threshold": 150},
    {"rank": 8, "name": "Participant", "description": "A member taking part in the community.", "threshold": 50},
    {"rank": 9, "name": "Newcomer", "description": "A new community member.", "threshold": 10},
    {"rank": 10, "name": "Visitor", "description": "The entry-level community rank.", "threshold": 0},
]


def configured_ranks() -> list[dict[str, Any]]:
    raw = config().get("ranks", DEFAULT_RANKS)
    if not isinstance(raw, list) or len(raw) != 10:
        return DEFAULT_RANKS
    try:
        return sorted(({"rank": int(item["rank"]), "name": str(item["name"]), "description": str(item.get("description", "")), "threshold": int(item["threshold"])} for item in raw), key=lambda item: item["rank"])
    except (KeyError, TypeError, ValueError):
        return DEFAULT_RANKS


def viewer_rank(points: int) -> dict[str, Any]:
    ranks = configured_ranks()
    for rank in ranks:
        if points >= rank["threshold"]:
            return rank
    return ranks[-1]


def viewer_watchtime_minutes(user_id: str, username: str) -> int:
    with connect() as db:
        row = db.execute("SELECT watchtime_minutes FROM viewers WHERE user_id=?", (user_id,)).fetchone()
        if row:
            return int(row["watchtime_minutes"])
        imported = db.execute(
            "SELECT imported_minutes FROM botrix_watchtime_imports WHERE username_key=? AND (applied_to_user_id IS NULL OR applied_to_user_id LIKE 'botrix:%')",
            (username.casefold(),),
        ).fetchone()
        return int(imported["imported_minutes"]) if imported else 0


def merge_botrix_placeholder(db: sqlite3.Connection, user_id: str, username: str) -> None:
    placeholder = db.execute(
        "SELECT * FROM viewers WHERE username=? COLLATE NOCASE AND user_id LIKE 'botrix:%' LIMIT 1",
        (username,),
    ).fetchone()
    if not placeholder or str(placeholder["user_id"]) == user_id:
        return
    existing = db.execute("SELECT user_id FROM viewers WHERE user_id=?", (user_id,)).fetchone()
    if existing:
        db.execute(
            "UPDATE viewers SET username=?, points=points+?, messages=messages+?, follows=follows+?, subscriptions=subscriptions+?, gifted_subscriptions=gifted_subscriptions+?, kicks=kicks+?, watchtime_minutes=watchtime_minutes+? WHERE user_id=?",
            (username, placeholder["points"], placeholder["messages"], placeholder["follows"], placeholder["subscriptions"], placeholder["gifted_subscriptions"], placeholder["kicks"], placeholder["watchtime_minutes"], user_id),
        )
    else:
        db.execute(
            "INSERT INTO viewers(user_id, username, kick_id, points, messages, follows, subscriptions, gifted_subscriptions, kicks, watchtime_minutes) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (user_id, username, placeholder["kick_id"], placeholder["points"], placeholder["messages"], placeholder["follows"], placeholder["subscriptions"], placeholder["gifted_subscriptions"], placeholder["kicks"], placeholder["watchtime_minutes"]),
        )
    old_id = str(placeholder["user_id"])
    db.execute("DELETE FROM watchtime_presence WHERE user_id=?", (old_id,))
    db.execute("DELETE FROM viewers WHERE user_id=?", (old_id,))
    db.execute("UPDATE botrix_watchtime_imports SET applied_to_user_id=? WHERE username_key=?", (user_id, username.casefold()))
    db.execute("UPDATE pizza_points_imports SET applied_to_user_id=? WHERE username_key=?", (user_id, username.casefold()))


def duration_label(seconds: int) -> str:
    seconds = max(0, int(seconds))
    if seconds % 3600 == 0 and seconds >= 3600:
        hours = seconds // 3600
        noun = "hour" if hours == 1 else "hours"
        return f"{hours} {noun}"
    if seconds % 60 == 0 and seconds >= 60:
        minutes = seconds // 60
        noun = "minute" if minutes == 1 else "minutes"
        return f"{minutes} {noun}"
    return f"{seconds} seconds"


def gifted_subscription_label(value: int) -> str:
    if value == 1:
        return "1 gifted subscription"
    return f"{value} gifted subscriptions"


def is_admin_kick_user(user_id: str) -> bool:
    return bool(user_id) and (user_id == BROADCASTER_ID or user_id in ADMIN_KICK_USER_IDS)


def is_owner_session(viewer: dict[str, str]) -> bool:
    return is_streamer_account(viewer["id"], viewer["username"])


def is_bot_connect_session(viewer: dict[str, str]) -> bool:
    bot_user_id = os.getenv("KICK_BOT_USER_ID", "").strip()
    return bool(bot_user_id) and viewer.get("id") == bot_user_id


def admin_permissions(user_id: str, username: str = "") -> dict[str, str]:
    if is_streamer_account(user_id, username):
        return {**FULL_ADMIN_PERMISSIONS, "kick": "owner"}
    with connect() as db:
        row = db.execute("SELECT permissions_json FROM admin_access WHERE kick_user_id=?", (user_id,)).fetchone()
    if not row:
        return {}
    try:
        stored = json.loads(str(row["permissions_json"]))
    except (TypeError, json.JSONDecodeError):
        stored = {}
    return {section: stored.get(section, "none") if stored.get(section) in {"none", "view", "edit"} else "none" for section in ADMIN_PERMISSION_SECTIONS}


def admin_session(request: Request, section: str | None = None, edit: bool = False, owner_only: bool = False) -> str:
    if not ADMIN_SESSION_SECRET:
        raise HTTPException(503, "Admin access is not configured")
    viewer = viewer_session(request)
    if not viewer:
        raise HTTPException(401, "Kick login required")
    owner = is_owner_session(viewer)
    if owner_only and not owner:
        raise HTTPException(403, "Only the channel owner can access this section")
    permissions = admin_permissions(viewer["id"], viewer["username"])
    if not owner and not any(value in {"view", "edit"} for value in permissions.values()):
        raise HTTPException(403, "This Kick account has no admin permissions")
    if section:
        if section not in ADMIN_PERMISSION_SECTIONS:
            raise HTTPException(404, "Unknown admin section")
        permission = "edit" if owner else permissions.get(section, "none")
        if permission not in {"view", "edit"} or (edit and permission != "edit"):
            raise HTTPException(403, "Insufficient permission for this admin section")
    return viewer_csrf_token(viewer)


def admin_can_edit(request: Request, section: str) -> bool:
    viewer = viewer_session(request)
    return bool(viewer and (is_owner_session(viewer) or admin_permissions(viewer["id"], viewer["username"]).get(section) == "edit"))


def viewer_session(request: Request) -> dict[str, str] | None:
    token = request.cookies.get("kickbot_viewer", "")
    try:
        payload, signature = token.rsplit(".", 1)
        expected = hmac.new(ADMIN_SESSION_SECRET.encode(), f"viewer:{payload}".encode(), hashlib.sha256).hexdigest()
        if not ADMIN_SESSION_SECRET or not hmac.compare_digest(signature, expected):
            return None
        data = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        if int(data.get("exp", 0)) < int(time.time()) or not str(data.get("id", "")) or not str(data.get("username", "")):
            return None
        return {"id": str(data["id"]), "username": str(data["username"])}
    except (ValueError, TypeError, json.JSONDecodeError, UnicodeDecodeError):
        return None


def make_viewer_session(user_id: str, username: str) -> str:
    data = {"id": user_id, "username": username, "exp": int(time.time()) + 30 * 86400}
    payload = base64.urlsafe_b64encode(json.dumps(data, separators=(",", ":")).encode()).decode().rstrip("=")
    signature = hmac.new(ADMIN_SESSION_SECRET.encode(), f"viewer:{payload}".encode(), hashlib.sha256).hexdigest()
    return f"{payload}.{signature}"


def require_csrf(request: Request, csrf: str) -> None:
    if not hmac.compare_digest(request.headers.get("x-csrf-token", ""), csrf):
        raise HTTPException(403, "Invalid CSRF token")


def viewer_csrf_token(viewer: dict[str, str]) -> str:
    if not ADMIN_SESSION_SECRET:
        raise HTTPException(503, "Viewer sessions are not configured")
    return hmac.new(ADMIN_SESSION_SECRET.encode(), f"admin-kick-csrf:{viewer['id']}".encode(), hashlib.sha256).hexdigest()


class ClosingSQLiteConnection(sqlite3.Connection):
    def __exit__(self, exc_type, exc_value, traceback):
        try:
            return super().__exit__(exc_type, exc_value, traceback)
        finally:
            self.close()


def connect() -> sqlite3.Connection:
    db = sqlite3.connect(DB_PATH, timeout=10, factory=ClosingSQLiteConnection)
    db.row_factory = sqlite3.Row
    return db


def init_db() -> None:
    with DB_LOCK, connect() as db:
        db.executescript(
            """
            CREATE TABLE IF NOT EXISTS viewers (
                user_id TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                kick_id TEXT,
                points INTEGER NOT NULL DEFAULT 0,
                messages INTEGER NOT NULL DEFAULT 0,
                follows INTEGER NOT NULL DEFAULT 0,
                subscriptions INTEGER NOT NULL DEFAULT 0,
                gifted_subscriptions INTEGER NOT NULL DEFAULT 0,
                kicks INTEGER NOT NULL DEFAULT 0,
                last_message_at TEXT,
                watchtime_minutes INTEGER NOT NULL DEFAULT 0,
                email TEXT,
                discord_name TEXT
            );
            CREATE TABLE IF NOT EXISTS processed_events (
                message_id TEXT PRIMARY KEY,
                event_type TEXT NOT NULL,
                processed_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS follow_awards (
                user_id TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                awarded_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS kick_reward_redemptions (
                redemption_id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                username TEXT NOT NULL,
                reward_title TEXT NOT NULL,
                kick_cost INTEGER NOT NULL,
                pizza_points INTEGER NOT NULL,
                processed_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS stream_session_state (
                id INTEGER PRIMARY KEY CHECK(id=1),
                session_started_at REAL,
                kick_started_at REAL,
                offline_since REAL,
                is_live INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS heist_rounds (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                started_at REAL NOT NULL,
                stream_started_at REAL NOT NULL,
                closes_at REAL NOT NULL,
                prize_points INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'open',
                success INTEGER,
                all_subscribers INTEGER NOT NULL DEFAULT 0,
                ended_at REAL
            );
            CREATE TABLE IF NOT EXISTS heist_participants (
                round_id INTEGER NOT NULL,
                user_id TEXT NOT NULL,
                username TEXT NOT NULL,
                is_subscriber INTEGER NOT NULL DEFAULT 0,
                joined_at REAL NOT NULL,
                PRIMARY KEY(round_id, user_id)
            );
            CREATE INDEX IF NOT EXISTS heist_rounds_status_idx ON heist_rounds(status, closes_at);
            CREATE TABLE IF NOT EXISTS timer_state (
                timer_id TEXT PRIMARY KEY,
                messages_since_last INTEGER NOT NULL DEFAULT 0,
                last_sent_at TEXT
            );
            CREATE TABLE IF NOT EXISTS timer_global_state (
                id INTEGER PRIMARY KEY CHECK(id = 1),
                last_sent_at TEXT,
                last_timer_id TEXT
            );
            CREATE TABLE IF NOT EXISTS own_messages (
                message_id TEXT PRIMARY KEY,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS command_cooldowns (
                command TEXT NOT NULL,
                user_id TEXT NOT NULL,
                last_used_at REAL NOT NULL,
                PRIMARY KEY(command, user_id)
            );
            CREATE TABLE IF NOT EXISTS duel_challenges (
                id TEXT PRIMARY KEY,
                challenger_id TEXT NOT NULL,
                challenger_username TEXT NOT NULL,
                target_id TEXT NOT NULL,
                target_username TEXT NOT NULL,
                stake INTEGER NOT NULL,
                created_at REAL NOT NULL,
                expires_at REAL NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                winner_id TEXT,
                accepted_at REAL
            );
            CREATE TABLE IF NOT EXISTS duel_participant_cooldowns (
                user_id TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                last_duel_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS minigame_cooldowns (
                game_key TEXT NOT NULL,
                user_id TEXT NOT NULL,
                cooldown_until REAL NOT NULL,
                PRIMARY KEY(game_key, user_id)
            );
            CREATE TABLE IF NOT EXISTS roulette_rounds (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                started_by_id TEXT NOT NULL,
                started_by_username TEXT NOT NULL,
                started_at REAL NOT NULL,
                closes_at REAL NOT NULL,
                status TEXT NOT NULL DEFAULT 'open',
                outcome_number INTEGER,
                outcome_color TEXT,
                total_pool INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS roulette_bets (
                round_id INTEGER NOT NULL,
                user_id TEXT NOT NULL,
                username TEXT NOT NULL,
                stake INTEGER NOT NULL,
                bet_type TEXT NOT NULL,
                bet_value TEXT NOT NULL,
                created_at REAL NOT NULL,
                PRIMARY KEY(round_id, user_id)
            );
            CREATE TABLE IF NOT EXISTS vote_rounds (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                overlay_token TEXT NOT NULL UNIQUE,
                question TEXT NOT NULL,
                option_one TEXT NOT NULL,
                option_two TEXT NOT NULL,
                created_by_id TEXT NOT NULL,
                created_by_username TEXT NOT NULL,
                started_at REAL NOT NULL,
                closes_at REAL NOT NULL,
                status TEXT NOT NULL DEFAULT 'open',
                minimum_voters INTEGER NOT NULL DEFAULT 1,
                winner_option TEXT,
                ended_at REAL
            );
            CREATE TABLE IF NOT EXISTS vote_entries (
                round_id INTEGER NOT NULL,
                user_id TEXT NOT NULL,
                username TEXT NOT NULL,
                option_key TEXT NOT NULL CHECK(option_key IN ('1','2')),
                stake INTEGER NOT NULL CHECK(stake > 0),
                created_at REAL NOT NULL,
                PRIMARY KEY(round_id, user_id)
            );
            CREATE TABLE IF NOT EXISTS botrix_donation_events (
                event_id TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                amount_czk TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS watchtime_presence (
                user_id TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                bucket_start INTEGER NOT NULL,
                is_subscriber INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS watchtime_presence_windows (
                user_id TEXT NOT NULL,
                username TEXT NOT NULL,
                bucket_start INTEGER NOT NULL,
                is_subscriber INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(user_id, bucket_start)
            );
            CREATE TABLE IF NOT EXISTS watchtime_awards (
                user_id TEXT NOT NULL,
                bucket_start INTEGER NOT NULL,
                points INTEGER NOT NULL,
                PRIMARY KEY(user_id, bucket_start)
            );
            CREATE TABLE IF NOT EXISTS botrix_watchtime_imports (
                username_key TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                imported_minutes INTEGER NOT NULL,
                applied_to_user_id TEXT,
                imported_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS pizza_points_imports (
                username_key TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                imported_points INTEGER NOT NULL,
                applied_to_user_id TEXT,
                imported_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS addbod_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                command TEXT NOT NULL,
                actor_id TEXT NOT NULL,
                actor_username TEXT NOT NULL,
                target_id TEXT,
                target_username TEXT,
                points INTEGER,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS points_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                actor TEXT NOT NULL,
                user_id TEXT NOT NULL,
                username TEXT NOT NULL,
                operation TEXT NOT NULL,
                old_points INTEGER NOT NULL,
                new_points INTEGER NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS point_reward_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT NOT NULL,
                source TEXT NOT NULL,
                points INTEGER NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS reward_code_rounds (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                code TEXT NOT NULL UNIQUE,
                reward_points INTEGER NOT NULL CHECK(reward_points BETWEEN 5 AND 10),
                created_at REAL NOT NULL,
                expires_at REAL NOT NULL,
                status TEXT NOT NULL DEFAULT 'open',
                winner_user_id TEXT,
                winner_username TEXT,
                claimed_at REAL
            );
            CREATE TABLE IF NOT EXISTS reward_code_attempts (
                round_id INTEGER NOT NULL,
                user_id TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_attempt_at REAL NOT NULL,
                PRIMARY KEY(round_id, user_id)
            );
            CREATE TABLE IF NOT EXISTS settings_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                actor_id TEXT NOT NULL,
                actor_username TEXT NOT NULL,
                section TEXT NOT NULL,
                field TEXT NOT NULL,
                old_value TEXT,
                new_value TEXT,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS linked_kick_accounts (
                kick_user_id TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                linked_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS admin_access (
                kick_user_id TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                permissions_json TEXT NOT NULL,
                updated_by TEXT,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS shop_products (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                description TEXT NOT NULL DEFAULT '',
                price_points INTEGER NOT NULL CHECK(price_points > 0),
                stock INTEGER NOT NULL DEFAULT 0 CHECK(stock >= 0),
                image_filename TEXT,
                enabled INTEGER NOT NULL DEFAULT 1,
                created_by_id TEXT NOT NULL,
                created_by_username TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS shop_orders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id TEXT NOT NULL,
                username TEXT NOT NULL,
                product_id INTEGER,
                product_name TEXT NOT NULL,
                price_points INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','sent','cancelled')),
                created_at TEXT NOT NULL,
                fulfilled_by_id TEXT,
                fulfilled_by_username TEXT,
                fulfilled_at TEXT,
                FOREIGN KEY(product_id) REFERENCES shop_products(id) ON DELETE SET NULL
            );
            """
        )
        global_timer_columns = {row["name"] for row in db.execute("PRAGMA table_info(timer_global_state)").fetchall()}
        if "last_timer_id" not in global_timer_columns:
            db.execute("ALTER TABLE timer_global_state ADD COLUMN last_timer_id TEXT")
        db.execute("INSERT OR IGNORE INTO timer_global_state(id, last_sent_at, last_timer_id) VALUES(1, NULL, NULL)")
        db.execute("INSERT OR IGNORE INTO stream_session_state(id, is_live) VALUES(1, 0)")
        columns = {row["name"] for row in db.execute("PRAGMA table_info(viewers)").fetchall()}
        if "watchtime_minutes" not in columns:
            db.execute("ALTER TABLE viewers ADD COLUMN watchtime_minutes INTEGER NOT NULL DEFAULT 0")
        if "kick_id" not in columns:
            db.execute("ALTER TABLE viewers ADD COLUMN kick_id TEXT")
        if "email" not in columns:
            db.execute("ALTER TABLE viewers ADD COLUMN email TEXT")
        if "discord_name" not in columns:
            db.execute("ALTER TABLE viewers ADD COLUMN discord_name TEXT")
        vote_columns = {row["name"] for row in db.execute("PRAGMA table_info(vote_rounds)").fetchall()}
        if "minimum_voters" not in vote_columns:
            db.execute("ALTER TABLE vote_rounds ADD COLUMN minimum_voters INTEGER NOT NULL DEFAULT 1")
        now = datetime.now(timezone.utc).isoformat()
        db.execute(
            "INSERT OR IGNORE INTO follow_awards(user_id, username, awarded_at) "
            "SELECT user_id, username, ? FROM viewers WHERE follows > 0",
            (now,),
        )
        full_permissions = json.dumps(FULL_ADMIN_PERMISSIONS, ensure_ascii=False)
        for admin_id in ADMIN_KICK_USER_IDS:
            if admin_id and admin_id != BROADCASTER_ID:
                seed_name = f"Administrator {admin_id}"
                db.execute(
                    "INSERT OR IGNORE INTO admin_access(kick_user_id, username, permissions_json, updated_by, updated_at) VALUES(?, ?, ?, ?, ?)",
                    (admin_id, seed_name, full_permissions, "system", now),
                )
        bot_user_id = os.getenv("KICK_BOT_USER_ID", "").strip()
        if bot_user_id:
            db.execute(
                "INSERT OR IGNORE INTO viewers(user_id, username) VALUES(?, ?)",
                (bot_user_id, os.getenv("KICK_BOT_USERNAME", "kickbot").strip() or "kickbot"),
            )
@app.on_event("startup")
async def startup() -> None:
    init_db()
    sync_timer_state()
    app.state.timer_task = asyncio.create_task(timer_scheduler())
    app.state.live_task = asyncio.create_task(live_status_monitor())


@app.on_event("shutdown")
async def shutdown() -> None:
    for name in ("timer_task", "live_task"):
        task = getattr(app.state, name, None)
        if task:
            task.cancel()


def get_public_key() -> Any:
    global PUBLIC_KEY
    with PUBLIC_KEY_LOCK:
        if PUBLIC_KEY is None:
            request = urllib.request.Request(
                "https://api.kick.com/public/v1/public-key",
                headers={"User-Agent": "Kickbot/0.1 (+https://example.com)"},
            )
            with urllib.request.urlopen(request, timeout=10) as response:
                raw_key = response.read()
            try:
                key_response = json.loads(raw_key)
            except (json.JSONDecodeError, UnicodeDecodeError):
                key_response = None
            key_data = key_response.get("data") if isinstance(key_response, dict) else None
            public_key = key_data.get("public_key") if isinstance(key_data, dict) else None
            pem = public_key.encode("utf-8") if isinstance(public_key, str) else raw_key
            PUBLIC_KEY = serialization.load_pem_public_key(pem)
        return PUBLIC_KEY


def verify_webhook(message_id: str | None, timestamp: str | None, signature: str | None, body: bytes) -> bool:
    if not message_id or not timestamp or not signature:
        return False
    signed = message_id.encode() + b"." + timestamp.encode() + b"." + body
    try:
        get_public_key().verify(
            base64.b64decode(signature, validate=True),
            signed,
            padding.PKCS1v15(),
            hashes.SHA256(),
        )
        return True
    except Exception:
        return False


def user_info(payload: dict[str, Any], preferred: str = "sender") -> tuple[str, str] | None:
    person = payload.get(preferred)
    if isinstance(person, dict):
        user_id = person.get("user_id")
        username = person.get("username")
        if user_id is not None and username:
            return str(user_id), str(username)
    return None


def is_bot_account(user_id: str, username: str) -> bool:
    return (
        (bool(os.getenv("KICK_BOT_USER_ID", "").strip()) and user_id == os.getenv("KICK_BOT_USER_ID", "").strip())
        or (bool(KICK_BOT_USERNAME) and username.casefold().lstrip("@") == KICK_BOT_USERNAME)
    )


def is_streamer_account(user_id: str, username: str) -> bool:
    return (
        (bool(BROADCASTER_ID) and user_id == BROADCASTER_ID)
        or (bool(KICK_STREAMER_USERNAME) and username.casefold().lstrip("@") == KICK_STREAMER_USERNAME)
    )


def ignored_for_points(user_id: str, username: str) -> bool:
    if is_bot_account(user_id, username) or is_streamer_account(user_id, username):
        return False
    return user_id in IGNORED_POINT_USER_IDS or username.casefold().lstrip("@") in IGNORED_POINT_USERNAMES


def ignored_viewer_clause() -> tuple[str, tuple[str, ...]]:
    ids = tuple(sorted(IGNORED_POINT_USER_IDS))
    names = tuple(sorted(IGNORED_POINT_USERNAMES))
    clause = (
        f"user_id NOT IN ({','.join('?' for _ in ids)}) "
        f"AND lower(username) NOT IN ({','.join('?' for _ in names)})"
    )
    return clause, ids + names


def add_points(
    db: sqlite3.Connection,
    user_id: str,
    username: str,
    delta: int,
    column: str | None = None,
    stat_delta: int = 1,
    reward_source: str | None = None,
) -> None:
    if ignored_for_points(user_id, username) and not (user_id == BOTRIX_VIEWER_ID and reward_source == "Donation"):
        return
    linked = db.execute("SELECT kick_user_id FROM linked_kick_accounts WHERE kick_user_id=?", (user_id,)).fetchone()
    kick_id = str(linked["kick_user_id"]) if linked else None
    db.execute(
        "INSERT INTO viewers(user_id, username, kick_id) VALUES(?, ?, ?) "
        "ON CONFLICT(user_id) DO UPDATE SET username=excluded.username, kick_id=COALESCE(excluded.kick_id, viewers.kick_id)",
        (user_id, username, kick_id),
    )
    if column not in {"follows", "subscriptions", "gifted_subscriptions", "kicks"}:
        column = None
    if column:
        db.execute(
            f"UPDATE viewers SET points=points+?, {column}={column}+? WHERE user_id=?",
            (delta, stat_delta, user_id),
        )
    else:
        db.execute("UPDATE viewers SET points=points+? WHERE user_id=?", (delta, user_id))
    if reward_source and delta > 0:
        db.execute(
            "INSERT INTO point_reward_audit(username, source, points, created_at) VALUES(?, ?, ?, ?)",
            (username, reward_source, int(delta), datetime.now(timezone.utc).isoformat()),
        )


def save_token_data(data: dict[str, Any]) -> None:
    temporary = TOKEN_PATH.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, TOKEN_PATH)


def oauth_token_request(form: dict[str, str]) -> dict[str, Any]:
    request = urllib.request.Request(
        "https://id.kick.com/oauth/token",
        data=urlencode(form).encode("utf-8"),
        headers={
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept": "application/json",
            "User-Agent": "Kickbot/0.1 (+https://example.com)",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return json.loads(response.read() or b"{}")
    except HTTPError as exc:
        # Surface only OAuth's error code/description, never request data or tokens.
        try:
            body = json.loads(exc.read() or b"{}")
        except (json.JSONDecodeError, UnicodeDecodeError):
            body = {}
        if not isinstance(body, dict):
            body = {}
        error = str(body.get("error", ""))[:80]
        description = str(body.get("error_description", ""))[:240]
        detail = f"Kick OAuth rejected the token (HTTP {exc.code})"
        if error:
            detail += f": {error}"
        if description:
            detail += f" — {description}"
        raise RuntimeError(detail) from None


def app_access_token() -> str:
    if not KICK_CLIENT_ID or not KICK_CLIENT_SECRET:
        raise RuntimeError("Kick Developer credentials are not configured")
    data = oauth_token_request({
        "grant_type": "client_credentials",
        "client_id": KICK_CLIENT_ID,
        "client_secret": KICK_CLIENT_SECRET,
    })
    token = str(data.get("access_token", ""))
    if not token:
        raise RuntimeError("Kick did not return an app access token")
    return token


def access_token() -> str:
    global KICK_TOKEN, KICK_REFRESH_TOKEN, KICK_TOKEN_EXPIRES_AT, TOKEN_DATA
    with TOKEN_LOCK:
        if KICK_TOKEN and (not KICK_TOKEN_EXPIRES_AT or KICK_TOKEN_EXPIRES_AT > int(time.time()) + 60):
            return KICK_TOKEN
        if not KICK_REFRESH_TOKEN or not KICK_CLIENT_ID or not KICK_CLIENT_SECRET:
            return KICK_TOKEN
        data = oauth_token_request({
            "grant_type": "refresh_token",
            "client_id": KICK_CLIENT_ID,
            "client_secret": KICK_CLIENT_SECRET,
            "refresh_token": KICK_REFRESH_TOKEN,
        })
        KICK_TOKEN = str(data.get("access_token", ""))
        KICK_REFRESH_TOKEN = str(data.get("refresh_token", KICK_REFRESH_TOKEN))
        KICK_TOKEN_EXPIRES_AT = int(time.time()) + int(data.get("expires_in", 0) or 0)
        TOKEN_DATA.update({
            "access_token": KICK_TOKEN,
            "refresh_token": KICK_REFRESH_TOKEN,
            "expires_at": KICK_TOKEN_EXPIRES_AT,
        })
        save_token_data(TOKEN_DATA)
        return KICK_TOKEN


def kick_api_request(
    path: str,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    bearer_token_override: str | None = None,
) -> dict[str, Any]:
    token = bearer_token_override or access_token()
    if not token:
        raise RuntimeError("Kick account is not connected")
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    request = urllib.request.Request(
        f"https://api.kick.com/public/v1/{path.lstrip('/')}",
        data=body,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "User-Agent": "Kickbot/0.1 (+https://example.com)",
            **({"Content-Type": "application/json"} if body is not None else {}),
        },
        method=method,
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        content = response.read()
    return json.loads(content) if content else {}


def send_chat(message: str) -> bool:
    token = access_token()
    if not token:
        print(f"[dry chat, configure KICK_ACCESS_TOKEN] {message}")
        return False
    payload: dict[str, Any] = {"type": CHAT_TYPE, "content": message[:500]}
    if CHAT_TYPE == "user":
        broadcaster_id = resolve_broadcaster_id()
        if not broadcaster_id:
            raise RuntimeError("Cannot resolve target Kick channel; set KICK_BROADCASTER_USER_ID or authorize channel:read")
        payload["broadcaster_user_id"] = int(broadcaster_id)
    request = urllib.request.Request(
        "https://api.kick.com/public/v1/chat",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "Kickbot/0.1 (+https://example.com)",
        },
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        result = json.loads(response.read() or b"{}")
    message_id = result.get("data", {}).get("message_id") if isinstance(result.get("data"), dict) else result.get("message_id")
    if message_id:
        with DB_LOCK, connect() as db:
            db.execute("INSERT OR IGNORE INTO own_messages(message_id, created_at) VALUES(?, ?)", (str(message_id), datetime.now(timezone.utc).isoformat()))
    return True


def resolve_broadcaster_id() -> str | None:
    global BROADCASTER_ID
    if BROADCASTER_ID:
        return BROADCASTER_ID
    token = access_token()
    if not token or not KICK_CHANNEL_SLUG:
        return None
    query = urlencode({"slug": KICK_CHANNEL_SLUG})
    data = kick_api_request(f"channels?{query}")
    channels = data.get("data", []) if isinstance(data, dict) else []
    channel = channels[0] if isinstance(channels, list) and channels else channels
    if isinstance(channel, dict):
        found = channel.get("broadcaster_user_id") or channel.get("user_id")
        if found is not None:
            BROADCASTER_ID = str(found)
            return BROADCASTER_ID
    return None


def is_stream_live() -> bool:
    return STREAM_STATUS_KNOWN and STREAM_IS_LIVE and time.time() - STREAM_LAST_CHECK <= 90


def stream_status_snapshot() -> dict[str, Any]:
    fresh = STREAM_STATUS_KNOWN and time.time() - STREAM_LAST_CHECK <= 90
    return {
        "status": ("live" if STREAM_IS_LIVE else "offline") if fresh else "unknown",
        "channelUrl": f"https://kick.com/{KICK_CHANNEL_SLUG}",
    }


def minigame_available_to_user(user_id: str, username: str) -> bool:
    return is_stream_live() or is_streamer_account(user_id, username) or is_bot_account(user_id, username)


def discord_webhook_is_valid(value: str) -> bool:
    try:
        parsed = urlsplit(value.strip())
        return (
            parsed.scheme == "https"
            and parsed.hostname in {"discord.com", "discordapp.com"}
            and parsed.port in {None, 443}
            and re.fullmatch(r"/api/webhooks/[0-9]+/[A-Za-z0-9._-]+/?", parsed.path) is not None
            and not parsed.query
            and not parsed.fragment
            and len(value) <= 500
        )
    except ValueError:
        return False


def send_discord_webhook(content: str, webhook_url: str, display_name: str = "", avatar_url: str = "") -> bool:
    if not discord_webhook_is_valid(webhook_url):
        print("Discord notification skipped: webhook URL is not configured correctly.")
        return False
    payload_data: dict[str, Any] = {"content": content[:2000], "allowed_mentions": {"parse": []}}
    if display_name.strip():
        payload_data["username"] = display_name.strip()[:80]
    if avatar_url.strip():
        payload_data["avatar_url"] = avatar_url.strip()
    payload = json.dumps(payload_data).encode("utf-8")
    request = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json", "User-Agent": "Kickbot/1.0"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=8) as response:
            if 200 <= response.status < 300:
                return True
            print(f"Discord notification failed with HTTP {response.status}.")
    except Exception as exc:
        print(f"Discord notification failed ({type(exc).__name__}).")
    return False


def send_discord_stream_start() -> bool:
    settings = config().get("discord", {})
    if not isinstance(settings, dict) or not settings.get("enabled"):
        return False
    webhook_url = str(settings.get("webhookUrl", "")).strip()
    display_name = str(settings.get("displayName", "Kickbot"))
    avatar_url = str(settings.get("avatarUrl", ""))
    template = str(settings.get("startMessage", "{channel} is live! {stream_url}"))
    try:
        channel_name = KICK_STREAMER_USERNAME or KICK_CHANNEL_SLUG or "your channel"
        content = template.format(channel=channel_name, stream_url=f"https://kick.com/{KICK_CHANNEL_SLUG}")
    except (KeyError, ValueError, IndexError):
        content = f"{channel_name} is live! https://kick.com/{KICK_CHANNEL_SLUG}"
    return send_discord_webhook(content, webhook_url, display_name, avatar_url)


def set_stream_status(is_live: bool, stream_started_at: float | None = None) -> None:
    global STREAM_IS_LIVE, STREAM_LIVE_SINCE, STREAM_SESSION_SINCE, STREAM_LAST_CHECK
    now = time.time()
    previous = STREAM_IS_LIVE
    previously_known = STREAM_STATUS_KNOWN
    valid_kick_start = stream_started_at if stream_started_at and 946684800 < stream_started_at <= now else None
    STREAM_IS_LIVE = is_live
    STREAM_LAST_CHECK = now
    if is_live:
        with DB_LOCK, connect() as db:
            state = db.execute("SELECT session_started_at, kick_started_at, offline_since, is_live FROM stream_session_state WHERE id=1").fetchone()
            session_start = float(state["session_started_at"]) if state and state["session_started_at"] else None
            offline_since = float(state["offline_since"]) if state and state["offline_since"] else None
            preserve_session = False
            if session_start and offline_since:
                preserve_session = 0 <= now - offline_since <= STREAM_RECONNECT_GRACE_SECONDS
            elif session_start and state and int(state["is_live"]):
                old_kick_start = float(state["kick_started_at"]) if state["kick_started_at"] else None
                preserve_session = not valid_kick_start or not old_kick_start or abs(valid_kick_start - old_kick_start) <= 5
            if preserve_session and session_start:
                STREAM_SESSION_SINCE = session_start
            else:
                STREAM_SESSION_SINCE = valid_kick_start or now
            STREAM_LIVE_SINCE = now if not previous or not preserve_session else STREAM_LIVE_SINCE
            db.execute(
                "UPDATE stream_session_state SET session_started_at=?, kick_started_at=?, offline_since=NULL, is_live=1 WHERE id=1",
                (STREAM_SESSION_SINCE, valid_kick_start or (state["kick_started_at"] if state and state["kick_started_at"] else None)),
            )
    else:
        STREAM_LIVE_SINCE = None
        with DB_LOCK, connect() as db:
            db.execute(
                "UPDATE stream_session_state SET is_live=0, offline_since=COALESCE(offline_since, ?) WHERE id=1",
                (now,),
            )
            state = db.execute("SELECT session_started_at, offline_since FROM stream_session_state WHERE id=1").fetchone()
            offline_since = float(state["offline_since"]) if state and state["offline_since"] else now
            if now - offline_since >= STREAM_RECONNECT_GRACE_SECONDS:
                db.execute("UPDATE stream_session_state SET session_started_at=NULL, kick_started_at=NULL WHERE id=1")
                STREAM_SESSION_SINCE = None
            else:
                STREAM_SESSION_SINCE = float(state["session_started_at"]) if state and state["session_started_at"] else None
            db.execute("DELETE FROM watchtime_presence")
    if previous != is_live:
        print("Kick stream status: " + ("online" if is_live else "offline"))
    if is_live and not previous and previously_known:
        Thread(target=send_discord_stream_start, daemon=True, name="discord-stream-start").start()


def refresh_stream_status() -> None:
    global STREAM_STATUS_KNOWN
    previously_known = STREAM_STATUS_KNOWN
    channel_id = resolve_broadcaster_id()
    if not channel_id:
        set_stream_status(False)
        STREAM_STATUS_KNOWN = False
        return
    query = urlencode({"broadcaster_user_id": channel_id})
    data = kick_api_request(f"channels?{query}")
    rows = data.get("data", []) if isinstance(data, dict) else []
    channel = rows[0] if isinstance(rows, list) and rows else (rows if isinstance(rows, dict) else {})
    stream = channel.get("stream") if isinstance(channel, dict) else None
    stream_is_live = bool(stream.get("is_live")) if isinstance(stream, dict) else False
    stream_started_at = None
    if stream_is_live and isinstance(stream, dict):
        raw_started_at = str(stream.get("start_time", "")).strip()
        if raw_started_at:
            try:
                parsed_started_at = datetime.fromisoformat(raw_started_at.replace("Z", "+00:00"))
                if parsed_started_at.tzinfo is None:
                    parsed_started_at = parsed_started_at.replace(tzinfo=timezone.utc)
                stream_started_at = parsed_started_at.timestamp()
            except (TypeError, ValueError, OverflowError):
                stream_started_at = None
    STREAM_STATUS_KNOWN = previously_known
    set_stream_status(stream_is_live, stream_started_at)
    STREAM_STATUS_KNOWN = True


async def live_status_monitor() -> None:
    reported_error: str | None = None
    while True:
        try:
            await asyncio.to_thread(refresh_stream_status)
            reported_error = None
        except Exception as exc:
            error_type = type(exc).__name__
            was_live = STREAM_IS_LIVE
            set_stream_status(False)
            global STREAM_STATUS_KNOWN
            STREAM_STATUS_KNOWN = False
            if reported_error != error_type:
                print(f"Kick live-status check failed ({error_type}); chat points paused.")
                reported_error = error_type
            elif was_live:
                print("Kick live-status check failed; chat points paused.")
        await asyncio.sleep(30)


def safe_send_chat(message: str) -> bool:
    if not message.strip():
        return False
    try:
        return send_chat(replace_points_terms(message))
    except Exception as exc:
        # Keep the webhook idempotent even when Kick chat is temporarily unavailable.
        print(f"Could not send chat message: {exc}")
        return False


def sync_timer_state() -> None:
    timers = config().get("timers", [])
    with DB_LOCK, connect() as db:
        for timer in timers:
            if timer.get("id") and timer.get("enabled", True):
                db.execute(
                    "INSERT OR IGNORE INTO timer_state(timer_id, messages_since_last, last_sent_at) VALUES(?, 0, ?)",
                    (timer["id"], datetime.now(timezone.utc).isoformat()),
                )


def increment_timer_messages(db: sqlite3.Connection) -> None:
    enabled = {str(timer.get("id")) for timer in config().get("timers", []) if timer.get("enabled", True)}
    if enabled:
        db.executemany("UPDATE timer_state SET messages_since_last=messages_since_last+1 WHERE timer_id=?", [(timer_id,) for timer_id in enabled])


def maybe_fire_timers() -> None:
    with TIMER_LOCK:
        settings = config()
        now = datetime.now(timezone.utc)
        with DB_LOCK, connect() as db:
            global_state = db.execute("SELECT last_sent_at, last_timer_id FROM timer_global_state WHERE id=1").fetchone()
        global_last = datetime.fromisoformat(global_state["last_sent_at"]) if global_state and global_state["last_sent_at"] else None
        timers = settings.get("timers", [])
        last_timer_id = str(global_state["last_timer_id"]) if global_state and global_state["last_timer_id"] else ""
        last_timer_index = next((i for i, timer in enumerate(timers) if str(timer.get("id", "")) == last_timer_id), None)
        if last_timer_index is not None:
            timers = timers[last_timer_index + 1:] + timers[:last_timer_index + 1]
        for timer in timers:
            if not timer.get("enabled", True) or not timer.get("id") or not timer.get("message", "").strip():
                continue
            seconds = max(0, int(timer.get("intervalSeconds", 0)))
            message_limit = max(0, int(timer.get("intervalMessages", 0)))
            if seconds == 0 and message_limit == 0:
                continue
            with DB_LOCK, connect() as db:
                db.execute(
                    "INSERT OR IGNORE INTO timer_state(timer_id, messages_since_last, last_sent_at) VALUES(?, 0, ?)",
                    (timer["id"], now.isoformat()),
                )
                state = db.execute("SELECT messages_since_last, last_sent_at FROM timer_state WHERE timer_id=?", (timer["id"],)).fetchone()
            last = datetime.fromisoformat(state["last_sent_at"]) if state["last_sent_at"] else now
            time_due = seconds == 0 or (now - last).total_seconds() >= seconds
            messages_due = message_limit == 0 or int(state["messages_since_last"]) >= message_limit
            global_cooldown_due = global_last is None or (now - global_last).total_seconds() >= TIMER_MIN_SEND_INTERVAL_SECONDS
            if time_due and messages_due and global_cooldown_due and safe_send_chat(str(timer["message"])):
                sent_at = datetime.now(timezone.utc)
                with DB_LOCK, connect() as db:
                    db.execute(
                        "UPDATE timer_state SET messages_since_last=0, last_sent_at=? WHERE timer_id=?",
                        (sent_at.isoformat(), timer["id"]),
                    )
                    db.execute(
                        "UPDATE timer_global_state SET last_sent_at=?, last_timer_id=? WHERE id=1",
                        (sent_at.isoformat(), str(timer["id"])),
                    )
                break


def update_reward_code_round() -> None:
    global STREAM_SESSION_SINCE
    now = time.time()
    live = is_stream_live()
    with DB_LOCK, connect() as db:
        db.execute("UPDATE reward_code_rounds SET status='expired' WHERE status='open' AND (expires_at<=? OR ?=0)", (now, 1 if live else 0))
        if not live:
            state = db.execute("SELECT session_started_at, offline_since FROM stream_session_state WHERE id=1").fetchone()
            offline_since = float(state["offline_since"]) if state and state["offline_since"] else now
            if now - offline_since >= STREAM_RECONNECT_GRACE_SECONDS:
                db.execute("UPDATE stream_session_state SET session_started_at=NULL, kick_started_at=NULL WHERE id=1")
                STREAM_SESSION_SINCE = None
            else:
                STREAM_SESSION_SINCE = float(state["session_started_at"]) if state and state["session_started_at"] else None
            return
        latest = db.execute("SELECT created_at FROM reward_code_rounds ORDER BY id DESC LIMIT 1").fetchone()
        live_since = float(STREAM_SESSION_SINCE or STREAM_LIVE_SINCE or now)
        next_due = live_since + 1800
        if latest:
            next_due = max(next_due, float(latest["created_at"]) + 3600)
        if now < next_due:
            return
        alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
        while True:
            code = "".join(secrets.choice(alphabet) for _ in range(5))
            if not db.execute("SELECT 1 FROM reward_code_rounds WHERE code=?", (code,)).fetchone():
                break
        reward_points = secrets.randbelow(6) + 5
        db.execute(
            "INSERT INTO reward_code_rounds(code, reward_points, created_at, expires_at, status) VALUES(?, ?, ?, ?, 'open')",
            (code, reward_points, now, now + 60),
        )


def reward_code_snapshot(include_code: bool = False) -> dict[str, Any]:
    now = time.time()
    live = is_stream_live()
    with DB_LOCK, connect() as db:
        reward = db.execute("SELECT * FROM reward_code_rounds WHERE status='open' ORDER BY id DESC LIMIT 1").fetchone()
        if reward and (not live or float(reward["expires_at"]) <= now):
            db.execute("UPDATE reward_code_rounds SET status='expired' WHERE id=? AND status='open'", (reward["id"],))
            reward = None
        if not reward:
            return {"active": False}
        result: dict[str, Any] = {
            "active": True,
            "expires_at": float(reward["expires_at"]),
            "seconds_remaining": max(0, int(float(reward["expires_at"]) - now + 0.999)),
            "reward_points": int(reward["reward_points"]),
        }
        if include_code:
            result["code"] = str(reward["code"])
        return result


async def timer_scheduler() -> None:
    while True:
        await asyncio.sleep(5)
        try:
            await asyncio.to_thread(expire_duel_challenges)
            await asyncio.to_thread(finish_expired_roulette_rounds)
            await asyncio.to_thread(close_expired_votes)
            await asyncio.to_thread(update_reward_code_round)
            if is_stream_live():
                await asyncio.to_thread(maybe_start_heist)
                await asyncio.to_thread(maybe_fire_timers)
            await asyncio.to_thread(finish_expired_heist_round)
            await asyncio.to_thread(award_completed_watchtime)
        except Exception as exc:
            import traceback
            print(f"Timer scheduler error: {exc}")
            traceback.print_exc()


def maybe_start_heist() -> None:
    if not is_stream_live():
        return
    settings = minigame_settings()["heist"]
    now = time.time()
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM heist_rounds WHERE status='open' LIMIT 1").fetchone():
            return
        state = db.execute("SELECT session_started_at FROM stream_session_state WHERE id=1").fetchone()
        session_start = float(state["session_started_at"]) if state and state["session_started_at"] else STREAM_SESSION_SINCE
        if session_start is None:
            return
        last_round = db.execute("SELECT started_at FROM heist_rounds WHERE stream_started_at=? ORDER BY id DESC LIMIT 1", (session_start,)).fetchone()
        origin = float(last_round["started_at"]) if last_round else session_start
        if origin is None or now < origin + settings["intervalSeconds"]:
            return
        prize = secrets.randbelow(settings["maxPrize"] - settings["minPrize"] + 1) + settings["minPrize"]
        closes_at = now + settings["joinWindowSeconds"]
        db.execute(
            "INSERT INTO heist_rounds(started_at, stream_started_at, closes_at, prize_points, status) VALUES(?, ?, ?, ?, 'open')",
            (now, session_start, closes_at, prize),
        )
    safe_send_chat(render_heist_message(
        "started", prize=prize, join_seconds=settings["joinWindowSeconds"],
        min_players=settings["minPlayers"], max_players=settings["maxPlayers"],
    ))


def join_heist(user_id: str, username: str, payload: dict[str, Any]) -> None:
    if not is_stream_live():
        safe_send_chat(render_heist_message("offline"))
        return
    now = time.time()
    settings = minigame_settings()["heist"]
    response = ""
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        round_row = db.execute(
            "SELECT * FROM heist_rounds WHERE status='open' AND closes_at>? ORDER BY id DESC LIMIT 1", (now,)
        ).fetchone()
        if not round_row:
            response = render_heist_message("noOpen", username=username)
        elif db.execute("SELECT 1 FROM heist_participants WHERE round_id=? AND user_id=?", (round_row["id"], user_id)).fetchone():
            response = render_heist_message("alreadyJoined", username=username)
        else:
            count = int(db.execute("SELECT COUNT(*) FROM heist_participants WHERE round_id=?", (round_row["id"],)).fetchone()[0])
            if count >= settings["maxPlayers"]:
                response = render_heist_message("full", username=username, max_players=settings["maxPlayers"])
            elif ignored_for_points(user_id, username):
                response = render_heist_message("restricted", username=username)
            else:
                db.execute(
                    "INSERT INTO heist_participants(round_id,user_id,username,is_subscriber,joined_at) VALUES(?,?,?,?,?)",
                    (round_row["id"], user_id, username, int(is_subscriber(payload)), now),
                )
                response = render_heist_message("joined", username=username, players=count + 1, max_players=settings["maxPlayers"])
    if response:
        safe_send_chat(response)


def finish_expired_heist_round() -> None:
    now = time.time()
    settings = minigame_settings()["heist"]
    response = ""
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        round_row = db.execute("SELECT * FROM heist_rounds WHERE status='open' AND closes_at<=? ORDER BY id LIMIT 1", (now,)).fetchone()
        if not round_row:
            return
        participants = db.execute("SELECT * FROM heist_participants WHERE round_id=? ORDER BY joined_at,user_id", (round_row["id"],)).fetchall()
        if not is_stream_live():
            db.execute("UPDATE heist_rounds SET status='cancelled_offline', ended_at=? WHERE id=?", (now, round_row["id"]))
            response = render_heist_message("offlineCancelled")
        elif len(participants) < settings["minPlayers"]:
            db.execute("UPDATE heist_rounds SET status='cancelled_few_players', ended_at=? WHERE id=?", (now, round_row["id"]))
            response = render_heist_message("cancelled", players=len(participants), min_players=settings["minPlayers"])
        else:
            all_subscribers = all(bool(person["is_subscriber"]) for person in participants)
            success = secrets.randbelow(100) < (40 if all_subscribers else 30)
            db.execute(
                "UPDATE heist_rounds SET status='finished',success=?,all_subscribers=?,ended_at=? WHERE id=?",
                (int(success), int(all_subscribers), now, round_row["id"]),
            )
            if not success:
                response = render_heist_message("failure", prize=int(round_row["prize_points"]), players=len(participants))
            else:
                prize = int(round_row["prize_points"])
                base, remainder = divmod(prize, len(participants))
                bonus_ids = {str(row["user_id"]) for row in secrets.SystemRandom().sample(list(participants), remainder)} if remainder else set()
                winners = []
                for person in participants:
                    amount = base + int(str(person["user_id"]) in bonus_ids)
                    if amount:
                        add_points(db, str(person["user_id"]), str(person["username"]), amount, reward_source="Heist")
                    winners.append(f"@{person['username']} +{amount}")
                response = render_heist_message("success", winners=", ".join(winners), prize=prize, players=len(participants))
    if response:
        safe_send_chat(response)


def award_completed_watchtime() -> None:
    rules = config().get("watchtime", {})
    if not rules.get("enabled", True):
        with DB_LOCK, connect() as db:
            db.execute("DELETE FROM watchtime_presence")
            db.execute("DELETE FROM watchtime_presence_windows")
        return
    if not is_stream_live():
        with DB_LOCK, connect() as db:
            db.execute("DELETE FROM watchtime_presence")
            db.execute("DELETE FROM watchtime_presence_windows")
        return
    minutes = max(1, int(rules.get("intervalMinutes", 5)))
    interval = minutes * 60
    current_bucket = int(time.time() // interval) * interval
    completed_bucket = current_bucket - interval
    live_since = STREAM_LIVE_SINCE
    with DB_LOCK, connect() as db:
        if live_since is None or live_since > completed_bucket:
            db.execute("DELETE FROM watchtime_presence_windows WHERE bucket_start<=?", (completed_bucket,))
            return
        active = db.execute(
            "SELECT user_id, username FROM watchtime_presence_windows WHERE bucket_start=?",
            (completed_bucket,),
        ).fetchall()
        for viewer in active:
            inserted = db.execute(
                "INSERT OR IGNORE INTO watchtime_awards(user_id, bucket_start, points) VALUES(?, ?, 0)",
                (viewer["user_id"], completed_bucket),
            ).rowcount
            if inserted:
                db.execute(
                    "UPDATE viewers SET watchtime_minutes=watchtime_minutes+? WHERE user_id=?",
                    (minutes, viewer["user_id"]),
                )
        db.execute("DELETE FROM watchtime_presence_windows WHERE bucket_start<?", (current_bucket,))
        db.execute("DELETE FROM watchtime_presence WHERE bucket_start<?", (current_bucket,))
        db.execute("DELETE FROM watchtime_awards WHERE bucket_start<?", (current_bucket - interval * 60,))


def viewer_points(user_id: str) -> int:
    with connect() as db:
        row = db.execute("SELECT points FROM viewers WHERE user_id=?", (user_id,)).fetchone()
        return int(row["points"]) if row else 0


def top_viewers(limit: int = 5) -> list[sqlite3.Row]:
    exclusion, params = ignored_viewer_clause()
    with connect() as db:
        return db.execute(
            f"SELECT username, points FROM viewers WHERE {exclusion} ORDER BY points DESC, username COLLATE NOCASE LIMIT ?",
            (*params, limit),
        ).fetchall()


def is_channel_moderator(payload: dict[str, Any], user_id: str) -> bool:
    broadcaster = payload.get("broadcaster", {})
    if isinstance(broadcaster, dict) and str(broadcaster.get("user_id", "")) == user_id:
        return True
    sender_data = payload.get("sender", {})
    identity = sender_data.get("identity") if isinstance(sender_data, dict) else None
    badges = identity.get("badges", []) if isinstance(identity, dict) else []
    return any(
        isinstance(badge, dict)
        and str(badge.get("type", "")).lower() in {"moderator", "broadcaster"}
        for badge in badges
    )


def is_subscriber(payload: dict[str, Any]) -> bool:
    sender_data = payload.get("sender", {})
    identity = sender_data.get("identity") if isinstance(sender_data, dict) else None
    badges = identity.get("badges", []) if isinstance(identity, dict) else []
    return any(
        isinstance(badge, dict)
        and str(badge.get("type", "")).lower() == "subscriber"
        for badge in badges
    )


def moderate_chat_message(payload: dict[str, Any]) -> bool:
    sender = user_info(payload)
    if not sender:
        return False
    user_id, username = sender
    # The channel owner and every Kick moderator are exempt from both rules.
    if is_channel_moderator(payload, user_id) or ignored_for_points(user_id, username) or is_bot_account(user_id, username):
        return False

    settings = config().get("moderation", {})
    timeout_seconds = max(60, min(604800, int(settings.get("timeoutSeconds", DEFAULT_MODERATION["timeoutSeconds"]))))
    timeout_seconds = (timeout_seconds // 60) * 60
    content = str(payload.get("content", ""))
    has_link = bool(re.search(r"(?:https?://|www\.)\S+", content, re.IGNORECASE))
    reason: str | None = None
    message_key: str | None = None

    if settings.get("linksEnabled", DEFAULT_MODERATION["linksEnabled"]) and has_link and not is_subscriber(payload):
        with CHAT_MODERATION_LOCK:
            permit_until = LINK_PERMITS.get(username.casefold(), 0)
            has_permit = permit_until > time.monotonic()
            if permit_until and not has_permit:
                LINK_PERMITS.pop(username.casefold(), None)
        if not has_permit:
            reason, message_key = "Link from a non-subscriber", "linkMessage"
    if not reason and settings.get("spamEnabled", DEFAULT_MODERATION["spamEnabled"]):
        try:
            limit = max(2, min(100, int(settings.get("spamMessageLimit", DEFAULT_MODERATION["spamMessageLimit"]))))
            window = max(2, min(300, int(settings.get("spamWindowSeconds", DEFAULT_MODERATION["spamWindowSeconds"]))))
        except (TypeError, ValueError):
            limit, window = DEFAULT_MODERATION["spamMessageLimit"], DEFAULT_MODERATION["spamWindowSeconds"]
        now = time.monotonic()
        with CHAT_MODERATION_LOCK:
            last_action = MODERATION_RECENT_ACTIONS.get(user_id, -timeout_seconds)
            if now - last_action >= timeout_seconds:
                events = CHAT_MESSAGE_TIMES[user_id]
                while events and now - events[0] > window:
                    events.popleft()
                events.append(now)
                if len(events) > limit:
                    reason, message_key = "Spam", "spamMessage"
            else:
                return False

    if not reason or not message_key:
        return False

    now = time.monotonic()
    with CHAT_MODERATION_LOCK:
        if now - MODERATION_RECENT_ACTIONS.get(user_id, -timeout_seconds) < timeout_seconds:
            return False
        MODERATION_RECENT_ACTIONS[user_id] = now
        CHAT_MESSAGE_TIMES.pop(user_id, None)
        if len(MODERATION_RECENT_ACTIONS) > 10000:
            cutoff = now - 24 * 60 * 60
            for old_id, when in list(MODERATION_RECENT_ACTIONS.items()):
                if when < cutoff:
                    MODERATION_RECENT_ACTIONS.pop(old_id, None)
    try:
        broadcaster_id = BROADCASTER_ID or resolve_broadcaster_id()
        if not broadcaster_id:
            raise RuntimeError("Cannot resolve channel broadcaster ID")
        kick_api_request("moderation/bans", "POST", {
            "broadcaster_user_id": int(broadcaster_id),
            "user_id": int(user_id),
            # Kick accepts timeout durations in whole minutes, with a 1-minute minimum.
            "duration": timeout_seconds // 60,
            "reason": reason,
        })
    except Exception as exc:
        status = exc.code if isinstance(exc, HTTPError) else type(exc).__name__
        print(f"Kick moderation action failed for @{username} (HTTP/status {status}); verify moderation:ban scope and broadcaster moderator permissions.")
        return False
    template = str(settings.get(message_key, DEFAULT_MODERATION[message_key]))
    try:
        safe_send_chat(template.format(username=username, seconds=timeout_seconds, minutes=timeout_seconds // 60))
    except (KeyError, ValueError, IndexError) as exc:
        print(f"Invalid moderation chat message template ({message_key}): {exc}")
    return True


def command_cooldown_active(command: str, user_id: str, cooldown_seconds: int) -> bool:
    if cooldown_seconds <= 0:
        return False
    now = time.time()
    with DB_LOCK, connect() as db:
        db.execute("DELETE FROM command_cooldowns WHERE last_used_at<?", (now - 86400,))
        row = db.execute(
            "SELECT last_used_at FROM command_cooldowns WHERE command=? AND user_id=?",
            (command, user_id),
        ).fetchone()
        if row and now - float(row["last_used_at"]) < cooldown_seconds:
            return True
        db.execute(
            "INSERT INTO command_cooldowns(command, user_id, last_used_at) VALUES(?, ?, ?) "
            "ON CONFLICT(command, user_id) DO UPDATE SET last_used_at=excluded.last_used_at",
            (command, user_id, now),
        )
    return False


def command_cooldown_remaining(command: str, user_id: str, cooldown_seconds: int) -> int:
    if cooldown_seconds <= 0:
        return 0
    with DB_LOCK, connect() as db:
        row = db.execute(
            "SELECT last_used_at FROM command_cooldowns WHERE command=? AND user_id=?",
            (command, user_id),
        ).fetchone()
    if not row:
        return 0
    return max(0, int(cooldown_seconds - (time.time() - float(row["last_used_at"])) + 0.999))


def duel_resting_names(db: sqlite3.Connection, user_ids: list[str], now: float) -> list[str]:
    resting: list[str] = []
    rest_seconds = minigame_settings()["duel"]["restCooldownSeconds"]
    for participant_id in dict.fromkeys(user_ids):
        row = db.execute(
            "SELECT username, last_duel_at FROM duel_participant_cooldowns WHERE user_id=?",
            (participant_id,),
        ).fetchone()
        if row and not is_streamer_account(participant_id, str(row["username"])) and now - float(row["last_duel_at"]) < rest_seconds:
            resting.append(str(row["username"]))
    return resting


def duel_rest_message(usernames: list[str]) -> str:
    names = " and ".join(f"@{name}" for name in usernames)
    return f"{names} must rest after their last duel."


ROULETTE_RED_NUMBERS = {1, 3, 5, 7, 9, 12, 14, 16, 18, 19, 21, 23, 25, 27, 30, 32, 34, 36}
DICE_NORMAL_WIN_CHANCE_PERCENT = 40
DICE_SUBSCRIBER_WIN_CHANCE_PERCENT = 60


def roulette_color(number: int) -> str:
    if number == 0:
        return "green"
    return "red" if number in ROULETTE_RED_NUMBERS else "black"


def roulette_player_count_text(count: int) -> str:
    if count <= 0:
        return "no players joined"
    if count == 1:
        return "only 1 player joined"
    return f"only {count} players joined"


def roulette_player_label(count: int) -> str:
    if count == 1:
        return "1 player"
    if count == 2:
        return "2 players"
    return f"{count} players"


def _fold_text(value: str) -> str:
    return "".join(char for char in unicodedata.normalize("NFKD", value.casefold()) if not unicodedata.combining(char))


def start_roulette(user_id: str, username: str) -> None:
    if not minigame_available_to_user(user_id, username):
        safe_send_chat("Mini-games are available only while the stream is live.")
        return
    now = time.time()
    settings = minigame_settings()["roulette"]
    response = ""
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        opened = db.execute("SELECT id, closes_at FROM roulette_rounds WHERE status='open' ORDER BY id DESC LIMIT 1").fetchone()
        if opened:
            remaining = max(1, int(float(opened["closes_at"]) - now + 0.999))
            response = f"Roulette is already accepting bets for {remaining} more seconds. Use !bet amount choice (for example: !bet 25 black or !bet 10 8)."
        else:
            previous = db.execute("SELECT started_at, status FROM roulette_rounds ORDER BY id DESC LIMIT 1").fetchone()
            previous_cooldown = settings["insufficientPlayersCooldownSeconds"] if previous and str(previous["status"]) == "cancelled_few_players" else settings["globalCooldownSeconds"]
            remaining = previous_cooldown - (now - float(previous["started_at"])) if previous else 0
            if remaining > 0:
                minutes, seconds = divmod(int(remaining + 0.999), 60)
                response = f"You can start roulette again in {minutes}m {seconds}s."
            else:
                db.execute(
                    "INSERT INTO roulette_rounds(started_by_id, started_by_username, started_at, closes_at) VALUES(?, ?, ?, ?)",
                    (user_id, username, now, now + settings["betWindowSeconds"]),
                )
                response = (
                    f"🎡 @{username} started roulette! Bets are open for {settings['betWindowSeconds']} seconds. Use !bet points red/black/green or a number from 0 to 36. "
                    f"For example, 8 is red and 0 is green. You can also combine a color with a number. At least {roulette_player_label(settings['minPlayers'])} and at most {roulette_player_label(settings['maxPlayers'])} can join; "
                    f"bets must be {settings['minStake']}–{settings['maxStake']} points, and each player can bet once."
                )
    if response:
        safe_send_chat(response)


def place_roulette_bet(user_id: str, username: str, args: str) -> None:
    if not minigame_available_to_user(user_id, username):
        safe_send_chat("Mini-games are available only while the stream is live.")
        return
    parts = args.split()
    settings = minigame_settings()["roulette"]
    if len(parts) not in {2, 3} or not parts[0].isdigit():
        safe_send_chat("Usage: !bet amount red/black/green or number from 0 to 36 (e.g. !bet 25 black or !bet 10 8).")
        return
    stake = int(parts[0])
    if not settings["minStake"] <= stake <= settings["maxStake"]:
        safe_send_chat(f"Roulette bets must be between {settings['minStake']} and {settings['maxStake']} points.")
        return
    raw_choice = _fold_text(parts[1].strip(",;"))
    color_aliases = {"red": "red", "black": "black", "green": "green"}
    bet_type = ""
    bet_value = ""
    label = ""
    if raw_choice.isdigit() and 0 <= int(raw_choice) <= 36 and len(parts) == 2:
        bet_type, bet_value = "number", str(int(raw_choice))
        label = f"number {bet_value} ({roulette_color(int(bet_value))})"
    elif raw_choice in color_aliases:
        selected_color = color_aliases[raw_choice]
        if len(parts) == 3:
            if not parts[2].isdigit() or not 0 <= int(parts[2]) <= 36:
                safe_send_chat("Roulette number must be between 0 and 36.")
                return
            number = int(parts[2])
            if roulette_color(number) != selected_color:
                safe_send_chat(f"Number {number} is {roulette_color(number)}, so you cannot bet on {selected_color} {number}.")
                return
            bet_type, bet_value = "number", str(number)
            label = f"number {number} ({selected_color})"
        else:
            bet_type, bet_value = "color", selected_color
            label = selected_color
    else:
        safe_send_chat("Choose red, black, green, or a number from 0 to 36. Example: !bet 25 black 8.")
        return

    now = time.time()
    response = ""
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        round_row = db.execute("SELECT id, closes_at FROM roulette_rounds WHERE status='open' ORDER BY id DESC LIMIT 1").fetchone()
        if not round_row or float(round_row["closes_at"]) <= now:
            response = "Roulette is not accepting bets. Wait for someone to start it with !roulette."
        else:
            prior = db.execute("SELECT 1 FROM roulette_bets WHERE round_id=? AND user_id=?", (round_row["id"], user_id)).fetchone()
            if prior:
                response = f"@{username}, you have already bet in this round. You cannot change or place another bet."
            elif int(db.execute("SELECT COUNT(*) FROM roulette_bets WHERE round_id=?", (round_row["id"],)).fetchone()[0]) >= settings["maxPlayers"]:
                response = "Roulette has reached its limit of 10 players."
            else:
                viewer = db.execute("SELECT points FROM viewers WHERE user_id=?", (user_id,)).fetchone()
                if not viewer:
                    response = f"@{username}, you and not have enough points to place a bet."
                elif int(viewer["points"]) < stake:
                    response = f"@{username}, you and not have enough points for a {stake}-point bet."
                else:
                    db.execute("UPDATE viewers SET points=points-? WHERE user_id=?", (stake, user_id))
                    db.execute(
                        "INSERT INTO roulette_bets(round_id, user_id, username, stake, bet_type, bet_value, created_at) VALUES(?, ?, ?, ?, ?, ?, ?)",
                        (round_row["id"], user_id, username, stake, bet_type, bet_value, now),
                    )
                    remaining = max(1, int(float(round_row["closes_at"]) - now + 0.999))
                    response = f"🎡 @{username} bet {stake} points on {label}. Bets cannot be changed. Betting closes in {remaining}s."
    if response:
        safe_send_chat(response)


def finish_expired_roulette_rounds() -> None:
    now = time.time()
    settings = minigame_settings()["roulette"]
    announcements: list[str] = []
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        rounds = db.execute("SELECT * FROM roulette_rounds WHERE status='open' AND closes_at<=? ORDER BY id", (now,)).fetchall()
        for round_row in rounds:
            bets = db.execute("SELECT * FROM roulette_bets WHERE round_id=? ORDER BY created_at, user_id", (round_row["id"],)).fetchall()
            if not bets:
                db.execute("UPDATE roulette_rounds SET status='cancelled_few_players', total_pool=0 WHERE id=?", (round_row["id"],))
                announcements.append(f"🎡 Roulette is cancelled: {roulette_player_count_text(0)}. Try again in {duration_label(settings['insufficientPlayersCooldownSeconds'])}.")
                continue
            pool = sum(int(bet["stake"]) for bet in bets)
            if len(bets) < settings["minPlayers"]:
                for bet in bets:
                    db.execute("UPDATE viewers SET points=points+? WHERE user_id=?", (int(bet["stake"]), str(bet["user_id"])))
                db.execute("UPDATE roulette_rounds SET status='cancelled_few_players', total_pool=? WHERE id=?", (pool, round_row["id"]))
                announcements.append(f"🎡 Roulette is cancelled: {roulette_player_count_text(len(bets))}. All bets have been refunded. Try again in {duration_label(settings['insufficientPlayersCooldownSeconds'])}.")
                continue
            number = secrets.randbelow(37)
            color = roulette_color(number)
            winners = [bet for bet in bets if (bet["bet_type"] == "number" and int(bet["bet_value"]) == number) or (bet["bet_type"] == "color" and bet["bet_value"] == color)]
            db.execute("UPDATE roulette_rounds SET status='finished', outcome_number=?, outcome_color=?, total_pool=? WHERE id=?", (number, color, pool, round_row["id"]))
            if not winners:
                announcements.append(f"🎡 The wheel landed on {number} ({color}). No one guessed correctly; the {pool}-point pot is lost.")
                continue
            winning_stakes = sum(int(bet["stake"]) for bet in winners)
            losing_pool = pool - winning_stakes
            weights = [int(bet["stake"]) * (36 if bet["bet_type"] == "number" else 2) for bet in winners]
            total_weight = sum(weights)
            shares = [(losing_pool * weight) // total_weight for weight in weights]
            remainder = losing_pool - sum(shares)
            order = sorted(range(len(winners)), key=lambda index: (-(losing_pool * weights[index] % total_weight), secrets.randbelow(1_000_000)))
            for index in order[:remainder]:
                shares[index] += 1
            payout_lines: list[str] = []
            for bet, share in zip(winners, shares):
                payout = int(bet["stake"]) + share
                db.execute("UPDATE viewers SET points=points+? WHERE user_id=?", (payout, str(bet["user_id"])))
                payout_lines.append(f"@{bet['username']} +{payout}")
            announcements.append(f"🎡 The wheel landed on {number} ({color}). Winners: {', '.join(payout_lines)} points (including returned stakes).")
    for announcement in announcements:
        safe_send_chat(announcement[:500])


def play_dice_game(user_id: str, username: str, args: str, payload: dict[str, Any]) -> None:
    settings = minigame_settings()["dice"]
    parts = args.split()
    if len(parts) != 2 or not all(part.isdigit() for part in parts):
        safe_send_chat(f"Usage: !dice points number (number {settings['minNumber']}–{settings['maxNumber']}, bet {settings['minStake']}–{settings['maxStake']} points).")
        return
    stake, guess = map(int, parts)
    if not settings["minStake"] <= stake <= settings["maxStake"]:
        safe_send_chat(f"Dice bets must be between {settings['minStake']} and {settings['maxStake']} points.")
        return
    if not settings["minNumber"] <= guess <= settings["maxNumber"]:
        safe_send_chat(f"The dice total must be between {settings['minNumber']} and {settings['maxNumber']}.")
        return
    if not minigame_available_to_user(user_id, username):
        safe_send_chat("Mini-games are available only while the stream is live.")
        return

    now = time.time()
    response = ""
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        cooldown = None if is_streamer_account(user_id, username) else db.execute(
            "SELECT cooldown_until FROM minigame_cooldowns WHERE game_key='kostky' AND user_id=?",
            (user_id,),
        ).fetchone()
        if cooldown and float(cooldown["cooldown_until"]) > now:
            remaining = int(float(cooldown["cooldown_until"]) - now + 0.999)
            minutes, seconds = divmod(remaining, 60)
            wait_text = f"{minutes}m {seconds} s" if minutes else f"{seconds} s"
            response = f"@{username}, you have already rolled. You can roll again in {wait_text}."
        else:
            viewer = db.execute("SELECT points FROM viewers WHERE user_id=?", (user_id,)).fetchone()
            if not viewer:
                response = f"@{username}, you and not have enough points to play."
            elif int(viewer["points"]) < stake:
                response = f"@{username}, you and not have enough points for a {stake}-point bet."
            else:
                win_chance = DICE_SUBSCRIBER_WIN_CHANCE_PERCENT if is_subscriber(payload) else DICE_NORMAL_WIN_CHANCE_PERCENT
                player_wins = secrets.randbelow(100) < win_chance
                rolled = guess if player_wins else secrets.choice([number for number in range(2, 13) if number != guess])
                db.execute("UPDATE viewers SET points=points-? WHERE user_id=?", (stake, user_id))
                if player_wins:
                    db.execute("UPDATE viewers SET points=points+? WHERE user_id=?", (stake * 2, user_id))
                balance = int(db.execute("SELECT points FROM viewers WHERE user_id=?", (user_id,)).fetchone()["points"])
                if not is_streamer_account(user_id, username):
                    db.execute(
                        "INSERT INTO minigame_cooldowns(game_key, user_id, cooldown_until) VALUES('kostky', ?, ?) "
                        "ON CONFLICT(game_key, user_id) DO UPDATE SET cooldown_until=excluded.cooldown_until",
                        (user_id, now + settings["cooldownSeconds"]),
                    )
                cooldown_message = "You have no cooldown and can play again at any time." if is_streamer_account(user_id, username) else f"You can play again in {duration_label(settings['cooldownSeconds'])}."
                if player_wins:
                    response = f"🎲 @{username}, you rolled {rolled}! You win {stake * 2} points (double your bet). Your balance is {balance} points. {cooldown_message}"
                else:
                    response = f"🎲 @{username}, you rolled {rolled}. You lost your {stake}-point bet. Your balance is {balance} points. {cooldown_message}"
    if response:
        safe_send_chat(response)


def challenge_duel(user_id: str, username: str, args: str) -> None:
    settings = minigame_settings()["duel"]
    parts = args.split()
    if len(parts) != 2:
        safe_send_chat("Usage: !duel username points")
        return
    target_name = parts[0].lstrip("@").strip()
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,40}", target_name) or not parts[1].isdigit():
        safe_send_chat("Usage: !duel username points")
        return
    stake = int(parts[1])
    if not 1 <= stake <= settings["maxStake"]:
        safe_send_chat(f"Bet must be between 1 and {settings['maxStake']} points.")
        return
    if not minigame_available_to_user(user_id, username):
        safe_send_chat("Mini-games are available only while the stream is live.")
        return
    challenger_is_streamer = is_streamer_account(user_id, username)
    target_is_streamer = is_streamer_account("", target_name)
    if not target_is_streamer:
        with connect() as db:
            known_target = db.execute(
                "SELECT user_id, username FROM viewers WHERE username=? COLLATE NOCASE",
                (target_name,),
            ).fetchone()
        target_is_streamer = bool(
            known_target and is_streamer_account(str(known_target["user_id"]), str(known_target["username"]))
        )
    if not challenger_is_streamer and target_is_streamer:
        remaining = command_cooldown_remaining("!duel", user_id, settings["challengeCooldownSeconds"])
        response = "The broadcaster is protected from duels and cannot be challenged."
        if remaining:
            response += f" Your cooldown has {remaining}s remaining."
        safe_send_chat(response)
        return
    if not challenger_is_streamer and command_cooldown_remaining("!duel", user_id, settings["challengeCooldownSeconds"]):
        return

    now = time.time()
    response = ""
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        challenger = db.execute("SELECT points FROM viewers WHERE user_id=?", (user_id,)).fetchone()
        target = db.execute(
            "SELECT user_id, username, points FROM viewers WHERE username=? COLLATE NOCASE",
            (target_name,),
        ).fetchone()
        cooldown_row = None if challenger_is_streamer else db.execute(
            "SELECT last_used_at FROM command_cooldowns WHERE command='!duel' AND user_id=?",
            (user_id,),
        ).fetchone()
        cooldown_blocked = bool(cooldown_row and now - float(cooldown_row["last_used_at"]) < settings["challengeCooldownSeconds"])
        resting: list[str] = []
        if cooldown_blocked:
            pass
        elif target and is_streamer_account(str(target["user_id"]), str(target["username"])) and not challenger_is_streamer:
            remaining = max(0, int(settings["challengeCooldownSeconds"] - (now - float(cooldown_row["last_used_at"])) + 0.999)) if cooldown_row else 0
            response = "The broadcaster is protected from duels and cannot be challenged."
            if remaining:
                response += f" Your cooldown has {remaining}s remaining."
        elif challenger_is_streamer and target and is_streamer_account(str(target["user_id"]), str(target["username"])):
            response = "You cannot challenge yourself."
        elif target:
            resting = duel_resting_names(db, [user_id, str(target["user_id"])], now)
        else:
            resting = []
        if cooldown_blocked:
            pass
        elif response:
            pass
        elif resting:
            response = duel_rest_message(resting)
        elif not target:
            response = f"User {target_name} is not on the points leaderboard yet."
        elif str(target["user_id"]) == user_id:
            response = "You cannot challenge yourself."
        elif (pending := db.execute(
            "SELECT target_username FROM duel_challenges WHERE challenger_id=? AND status='pending' AND expires_at>? ORDER BY created_at LIMIT 1",
            (user_id, now),
        ).fetchone()):
            response = f"You cannot challenge @{target['username']} because you still have an unfinished duel with @{pending['target_username']}."
        elif (pending := db.execute(
            "SELECT challenger_username FROM duel_challenges WHERE target_id=? AND status='pending' AND expires_at>? ORDER BY created_at LIMIT 1",
            (user_id, now),
        ).fetchone()):
            response = f"You cannot challenge @{target['username']} right now because @{pending['challenger_username']} has challenged you. Finish or let that challenge expire first."
        elif (pending := db.execute(
            "SELECT challenger_username FROM duel_challenges WHERE target_id=? AND status='pending' AND expires_at>? ORDER BY created_at LIMIT 1",
            (str(target["user_id"]), now),
        ).fetchone()):
            response = f"You cannot challenge @{target['username']} right now because @{pending['challenger_username']} already has."
        elif (pending := db.execute(
            "SELECT target_username FROM duel_challenges WHERE challenger_id=? AND status='pending' AND expires_at>? ORDER BY created_at LIMIT 1",
            (str(target["user_id"]), now),
        ).fetchone()):
            response = f"You cannot challenge @{target['username']} right now because they still have an unfinished duel with @{pending['target_username']}."
        elif not challenger or int(challenger["points"]) < stake:
            response = f"@{username}, you and not have enough points for a duel with a {stake}-point stake."
        elif int(target["points"]) < stake:
            response = f"@{target['username']} does not have enough points for a duel with a {stake}-point stake."
        else:
            challenge_id = secrets.token_urlsafe(18)
            db.execute(
                "INSERT INTO duel_challenges(id, challenger_id, challenger_username, target_id, target_username, stake, created_at, expires_at) "
                "VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                (challenge_id, user_id, username, str(target["user_id"]), str(target["username"]), stake, now, now + settings["acceptTimeoutSeconds"]),
            )
            if not challenger_is_streamer:
                db.execute(
                    "INSERT INTO command_cooldowns(command, user_id, last_used_at) VALUES('!duel', ?, ?) "
                    "ON CONFLICT(command, user_id) DO UPDATE SET last_used_at=excluded.last_used_at",
                    (user_id, now),
                )
            response = (
                f"@{target['username']}, and you accept @{username}'s duel for {stake} points? "
                f"If so, type !accept within {settings['acceptTimeoutSeconds']} seconds."
            )
    if response:
        safe_send_chat(response)


def accept_duel(user_id: str, username: str, args: str) -> None:
    settings = minigame_settings()["duel"]
    if args.strip():
        safe_send_chat("Usage: !accept")
        return
    if not minigame_available_to_user(user_id, username):
        safe_send_chat("Mini-games are available only while the stream is live.")
        return
    if is_streamer_account(user_id, username):
        with DB_LOCK, connect() as db:
            db.execute(
                "UPDATE duel_challenges SET status='cancelled_streamer' "
                "WHERE target_id=? AND status='pending'",
                (user_id,),
            )
        safe_send_chat("The broadcaster is protected from duels and cannot be challenged.")
        return
    now = time.time()
    response = ""
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        challenge = db.execute(
            "SELECT * FROM duel_challenges WHERE target_id=? AND status='pending' ORDER BY created_at LIMIT 1",
            (user_id,),
        ).fetchone()
        if not challenge:
            response = "You have no pending duel to accept."
        elif float(challenge["expires_at"]) <= now:
            db.execute("UPDATE duel_challenges SET status='expired' WHERE id=? AND status='pending'", (challenge["id"],))
            db.execute(
                "DELETE FROM command_cooldowns WHERE command='!duel' AND user_id=?",
                (str(challenge["challenger_id"]),),
            )
            response = (
                f"@{challenge['challenger_username']}, @{challenge['target_username']} did not accept your challenge in time. "
                "The duel did not happen, no points were deducted, and you can challenge someone else now."
            )
        else:
            resting = duel_resting_names(
                db, [str(challenge["challenger_id"]), user_id], now
            )
            if resting:
                db.execute(
                    "UPDATE duel_challenges SET status='cancelled_cooldown' WHERE id=? AND status='pending'",
                    (challenge["id"],),
                )
                db.execute(
                    "DELETE FROM command_cooldowns WHERE command='!duel' AND user_id=?",
                    (str(challenge["challenger_id"]),),
                )
                response = duel_rest_message(resting) + " The duel did not happen and no points were deducted."
            else:
                challenger = db.execute("SELECT points FROM viewers WHERE user_id=?", (challenge["challenger_id"],)).fetchone()
                target = db.execute("SELECT points FROM viewers WHERE user_id=?", (user_id,)).fetchone()
                stake = int(challenge["stake"])
                if not challenger or not target or int(challenger["points"]) < stake or int(target["points"]) < stake:
                    db.execute("UPDATE duel_challenges SET status='cancelled_insufficient' WHERE id=? AND status='pending'", (challenge["id"],))
                    db.execute(
                        "DELETE FROM command_cooldowns WHERE command='!duel' AND user_id=?",
                        (str(challenge["challenger_id"]),),
                    )
                    response = "The duel did not happen because one player no longer has enough points. No points were deducted."
                else:
                    challenger_is_streamer = is_streamer_account(
                        str(challenge["challenger_id"]), str(challenge["challenger_username"])
                    )
                    target_is_bot = is_bot_account(user_id, str(challenge["target_username"]))
                    challenger_wins = (
                        challenger_is_streamer and not target_is_bot
                    ) or secrets.randbelow(2) == 0
                    winner_id = str(challenge["challenger_id"] if challenger_wins else user_id)
                    winner_name = str(challenge["challenger_username"] if challenger_wins else challenge["target_username"])
                    db.execute("UPDATE viewers SET points=points-? WHERE user_id=?", (stake, str(challenge["challenger_id"])))
                    db.execute("UPDATE viewers SET points=points-? WHERE user_id=?", (stake, user_id))
                    db.execute("UPDATE viewers SET points=points+? WHERE user_id=?", (stake * 2, winner_id))
                    db.execute(
                        "UPDATE duel_challenges SET status='accepted', winner_id=?, accepted_at=? WHERE id=? AND status='pending'",
                        (winner_id, now, challenge["id"]),
                    )
                    for participant_id, participant_name in (
                        (str(challenge["challenger_id"]), str(challenge["challenger_username"])),
                        (user_id, str(challenge["target_username"])),
                    ):
                        if is_streamer_account(participant_id, participant_name):
                            continue
                        db.execute(
                            "INSERT INTO duel_participant_cooldowns(user_id, username, last_duel_at) VALUES(?, ?, ?) "
                            "ON CONFLICT(user_id) DO UPDATE SET username=excluded.username, last_duel_at=excluded.last_duel_at",
                            (participant_id, participant_name, now),
                        )
                        db.execute(
                            "INSERT INTO command_cooldowns(command, user_id, last_used_at) VALUES('!duel', ?, ?) "
                            "ON CONFLICT(command, user_id) DO UPDATE SET last_used_at=excluded.last_used_at",
                            (participant_id, now - settings["challengeCooldownSeconds"]),
                        )
                    rest_period = duration_label(settings["restCooldownSeconds"])
                    rest_text = (
                        f"@{challenge['target_username']} must rest after their duel ({rest_period})."
                        if challenger_is_streamer
                        else f"Both players must rest after their duel ({rest_period})."
                    )
                    response = (
                        f"⚔️ Duel @{challenge['challenger_username']} vs. @{challenge['target_username']}! "
                        f"@{winner_name} wins the pot of {stake * 2} points. "
                        f"{rest_text}"
                    )
    if response:
        safe_send_chat(response)


def expire_duel_challenges() -> None:
    now = time.time()
    with DB_LOCK, connect() as db:
        expired = db.execute(
            "SELECT id, challenger_id, challenger_username, target_username FROM duel_challenges "
            "WHERE status='pending' AND expires_at<=? ORDER BY expires_at",
            (now,),
        ).fetchall()
        db.executemany("UPDATE duel_challenges SET status='expired' WHERE id=? AND status='pending'", [(row["id"],) for row in expired])
        db.executemany(
            "DELETE FROM command_cooldowns WHERE command='!duel' AND user_id=?",
            [(str(row["challenger_id"]),) for row in expired],
        )
        db.execute("DELETE FROM duel_challenges WHERE status!='pending' AND created_at<?", (now - 90 * 86400,))
    for challenge in expired:
        safe_send_chat(
            f"@{challenge['challenger_username']}, @{challenge['target_username']} did not accept your challenge in time. "
            "The duel did not happen, no points were deducted, and you can challenge someone else now."
        )


def _vote_snapshot(db: sqlite3.Connection, vote: sqlite3.Row, include_entries: bool = False, include_token: bool = False) -> dict[str, Any]:
    entries = db.execute(
        "SELECT user_id, username, option_key, stake, created_at FROM vote_entries WHERE round_id=? ORDER BY created_at, username COLLATE NOCASE",
        (vote["id"],),
    ).fetchall()
    totals = {"1": {"points": 0, "count": 0}, "2": {"points": 0, "count": 0}}
    for entry in entries:
        key = str(entry["option_key"])
        totals[key]["points"] += int(entry["stake"])
        totals[key]["count"] += 1
    result: dict[str, Any] = {
        "id": int(vote["id"]),
        "question": str(vote["question"]),
        "options": [
            {"key": "1", "label": str(vote["option_one"]), **totals["1"]},
            {"key": "2", "label": str(vote["option_two"]), **totals["2"]},
        ],
        "started_at": float(vote["started_at"]),
        "closes_at": float(vote["closes_at"]),
        "status": str(vote["status"]),
        "minimum_voters": int(vote["minimum_voters"]),
        "winner_option": str(vote["winner_option"]) if vote["winner_option"] else None,
        "total_points": totals["1"]["points"] + totals["2"]["points"],
        "total_voters": len(entries),
        "created_by": str(vote["created_by_username"]),
    }
    if include_entries:
        result["entries"] = [
            {"username": str(entry["username"]), "option": str(entry["option_key"]), "stake": int(entry["stake"])}
            for entry in entries
        ]
    if include_token:
        result["overlay_token"] = str(vote["overlay_token"])
    return result


def _close_vote_for_attendance(db: sqlite3.Connection, vote: sqlite3.Row, now: float) -> tuple[str, str]:
    entries = db.execute(
        "SELECT user_id, username, stake FROM vote_entries WHERE round_id=? ORDER BY created_at, user_id",
        (vote["id"],),
    ).fetchall()
    voter_count = len(entries)
    minimum_voters = int(vote["minimum_voters"])
    question = str(vote["question"])
    if voter_count < minimum_voters:
        for entry in entries:
            db.execute(
                "INSERT INTO viewers(user_id, username, points) VALUES(?, ?, ?) "
                "ON CONFLICT(user_id) DO UPDATE SET username=excluded.username, points=viewers.points+excluded.points",
                (entry["user_id"], entry["username"], int(entry["stake"])),
            )
        db.execute(
            "UPDATE vote_rounds SET status='cancelled_low_turnout', ended_at=?, closes_at=? WHERE id=? AND status='open'",
            (now, now, vote["id"]),
        )
        message = (
            f"🗳️ Poll “{question}” was cancelled because too few viewers joined. All bets were refunded."
        )
        return "cancelled_low_turnout", message
    db.execute("UPDATE vote_rounds SET status='closed', closes_at=? WHERE id=? AND status='open'", (now, vote["id"]))
    return "closed", f"🗳️ Voting for “{question}” is closed. Results will be announced soon."


def close_expired_votes() -> None:
    now = time.time()
    announcements: list[str] = []
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        rounds = db.execute("SELECT * FROM vote_rounds WHERE status='open' AND closes_at<=? ORDER BY id", (now,)).fetchall()
        for vote in rounds:
            status, message = _close_vote_for_attendance(db, vote, now)
            announcements.append(message)
    for message in announcements:
        safe_send_chat(message)


def place_vote(user_id: str, username: str, args: str) -> None:
    parts = args.split(maxsplit=1)
    if len(parts) != 2:
        safe_send_chat("Usage: !vote 1 amount or !vote 2 amount. Replace amount with the number of points to bet. You can also go all-in.")
        return
    choice, stake_text = parts[0].strip(), parts[1].strip()
    response = ""
    close_expired_votes()
    now = time.time()
    closing_notice = ""
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        vote = db.execute("SELECT * FROM vote_rounds WHERE status IN ('open','closed') ORDER BY id DESC LIMIT 1").fetchone()
        if not vote or vote["status"] != "open" or float(vote["closes_at"]) <= now:
            if vote and vote["status"] == "open" and float(vote["closes_at"]) <= now:
                _, closing_notice = _close_vote_for_attendance(db, vote, now)
            response = "There is no poll open right now."
        else:
            normalized_choice = _fold_text(choice)
            if normalized_choice in {"1", _fold_text(str(vote["option_one"]))}:
                option_key = "1"
                option_label = str(vote["option_one"])
            elif normalized_choice in {"2", _fold_text(str(vote["option_two"]))}:
                option_key = "2"
                option_label = str(vote["option_two"])
            else:
                option_key = ""
                option_label = ""
            if not option_key:
                response = f"Choose option 1 ({vote['option_one']}) or 2 ({vote['option_two']})."
            else:
                existing = db.execute("SELECT option_key, stake FROM vote_entries WHERE round_id=? AND user_id=?", (vote["id"], user_id)).fetchone()
                if existing:
                    response = "You have already placed a bet in this poll. You cannot change your vote or stake."
                else:
                    viewer = db.execute("SELECT points FROM viewers WHERE user_id=?", (user_id,)).fetchone()
                    balance = int(viewer["points"]) if viewer else 0
                    if stake_text.casefold() in {"allin", "all-in", "vse", "všechno", "vše"}:
                        stake = balance
                    elif stake_text.isdigit():
                        stake = int(stake_text)
                    else:
                        stake = 0
                    if stake < 1:
                        response = "The minimum stake is 1 point. Type allin to wager your full balance."
                    elif stake > balance:
                        response = f"You and not have enough points. Your balance is {balance}, but you tried to bet {stake}."
                    else:
                        db.execute("UPDATE viewers SET points=points-? WHERE user_id=?", (stake, user_id))
                        db.execute(
                            "INSERT INTO vote_entries(round_id, user_id, username, option_key, stake, created_at) VALUES(?, ?, ?, ?, ?, ?)",
                            (vote["id"], user_id, username, option_key, stake, now),
                        )
                        response = ""
    if closing_notice:
        safe_send_chat(closing_notice)
    if response:
        safe_send_chat(response[:500])


def process_command(payload: dict[str, Any]) -> None:
    sender = user_info(payload)
    if not sender:
        return
    user_id, username = sender
    content = str(payload.get("content", "")).strip()
    if not content.startswith("!"):
        return
    pieces = content.split(maxsplit=1)
    command = pieces[0].lower()
    args = pieces[1] if len(pieces) > 1 else ""
    settings = config()
    commands = settings.get("commands", {})
    if command == "!vote":
        place_vote(user_id, username, args)
        return
    if command == "!heist":
        if args.strip():
            safe_send_chat(render_heist_message("usage"))
            return
        join_heist(user_id, username, payload)
        return
    if command == "!duel":
        challenge_duel(user_id, username, args)
        return
    if command == "!accept":
        accept_duel(user_id, username, args)
        return
    if command == "!dice":
        play_dice_game(user_id, username, args, payload)
        return
    if command == "!roulette":
        if args.strip():
            safe_send_chat("Usage: !roulette")
            return
        start_roulette(user_id, username)
        return
    if command == "!bet":
        place_roulette_bet(user_id, username, args)
        return
    if command == "!resetroulette":
        if not is_streamer_account(user_id, username):
            return
        if args.strip():
            safe_send_chat("Usage: !resetroulette")
            return
        with DB_LOCK, connect() as db:
            db.execute("BEGIN IMMEDIATE")
            active = db.execute("SELECT id FROM roulette_rounds WHERE status='open' LIMIT 1").fetchone()
            if active:
                response = "Roulette cannot be reset while bets are open. Try again after the round closes."
            else:
                previous = db.execute("SELECT id FROM roulette_rounds ORDER BY id DESC LIMIT 1").fetchone()
                if previous:
                    db.execute("UPDATE roulette_rounds SET started_at=0 WHERE id=?", (previous["id"],))
                response = "Roulette cooldown was reset. You can start a new round with !roulette."
        safe_send_chat(response)
        return
    if command == "!resetcd":
        if not is_channel_moderator(payload, user_id):
            return
        target_name = args.strip().lstrip("@").strip()
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,40}", target_name):
            safe_send_chat("Usage: !resetcd username")
            return
        with DB_LOCK, connect() as db:
            target = db.execute(
                "SELECT user_id, username FROM viewers WHERE username=? COLLATE NOCASE",
                (target_name,),
            ).fetchone()
            if target:
                target_id = str(target["user_id"])
                db.execute("DELETE FROM command_cooldowns WHERE user_id=?", (target_id,))
                db.execute("DELETE FROM minigame_cooldowns WHERE user_id=?", (target_id,))
                db.execute("DELETE FROM duel_participant_cooldowns WHERE user_id=?", (target_id,))
        if target:
            safe_send_chat(f"Cooldowns for @{target['username']} have been reset.")
        else:
            safe_send_chat(f"User @{target_name} is not on the points leaderboard yet.")
        return
    if command == "!permit":
        if not is_channel_moderator(payload, user_id):
            return
        target_name = args.strip().lstrip("@").strip()
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,40}", target_name):
            safe_send_chat("Usage: !permit username")
            return
        now = time.monotonic()
        with CHAT_MODERATION_LOCK:
            for expired_name, expires_at in list(LINK_PERMITS.items()):
                if expires_at <= now:
                    LINK_PERMITS.pop(expired_name, None)
            LINK_PERMITS[target_name.casefold()] = now + 60
        safe_send_chat(f"@{target_name} can post links for 1 minute.")
        return
    if command == "!addpoints":
        sender_data = payload.get("sender", {})
        identity = sender_data.get("identity") if isinstance(sender_data, dict) else None
        badges = identity.get("badges", []) if isinstance(identity, dict) else []
        broadcaster = payload.get("broadcaster", {})
        is_owner = isinstance(broadcaster, dict) and str(broadcaster.get("user_id", "")) == user_id
        is_moderator = any(isinstance(badge, dict) and str(badge.get("type", "")).lower() in {"moderator", "broadcaster"} for badge in badges)
        parts = args.split(maxsplit=1)
        target_name = parts[0].lstrip("@").strip() if parts else ""
        amount = int(parts[1]) if len(parts) == 2 and parts[1].isdigit() else None
        status_code = "success"
        new_balance: int | None = None
        with DB_LOCK, connect() as db:
            target = None
            if not (is_owner or is_moderator):
                status_code = "rejected_non_mod"
            elif len(parts) != 2 or amount is None or not target_name:
                status_code = "invalid_usage"
            elif not 1 <= amount <= 100000:
                status_code = "invalid_amount"
            else:
                target = db.execute("SELECT user_id, username FROM viewers WHERE username=? COLLATE NOCASE", (target_name,)).fetchone()
                broadcaster_info = payload.get("broadcaster", {})
                if not target and isinstance(broadcaster_info, dict):
                    broadcaster_name = str(broadcaster_info.get("username", ""))
                    broadcaster_slug = str(broadcaster_info.get("channel_slug", ""))
                    valid_broadcaster_names = {
                        KICK_CHANNEL_SLUG.casefold(),
                        KICK_CHANNEL_SLUG.replace("-", "_").casefold(),
                        broadcaster_name.casefold(),
                        broadcaster_slug.casefold(),
                    }
                    broadcaster_id = broadcaster_info.get("user_id") or BROADCASTER_ID
                    if target_name.casefold() in valid_broadcaster_names and broadcaster_id:
                        db.execute(
                            "INSERT OR IGNORE INTO viewers(user_id, username) VALUES(?, ?)",
                            (str(broadcaster_id), broadcaster_name or target_name),
                        )
                        target = db.execute(
                            "SELECT user_id, username FROM viewers WHERE user_id=?",
                            (str(broadcaster_id),),
                        ).fetchone()
                if not target:
                    status_code = "target_not_found"
            if status_code == "success" and target:
                db.execute("UPDATE viewers SET points=points+? WHERE user_id=?", (amount, target["user_id"]))
                new_balance = int(db.execute("SELECT points FROM viewers WHERE user_id=?", (target["user_id"],)).fetchone()["points"])
            db.execute(
                "INSERT INTO addbod_audit(command, actor_id, actor_username, target_id, target_username, points, status, created_at) "
                "VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                (command, user_id, username, str(target["user_id"]) if target else None,
                 str(target["username"]) if target else (target_name or None), amount, status_code, datetime.now(timezone.utc).isoformat()),
            )
            db.execute("DELETE FROM addbod_audit WHERE id NOT IN (SELECT id FROM addbod_audit ORDER BY id DESC LIMIT 5000)")
        if status_code == "success" and target and new_balance is not None:
            safe_send_chat(f"@{username} awarded {amount} points to {target['username']}. Their new balance is {new_balance} points.")
        elif status_code == "target_not_found":
            safe_send_chat(f"User {target_name} is not on the points leaderboard yet.")
        elif status_code == "invalid_usage":
            safe_send_chat("Usage: !addpoints username amount.")
        elif status_code == "invalid_amount":
            safe_send_chat("Amount must be between 1 and 100000 points.")
        return

    if command == "!top":
        leaders = top_viewers(5)
        ranking = " | ".join(f"{i}. {row['username']} ({row['points']})" for i, row in enumerate(leaders, 1)) or "No points yet"
    else:
        ranking = ""
    if command in commands:
        if not commands[command].get("enabled", True):
            return
        response = str(commands[command].get("response", ""))
    elif command == "!donate":
        response = "Thanks for supporting the stream! {tips_url}"
    elif command == "!top":
        response = "Leaderboard: {leaderboard}"
    elif command == "!profile":
                response = "@{username}: {points} {points_word} · watch time {watchtime} · rank {rank}."
    else:
        return
    command_config = commands.get(command, {})
    default_cooldown = 30 if command == "!profile" else 0
    cooldown_seconds = max(0, min(86400, int(command_config.get("cooldownSeconds", default_cooldown))))
    if not is_channel_moderator(payload, user_id) and command_cooldown_active(command, user_id, cooldown_seconds):
        return
    try:
        current_points = viewer_points(user_id)
        watchtime = format_watchtime(viewer_watchtime_minutes(user_id, username))
        safe_send_chat(response.format(
            username=username,
            points=current_points,
            points_word=points_word(current_points),
            watchtime=watchtime,
            rank=viewer_rank(current_points)["name"],
            leaderboard=ranking,
            tips_url=settings.get("tipsUrl", ""),
            args=args,
        ))
    except (KeyError, ValueError, IndexError) as exc:
        print(f"Invalid command response for {command}: {exc}")


def handle_channel_reward_redemption(payload: dict[str, Any]) -> str | None:
    redemption_id = str(payload.get("id") or "").strip()
    status = str(payload.get("status") or "").strip().lower()
    reward = payload.get("reward") if isinstance(payload.get("reward"), dict) else {}
    title = str(reward.get("title") or "").strip()
    normalized_title = title.casefold()
    if not redemption_id or not normalized_title.startswith("redeem for ") or "point" not in normalized_title:
        return None
    try:
        kick_cost = int(reward.get("cost", 0) or 0)
    except (TypeError, ValueError):
        return None
    if kick_cost <= 0 or kick_cost % 10:
        print(f"Ignored Kick reward redemption {redemption_id}: cost must be a positive multiple of 10")
        return None
    if status == "pending":
        # The bot OAuth account is not the broadcaster. Wait for Kick to mark
        # this redemption accepted (or configure the reward to skip its queue).
        print(f"Kick pizza reward redemption {redemption_id} is pending; waiting for accepted status")
        return None
    if status != "accepted":
        return None
    redeemer = user_info(payload, "redeemer")
    if not redeemer:
        print(f"Ignored Kick reward redemption {redemption_id}: redeemer identity missing")
        return None
    user_id, username = redeemer
    pizza_points = kick_cost // 10
    inserted = False
    with DB_LOCK, connect() as db:
        inserted = db.execute(
            "INSERT OR IGNORE INTO kick_reward_redemptions "
            "(redemption_id, user_id, username, reward_title, kick_cost, pizza_points, processed_at) "
            "VALUES(?, ?, ?, ?, ?, ?, ?)",
            (redemption_id, user_id, username, title, kick_cost, pizza_points, datetime.now(timezone.utc).isoformat()),
        ).rowcount == 1
        if inserted and not ignored_for_points(user_id, username):
            add_points(db, user_id, username, pizza_points, reward_source=f"Kick reward: {title}")
    if not inserted or ignored_for_points(user_id, username):
        return None
    return render_event_message("channelReward", username=username, reward=title, points=pizza_points)


def handle_event(event_type: str, payload: dict[str, Any]) -> None:
    if event_type == "channel.reward.redemption.updated":
        thank_you = handle_channel_reward_redemption(payload)
        if thank_you:
            safe_send_chat(thank_you)
        return
    if event_type == "livestream.status.updated":
        refresh_stream_status()
        return
    moderated = False
    if event_type == "chat.message.sent":
        try:
            moderated = moderate_chat_message(payload)
        except Exception as exc:
            print(f"Chat moderation processing failed: {exc}")
    point_config = config().get("points", {})
    now = datetime.now(timezone.utc).isoformat()
    thank_you: str | None = None
    with DB_LOCK, connect() as db:
        if event_type == "chat.message.sent":
            sender = user_info(payload)
            if sender and not ignored_for_points(*sender):
                merge_botrix_placeholder(db, *sender)
            if sender and not ignored_for_points(*sender) and is_stream_live() and not moderated:
                user_id, username = sender
                watchtime_rules = config().get("watchtime", {})
                watchtime_interval = max(1, int(watchtime_rules.get("intervalMinutes", 5))) * 60
                watchtime_bucket = int(time.time() // watchtime_interval) * watchtime_interval
                db.execute(
                    "INSERT INTO watchtime_presence_windows(user_id, username, bucket_start, is_subscriber) VALUES(?, ?, ?, ?) "
                    "ON CONFLICT(user_id, bucket_start) DO UPDATE SET username=excluded.username, is_subscriber=excluded.is_subscriber",
                    (user_id, username, watchtime_bucket, int(is_subscriber(payload))),
                )
                db.execute(
                    "INSERT INTO viewers(user_id, username) VALUES(?, ?) "
                    "ON CONFLICT(user_id) DO UPDATE SET username=excluded.username",
                    (user_id, username),
                )
                imported_watchtime = db.execute(
                    "SELECT imported_minutes FROM botrix_watchtime_imports WHERE username_key=? AND applied_to_user_id IS NULL",
                    (username.casefold(),),
                ).fetchone()
                if imported_watchtime:
                    db.execute(
                        "UPDATE viewers SET watchtime_minutes=watchtime_minutes+? WHERE user_id=?",
                        (int(imported_watchtime["imported_minutes"]), user_id),
                    )
                    db.execute(
                        "UPDATE botrix_watchtime_imports SET applied_to_user_id=? WHERE username_key=? AND applied_to_user_id IS NULL",
                        (user_id, username.casefold()),
                    )
                db.execute(
                    "UPDATE viewers SET messages=messages+1, last_message_at=? WHERE user_id=?",
                    (now, user_id),
                )
                increment_timer_messages(db)
        elif event_type == "channel.followed":
            follower = user_info(payload, "follower") or user_info(payload, "sender")
            if follower:
                first_follow = db.execute(
                    "INSERT OR IGNORE INTO follow_awards(user_id, username, awarded_at) VALUES(?, ?, ?)",
                    (follower[0], follower[1], now),
                ).rowcount == 1
                if first_follow:
                    add_points(db, *follower, int(point_config.get("follow", 10)), "follows", reward_source="Follow")
                if first_follow and not ignored_for_points(*follower):
                    thank_you = render_event_message("follow", username=follower[1])
        elif event_type in {"channel.subscription.new", "channel.subscription.renewal"}:
            subscriber = user_info(payload, "subscriber") or user_info(payload, "sender")
            if subscriber:
                key = "subscriptionNew" if event_type.endswith(".new") else "subscriptionRenewal"
                subscription_points = int(point_config.get(key, 100))
                reward_source = "New subscription" if key == "subscriptionNew" else "Subscription renewal"
                add_points(db, *subscriber, subscription_points, "subscriptions", reward_source=reward_source)
                if not ignored_for_points(*subscriber):
                    if key == "subscriptionNew":
                        thank_you = render_event_message("subscription", username=subscriber[1])
                    else:
                        try:
                            months = max(1, int(payload.get("duration", 1) or 1))
                        except (TypeError, ValueError):
                            months = 1
                        thank_you = render_event_message(
                            "renewal",
                            username=subscriber[1],
                            months=months,
                            month_word=english_month_word(months),
                            points=subscription_points,
                            points_word=points_word(subscription_points),
                        )
        elif event_type == "channel.subscription.gifts":
            gifter = user_info(payload, "gifter")
            if gifter:
                gifts = payload.get("giftees") or []
                if not isinstance(gifts, list):
                    gifts = []
                count = max(1, len(gifts))
                points_per_gift = int(point_config.get("giftedSubscription", 100))
                value = points_per_gift * count
                user_id, username = gifter
                add_points(db, user_id, username, value, "gifted_subscriptions", count, "Gifted subscription")
                recipients = [
                    "@" + str(gift["username"])
                    for gift in gifts
                    if isinstance(gift, dict) and gift.get("username")
                ]
                if not recipients:
                    recipient_text = "an anonymous viewer"
                elif len(recipients) <= 3:
                    recipient_text = ", ".join(recipients)
                else:
                    recipient_text = ", ".join(recipients[:3]) + f" and {len(recipients) - 3} more"
                if not ignored_for_points(user_id, username):
                    thank_you = render_event_message(
                        "giftedSubscription",
                        username=username,
                        recipient=recipient_text,
                        count_label=gifted_subscription_label(count),
                        points=value,
                        points_word=points_word(value),
                    )
        elif event_type == "kicks.gifted":
            giver = user_info(payload)
            gift = payload.get("gift") if isinstance(payload.get("gift"), dict) else {}
            if giver:
                amount = int(gift.get("amount", 0) or 0)
                value = amount * int(point_config.get("kicksGiftedPerKick", 1))
                add_points(db, *giver, value, "kicks", amount, "Kicks")
                if amount > 0 and not ignored_for_points(*giver):
                    thank_you = render_event_message("kicks", username=giver[1], count=amount)
    if thank_you:
        safe_send_chat(thank_you)
    if event_type == "chat.message.sent" and not moderated:
        process_command(payload)
        if is_stream_live():
            maybe_fire_timers()


def botrix_donor_name(data: dict[str, Any]) -> str:
    provider_labels = {"anonymous", "guest"}
    for key in ("donor_username", "donorUsername", "username", "user_name", "userName", "donor_name", "donorName", "display_name", "displayName", "donor", "sender", "user", "name"):
        value = data.get(key)
        if isinstance(value, dict):
            value = value.get("username") or value.get("name") or value.get("display_name")
        if not isinstance(value, (str, int)):
            continue
        candidate = str(value).strip().lstrip("@")[:40]
        if candidate and candidate.casefold() not in provider_labels:
            return candidate
    return ""


@app.post("/webhook/botrix/donation")
async def botrix_donation_webhook(request: Request) -> dict[str, Any]:
    if not BOTRIX_DONATION_TOKEN:
        raise HTTPException(503, "BotRix donation integration is not configured")
    try:
        data = await request.json()
    except Exception as exc:
        raise HTTPException(400, "Invalid JSON") from exc
    if not isinstance(data, dict) or not hmac.compare_digest(str(data.get("token", "")), BOTRIX_DONATION_TOKEN):
        raise HTTPException(401, "Invalid integration token")
    event_id = str(data.get("event_id", "")).strip()[:128]
    username = botrix_donor_name(data)
    raw_amount = str(data.get("amount", "")).strip().replace("\u00a0", " ")
    currency = str(data.get("currency", "")).strip().upper()
    if not event_id:
        raise HTTPException(400, "Missing event ID")
    if currency != "CZK":
        raise HTTPException(400, "Only CZK donations can be converted to points")
    match = re.fullmatch(r"(?:Kč\s*)?([0-9]{1,9}(?:[.,][0-9]{1,2})?)(?:\s*(?:Kč|CZK|Kc))?", raw_amount, re.IGNORECASE)
    if not match:
        raise HTTPException(400, "Donation amount must be a number of CZK")
    try:
        amount_czk = Decimal(match.group(1).replace(",", "."))
    except InvalidOperation as exc:
        raise HTTPException(400, "Invalid donation amount") from exc
    if not amount_czk.is_finite() or amount_czk <= 0 or amount_czk > Decimal("1000000"):
        raise HTTPException(400, "Donation amount is outside the supported range")
    donation_rate = int(config().get("points", {}).get("donationPerKc", 1))
    points = int((amount_czk * Decimal(donation_rate)).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
    if points < 0:
        raise HTTPException(400, "Invalid donation reward")

    anonymous = not username
    if not username:
        username = "Anonymous donor"
    donor_id: str | None = None
    unlinked = False
    with DB_LOCK, connect() as db:
        inserted = db.execute(
            "INSERT OR IGNORE INTO botrix_donation_events(event_id, username, amount_czk, created_at) VALUES(?, ?, ?, ?)",
            (event_id, username, str(amount_czk), datetime.now(timezone.utc).isoformat()),
        ).rowcount
        if not inserted:
            return {"ok": True, "duplicate": True}
        if not anonymous:
            if username.casefold() == "botrix":
                viewer = db.execute("SELECT user_id FROM viewers WHERE user_id=?", (BOTRIX_VIEWER_ID,)).fetchone()
            else:
                viewer = db.execute(
                    "SELECT user_id FROM viewers WHERE username=? COLLATE NOCASE AND user_id NOT LIKE 'botrix:%' LIMIT 1",
                    (username,),
                ).fetchone()
            if viewer:
                donor_id = str(viewer["user_id"])
            else:
                unlinked = True
            if donor_id:
                add_points(db, donor_id, username, points, reward_source="Donation")
        db.execute("DELETE FROM botrix_donation_events WHERE rowid NOT IN (SELECT rowid FROM botrix_donation_events ORDER BY rowid DESC LIMIT 5000)")

    if anonymous:
        safe_send_chat(render_event_message("anonymousDonation", amount=amount_czk))
        return {"ok": True, "points": 0, "anonymous": True}
    if unlinked or not donor_id:
        safe_send_chat(render_event_message("unlinkedDonation", username=username, amount=amount_czk))
        return {"ok": True, "points": 0, "unlinked": True, "username": username}
    if ignored_for_points(donor_id, username) and not (donor_id == BOTRIX_VIEWER_ID and username.casefold() == "botrix"):
        safe_send_chat(render_event_message("unlinkedDonation", username=username, amount=amount_czk))
        return {"ok": True, "points": 0, "excluded": True}
    safe_send_chat(render_event_message("donation", username=username, points=points, amount=amount_czk))
    return {"ok": True, "points": points, "username": username}


@app.post("/webhook/kick")
async def kick_webhook(
    request: Request,
    message_id: str | None = Header(default=None, alias="Kick-Event-Message-Id"),
    timestamp: str | None = Header(default=None, alias="Kick-Event-Message-Timestamp"),
    signature: str | None = Header(default=None, alias="Kick-Event-Signature"),
    event_type: str | None = Header(default=None, alias="Kick-Event-Type"),
) -> dict[str, bool]:
    body = await request.body()
    if not verify_webhook(message_id, timestamp, signature, body):
        raise HTTPException(status_code=401, detail="Invalid Kick webhook signature")
    if not event_type:
        raise HTTPException(status_code=400, detail="Missing Kick-Event-Type")
    try:
        event_payload = json.loads(body)
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=400, detail="Invalid event JSON") from exc
    with DB_LOCK, connect() as db:
        try:
            db.execute(
                "INSERT INTO processed_events(message_id, event_type, processed_at) VALUES(?, ?, ?)",
                (message_id, event_type, datetime.now(timezone.utc).isoformat()),
            )
        except sqlite3.IntegrityError:
            return {"ok": True}
        own_id = event_payload.get("message_id") if isinstance(event_payload, dict) else None
        if own_id and db.execute("SELECT 1 FROM own_messages WHERE message_id=?", (str(own_id),)).fetchone():
            db.execute("DELETE FROM own_messages WHERE message_id=?", (str(own_id),))
            return {"ok": True}
    try:
        await asyncio.to_thread(handle_event, event_type, event_payload)
    except Exception as exc:
        with DB_LOCK, connect() as db:
            db.execute("DELETE FROM processed_events WHERE message_id=?", (message_id,))
        print(f"Event processing error ({event_type}): {exc}")
        raise HTTPException(status_code=500, detail="Event processing failed") from exc
    return {"ok": True}


@app.get("/api/stats")
def stats() -> dict[str, Any]:
    exclusion, params = ignored_viewer_clause()
    with connect() as db:
        totals = db.execute(
            "SELECT COUNT(*) AS viewers, COALESCE(SUM(points),0) AS points, "
            "COALESCE(SUM(messages),0) AS messages, COALESCE(SUM(follows),0) AS follows, "
            "COALESCE(SUM(subscriptions),0) AS subscriptions, "
            "COALESCE(SUM(gifted_subscriptions),0) AS gifted_subscriptions, "
            f"COALESCE(SUM(kicks),0) AS kicks, COALESCE(SUM(watchtime_minutes),0) AS watchtime_minutes FROM viewers WHERE {exclusion}",
            params,
        ).fetchone()
        leaders = db.execute(
            "SELECT username, points, messages, follows, subscriptions, gifted_subscriptions, kicks "
            f"FROM viewers WHERE {exclusion} ORDER BY points DESC, username COLLATE NOCASE LIMIT 20",
            params,
        ).fetchall()
    return {"totals": dict(totals), "top": [dict(row) for row in leaders]}


@app.get("/api/live-status")
def public_live_status() -> dict[str, Any]:
    return stream_status_snapshot()


@app.get("/api/leaderboard")
def leaderboard(limit: int = 100, offset: int = 0, q: str = "") -> dict[str, Any]:
    limit = max(1, min(5000, limit))
    offset = max(0, offset)
    query = f"%{q.strip()}%"
    exclusion, params = ignored_viewer_clause()
    with connect() as db:
        total = db.execute(f"SELECT COUNT(*) AS n FROM viewers WHERE username LIKE ? AND {exclusion}", (query, *params)).fetchone()["n"]
        rows = db.execute(
            f"SELECT username, points, watchtime_minutes FROM viewers WHERE username LIKE ? AND {exclusion} "
            "ORDER BY points DESC, username COLLATE NOCASE LIMIT ? OFFSET ?",
            (query, *params, limit, offset),
        ).fetchall()
    items = []
    for row in rows:
        item = dict(row)
        item["rank"] = viewer_rank(int(item["points"]))["name"]
        items.append(item)
    return {"total": total, "items": items, "limit": limit, "offset": offset}


@app.get("/api/ranks")
def public_ranks() -> dict[str, Any]:
    return {"items": configured_ranks()}


@app.get("/api/public-commands")
def public_commands() -> dict[str, Any]:
    builtins = [
        ("!profile", "Shows points, watch time, and rank.", "Everyone"),
        ("!donate", "Shows the stream support link.", "Everyone"),
    ]
    games = minigame_settings()
    minigames = [
        ("!duel username amount", f"Challenge a viewer to a duel for points. Cooldown after a completed duel: {duration_label(games['duel']['restCooldownSeconds'])}.", "Everyone"),
        ("!accept", f"Accept a pending duel. Cooldown after a completed duel: {duration_label(games['duel']['restCooldownSeconds'])}.", "Challenged player"),
        ("!dice bet number", f"Bet points on the sum of two dice. Cooldown: {duration_label(games['dice']['cooldownSeconds'])}.", "Everyone"),
        ("!roulette", f"Open roulette betting. Cooldown after a completed round: {duration_label(games['roulette']['globalCooldownSeconds'])}; if there are too few players: {duration_label(games['roulette']['insufficientPlayersCooldownSeconds'])}.", "Everyone"),
        ("!bet bet choice", "Bet points on a color or number in the open roulette round.", "Everyone"),
        ("!vote 1/2 amount|allin", "Bet points on one of the two options in an open poll. Your vote cannot be changed.", "Everyone"),
        ("!heist", f"Join the automatic heist for random loot worth {games['heist']['minPrize']}–{games['heist']['maxPrize']} points. Every {duration_label(games['heist']['intervalSeconds'])} of live stream time; {games['heist']['minPlayers']}–{games['heist']['maxPlayers']} participants.", "Everyone"),
    ]
    settings = config().get("commands", {})
    items = []
    for command, description, access in builtins:
        item = settings.get(command, {}) if isinstance(settings, dict) else {}
        enabled = item.get("enabled", True) if isinstance(item, dict) else True
        visible = item.get("showPublicly", True) if isinstance(item, dict) else True
        if enabled and visible:
            items.append({"command": command, "description": description, "access": access})
    known = {entry[0] for entry in builtins}
    for command, item in settings.items() if isinstance(settings, dict) else []:
        if command in known or not isinstance(item, dict) or not item.get("enabled", True) or not item.get("showPublicly", False):
            continue
        items.append({"command": command, "description": str(item.get("publicDescription", "")).strip(), "access": "Everyone"})
    return {
        "items": items,
        "minigames": [{"command": command, "description": description, "access": access} for command, description, access in minigames],
    }


@app.get("/profile", response_class=HTMLResponse)
def viewer_profile_page(request: Request) -> HTMLResponse:
    viewer = viewer_session(request)
    if not viewer:
        return RedirectResponse("/login/kick", status_code=303)
    csrf_js = json.dumps(viewer_csrf_token(viewer))
    page = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="theme-color" content="#080c15"><title>My Profile · Streamer</title><style>*{box-sizing:border-box}body{margin:0;min-height:100vh;background:#080c15 url('/wallpaper-games.png') center top/cover fixed;color:#f3f5f9;font:15px/1.55 Inter,Segoe UI,system-ui,sans-serif}body:before{content:"";position:fixed;inset:0;z-index:-1;background:linear-gradient(180deg,#080c1588,#080c15e8)}main{width:min(680px,calc(100% - 28px));margin:38px auto;padding:24px;border:1px solid #ffffff20;border-radius:14px;background:#101927ee;box-shadow:0 18px 60px #0007}a{color:#f4bd55;text-decoration:none}header{display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap}h1{margin:25px 0 5px;font-size:30px}p{color:#aebdd0}.field{display:grid;gap:7px;margin:18px 0}.field label{font-weight:750}.field input{width:100%;padding:12px;border:1px solid #34445d;border-radius:8px;background:#0b121e;color:#f3f5f9;font:inherit}.hint{font-size:13px;color:#91a2ba}.actions{display:flex;align-items:center;gap:14px;margin-top:22px}button{border:1px solid #f4bd5577;border-radius:8px;padding:11px 16px;background:linear-gradient(140deg,#19283c,#111a28);color:#f4d99f;font:inherit;font-weight:800;cursor:pointer}.status{min-height:24px;color:#77e4a5}.privacy{padding:12px 14px;border:1px solid #ffffff14;border-radius:8px;background:#111827ee;font-size:13px;color:#afbdd0}@media(max-width:540px){main{padding:18px}h1{font-size:25px}.actions{align-items:flex-start;flex-direction:column}}</style></head><body><main><header><a href="/">← Back to Homepage</a><span id="viewer"></span></header><h1>My Profile</h1><p>Add contact details so we can reach you about a shop reward.</p><div class="privacy">Your email and Discord name are private. Only you and administrators with shop order access can view them.</div><form id="profile-form"><div class="field"><label for="email">E-mail</label><input id="email" type="email" maxlength="254" autocomplete="email" placeholder="name@example.com"><span class="hint">Optional</span></div><div class="field"><label for="discord">Discord Name</label><input id="discord" maxlength="100" autocomplete="off" placeholder="for example: channel or channel#1234"><span class="hint">Optional</span></div><div class="actions"><button type="submit">Save Profile</button><span class="status" id="status" role="status"></span></div></form></main><script>const csrf=__CSRF__,form=document.querySelector('#profile-form'),statusBox=document.querySelector('#status');async function load(){const response=await fetch('/api/profile',{cache:'no-store'});if(!response.ok)throw Error('Could not load your profile. Sign in with Kick again.');const data=await response.json();document.querySelector('#viewer').textContent='@'+data.username;document.querySelector('#email').value=data.email||'';document.querySelector('#discord').value=data.discord_name||''}form.addEventListener('submit',async event=>{event.preventDefault();statusBox.textContent='Saving…';const response=await fetch('/api/profile',{method:'PUT',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify({email:document.querySelector('#email').value,discord_name:document.querySelector('#discord').value})});const data=await response.json().catch(()=>({}));statusBox.textContent=response.ok?'Profile saved.':(data.detail||'Could not save your changes.')});load().catch(error=>statusBox.textContent=error.message)</script></body></html>""".replace("__CSRF__", csrf_js)
    return HTMLResponse(page, headers={"Cache-Control": "private, no-store", "Vary": "Cookie"})


@app.get("/api/profile")
def viewer_profile_api(request: Request, response: Response) -> dict[str, str]:
    viewer = viewer_session(request)
    if not viewer:
        raise HTTPException(401, "Sign in with Kick.")
    response.headers["Cache-Control"] = "private, no-store"
    with connect() as db:
        row = db.execute("SELECT email, discord_name FROM viewers WHERE user_id=?", (viewer["id"],)).fetchone()
    return {
        "username": viewer["username"],
        "email": str(row["email"] or "") if row else "",
        "discord_name": str(row["discord_name"] or "") if row else "",
    }


@app.put("/api/profile")
async def save_viewer_profile(request: Request, response: Response) -> dict[str, Any]:
    viewer = viewer_session(request)
    if not viewer:
        raise HTTPException(401, "Sign in with Kick.")
    require_csrf(request, viewer_csrf_token(viewer))
    if int(request.headers.get("content-length", "0") or 0) > 4096:
        raise HTTPException(413, "Profile contains too much data.")
    try:
        data = await request.json()
    except Exception as exc:
        raise HTTPException(400, "Invalid profile data.") from exc
    if not isinstance(data, dict):
        raise HTTPException(400, "Invalid profile data.")
    email = data.get("email", "")
    discord_name = data.get("discord_name", "")
    if not isinstance(email, str) or not isinstance(discord_name, str):
        raise HTTPException(400, "Contact details must be text.")
    email = email.strip()
    discord_name = discord_name.strip()
    if len(email) > 254 or (email and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email)):
        raise HTTPException(400, "Enter a valid email address or leave the field empty.")
    if len(discord_name) > 100 or any(ord(char) < 32 or ord(char) == 127 for char in discord_name):
        raise HTTPException(400, "Discord name must be no longer than 100 characters.")
    with DB_LOCK, connect() as db:
        db.execute("INSERT OR IGNORE INTO viewers(user_id, username) VALUES(?, ?)", (viewer["id"], viewer["username"]))
        db.execute("UPDATE viewers SET email=?, discord_name=? WHERE user_id=?", (email or None, discord_name or None, viewer["id"]))
    response.headers["Cache-Control"] = "private, no-store"
    return {"ok": True, "email": email, "discord_name": discord_name}


@app.get("/", response_class=HTMLResponse)
def public_leaderboard(request: Request) -> HTMLResponse:
    viewer = viewer_session(request)
    if viewer:
        viewer_identity = html_lib.escape(viewer["username"])
        points = viewer_points(viewer["id"])
        if is_bot_connect_session(viewer):
            viewer_bar = f'<div class="viewer-area"><span>@{viewer_identity} · {points} {points_word(points)}</span><a href="/profile">Profile</a><a href="/admin">Connect Kick Account</a><a href="/logout">Log Out</a></div>'
        elif is_owner_session(viewer) or any(value in {"view", "edit"} for value in admin_permissions(viewer["id"], viewer["username"]).values()):
            viewer_bar = f'<div class="viewer-area"><span>@{viewer_identity} · {points} {points_word(points)}</span><a href="/profile">Profile</a><a href="/admin">Administration</a><a href="/logout">Log Out</a></div>'
        else:
            viewer_bar = (
                '<div class="viewer-area"><span>@' + viewer_identity +
                f' · {points} {points_word(points)}</span><a href="/profile">Profile</a><a href="/logout">Log Out</a></div>'
            )
    else:
        viewer_bar = '<a class="viewer-login" href="/login/kick">Sign In with Kick</a>'
    reward_button_html = '<button class="viewer-login reward-open" id="reward-open" type="button" hidden>🎁 Reward</button>' if viewer else ""
    reward_widget_html = ""
    if viewer:
        reward_widget_html = """<style>
.reward-dialog{width:min(440px,calc(100% - 28px));padding:0;border:1px solid #f4bd5577;border-radius:14px;background:#101927;color:#f3f5f9;box-shadow:0 24px 80px #000b}
.reward-dialog::backdrop{background:#03060bcc;backdrop-filter:blur(4px)}
.reward-head{display:flex;justify-content:space-between;align-items:center;padding:16px 20px;border-bottom:1px solid #ffffff18}
.reward-head h2{margin:0;color:#f4bd55}.reward-close{border:0;background:none;color:#dce7f4;font-size:24px;cursor:pointer}
.reward-body{padding:20px}.reward-body p{color:#aebdd0}.reward-form{display:flex;gap:8px;flex-wrap:wrap}
.reward-code-input{flex:1;min-width:160px;padding:12px;border:1px solid #34445d;border-radius:8px;background:#0b121e;color:#fff;font:800 20px/1.2 ui-monospace,monospace;letter-spacing:.18em;text-transform:uppercase}
.reward-submit{padding:11px 15px;border:1px solid #f4bd5577;border-radius:8px;background:#f4bd55;color:#16130d;font-weight:850;cursor:pointer}
.reward-status{min-height:24px;color:#78e6a4;margin-top:12px}
</style><dialog class="reward-dialog" id="reward-dialog"><header class="reward-head"><h2>Hourly Reward</h2><button class="reward-close" id="reward-close" type="button" aria-label="Close">×</button></header><div class="reward-body"><p>Watch the OBS overlay and enter the code here within 60 seconds. The first correct entry earns points.</p><form class="reward-form" id="reward-form"><input class="reward-code-input" id="reward-code" maxlength="5" minlength="5" pattern="[A-Za-z0-9]{5}" autocomplete="off" autocapitalize="characters" aria-label="Five-character code" required><button class="reward-submit" id="reward-submit" type="submit">Redeem</button></form><div class="reward-status" id="reward-status" role="status"></div></div></dialog><script>
const rewardCsrf=__REWARD_CSRF__,rewardButton=document.querySelector('#reward-open'),rewardDialog=document.querySelector('#reward-dialog'),rewardForm=document.querySelector('#reward-form'),rewardInput=document.querySelector('#reward-code'),rewardStatus=document.querySelector('#reward-status'),rewardSubmit=document.querySelector('#reward-submit');
document.querySelector('#reward-close').addEventListener('click',()=>rewardDialog.close());
rewardButton.addEventListener('click',()=>{rewardStatus.textContent='';rewardInput.value='';rewardInput.disabled=false;rewardSubmit.disabled=false;rewardDialog.showModal();rewardInput.focus()});
async function refreshRewardButton(){try{const response=await fetch('/api/reward/status',{cache:'no-store'});if(!response.ok)return;const data=await response.json();rewardButton.hidden=!data.active;if(data.active)rewardButton.textContent='🎁 Reward · '+data.seconds_remaining+' s';else if(rewardDialog.open)rewardStatus.textContent='This reward has expired.'}catch{}}
rewardForm.addEventListener('submit',async event=>{event.preventDefault();rewardSubmit.disabled=true;rewardStatus.textContent='Verifying code…';try{const response=await fetch('/api/reward/claim',{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':rewardCsrf},body:JSON.stringify({code:rewardInput.value.trim().toUpperCase()})});const data=await response.json().catch(()=>({}));if(!response.ok)throw new Error(data.detail||'Could not redeem the code.');rewardStatus.textContent='Congratulations! You received '+Number(data.points).toLocaleString('en-US')+' points.';rewardButton.hidden=true;rewardInput.disabled=true;setTimeout(()=>rewardDialog.close(),4500)}catch(error){rewardStatus.textContent=error.message;rewardInput.select()}finally{rewardSubmit.disabled=false}});
refreshRewardButton();setInterval(refreshRewardButton,3000);
</script>""".replace("__REWARD_CSRF__", json.dumps(viewer_csrf_token(viewer)))
    live_status = stream_status_snapshot()["status"]
    live_labels = {"live": "LIVE", "offline": "OFFLINE", "unknown": "CHECKING STATUS"}
    live_status_bar = (
        f'<a class="live-pill {live_status}" id="live-status" data-status="{live_status}" '
        f'href="https://kick.com/{html_lib.escape(KICK_CHANNEL_SLUG, quote=True)}" '
        f'target="_blank" rel="noopener noreferrer" aria-label="Open {html_lib.escape(KICK_STREAMER_USERNAME or KICK_CHANNEL_SLUG, quote=True)} on Kick">'
        f'<span class="live-dot" aria-hidden="true"></span><span class="live-label">{live_labels[live_status]}</span>'
        f'<span class="live-channel">{html_lib.escape(KICK_STREAMER_USERNAME or KICK_CHANNEL_SLUG)}</span></a>'
    )
    html = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="theme-color" content="#080c15"><link rel="icon" type="image/svg+xml" href="/favicon.svg"><title>Your Stream · Community Dashboard</title><style>
    :root{color-scheme:dark;--bg:#080c15;--panel:#111827;--panel2:#151f31;--line:#26344a;--gold:#f4bd55;--cyan:#5ce3ee;--muted:#91a2ba;--text:#f3f5f9}*{box-sizing:border-box}body{margin:0;background-color:var(--bg);background-image:linear-gradient(180deg,rgba(5,8,14,.2) 0%,rgba(5,8,14,.35) 54%,rgba(8,12,21,.65) 100%),url('/wallpaper-games.png');background-position:center,center top;background-size:cover,cover;background-attachment:fixed,fixed;color:var(--text);font:15px/1.5 Inter,Segoe UI,system-ui,sans-serif;min-height:100vh}.wrap{max-width:1120px;margin:auto;padding:28px 22px 70px}.topbar{display:flex;align-items:center;justify-content:flex-start;border-bottom:1px solid #ffffff18;padding:6px 0 20px}.brand{font-weight:900;letter-spacing:.18em;text-transform:uppercase;font-size:13px}.brand b{color:var(--gold)}.live{color:#b6c4d6;font-size:12px;letter-spacing:.12em;text-transform:uppercase}.viewer-area{display:flex;align-items:center;gap:14px;color:#d7e2f0;font-size:13px}.viewer-area a,.viewer-login{color:var(--gold);text-decoration:none;border:1px solid #f4bd5540;border-radius:7px;padding:7px 11px;font-weight:750}.viewer-area a:hover,.viewer-login:hover{background:#f4bd5515}.hero{padding:52px 0 34px;position:relative}.eyebrow{color:var(--cyan);letter-spacing:.22em;font-size:11px;font-weight:800;text-transform:uppercase}.hero h1{font-size:clamp(38px,7vw,76px);line-height:.98;letter-spacing:-.055em;margin:14px 0 12px;text-transform:uppercase}.hero h1 span{color:var(--gold)}.hero p{color:var(--muted);margin:0;max-width:620px}.controls{display:flex;gap:10px;align-items:center;margin:20px 0 22px}.search{background:#0d1420;border:1px solid var(--line);border-radius:8px;color:var(--text);padding:12px 14px;width:min(380px,100%);outline:none}.search:focus{border-color:var(--cyan)}.count{color:var(--muted);font-size:13px;margin-left:auto}.podium{display:grid;grid-template-columns:1fr 1.12fr 1fr;gap:14px;align-items:end;margin:18px 0 30px}.pod{position:relative;overflow:hidden;background:linear-gradient(145deg,#1a2940,#101722 68%);border:1px solid #ffffff16;border-radius:12px;padding:24px 18px 20px;min-height:155px;clip-path:polygon(0 0,calc(100% - 16px) 0,100% 16px,100% 100%,0 100%)}.pod.first{min-height:184px;border-color:#f4bd5570;background:linear-gradient(145deg,#3b3322,#141923 72%)}.rank{font-size:12px;letter-spacing:.15em;color:var(--muted);text-transform:uppercase}.pod .name{font-weight:850;font-size:clamp(17px,2.5vw,25px);margin:20px 0 3px;overflow-wrap:anywhere}.pod.first .name{color:var(--gold)}.pts{font-variant-numeric:tabular-nums;color:#d9e5f2}.pts b{font-size:20px;color:var(--text)}.tablebox{background:#0e1520cc;border:1px solid #ffffff13;border-radius:12px;overflow:hidden}.tablehead,.row{display:grid;grid-template-columns:54px minmax(120px,1fr) minmax(110px,160px) minmax(110px,160px) minmax(100px,150px);align-items:center;gap:12px;padding:14px 20px}.tablehead{font-size:11px;text-transform:uppercase;letter-spacing:.16em;color:var(--muted);background:#111827ee;border-bottom:1px solid #ffffff12}.row{border-bottom:1px solid #ffffff0c}.row:last-child{border:0}.row:hover{background:#111827ee}.num{color:#8394aa;font-variant-numeric:tabular-nums}.player{font-weight:700;overflow-wrap:anywhere}.watchtime-public{text-align:right;font-variant-numeric:tabular-nums}.points{text-align:right;font-weight:800;font-variant-numeric:tabular-nums;color:var(--cyan)}.empty{padding:35px;text-align:center;color:var(--muted)}footer{margin-top:18px;color:#65758b;font-size:12px;display:flex;justify-content:space-between}.adminlink{color:#788ba5;text-decoration:none}.adminlink:hover{color:var(--cyan)}@media(max-width:650px){.wrap{padding:18px 14px 50px}.hero{padding-top:40px}.podium{gap:7px}.pod{padding:16px 11px;min-height:132px}.pod.first{min-height:158px}.tablehead,.row{grid-template-columns:30px minmax(80px,1fr) 90px 88px 90px;padding:10px 7px;font-size:11px}.controls{flex-wrap:wrap}.count{margin-left:0;width:100%}.topbar{gap:10px}.viewer-area{font-size:11px;gap:7px}.viewer-area a,.viewer-login{padding:6px 8px}}
    </style></head><body><main class="wrap"><header class="topbar"><div class="brand">KICKBOT <b>·</b> STREAM COMMUNITY</div><div class="live">● Community Points</div></header><section class="hero"><h1>Streamer <span>Streamer</span></h1><p>Points, mini-games, and stream information in one place.</p><nav class="info-nav" aria-label="Main navigation"><button type="button" data-open-dialog="points-dialog">How to Earn Points</button><button type="button" data-open-dialog="games-dialog">Mini-games</button><button type="button" data-open-dialog="setup-dialog">Stream setup</button><button type="button" data-open-dialog="ranks-dialog">Ranks</button><button type="button" data-open-dialog="commands-dialog">Commands</button><a href="/shop" class="shop-nav-link">Shop</a></nav></section><section class="podium" id="podium"></section><h2 class="hall-title">Leaderboard <span></span></h2><div class="controls"><input class="search" id="search" placeholder="Search viewers…" autocomplete="off"><div class="count" id="count">Loading leaderboard…</div></div><section class="tablebox"><div class="tablehead"><div>#</div><div>Viewer</div><div>Rank</div><div style="text-align:right">Watch Time</div><div style="text-align:right">Points</div></div><div id="rows"></div></section><nav class="pagination" aria-label="Leaderboard pagination"><button id="page-prev" class="page-btn" type="button" disabled>← Previous</button><span id="page-label" class="page-label">Page 1 of 1</span><button id="page-next" class="page-btn" type="button" disabled>Next →</button></nav><footer><span>KICKBOT · Community Statistics</span><a class="adminlink" href="/admin">Administration</a></footer></main><script>
    const PAGE_SIZE=20;
    const podium=document.querySelector('#podium'),rows=document.querySelector('#rows'),search=document.querySelector('#search'),count=document.querySelector('#count'),prev=document.querySelector('#page-prev'),next=document.querySelector('#page-next'),pageLabel=document.querySelector('#page-label');
    let pageItems=[],total=0,currentPage=0,searchTimer;
    function el(tag,cls,txt){const n=document.createElement(tag);if(cls)n.className=cls;if(txt!==undefined)n.textContent=txt;return n}function formatWatchTime(m){const d=Math.floor(m/1440),h=Math.floor(m%1440/60),n=m%60;return [d?d+' d':'',h?h+' h':'',n?n+' min':''].filter(Boolean).join(' ')||'0 min'}
    function draw(){
      podium.replaceChildren();
      podium.style.display=currentPage===0?'grid':'none';
      if(currentPage===0)[1,0,2].forEach(i=>{if(!pageItems[i])return;const p=pageItems[i],card=el('article','pod'+(i===0?' first':''));card.append(el('div','rank',['01 · champion','02 · silver','03 · bronze'][i]));card.append(el('div','name',p.username));const pts=el('div','pts');pts.append(el('b','',Number(p.points).toLocaleString('en-US')+' '),document.createTextNode('points'));card.append(pts);podium.append(card)});
      rows.replaceChildren();
      pageItems.forEach((p,i)=>{const r=el('div','row');r.append(el('div','num',String(currentPage*PAGE_SIZE+i+1).padStart(2,'0')));r.append(el('div','player',p.username));r.append(el('div','rank-name',p.rank||''));r.append(el('div','watchtime-public',formatWatchTime(Number(p.watchtime_minutes||0))));r.append(el('div','points',Number(p.points).toLocaleString('en-US')));rows.append(r)});
      if(!pageItems.length)rows.append(el('div','empty','No viewers found in the leaderboard.'));
      const pageCount=Math.max(1,Math.ceil(total/PAGE_SIZE)),first=total?currentPage*PAGE_SIZE+1:0,last=Math.min((currentPage+1)*PAGE_SIZE,total);
      count.textContent=total?`Showing ${first}–${last} of ${total} viewers.`:'0 viewers in the leaderboard';
      pageLabel.textContent=`Page ${currentPage+1} of ${pageCount}`;
      prev.disabled=currentPage===0;next.disabled=(currentPage+1)*PAGE_SIZE>=total;
    }
    async function loadPage(){
      count.textContent='Loading leaderboard…';
      const params=new URLSearchParams({limit:String(PAGE_SIZE),offset:String(currentPage*PAGE_SIZE),q:search.value.trim()});
      try{const response=await fetch('/api/leaderboard?'+params);if(!response.ok)throw new Error('Request failed');const data=await response.json();pageItems=data.items;total=data.total;draw()}
      catch{pageItems=[];total=0;draw();count.textContent='Could not load the leaderboard.'}
    }
    prev.addEventListener('click',()=>{if(currentPage>0){currentPage--;loadPage()}});
    next.addEventListener('click',()=>{if((currentPage+1)*PAGE_SIZE<total){currentPage++;loadPage()}});
    search.addEventListener('input',()=>{clearTimeout(searchTimer);searchTimer=setTimeout(()=>{currentPage=0;loadPage()},200)});
    document.querySelectorAll('[data-open-dialog]').forEach(b=>b.addEventListener('click',()=>document.getElementById(b.dataset.openDialog).showModal()));
    document.querySelectorAll('[data-close-dialog]').forEach(b=>b.addEventListener('click',()=>b.closest('dialog').close()));
    document.querySelectorAll('.info-dialog').forEach(d=>d.addEventListener('click',e=>{if(e.target===d)d.close()}));
    loadPage();
    </script></body></html>"""
    rules_css = """.info-nav{display:flex;gap:10px;flex-wrap:wrap;margin-top:26px}.info-nav button,.info-nav .shop-nav-link{border:1px solid #ffffff20;border-radius:7px;padding:9px 14px;background:linear-gradient(140deg,#19283c,#111a28);color:#dce8f5;text-decoration:none;font:inherit;font-weight:700;font-size:13px;line-height:1.2;letter-spacing:.02em;cursor:pointer;transition:transform .15s,border-color .15s,color .15s}.info-nav button:hover,.info-nav .shop-nav-link:hover{transform:translateY(-2px);border-color:var(--gold);color:var(--gold)}.hall-title{margin:24px 0 0;font-size:23px;letter-spacing:-.02em}.hall-title span{color:var(--gold)}.pagination{display:flex;align-items:center;justify-content:center;gap:12px;margin:16px 0 28px}.page-btn{border:1px solid #ffffff22;border-radius:8px;background:#111a28dd;color:#e7edf5;padding:9px 14px;font:inherit;font-size:13px;font-weight:700;cursor:pointer}.page-btn:hover:not(:disabled){border-color:var(--gold);color:var(--gold)}.page-btn:disabled{opacity:.4;cursor:default}.page-label{min-width:110px;text-align:center;color:var(--muted);font-size:13px}dialog.info-dialog{width:min(600px,calc(100% - 28px));max-height:min(80vh,760px);padding:0;overflow:auto;border:1px solid #ffffff24;border-radius:14px;background:linear-gradient(145deg,#172337,#0c121d 75%);color:var(--text);box-shadow:0 24px 90px #000a}dialog.info-dialog::backdrop{background:#02050bd9;backdrop-filter:blur(5px)}.dialog-head{position:sticky;top:0;display:flex;align-items:center;justify-content:space-between;gap:16px;padding:20px 22px;background:#121c2b;border-bottom:1px solid #ffffff15}.dialog-head h2{margin:0;font-size:20px}.dialog-close{width:34px;height:34px;border:1px solid #ffffff20;border-radius:8px;background:#111827ee;color:#e8eef6;font-size:21px;cursor:pointer}.dialog-body{padding:20px 23px 24px;color:#c4d0df}.dialog-body p{margin:0 0 14px}.point-list{display:grid;gap:10px;margin:0;padding:0;list-style:none}.point-list li{padding:12px 14px;border:1px solid #ffffff12;border-radius:9px;background:#111827ee}.point-list strong{display:block;color:var(--gold);margin-bottom:2px}.public-command-head,.public-command-row{display:grid;grid-template-columns:minmax(120px,.9fr) minmax(180px,1.4fr) minmax(140px,1fr);gap:12px;padding:10px 12px;border-bottom:1px solid #ffffff12;font-size:13px}.public-command-head{color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.08em}.public-command-row span:first-child{color:var(--gold);font-family:Consolas,monospace;font-weight:700}.game-list{display:grid;gap:12px}.game-card{padding:15px 16px;border:1px solid #ffffff18;border-radius:11px;background:linear-gradient(135deg,#ffffff0b,#ffffff03)}.game-card h3{display:flex;align-items:center;gap:9px;margin:0 0 8px;color:#f2c66d;font-size:16px}.game-number{display:grid;place-items:center;width:25px;height:25px;border-radius:7px;background:#d8a83d22;color:#f2c66d;font-size:12px}.game-card p{margin:5px 0 0}.game-code{display:inline-block;margin-top:8px;padding:5px 9px;border:1px solid #ffffff18;border-radius:6px;background:#050a12;color:#f2c66d;font-family:Consolas,monospace}.game-meta{margin-top:9px!important;color:#aebbd0;font-size:13px}.dialog-note{margin-top:15px!important;color:var(--muted);font-size:13px}.setup-grid{display:grid;gap:10px}.setup-row{display:flex;justify-content:space-between;gap:18px;padding:11px 13px;border:1px solid #ffffff12;border-radius:8px;background:#111827ee}.setup-row span{color:var(--muted)}@media(max-width:650px){.credit{text-align:left}.info-nav{display:grid;grid-template-columns:1fr}.info-nav button,.info-nav .shop-nav-link{text-align:left;padding:12px 14px}.dialog-head{padding:16px}.dialog-body{padding:17px}.setup-row{display:grid;gap:2px}}"""
    rules_html = """<dialog class="info-dialog" id="points-dialog" aria-labelledby="points-title"><header class="dialog-head"><h2 id="points-title">How to Earn Points</h2><button class="dialog-close" type="button" data-close-dialog aria-label="Close">×</button></header><div class="dialog-body"><p><strong>Watching on Kick:</strong> When signed in to Kick while watching a stream, Kick automatically awards channel points. You earn 10 every 5 minutes, or 20 every 5 minutes with a subscription.</p><p>Redeem Kick channel points for community points by selecting a reward in Kick chat. The bot confirms the redemption and awards your points:</p><ul class="point-list"><li><strong>Redeem for 5 points</strong>Costs 50 channel points.</li><li><strong>Redeem for 10 points</strong>Costs 100 channel points.</li></ul><h3 class="points-subtitle">More Ways to Earn Points</h3><ul class="point-list"><li><strong>Follow</strong>10 points for following the channel.</li><li><strong>Subscription</strong>100 points for a new or renewed subscription.</li><li><strong>Gifted Subscription</strong>The gifter receives 100 points for each gifted subscription.</li><li><strong>Kicks</strong>1 point for each gifted Kick.</li><li><strong>BotRix Donation</strong>1 point per donated currency unit if the donor can be matched to a leaderboard account.</li></ul></div></dialog><dialog class="info-dialog" id="games-dialog" aria-labelledby="games-title"><header class="dialog-head"><h2 id="games-title">Mini-Games</h2><button class="dialog-close" type="button" data-close-dialog aria-label="Close">×</button></header><div class="dialog-body"><p>Available mini-games: duels, dice, roulette, and heists.</p><p>See the command reference for rules, wagers, and cooldowns. <strong>Commands</strong>.</p></div></dialog><dialog class="info-dialog" id="setup-dialog" aria-labelledby="setup-title"><header class="dialog-head"><h2 id="setup-title">Stream Setup</h2><button class="dialog-close" type="button" data-close-dialog aria-label="Close">×</button></header><div class="dialog-body"><p>Add your streaming PC and setup details here.</p><div class="setup-grid"><div class="setup-row"><span>Processor</span><strong>To be added</strong></div><div class="setup-row"><span>Graphics Card</span><strong>To be added</strong></div><div class="setup-row"><span>Memory and Storage</span><strong>To be added</strong></div><div class="setup-row"><span>Software and Stream Setup</span><strong>To be added</strong></div></div></div></dialog>"""
    rules_css += ".topbar-actions{display:flex;align-items:center;justify-content:space-between;gap:12px;width:100%;margin-left:0}.live-pill{display:inline-flex;align-items:center;gap:9px;min-height:38px;padding:7px 13px;border:1px solid #ffffff1c;border-radius:9px;background:linear-gradient(135deg,#121b29,#0b111c);text-decoration:none;color:#f2f5fa;font-size:11px;font-weight:850;letter-spacing:.1em;box-shadow:0 5px 18px #0004;transition:transform .18s,border-color .18s,box-shadow .18s}.live-pill:hover{transform:translateY(-1px)}.live-dot{width:9px;height:9px;border-radius:50%;background:#91a2ba;box-shadow:0 0 0 4px #91a2ba20}.live-pill.live{border-color:#46e29a70;box-shadow:0 0 20px #20c97818,0 5px 18px #0004}.live-pill.live .live-dot{background:#41e28e;box-shadow:0 0 0 4px #41e28e22,0 0 14px #41e28eaa}.live-pill.live .live-label{color:#71f2ae}.live-pill.offline{border-color:#ff62734a}.live-pill.offline .live-dot{background:#ff6273;box-shadow:0 0 0 4px #ff62731c,0 0 10px #ff627388}.live-pill.offline .live-label{color:#ff8b98}.live-pill.unknown{border-color:#91a2ba45}.live-channel{color:#aebbd0;font-weight:650;letter-spacing:.04em}@media(max-width:650px){.topbar-actions{flex-wrap:wrap;gap:7px}.live-pill{min-height:34px;padding:6px 9px}.viewer-area{flex-wrap:wrap;justify-content:flex-start}}" + rules_css
    rules_html = rules_html.replace(
        '<li><strong>Active Chat</strong>Send at least one message during each five-minute window while the stream is live to earn 1 point, or 3 points with a subscription.</li><li><strong>Chat Messages</strong>1 point per chat message, at most once every 60 seconds.</li>',
        '<li><strong>Active Chat</strong>While the stream is live, send at least one chat message during each five-minute window to earn 1 point, or 3 points with a subscription.</li>',
    )
    rules_html = rules_html.replace(
        "<p>Available mini-games: duel, dice, and roulette.</p><p>See the command reference for rules, bets, and cooldowns. <strong>Commands</strong>.</p>",
        "<div class=\"game-list\"><article class=\"game-card\"><h3><span class=\"game-number\">1</span> Duel</h3><p>Challenge a viewer. Once accepted, the winner is chosen randomly and wins both players' equal stakes.</p><code class=\"game-code\">!duel username points</code><p class=\"game-meta\">The challenged player accepts with <code>!accept</code> within one minute. A 10-minute cooldown applies after a completed duel.</p></article><article class=\"game-card\"><h3><span class=\"game-number\">2</span> Dice</h3><p>Bet points and guess the sum of two dice, from 2 to 12. The bot rolls; win double your bet or lose it, depending on the result.</p><code class=\"game-code\">!dice points number</code><p class=\"game-meta\">Bet 1–50 points. A 15-minute cooldown applies after each roll.</p></article><article class=\"game-card\"><h3><span class=\"game-number\">3</span> Roulette</h3><p>A player opens betting with <code>!roulette</code>. European roulette has numbers 0–36: 18 red, 18 black, and a green zero. Bet on red, black, green/zero, an exact number, or a matching color and number combination.</p><code class=\"game-code\">!bet amount choice</code><p class=\"game-meta\">Bets are accepted for 60 seconds. Each player can bet once and cannot change their bet. Maximum: 100 points and 10 players. Winning bets are returned, and the losing pot is shared according to each winning stake and the odds of the selected bet. If nobody wins, the entire pot is lost. The next roulette round can start after one hour.</p><p><code>!bet 25 black</code> · <code>!bet 10 8</code> · <code>!bet 15 black 8</code></p></article></div><p class=\"dialog-note\">All mini-games are available only while the stream is live.</p>",
    )
    heist_limits = minigame_settings()["heist"]
    heist_card = (f'<article class="game-card"><h3><span class="game-number">4</span> Heist</h3><p>Every {duration_label(heist_limits["intervalSeconds"])} of live stream time, the bot starts a heist with random loot worth {heist_limits["minPrize"]}–{heist_limits["maxPrize"]} points. Join with <code>!heist</code>; you do not need to stake your own points. If successful, the loot is split as evenly as possible among participants.</p><p class="game-meta">The signup window lasts {heist_limits["joinWindowSeconds"]} seconds. The heist requires {heist_limits["minPlayers"]}–{heist_limits["maxPlayers"]} participants. If the minimum is not reached, the heist is cancelled and no one loses points.</p></article>')
    game_cards_end = '</div><p class="dialog-note">'
    if game_cards_end in rules_html:
        rules_html = rules_html.replace(game_cards_end, heist_card + game_cards_end, 1)
    game_limits = minigame_settings()
    duel_limits = game_limits["duel"]
    dice_limits = game_limits["dice"]
    roulette_limits = game_limits["roulette"]
    rules_html = rules_html.replace(
        "within one minute. A 10-minute cooldown applies after a completed duel.",
        f"within {duration_label(duel_limits['acceptTimeoutSeconds'])}. The maximum bet is {duel_limits['maxStake']} points. Cooldown after a completed duel: {duration_label(duel_limits['restCooldownSeconds'])}.",
    ).replace(
        "Bet 1–50 points. A 15-minute cooldown applies after each roll.",
        f"Bet {dice_limits['minStake']}–{dice_limits['maxStake']} points and guess the sum from {dice_limits['minNumber']} to {dice_limits['maxNumber']}. Cooldown after each roll: {duration_label(dice_limits['cooldownSeconds'])}.",
    ).replace(
        "Bets are accepted for 60 seconds.",
        f"Bets are accepted for {duration_label(roulette_limits['betWindowSeconds'])}.",
    ).replace(
        "Maximum: 100 points and 10 players.",
        f"Bet {roulette_limits['minStake']}–{roulette_limits['maxStake']} points. The round requires {roulette_limits['minPlayers']}–{roulette_limits['maxPlayers']} players.",
    ).replace(
        "The next roulette round can start after one hour.",
        f"If fewer than {roulette_limits['minPlayers']} players join, all bets are refunded and another round can start after {duration_label(roulette_limits['insufficientPlayersCooldownSeconds'])}. Cooldown after a completed round: {duration_label(roulette_limits['globalCooldownSeconds'])}.",
    )
    rules_html = rules_html.replace('<li><strong>Chat Messages</strong>1 point per chat message, at most once every 60 seconds.</li>', "")
    setup_start = rules_html.index('<dialog class="info-dialog" id="setup-dialog"')
    setup_end = rules_html.index('</dialog>', setup_start) + len('</dialog>')
    setup_dialog = '''<dialog class="info-dialog" id="setup-dialog" aria-labelledby="setup-title"><header class="dialog-head"><h2 id="setup-title">Stream Setup</h2><button class="dialog-close" type="button" data-close-dialog aria-label="Close">×</button></header><div class="dialog-body"><p>Streaming setup and network details can be edited in the administration panel.</p><div class="setup-grid"><div class="setup-row"><span>Computer</span><strong>Not configured</strong></div><div class="setup-row"><span>Graphics</span><strong>Not configured</strong></div><div class="setup-row"><span>Memory</span><strong>Not configured</strong></div><div class="setup-row"><span>Storage</span><strong>Not configured</strong></div><div class="setup-row"><span>Internet</span><strong>Not configured</strong></div><div class="setup-row"><span>Software</span><strong>Not configured</strong></div></div></div></dialog>'''
    rules_html = rules_html[:setup_start] + setup_dialog + rules_html[setup_end:]
    rules_html += '<dialog class="info-dialog" id="ranks-dialog" aria-labelledby="ranks-title"><header class="dialog-head"><h2 id="ranks-title">Ranks</h2><button class="dialog-close" type="button" data-close-dialog aria-label="Close">×</button></header><div class="dialog-body"><p>Your rank is based on your points.</p><ol id="public-ranks" class="point-list"></ol></div></dialog><dialog class="info-dialog" id="commands-dialog" aria-labelledby="commands-title"><header class="dialog-head"><h2 id="commands-title">Chat Commands</h2><button class="dialog-close" type="button" data-close-dialog aria-label="Close">×</button></header><div class="dialog-body"><p>Available bot commands and who can use them.</p><div class="tablebox"><div class="public-command-head"><span>Command</span><span>Description</span><span>Who can use it</span></div><div id="public-commands"></div></div><h3>Mini-Games</h3><div class="tablebox"><div class="public-command-head"><span>Command</span><span>Description</span><span>Who can use it</span></div><div id="public-minigame-commands"></div></div></div></dialog>'
    page = (
        html.replace("</style>", rules_css + "</style>")
        .replace('<section class="podium" id="podium"></section>', rules_html + '<section class="podium" id="podium"></section>')
        .replace('<div class="brand">KICKBOT <b>·</b> STREAM COMMUNITY</div>', '')
        .replace('<div class="live">● Community Points</div>', f'<div class="topbar-actions">{viewer_bar}{live_status_bar}{reward_button_html}</div>')
        .replace('Season · community leaderboard', '')
        .replace('<footer><span>KICKBOT · Community Statistics</span><a class="adminlink" href="/admin">Administration</a></footer>', '<footer><span class="credit">Web vznikl za pomoci Codexu od ChatGPT a vibe codingu.</span></footer>')
            )
    page = page.replace('placeholder="Search viewers…"', 'placeholder="Search viewers…"')
    page = page.replace('</script></body></html>', "if(document.querySelector('#public-ranks'))fetch('/api/ranks').then(r=>r.json()).then(d=>{const list=document.querySelector('#public-ranks');d.items.forEach(x=>{const li=document.createElement('li'),strong=document.createElement('strong'),threshold=document.createElement('span');strong.textContent=x.name;threshold.textContent=Number(x.threshold).toLocaleString('en-US')+' points';li.append(strong,threshold);if(x.description){const description=document.createElement('p');description.className='rank-description';description.textContent=x.description;li.append(description)}list.append(li)})});if(document.querySelector('#public-commands'))fetch('/api/public-commands').then(r=>r.json()).then(d=>{function renderCommands(box,items){items.forEach(x=>{const row=document.createElement('div');row.className='public-command-row';[x.command,x.description,x.access].forEach(t=>{const cell=document.createElement('span');cell.textContent=t||'';row.append(cell)});box.append(row)})}renderCommands(document.querySelector('#public-commands'),d.items);renderCommands(document.querySelector('#public-minigame-commands'),d.minigames)});</script></body></html>")
    page = page.replace(
        "</script></body></html>",
        """const liveBadge=document.querySelector('#live-status');const liveNames={live:'LIVE',offline:'OFFLINE',unknown:'CHECKING STATUS'};async function refreshLiveStatus(){try{const response=await fetch('/api/live-status',{cache:'no-store'});if(!response.ok)throw new Error('status unavailable');const data=await response.json();const status=['live','offline'].includes(data.status)?data.status:'unknown';liveBadge.dataset.status=status;liveBadge.classList.remove('live','offline','unknown');liveBadge.classList.add(status);liveBadge.querySelector('.live-label').textContent=liveNames[status];if(data.channelUrl)liveBadge.href=data.channelUrl}catch{liveBadge.dataset.status='unknown';liveBadge.classList.remove('live','offline');liveBadge.classList.add('unknown');liveBadge.querySelector('.live-label').textContent=liveNames.unknown}}refreshLiveStatus();setInterval(refreshLiveStatus,30000);</script></body></html>""",
    )
    page = page.replace("</body></html>", reward_widget_html + "</body></html>")
    web_content = config().get("webContent", {})
    if not isinstance(web_content, dict):
        web_content = {}
    homepage_title = str(web_content.get("title", f"Streamer {KICK_STREAMER_USERNAME or KICK_CHANNEL_SLUG}"))
    homepage_subtitle = str(web_content.get("subtitle", "Points, mini-games, and stream information in one place."))
    title_html = html_lib.escape(homepage_title)
    configured_channel = html_lib.escape(KICK_STREAMER_USERNAME or KICK_CHANNEL_SLUG)
    if configured_channel:
        title_html = title_html.replace(configured_channel, f"<span>{configured_channel}</span>")
    page = page.replace('<h1>Streamer <span>Streamer</span></h1>', f'<h1>{title_html}</h1>', 1)
    page = page.replace(
        '<p>Points, mini-games, and stream information in one place.</p>',
        f'<p>{html_lib.escape(homepage_subtitle)}</p>',
        1,
    )
    web_content = homepage_settings()
    labels = web_content["panelLabels"]
    panel_content = web_content["panelContent"]
    visible_sections = web_content["visibility"]
    for key, dialog_id, default_title in (
        ("points", "points-dialog", "How to Earn Points"),
        ("games", "games-dialog", "Mini-games"),
        ("setup", "setup-dialog", "Stream setup"),
    ):
        dialog_pattern = rf'<dialog\b[^>]*\bid="{re.escape(dialog_id)}".*?</dialog>'
        if visible_sections.get(key, True):
            custom_dialog = public_dialog_html(dialog_id, str(labels.get(key, default_title)), str(panel_content.get(key, "")))
            page = re.sub(dialog_pattern, lambda _: custom_dialog, page, count=1, flags=re.DOTALL)
        else:
            page = re.sub(dialog_pattern, "", page, count=1, flags=re.DOTALL)
            page = re.sub(rf'<button type="button" data-open-dialog="{re.escape(dialog_id)}">.*?</button>', "", page, count=1, flags=re.DOTALL)
    for key, dialog_id, default_title in (("ranks", "ranks-dialog", "Ranks"), ("commands", "commands-dialog", "Commands")):
        if not visible_sections.get(key, True):
            page = re.sub(rf'<dialog\b[^>]*\bid="{re.escape(dialog_id)}".*?</dialog>', "", page, count=1, flags=re.DOTALL)
            page = re.sub(rf'<button type="button" data-open-dialog="{re.escape(dialog_id)}">.*?</button>', "", page, count=1, flags=re.DOTALL)
    if not visible_sections.get("shop", True):
        page = re.sub(r'<a href="/shop" class="shop-nav-link">.*?</a>', "", page, count=1, flags=re.DOTALL)
    configured_site_title = html_lib.escape(str(web_content.get("siteTitle", DEFAULT_WEB_CONTENT["siteTitle"])))
    page = page.replace("<link rel=\"icon\" type=\"image/svg+xml\" href=\"/favicon.svg\">", '<link rel="icon" href="/site-favicon">', 1)
    page = page.replace("<title>Your Stream · Community Dashboard</title>", f"<title>{configured_site_title}</title>", 1)
    for key, default_label, element_id in (
        ("points", "How to Earn Points", "points-dialog"),
        ("games", "Mini-games", "games-dialog"),
        ("setup", "Stream setup", "setup-dialog"),
        ("commands", "Commands", "commands-dialog"),
    ):
        old_button = f'<button type="button" data-open-dialog="{element_id}">{default_label}</button>'
        new_button = f'<button type="button" data-open-dialog="{element_id}">{html_lib.escape(str(labels.get(key, default_label)))}</button>'
        page = page.replace(old_button, new_button, 1)
    page = page.replace("url('/wallpaper-games.png')", "url('/homepage-background')", 1)
    panel_color = str(web_content.get("panelColor", DEFAULT_WEB_CONTENT["panelColor"]))
    accent_color = str(web_content.get("accentColor", DEFAULT_WEB_CONTENT["accentColor"]))
    if not re.fullmatch(r"#[0-9a-fA-F]{6}", panel_color):
        panel_color = DEFAULT_WEB_CONTENT["panelColor"]
    if not re.fullmatch(r"#[0-9a-fA-F]{6}", accent_color):
        accent_color = DEFAULT_WEB_CONTENT["accentColor"]
    theme_css = (
        f":root{{--panel-custom:{panel_color};--accent-custom:{accent_color}}}"
        f".pod,.tablebox,dialog.info-dialog,.game-card,.setup-row{{background:linear-gradient(145deg,{panel_color}f2,{panel_color}df)!important;border-color:{accent_color}55!important}}"
        f".pod.first{{background:linear-gradient(145deg,{accent_color}35,{panel_color}f4)!important}}"
        f".hero h1 span,.pod.first .name,.pts b,.points,.game-card h3,.info-nav button:hover,.info-nav .shop-nav-link:hover{{color:{accent_color}!important}}"
        f".info-nav button:hover,.info-nav .shop-nav-link:hover{{border-color:{accent_color}!important}}"
    )
    page = page.replace("</style>", theme_css + "</style>", 1)
    return HTMLResponse(page, headers={"Cache-Control": "private, no-store", "Vary": "Cookie"})


def admin_kick_login_page(message: str = "") -> str:
    safe_message = html_lib.escape(message)
    return f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Kickbot · Sign in with Kick</title><style>body{{margin:0;background:#0a0e17;color:#eef3fa;font:16px system-ui;min-height:100vh;display:grid;place-items:center}}main{{width:min(460px,calc(100% - 32px));background:#121a28;border:1px solid #2c3a51;padding:30px;border-radius:14px}}h1{{margin:0 0 8px;color:#f4bd55}}p{{color:#9badc5}}a.button{{display:block;text-align:center;padding:13px;border-radius:8px;background:#f4bd55;color:#15120b;font-weight:800;text-decoration:none;margin:20px 0}}.error{{color:#ff9c9c}}</style><main><h1>Kickbot</h1><p>Administration is available only to the channel owner.</p><p class="error">{safe_message}</p><a class="button" href="/login/kick">Sign In with Kick</a><p><a href="/" style="color:#69dbe7">Public Leaderboard</a></p></main></html>"""


@app.get("/admin", response_class=HTMLResponse)
def admin_page(request: Request) -> HTMLResponse:
    viewer = viewer_session(request)
    connect_only = bool(viewer and is_bot_connect_session(viewer))
    try:
        if not connect_only:
            admin_session(request)
        elif not ADMIN_SESSION_SECRET:
            raise HTTPException(503, "Admin access is not configured")
    except HTTPException as exc:
        message = "Sign in with an authorized Kick account." if exc.status_code == 401 else "Only approved Kick accounts can access this page."
        page = admin_kick_login_page(message).replace(
            "Administration is available only to the channel owner.",
            "Administration is limited to pre-approved Kick accounts. The bot account can only connect or refresh its Kick account.",
        )
        return HTMLResponse(page, status_code=exc.status_code)
    if connect_only:
        page = """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Kickbot Account Connection</title><style>body{margin:0;background:#080c15;color:#f3f5f9;font:15px/1.5 Segoe UI,system-ui,sans-serif;min-height:100vh;display:grid;place-items:center}.card{width:min(520px,calc(100% - 36px));padding:28px;background:#111827;border:1px solid #26344a;border-radius:14px;box-shadow:0 8px 32px #26385212}h1{margin:0 0 8px}.muted{color:#91a2ba}.connect{display:inline-block;margin:14px 0;padding:12px 16px;border-radius:8px;background:#f4bd55;color:#f3f5f9;font-weight:800;text-decoration:none}.links{display:flex;gap:18px}.links a{color:#f4bd55}</style><main class="card"><h1>Bot Account Connection</h1><p class="muted">This account can only manage the bot connection. Other administration pages are reserved for the broadcaster and approved administrators.</p><a class="connect" href="/admin/kick/connect">Connect / reconnect the bot's Kick account</a><div class="links"><a href="/">Public Leaderboard</a><a href="/logout">Log Out Kick Account</a></div></main></html>"""
        return HTMLResponse(page, headers={"Cache-Control": "no-store"})
    viewer = viewer or {"id": "", "username": ""}
    owner = is_owner_session(viewer)
    permissions = admin_permissions(viewer["id"], viewer["username"])
    dashboard = """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Kickbot · Administration</title><style>*{box-sizing:border-box}body{margin:0;background:#080c15;color:#f3f5f9;font:15px/1.45 Segoe UI,system-ui,sans-serif}.shell{max-width:1050px;margin:auto;padding:28px 20px 70px}.bar{display:flex;align-items:center;justify-content:space-between;margin-bottom:28px}.brand{font-size:19px;font-weight:850}.brand span{color:#f4bd55}.bar a{color:#f4bd55}h1{margin:0 0 7px;font-size:30px}.lead{margin:0 0 26px;color:#91a2ba}.group{margin:26px 0}.group h2{font-size:17px;margin:0 0 12px}.tiles{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px}.tile{display:block;background:#111827;border:1px solid #26344a;border-radius:11px;padding:17px 19px;text-decoration:none;color:#f3f5f9;box-shadow:0 5px 20px #2638520a;transition:transform .15s,border-color .15s,box-shadow .15s}.tile:hover{transform:translateY(-2px);border-color:#b7c5d6;box-shadow:0 8px 24px #26385215}.tile strong{display:block;font-size:15px;margin-bottom:4px}.tile span{display:block;font-size:13px;color:#91a2ba}.tile.connect{border-color:#e5cf9b;background:#111827}.tile.connect strong{color:#f4bd55}.footer{margin-top:35px;color:#8a96a6;font-size:12px}@media(max-width:600px){.shell{padding:18px 12px 50px}.tiles{grid-template-columns:1fr}.bar{align-items:flex-start}}</style><main class="shell"><header class="bar"><div class="brand">Kickbot Administration</div><div><a href="/">Public Leaderboard</a>　<a href="/logout">Log Out Kick Account</a></div></header><h1>Bot Administration</h1><p class="lead">Choose what you want to edit or manage.</p><section class="group"><h2>Bot Settings</h2><nav class="tiles"><a class="tile" href="/admin/commands"><strong>Chat Commands</strong><span>Responses, cooldowns, and command toggles.</span></a><a class="tile" href="/admin/minigames"><strong>Mini-games</strong><span>Game limits, cooldowns, and rules.</span></a><a class="tile" href="/admin/votes"><strong>Polls</strong><span>Start a wager poll and display its progress in OBS.</span></a><a class="tile" href="/admin/commands-info"><strong>Available Commands</strong><span>Command reference and required permissions.</span></a><a class="tile" href="/admin/settings-audit"><strong>Settings Change History</strong><span>Who changed what, when, and to which value.</span></a><a class="tile" href="/admin/messages"><strong>Thank-You Messages</strong><span>Messages for follows, subscriptions, gifts, and donations.</span></a><a class="tile" href="/admin/moderation"><strong>Chat Moderation</strong><span>Links, spam, and timeout duration.</span></a><a class="tile" href="/admin/timers"><strong>Automatic Messages</strong><span>Timers based on elapsed time and chat message count.</span></a></nav></section><section class="group"><h2>Community</h2><nav class="tiles"><a class="tile" href="/admin/points"><strong>Points Management</strong><span>Search and edit points, ranks, and watch time.</span></a><a class="tile" href="/admin/points-name"><strong>Point Name</strong><span>Rename points in chat, on the website, and in administration.</span></a><a class="tile" href="/admin/ranks"><strong>Ranks</strong><span>Rank names and point thresholds.</span></a><a class="tile" href="/admin/shop"><strong>Shop</strong><span>Products, images, stock, and fulfillment.</span></a><a class="tile" href="/admin/web-content"><strong>Homepage</strong><span>Homepage heading, information buttons, and appearance.</span></a></nav></section><section class="group"><h2>Kick Account</h2><nav class="tiles"><a class="tile connect" href="/admin/kick/connect"><strong>Connect / reconnect bot account</strong><span>Open administration with the broadcaster account. When Kick asks, select your bot account.</span></a></nav></section><p class="footer">Administration is available only to the channel owner and approved administrators.</p></main></html>"""
    dashboard = dashboard.replace(
        "Administration is available only to the channel owner and approved administrators.",
        "Administration is available only to pre-approved Kick accounts.",
    )
    dashboard = dashboard.replace('<a class="tile" href="/admin/settings-audit"><strong>Settings Change History</strong><span>Who changed what, when, and to which value.</span></a>', '')
    tile_specs = {
        "commands": ("/admin/commands", "Chat Commands"),
        "minigames": ("/admin/minigames", "Mini-games"),
        "votes": ("/admin/votes", "Polls"),
        "commands-info": ("/admin/commands-info", "Available Commands"),
        "messages": ("/admin/messages", "Thank-You Messages"),
        "moderation": ("/admin/moderation", "Chat Moderation"),
        "timers": ("/admin/timers", "Automatic Messages"),
        "points": ("/admin/points", "Points Management"),
        "points_name": ("/admin/points-name", "Point Name"),
        "ranks": ("/admin/ranks", "Ranks"),
        "shop": ("/admin/shop", "Shop"),
        "web_content": ("/admin/web-content", "Homepage"),
    }
    for section, (href, title) in tile_specs.items():
        if not owner and permissions.get(section, "none") == "none":
            dashboard = re.sub(rf'<a class="tile" href="{re.escape(href)}">.*?<strong>{re.escape(title)}</strong>.*?</a>', "", dashboard, count=1)
    if not owner:
        dashboard = re.sub(r'<section class="group"><h2>Kick Account</h2>.*?</section>', "", dashboard, count=1)
        kick_tiles = []
        if permissions.get("stream_rewards") in {"view", "edit"}:
            kick_tiles.append('<a class="tile" href="/admin/kick/rewards"><strong>Stream Rewards</strong><span>Points za follow, donate, suby a Kicks.</span></a>')
        if permissions.get("discord") in {"view", "edit"}:
            kick_tiles.append('<a class="tile" href="/admin/discord"><strong>Discord Notifications</strong><span>Configure the message posted when the stream starts.</span></a>')
        if permissions.get("history") in {"view", "edit"}:
            kick_tiles.append('<a class="tile" href="/admin/kick/history"><strong>Change History</strong><span>Preview of settings changes and point edit history.</span></a>')
        if kick_tiles:
            group = '<section class="group"><h2>Kick Account</h2><nav class="tiles">' + ''.join(kick_tiles) + '</nav></section>'
            dashboard = dashboard.replace('<p class="footer">', group + '<p class="footer">', 1)
    else:
        dashboard = dashboard.replace(
            '<a class="tile connect" href="/admin/kick/connect"><strong>Connect / reconnect bot account</strong><span>Open administration with the broadcaster account. When Kick asks, select your bot account.</span></a>',
            '<a class="tile connect" href="/admin/kick/connect"><strong>Connect / reconnect bot account</strong><span>Open administration with the broadcaster account. When Kick asks, select your bot account.</span></a><a class="tile" href="/admin/kick/rewards"><strong>Stream Rewards</strong><span>Points awarded for follows, donations, subscriptions, and Kicks.</span></a><a class="tile" href="/admin/discord"><strong>Discord Notifications</strong><span>Set the Discord message posted when the stream starts.</span></a><a class="tile" href="/admin/kick/moderation"><strong>Moderation</strong><span>Assign permissions to each administration page.</span></a><a class="tile" href="/admin/kick/history"><strong>Change History</strong><span>Settings changes and point edit history.</span></a>',
        )
    return HTMLResponse(dashboard, headers={"Cache-Control": "no-store"})


SHOP_UPLOAD_DIR = DATA_DIR / "shop_uploads"
SHOP_IMAGE_LIMIT = 5 * 1024 * 1024


def shop_actor(request: Request) -> dict[str, str]:
    return viewer_session(request) or {"id": "unknown", "username": "unknown"}


def shop_audit(db: sqlite3.Connection, actor: dict[str, str], field: str, old_value: Any, new_value: Any) -> None:
    db.execute(
        "INSERT INTO settings_audit(actor_id, actor_username, section, field, old_value, new_value, created_at) VALUES(?, ?, 'shop', ?, ?, ?, ?)",
        (actor["id"], actor["username"], field, None if old_value is None else str(old_value), None if new_value is None else str(new_value), datetime.now(timezone.utc).isoformat()),
    )


def decode_shop_image(data_url: str) -> tuple[bytes, str, str]:
    match = re.fullmatch(r"data:image/(png|jpeg|webp);base64,([A-Za-z0-9+/=\s]+)", data_url)
    if not match:
        raise HTTPException(400, "Image must be PNG, JPG, or WebP.")
    try:
        content = base64.b64decode(match.group(2), validate=True)
    except (binascii.Error, ValueError) as exc:
        raise HTTPException(400, "Could not read the image file.") from exc
    if not content or len(content) > SHOP_IMAGE_LIMIT:
        raise HTTPException(400, "Image must be no larger than 5 MB.")
    kind = match.group(1)
    valid = (
        (kind == "png" and content.startswith(b"\x89PNG\r\n\x1a\n"))
        or (kind == "jpeg" and content.startswith(b"\xff\xd8\xff"))
        or (kind == "webp" and len(content) >= 12 and content[:4] == b"RIFF" and content[8:12] == b"WEBP")
    )
    if not valid:
        raise HTTPException(400, "The file contents do not match the image type.")
    extension, media_type = {"png": ("png", "image/png"), "jpeg": ("jpg", "image/jpeg"), "webp": ("webp", "image/webp")}[kind]
    return content, extension, media_type


def save_shop_image(data_url: str) -> str:
    content, extension, _ = decode_shop_image(data_url)
    SHOP_UPLOAD_DIR.mkdir(mode=0o750, parents=True, exist_ok=True)
    filename = f"{secrets.token_hex(16)}.{extension}"
    target = SHOP_UPLOAD_DIR / filename
    temporary = SHOP_UPLOAD_DIR / f".{filename}.tmp"
    temporary.write_bytes(content)
    os.chmod(temporary, 0o640)
    os.replace(temporary, target)
    return filename


def shop_product_values(data: dict[str, Any]) -> dict[str, Any]:
    name = re.sub(r"\s+", " ", str(data.get("name", "")).strip())
    description = str(data.get("description", "")).strip()
    try:
        price_points = int(data.get("price_points"))
        stock = int(data.get("stock"))
    except (TypeError, ValueError) as exc:
        raise HTTPException(400, "Price and quantity must be whole numbers.") from exc
    if not name or len(name) > 100:
        raise HTTPException(400, "Product name must be between 1 and 100 characters.")
    if len(description) > 2000:
        raise HTTPException(400, "Description must be no longer than 2,000 characters.")
    if not 1 <= price_points <= 10_000_000:
        raise HTTPException(400, "Price must be between 1 and 10,000,000 points.")
    if not 0 <= stock <= 1_000_000:
        raise HTTPException(400, "Quantity must be between 0 and 1,000,000 items.")
    return {"name": name, "description": description, "price_points": price_points, "stock": stock, "enabled": bool(data.get("enabled", True))}


@app.get("/shop", response_class=HTMLResponse)
def private_shop(request: Request) -> HTMLResponse:
    viewer = viewer_session(request)
    actor = viewer or {"id": "", "username": ""}
    csrf = hmac.new(ADMIN_SESSION_SECRET.encode(), f"admin-kick-csrf:{viewer['id']}".encode(), hashlib.sha256).hexdigest() if viewer else ""
    with connect() as db:
        products = db.execute("SELECT * FROM shop_products WHERE enabled=1 ORDER BY id DESC").fetchall()
        viewer_points_row = db.execute("SELECT points FROM viewers WHERE user_id=?", (actor["id"],)).fetchone() if viewer else None
        my_orders = db.execute("SELECT id, product_name, price_points, status, created_at FROM shop_orders WHERE user_id=? ORDER BY id DESC LIMIT 10", (actor["id"],)).fetchall() if viewer else []
    points = int(viewer_points_row["points"]) if viewer_points_row else 0
    points_label = f"{points:,}".replace(",", " ")
    cards: list[str] = []
    for product in products:
        name = html_lib.escape(str(product["name"]))
        description = html_lib.escape(str(product["description"])) or "Reward available in exchange for points."
        cost = int(product["price_points"])
        price = f"{cost:,}".replace(",", " ")
        stock = int(product["stock"])
        image = (
            f'<img src="/shop/image/{html_lib.escape(str(product["image_filename"]), quote=True)}" alt="{name}">'
            if product["image_filename"] else '<span class="placeholder">🍕</span>'
        )
        availability_html = f'<div class="product-stock">Skladem · {stock} ks</div>'
        disabled = " disabled" if stock == 0 or points < cost else ""
        button_text = "Earn more points" if points < cost else "Redeem reward"
        if stock == 0:
            action_html = '<span class="claim sold-out">Out of stock</span>'
        elif not viewer:
            action_html = '<a class="claim" href="/login/kick">Sign in to redeem</a>'
        else:
            action_html = f'<button class="claim" data-product-id="{int(product["id"])}" data-product-name="{name}" data-cost="{cost}"{disabled}>{button_text}</button>'
        cards.append(
            f'<article class="product-card"><div class="product-art">{image}</div>'
            f'<div class="product-body">{availability_html}'
            f'<h2>{name}</h2><p>{description}</p><div class="product-bottom"><strong>{price} <small>points</small></strong>{action_html}</div></div></article>'
        )
    products_html = "".join(cards) if cards else '<div class="empty"><h2>New products coming soon</h2></div>'
    manage_link = '<a class="manage-link" href="/admin/shop">Spravovat produkty <span>→</span></a>' if admin_can_edit(request, "shop") else ""
    my_order_rows = "".join(
        f'<tr><td>#{int(order["id"])}</td><td>{html_lib.escape(str(order["product_name"]))}</td><td>{int(order["price_points"]):,} points</td><td>{"Sent" if order["status"] == "sent" else "Pending"}</td></tr>'.replace(",", " ")
        for order in my_orders
    ) or '<tr><td colspan="4">You have not redeemed any rewards yet.</td></tr>'
    if viewer:
        viewer_nav = f'<span class="balance">{points_label} points</span>'
        if admin_can_edit(request, "shop") or is_owner_session(viewer):
            viewer_nav += '<a href="/admin/shop">Manage Products</a>'
        viewer_nav += '<a href="/logout">Log Out</a>'
        shop_intro = "Redeem your points for community rewards. The price is deducted immediately and the order appears in administration."
        my_orders_section = f'<section class="orders"><h2>My Recent Orders</h2><table><thead><tr><th>#</th><th>Reward</th><th>Price</th><th>Status</th></tr></thead><tbody>{my_order_rows}</tbody></table></section>'
    else:
        viewer_nav = '<a href="/login/kick">Sign In with Kick</a>'
        shop_intro = "Sign in with Kick to redeem a reward."
        my_orders_section = ""
    csrf_js = json.dumps(csrf)
    page = f'''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="index,follow"><meta name="theme-color" content="#080c15"><title>Shop · Streamer</title><style>*{{box-sizing:border-box}}body{{margin:0;min-height:100vh;background:#080c15 url('/wallpaper-games.png') center top/cover fixed;color:#f3f5f9;font:15px/1.55 Inter,Segoe UI,system-ui,sans-serif}}body:before{{content:"";position:fixed;inset:0;z-index:-1;background:linear-gradient(180deg,#080c1588,#080c15dd 58%,#080c15f5)}}main{{max-width:1180px;margin:auto;padding:24px 22px 70px}}header{{display:flex;align-items:center;justify-content:space-between;gap:14px;flex-wrap:wrap;border-bottom:1px solid #ffffff20;padding-bottom:18px}}a{{color:#f4bd55;text-decoration:none}}a:hover{{color:#ffe0a0}}.nav{{display:flex;gap:18px;align-items:center;font-size:13px}}.balance{{padding:8px 12px;border:1px solid #54deea55;border-radius:8px;color:#54deea;font-weight:800}}.hero{{padding:52px 0 30px;max-width:760px}}.eyebrow{{color:#54deea;font-size:12px;font-weight:850;letter-spacing:.22em;text-transform:uppercase}}h1{{margin:8px 0;font-size:clamp(36px,7vw,64px);line-height:1.03;text-transform:uppercase;letter-spacing:-.04em}}h1 span{{color:#f4bd55}}.intro{{max-width:650px;color:#aebdd0;font-size:16px}}.notice{{display:flex;align-items:center;gap:12px;padding:13px 16px;border:1px solid #f4bd5540;border-radius:10px;background:#121a28d9;color:#c4d0df;font-size:13px}}.notice b{{color:#f4bd55}}.toolbar{{display:flex;align-items:end;justify-content:space-between;gap:12px;margin:30px 0 14px}}.toolbar h2{{margin:0;font-size:22px}}.search{{width:min(340px,100%);padding:11px 13px;border:1px solid #2e3e54;border-radius:8px;background:#0e1622;color:#f3f5f9;font:inherit;outline:none}}.search:focus{{border-color:#54deea}}.grid{{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:16px}}.product-card{{overflow:hidden;border:1px solid #26354a;border-radius:14px;background:linear-gradient(145deg,#151e2ddd,#0e1521f2);box-shadow:0 12px 40px #0005;transition:transform .18s,border-color .18s}}.product-card:hover{{transform:translateY(-3px);border-color:#f4bd5577}}.product-art{{position:relative;height:220px;display:grid;place-items:center;overflow:hidden;background:radial-gradient(ellipse at 50% 35%,#304057,#111a29 72%)}}.product-art img{{width:100%;height:100%;object-fit:cover}}.placeholder{{font-size:72px;filter:drop-shadow(0 8px 18px #0008)}}.product-mark{{position:absolute;left:13px;top:13px;padding:5px 8px;border:1px solid #ffffff30;border-radius:5px;background:#0a101acc;color:#66e2eb;font-size:9px;letter-spacing:.16em;font-weight:850}}.product-body{{padding:17px}}.product-stock{{color:#76e3a6;font-size:11px;font-weight:800;letter-spacing:.08em;text-transform:uppercase}}.product-stock.empty{{color:#ff8585}}.product-body h2{{margin:8px 0 5px;font-size:21px}}.product-body p{{min-height:48px;margin:0;color:#a5b4c9;font-size:13px;white-space:pre-wrap}}.product-bottom{{display:flex;align-items:center;justify-content:space-between;gap:10px;margin-top:18px;padding-top:14px;border-top:1px solid #ffffff17}}.product-bottom strong{{color:#54deea;font-size:20px;white-space:nowrap}}.product-bottom small{{display:block;color:#96a6bb;font-size:10px;text-transform:uppercase;letter-spacing:.1em}}.claim{{border:1px solid #f4bd5577;border-radius:7px;background:#f4bd5520;color:#ffe0a0;padding:9px 10px;font:700 11px Segoe UI,system-ui,sans-serif;cursor:pointer}}.claim:disabled{{cursor:default;opacity:.55}}.claim.sold-out{{display:inline-block;color:#ff8585;border-color:#ff858577;background:#ff858514;cursor:default;text-align:center}}.empty{{grid-column:1/-1;text-align:center;padding:65px 20px;border:1px dashed #35445a;border-radius:14px;background:#0d1521bd;color:#aebdd0}}.empty span{{font-size:42px}}.empty h2{{margin:10px 0 4px;color:#f3f5f9}}.status{{min-height:28px;color:#77e4a5;margin:12px 0}}.orders{{margin-top:30px;padding:18px;border:1px solid #26354a;border-radius:12px;background:#101927df}}table{{width:100%;border-collapse:collapse}}td,th{{text-align:left;padding:10px;border-bottom:1px solid #ffffff16;font-size:13px}}th{{color:#93a6bd;text-transform:uppercase;font-size:10px;letter-spacing:.12em}}footer{{display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap;margin-top:36px;padding-top:16px;border-top:1px solid #ffffff19;color:#8192aa;font-size:11px}}.manage-link{{font-size:12px}}@media(max-width:900px){{.grid{{grid-template-columns:repeat(2,minmax(0,1fr))}}}}@media(max-width:600px){{main{{padding:16px 13px 50px}}.hero{{padding:35px 0 22px}}.grid{{grid-template-columns:1fr}}.product-art{{height:205px}}.toolbar{{align-items:stretch;flex-direction:column}}.notice{{align-items:flex-start}}header{{align-items:flex-start}}}}</style></head><body><main><header><a href="/">← Leaderboard</a><nav class="nav">{viewer_nav}</nav></header><section class="hero"><h1>Shop <span>Streamer</span></h1><p class="intro">{shop_intro}</p></section><div id="shop-status" class="status" role="status"></div><section><div class="toolbar"><h2>Rewards</h2></div><div class="grid" id="products">{products_html}</div></section>{my_orders_section}<footer>{manage_link}<span>Shop for Viewers</span></footer></main><script>const csrf={csrf_js},grid=document.querySelector('#products'),statusBox=document.querySelector('#shop-status');grid.addEventListener('click',async event=>{{const button=event.target.closest('button[data-product-id]');if(!button||button.disabled)return;const cost=Number(button.dataset.cost),name=button.dataset.productName;if(!window.confirm(`Redeem “${{name}}” for ${{cost.toLocaleString('en-US')}} points?`))return;button.disabled=true;statusBox.textContent='Processing your order…';try{{const response=await fetch('/admin/api/shop/purchase',{{method:'POST',headers:{{'Content-Type':'application/json','X-CSRF-Token':csrf}},body:JSON.stringify({{product_id:Number(button.dataset.productId)}})}});const data=await response.json().catch(()=>({{}}));if(!response.ok)throw Error(data.detail||'Could not create the order.');statusBox.textContent=`Order #${{data.order_id}} was confirmed. You have ${{Number(data.points).toLocaleString('en-US')}} points remaining.`;setTimeout(()=>location.reload(),1600)}}catch(error){{statusBox.textContent=error.message;button.disabled=false}}}})</script></body></html>'''
    headers = {"Cache-Control": "private, no-store", "Vary": "Cookie"} if viewer else {"Cache-Control": "public, max-age=60"}
    return HTMLResponse(page, headers=headers)


@app.get("/shop/image/{filename}")
def private_shop_image(filename: str, request: Request) -> Response:
    if not re.fullmatch(r"[a-f0-9]{32}\.(png|jpg|webp)", filename):
        raise HTTPException(404, "Fotka nebyla nalezena.")
    path = SHOP_UPLOAD_DIR / filename
    if not path.is_file():
        raise HTTPException(404, "Fotka nebyla nalezena.")
    media_type = {"png": "image/png", "jpg": "image/jpeg", "webp": "image/webp"}[path.suffix[1:]]
    return FileResponse(path, media_type=media_type, headers={"Cache-Control": "public, max-age=86400", "X-Content-Type-Options": "nosniff"})


@app.get("/admin/shop", response_class=HTMLResponse)
def admin_shop_page(request: Request) -> HTMLResponse:
    try:
        csrf = admin_session(request, section="shop")
    except HTTPException as exc:
        message = "Sign in with an authorized Kick account." if exc.status_code == 401 else "You do not have permission to access the shop."
        return HTMLResponse(admin_kick_login_page(message), status_code=exc.status_code, headers={"Cache-Control": "no-store"})
    can_edit = admin_can_edit(request, "shop")
    page = '''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex,nofollow"><title>Shop · Kickbot</title><style>*{box-sizing:border-box}body{margin:0;background:#080c15;color:#f3f5f9;font:15px/1.5 Segoe UI,system-ui,sans-serif}main{max-width:1120px;margin:auto;padding:28px 18px 60px}header{display:flex;justify-content:space-between;gap:14px;align-items:center;flex-wrap:wrap}a{color:#f4bd55}h1{margin:12px 0 5px}.muted,.hint{color:#68778b}.card{background:#111827;border:1px solid #26344a;border-radius:13px;padding:20px;margin:16px 0;box-shadow:0 5px 20px #2638520a}.grid{display:grid;grid-template-columns:1fr 1fr;gap:12px}.field{display:grid;gap:6px}.field.full{grid-column:1/-1}.field label{font-size:13px;font-weight:700}.field input,.field textarea{width:100%;padding:10px;border:1px solid #34445d;border-radius:8px;font:inherit}.field textarea{min-height:76px;resize:vertical}.row{display:grid;grid-template-columns:80px minmax(130px,1fr) 2fr 110px 100px 170px;gap:12px;align-items:start;border-top:1px solid #26344a;padding:16px 0}.row img{width:76px;height:76px;object-fit:cover;border-radius:8px;background:#151f31}.row input,.row textarea{width:100%;padding:8px;border:1px solid #34445d;border-radius:7px;font:inherit}.row textarea{min-height:70px;resize:vertical}.actions{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.btn{border:0;border-radius:8px;background:#17253a;color:#fff;padding:10px 14px;font:inherit;font-weight:750;cursor:pointer}.btn.alt{background:#1e2b3d;color:#dce8f5}.btn:disabled{opacity:.5;cursor:default}.status{min-height:24px;color:#78e6a4}.table-wrap{overflow:auto}table{border-collapse:collapse;width:100%;min-width:760px}th,td{text-align:left;padding:11px;border-bottom:1px solid #26344a;vertical-align:top}th{background:#151f31;font-size:12px;text-transform:uppercase;color:#91a2ba}.pill{display:inline-block;padding:4px 9px;border-radius:99px;background:#111827db;color:#dce8f5;font-size:12px;font-weight:800}.pill.sent{background:#153a2b;color:#8ce4b5}.toggle{display:flex;align-items:center;gap:8px}.toggle input{width:auto}.notice{background:#151f31;border-radius:8px;padding:12px;font-size:13px;color:#aebdd0}@media(max-width:850px){.row{grid-template-columns:70px 1fr 1fr}.row .field.description{grid-column:2/4}.row .field.photo{grid-column:1/2}.grid{grid-template-columns:1fr}.field.full{grid-column:auto}}@media(max-width:520px){main{padding:18px 12px}.row{grid-template-columns:70px 1fr}.row .field{grid-column:2}.row .field.photo{grid-row:span 2;grid-column:1}.card{padding:15px}}</style></head><body><main><header><a href="/admin">← Back to Administration</a><nav><a href="/shop">Shop Preview</a>　<a href="/">Public Leaderboard</a></nav></header><h1>Shop · Kickbot</h1><p class="muted">Manage products and orders. The shop is public; Kick sign-in is required to redeem rewards.</p><div id="status" class="status"></div><section class="card" id="create-card"><h2>Add product</h2><div class="grid"><div class="field"><label for="new-name">Name</label><input id="new-name" maxlength="100"></div><div class="field"><label for="new-price">Price in points</label><input id="new-price" type="number" min="1" value="1"></div><div class="field"><label for="new-stock">Stock Quantity</label><input id="new-stock" type="number" min="0" value="1"></div><div class="field"><label for="new-image">Product image (PNG, JPG, or WebP; max 5 MB)</label><input id="new-image" type="file" accept="image/png,image/jpeg,image/webp"></div><div class="field full"><label for="new-description">Description</label><textarea id="new-description" maxlength="2000"></textarea></div></div><div class="actions" style="margin-top:14px"><button class="btn" id="create">Add product</button></div></section><section class="card"><h2>Products</h2><div id="products" class="muted">Loading…</div></section><section class="card"><h2>Orders</h2><p class="notice">Only administrators with shop edit access can view order contact details. Viewers can add them voluntarily in their profile.</p><div class="table-wrap"><table><thead><tr><th>Viewer</th><th>Contact</th><th>Reward</th><th>Price</th><th>Status</th><th>Fulfilled By</th><th>Time</th><th>Actions</th></tr></thead><tbody id="orders"></tbody></table></div></section></main><script>const csrf=__CSRF__,canEdit=__EDIT__,productsBox=document.querySelector('#products'),ordersBox=document.querySelector('#orders'),statusBox=document.querySelector('#status');function el(tag,text='',cls=''){const node=document.createElement(tag);if(text)node.textContent=text;if(cls)node.className=cls;return node}async function imageData(input){const file=input.files?.[0];if(!file)return '';if(file.size>5*1024*1024)throw Error('Image must be no larger than 5 MB.');const readBlob=blob=>new Promise((resolve,reject)=>{const reader=new FileReader();reader.onload=()=>resolve(String(reader.result));reader.onerror=()=>reject(Error('Could not load the image.'));reader.readAsDataURL(blob)});if(file.size<=500*1024)return await readBlob(file);const bitmap=await createImageBitmap(file);let width=Math.min(1200,bitmap.width),height=Math.max(1,Math.round(bitmap.height*width/bitmap.width));for(let attempt=0;attempt<5;attempt++){const canvas=document.createElement('canvas');canvas.width=width;canvas.height=height;canvas.getContext('2d').drawImage(bitmap,0,0,width,height);let blob=await new Promise(resolve=>canvas.toBlob(resolve,'image/webp',0.78));if(!blob)blob=await new Promise(resolve=>canvas.toBlob(resolve,'image/jpeg',0.78));if(blob&&blob.size<=600*1024){bitmap.close();return await readBlob(blob)}width=Math.round(width*0.78);height=Math.max(1,Math.round(height*0.78))}bitmap.close();throw Error('Could not resize the image to a safe file size.')}async function api(path,method='GET',body){const response=await fetch(path,{method,headers:{...(body?{'Content-Type':'application/json'}:{}),...(method!=='GET'?{'X-CSRF-Token':csrf}:{})},body:body?JSON.stringify(body):undefined,cache:'no-store'});const data=await response.json().catch(()=>({}));if(!response.ok)throw Error(data.detail||'The request failed.');return data}function field(label,control,cls=''){const box=el('label','',`field ${cls}`);box.append(el('span',label),control);return box}function productRow(p){const row=el('article','','row'),img=el('img');img.alt='Product image';if(p.image_url)img.src=p.image_url;else img.style.visibility='hidden';const photo=field('Image',img,'photo');const name=document.createElement('input');name.maxLength=100;name.value=p.name;const nameField=field('Name',name);const description=document.createElement('textarea');description.maxLength=2000;description.value=p.description;const descriptionField=field('Description',description,'description');const price=document.createElement('input');price.type='number';price.min='1';price.value=String(p.price_points);const priceField=field('Price in points',price);const stock=document.createElement('input');stock.type='number';stock.min='0';stock.value=String(p.stock);const stockField=field('Stock Quantity',stock);const file=document.createElement('input');file.type='file';file.accept='image/png,image/jpeg,image/webp';file.disabled=!canEdit;const enabled=document.createElement('input');enabled.type='checkbox';enabled.checked=!!p.enabled;const state=el('div','','actions');const toggle=el('label','Enabled','toggle');toggle.prepend(enabled);const fileField=field('Replace image — uploading starts after selection',file);file.onchange=async()=>{if(!file.files?.[0])return;try{statusBox.textContent='Uploading image…';save.disabled=true;const result=await api('/admin/api/shop/products/'+p.id+'/image','POST',{image_data:await imageData(file)});img.src=result.image_url+'?v='+Date.now();img.style.visibility='visible';file.value='';statusBox.textContent='Image uploaded and saved.'}catch(e){statusBox.textContent=e.message}finally{save.disabled=!canEdit}};const save=el('button','Save Changes','btn');save.disabled=!canEdit;save.onclick=async()=>{try{statusBox.textContent='Saving product…';await api('/admin/api/shop/products/'+p.id,'PUT',{name:name.value,description:description.value,price_points:Number(price.value),stock:Number(stock.value),enabled:enabled.checked});statusBox.textContent='Product saved.';await load()}catch(e){statusBox.textContent=e.message}};state.append(toggle,save);row.append(photo,nameField,descriptionField,priceField,stockField,fileField,state);return row}async function load(){const d=await api('/admin/api/shop/products');productsBox.replaceChildren();if(!d.items.length)productsBox.append(el('p','No products have been added yet.'));d.items.forEach(p=>productsBox.append(productRow(p)));const orders=await api('/admin/api/shop/orders');ordersBox.replaceChildren();if(!orders.items.length){const row=el('tr'),cell=el('td','No orders yet.');cell.colSpan=8;row.append(cell);ordersBox.append(row)}orders.items.forEach(o=>{const row=el('tr');const contact=document.createElement('td');contact.className='contact-cell';const email=document.createElement('div');email.textContent='Email: '+(o.contact_email||'—');const discord=document.createElement('div');discord.textContent='Discord: '+(o.contact_discord||'—');contact.append(email,discord);row.append(el('td',o.username),contact,el('td',o.product_name),el('td',Number(o.price_points).toLocaleString('en-US')+' points'));const state=el('td');state.append(el('span',o.status==='sent'?'Sent':'Pending','pill '+(o.status==='sent'?'sent':'')));row.append(state,el('td',o.fulfilled_by_username||'—'),el('td',new Date(o.created_at).toLocaleString('en-US')));const action=el('td');if(canEdit&&o.status!=='cancelled'){const button=el('button',o.status==='sent'?'Mark as pending':'Mark as fulfilled','btn alt');button.onclick=async()=>{try{await api('/admin/api/shop/orders/'+o.id+'/status','POST',{status:o.status==='sent'?'pending':'sent'});statusBox.textContent='Order status saved.';await load()}catch(e){statusBox.textContent=e.message}};action.append(button)}row.append(action);ordersBox.append(row)})}if(canEdit){document.querySelector('#create').onclick=async()=>{try{statusBox.textContent='Adding product…';await api('/admin/api/shop/products','POST',{name:document.querySelector('#new-name').value,description:document.querySelector('#new-description').value,price_points:Number(document.querySelector('#new-price').value),stock:Number(document.querySelector('#new-stock').value),enabled:true,image_data:await imageData(document.querySelector('#new-image'))});document.querySelector('#new-name').value='';document.querySelector('#new-description').value='';document.querySelector('#new-image').value='';statusBox.textContent='Product added.';await load()}catch(e){statusBox.textContent=e.message}}}else document.querySelector('#create-card').hidden=true;load().catch(e=>statusBox.textContent=e.message);</script></main></body></html>'''
    page = page.replace("__CSRF__", json.dumps(csrf)).replace("__EDIT__", str(can_edit).lower())
    return HTMLResponse(page, headers={"Cache-Control": "private, no-store", "Vary": "Cookie", "X-Robots-Tag": "noindex, nofollow"})


@app.get("/admin/api/shop/products")
def shop_products_api(request: Request) -> dict[str, Any]:
    admin_session(request, section="shop")
    with connect() as db:
        rows = db.execute("SELECT * FROM shop_products ORDER BY enabled DESC, name COLLATE NOCASE, id").fetchall()
    return {"items": [
        {"id": int(row["id"]), "name": str(row["name"]), "description": str(row["description"]), "price_points": int(row["price_points"]), "stock": int(row["stock"]), "enabled": bool(row["enabled"]), "image_url": f"/shop/image/{row['image_filename']}" if row["image_filename"] else ""}
        for row in rows
    ]}


@app.post("/admin/api/shop/products")
async def shop_product_create(request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="shop", edit=True)
    require_csrf(request, csrf)
    if int(request.headers.get("content-length", "0") or 0) > 900_000:
        raise HTTPException(413, "Image is too large for the web form. Resize it and try again.")
    try:
        data = await request.json()
    except Exception as exc:
        raise HTTPException(400, "Invalid product data.") from exc
    if not isinstance(data, dict):
        raise HTTPException(400, "Invalid product data.")
    values = shop_product_values(data)
    image_data = str(data.get("image_data", ""))
    filename = save_shop_image(image_data) if image_data else None
    actor = shop_actor(request)
    now = datetime.now(timezone.utc).isoformat()
    try:
        with DB_LOCK, connect() as db:
            cursor = db.execute(
                "INSERT INTO shop_products(name, description, price_points, stock, image_filename, enabled, created_by_id, created_by_username, created_at, updated_at) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (values["name"], values["description"], values["price_points"], values["stock"], filename, int(values["enabled"]), actor["id"], actor["username"], now, now),
            )
            product_id = int(cursor.lastrowid)
            shop_audit(db, actor, f"product.{product_id}", None, json.dumps(values, ensure_ascii=False))
    except Exception:
        if filename:
            (SHOP_UPLOAD_DIR / filename).unlink(missing_ok=True)
        raise
    return {"ok": True, "id": product_id}


@app.put("/admin/api/shop/products/{product_id}")
async def shop_product_update(product_id: int, request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="shop", edit=True)
    require_csrf(request, csrf)
    if int(request.headers.get("content-length", "0") or 0) > 900_000:
        raise HTTPException(413, "Image is too large for the web form. Resize it and try again.")
    try:
        data = await request.json()
    except Exception as exc:
        raise HTTPException(400, "Invalid product data.") from exc
    if not isinstance(data, dict):
        raise HTTPException(400, "Invalid product data.")
    values = shop_product_values(data)
    image_data = str(data.get("image_data", ""))
    clear_image = bool(data.get("clear_image", False))
    new_filename = save_shop_image(image_data) if image_data else None
    actor = shop_actor(request)
    old_filename = None
    try:
        with DB_LOCK, connect() as db:
            old = db.execute("SELECT * FROM shop_products WHERE id=?", (product_id,)).fetchone()
            if not old:
                raise HTTPException(404, "Produkt nebyl nalezen.")
            old_filename = str(old["image_filename"]) if old["image_filename"] else None
            image_filename = new_filename if new_filename else (None if clear_image else old_filename)
            old_values = {key: old[key] for key in ("name", "description", "price_points", "stock", "enabled", "image_filename")}
            db.execute(
                "UPDATE shop_products SET name=?, description=?, price_points=?, stock=?, image_filename=?, enabled=?, updated_at=? WHERE id=?",
                (values["name"], values["description"], values["price_points"], values["stock"], image_filename, int(values["enabled"]), datetime.now(timezone.utc).isoformat(), product_id),
            )
            for key, value in values.items():
                changed = bool(old_values[key]) != value if key == "enabled" else old_values[key] != value
                if changed:
                    shop_audit(db, actor, f"product.{product_id}.{key}", old_values[key], value)
            if old_values["image_filename"] != image_filename:
                shop_audit(db, actor, f"product.{product_id}.image", old_values["image_filename"], image_filename)
    except Exception:
        if new_filename:
            (SHOP_UPLOAD_DIR / new_filename).unlink(missing_ok=True)
        raise
    if old_filename and (new_filename or clear_image) and old_filename != image_filename:
        (SHOP_UPLOAD_DIR / old_filename).unlink(missing_ok=True)
    return {"ok": True}


@app.post("/admin/api/shop/products/{product_id}/image")
async def shop_product_image_upload(product_id: int, request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="shop", edit=True)
    require_csrf(request, csrf)
    if int(request.headers.get("content-length", "0") or 0) > 900_000:
        raise HTTPException(413, "Image is too large for the web form. Resize it and try again.")
    try:
        data = await request.json()
    except Exception as exc:
        raise HTTPException(400, "Could not read the image.") from exc
    image_data = str(data.get("image_data", "")) if isinstance(data, dict) else ""
    if not image_data:
        raise HTTPException(400, "Select a product image.")
    filename = save_shop_image(image_data)
    actor = shop_actor(request)
    old_filename = None
    try:
        with DB_LOCK, connect() as db:
            product = db.execute("SELECT image_filename FROM shop_products WHERE id=?", (product_id,)).fetchone()
            if not product:
                raise HTTPException(404, "Produkt nebyl nalezen.")
            old_filename = str(product["image_filename"]) if product["image_filename"] else None
            db.execute("UPDATE shop_products SET image_filename=?, updated_at=? WHERE id=?", (filename, datetime.now(timezone.utc).isoformat(), product_id))
            shop_audit(db, actor, f"product.{product_id}.image", old_filename, filename)
    except Exception:
        (SHOP_UPLOAD_DIR / filename).unlink(missing_ok=True)
        raise
    if old_filename and old_filename != filename:
        (SHOP_UPLOAD_DIR / old_filename).unlink(missing_ok=True)
    return {"ok": True, "image_url": f"/shop/image/{filename}"}


@app.post("/admin/api/shop/purchase")
async def shop_purchase(request: Request) -> dict[str, Any]:
    actor = viewer_session(request)
    if not actor:
        raise HTTPException(401, "Sign in with Kick to redeem a reward.")
    csrf = hmac.new(ADMIN_SESSION_SECRET.encode(), f"admin-kick-csrf:{actor['id']}".encode(), hashlib.sha256).hexdigest()
    require_csrf(request, csrf)
    try:
        data = await request.json()
        product_id = int(data.get("product_id")) if isinstance(data, dict) else 0
    except Exception as exc:
        raise HTTPException(400, "Select a valid reward.") from exc
    if product_id <= 0:
        raise HTTPException(400, "Select a valid reward.")
    now = datetime.now(timezone.utc).isoformat()
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        product = db.execute("SELECT id, name, price_points, stock FROM shop_products WHERE id=? AND enabled=1", (product_id,)).fetchone()
        if not product:
            raise HTTPException(404, "This reward is no longer available.")
        if int(product["stock"]) < 1:
            raise HTTPException(409, "This reward is out of stock.")
        viewer = db.execute("SELECT points FROM viewers WHERE user_id=?", (actor["id"],)).fetchone()
        balance = int(viewer["points"]) if viewer else 0
        price = int(product["price_points"])
        if balance < price:
            raise HTTPException(409, f"You do not have enough points. Your balance is {balance}; the reward costs {price}.")
        changed = db.execute("UPDATE shop_products SET stock=stock-1, updated_at=? WHERE id=? AND enabled=1 AND stock>0", (now, product_id)).rowcount
        if not changed:
            raise HTTPException(409, "This reward is out of stock.")
        db.execute("UPDATE viewers SET points=points-? WHERE user_id=?", (price, actor["id"]))
        cursor = db.execute(
            "INSERT INTO shop_orders(user_id, username, product_id, product_name, price_points, status, created_at) VALUES(?, ?, ?, ?, ?, 'pending', ?)",
            (actor["id"], actor["username"], product_id, str(product["name"]), price, now),
        )
        order_id = int(cursor.lastrowid)
        new_balance = balance - price
        shop_audit(db, actor, f"order.{order_id}.created", None, json.dumps({"product": str(product["name"]), "price_points": price}, ensure_ascii=False))
    return {"ok": True, "order_id": order_id, "product_name": str(product["name"]), "points": new_balance, "status": "pending"}


@app.get("/admin/api/shop/orders")
def shop_orders_api(request: Request) -> dict[str, Any]:
    admin_session(request, section="shop")
    can_view_contact = admin_can_edit(request, "shop")
    with connect() as db:
        rows = db.execute(
            "SELECT o.*, v.email AS contact_email, v.discord_name AS contact_discord "
            "FROM shop_orders o LEFT JOIN viewers v ON v.user_id=o.user_id "
            "ORDER BY CASE o.status WHEN 'pending' THEN 0 ELSE 1 END, o.id DESC LIMIT 500"
        ).fetchall()
    items = []
    for row in rows:
        item = dict(row)
        if not can_view_contact:
            item.pop("contact_email", None)
            item.pop("contact_discord", None)
        items.append(item)
    return {"items": items}


@app.post("/admin/api/shop/orders/{order_id}/status")
async def shop_order_status(order_id: int, request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="shop", edit=True)
    require_csrf(request, csrf)
    try:
        data = await request.json()
    except Exception as exc:
        raise HTTPException(400, "Invalid order status.") from exc
    status = str(data.get("status", "")) if isinstance(data, dict) else ""
    if status not in {"pending", "sent"}:
        raise HTTPException(400, "Status must be pending or fulfilled.")
    actor = shop_actor(request)
    now = datetime.now(timezone.utc).isoformat()
    with DB_LOCK, connect() as db:
        order = db.execute("SELECT status, fulfilled_by_username FROM shop_orders WHERE id=?", (order_id,)).fetchone()
        if not order:
            raise HTTPException(404, "Order was not found.")
        if order["status"] == "cancelled":
            raise HTTPException(409, "Cancelled orders cannot be edited.")
        fulfilled_id = actor["id"] if status == "sent" else None
        fulfilled_name = actor["username"] if status == "sent" else None
        fulfilled_at = now if status == "sent" else None
        db.execute("UPDATE shop_orders SET status=?, fulfilled_by_id=?, fulfilled_by_username=?, fulfilled_at=? WHERE id=?", (status, fulfilled_id, fulfilled_name, fulfilled_at, order_id))
        shop_audit(db, actor, f"order.{order_id}.status", order["status"], status)
    return {"ok": True}


@app.get("/admin/discord", response_class=HTMLResponse)
def admin_discord_page(request: Request) -> HTMLResponse:
    try:
        csrf = admin_session(request, section="discord")
    except HTTPException as exc:
        message = "Sign in with an authorized Kick account." if exc.status_code == 401 else "Only approved Kick accounts can access this page."
        return HTMLResponse(admin_kick_login_page(message), status_code=exc.status_code)
    page = '''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="theme-color" content="#080c15"><title>Discord Notifications</title><style>*{box-sizing:border-box}body{margin:0;background:#080c15;color:#f3f5f9;font:15px/1.5 Segoe UI,system-ui,sans-serif}main{max-width:850px;margin:auto;padding:28px 20px 60px}header{display:flex;justify-content:space-between;margin-bottom:28px}a{color:#f4bd55}h1{margin:0 0 6px}.lead{margin:0 0 22px;color:#91a2ba}.card{background:#111827;border:1px solid #26344a;border-radius:12px;padding:22px;margin:16px 0;box-shadow:0 5px 20px #2638520a}.field{display:grid;gap:6px;margin:16px 0}.field label{font-weight:700;font-size:13px}.field input,.field textarea{width:100%;padding:11px;border:1px solid #34445d;border-radius:7px;font:inherit}.field textarea{min-height:110px;resize:vertical}.hint{color:#91a2ba;font-size:13px;margin:4px 0}.toggle{display:flex;align-items:center;gap:10px}.toggle input{width:18px;height:18px}.actions{display:flex;gap:10px;flex-wrap:wrap;margin-top:18px}button{border:0;border-radius:7px;background:#17253a;color:#fff;padding:11px 16px;font-weight:700;cursor:pointer}button.secondary{background:#1e2b3d;color:#dce8f5}.status{min-height:24px;margin-top:12px;color:#78e6a4}.warning{padding:12px 14px;background:#1a293b;border:1px solid #344a65;border-radius:8px;color:#c5d2e2;font-size:13px}@media(max-width:560px){main{padding:18px 12px}.card{padding:16px}header{gap:12px;flex-wrap:wrap}}</style></head><body><main><header><a href="/admin">← Back to Administration</a><a href="/">Public Leaderboard</a></header><h1>Stream Discord Notification</h1><p class="lead">When the configured channel goes LIVE, the bot posts a message in the selected Discord channel.</p><section class="card"><label class="toggle"><input id="enabled" type="checkbox"><strong>Send a notification when the stream starts</strong></label><div class="field"><label for="webhook">Discord webhook URL</label><input id="webhook" type="password" autocomplete="new-password" placeholder="https://discord.com/api/webhooks/…"><p class="hint">Create a webhook in the settings of your Discord channel. Treat its URL like a password and never share it.</p></div><div class="field"><label for="display-name">Bot Display Name in Discord</label><input id="display-name" maxlength="80" placeholder="Kickbot"></div><div class="field"><label for="avatar-url">Avatar Image URL</label><input id="avatar-url" type="url" autocomplete="off" placeholder="https://…"><p class="hint">Use a publicly accessible HTTPS URL for a square image (PNG, JPG, or GIF).</p></div><div class="field"><label for="message">Stream Start Message</label><textarea id="message" maxlength="2000" placeholder="🟢 {channel} is live! {stream_url}"></textarea><p class="hint">Variables: <code>{channel}</code> inserts the broadcaster name, <code>{stream_url}</code> inserts the stream link. Message limit: 2,000 characters.</p></div><div class="warning">The bot will not send mentions <code>@everyone</code> or mass mentions. The notification is sent only when the channel changes from offline to live.</div><div class="actions"><button id="save">Save Settings</button><button class="secondary" id="test">Send Test Message</button><button class="secondary" id="announce">Send Stream Notification</button></div><div class="status" id="status"></div></section><script>const csrf=decodeURIComponent('__CSRF__'),canEdit=__CAN_EDIT__,isOwner=__IS_OWNER__,status=document.querySelector('#status');async function load(){const r=await fetch('/admin/api/discord');if(!r.ok)throw new Error('Could not load Discord settings.');const d=await r.json();document.querySelector('#enabled').checked=!!d.enabled;document.querySelector('#webhook').value=d.webhookUrl||'';if(d.webhookConfigured&&!d.webhookUrl)document.querySelector('#webhook').placeholder='A webhook is already configured. Leave blank to keep it.';document.querySelector('#display-name').value=d.displayName||'Kickbot';document.querySelector('#avatar-url').value=d.avatarUrl||'';document.querySelector('#message').value=d.startMessage||''}document.querySelector('#save').onclick=async()=>{status.textContent='Saving…';const body={enabled:document.querySelector('#enabled').checked,webhookUrl:document.querySelector('#webhook').value.trim(),displayName:document.querySelector('#display-name').value.trim(),avatarUrl:document.querySelector('#avatar-url').value.trim(),startMessage:document.querySelector('#message').value};const r=await fetch('/admin/api/discord',{method:'PUT',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify(body)});const d=await r.json().catch(()=>({}));status.textContent=r.ok?'Discord settings saved.':(d.detail||'Could not save your changes.');};document.querySelector('#test').onclick=async()=>{status.textContent='Sending test message…';const r=await fetch('/admin/api/discord/test',{method:'POST',headers:{'X-CSRF-Token':csrf}});const d=await r.json().catch(()=>({}));status.textContent=r.ok?'Test message sent to Discord.':(d.detail||'Could not send the test message.');};document.querySelector('#announce').onclick=async()=>{if(!window.confirm('Send the stream-start announcement to Discord?'))return;status.textContent='Sending announcement…';const r=await fetch('/admin/api/discord/announce',{method:'POST',headers:{'X-CSRF-Token':csrf}});const d=await r.json().catch(()=>({}));status.textContent=r.ok?'Stream announcement sent to Discord.':(d.detail||'Could not send the announcement.');};if(!canEdit){document.querySelectorAll('#enabled,#webhook,#display-name,#avatar-url,#message,#save').forEach(el=>el.disabled=true);document.querySelector('#save').hidden=true}if(!isOwner){document.querySelector('#test').hidden=true;document.querySelector('#announce').hidden=true}load().catch(e=>status.textContent=e.message);</script></main></body></html>'''
    can_edit = admin_can_edit(request, "discord")
    is_owner = is_owner_session(viewer_session(request) or {"id": "", "username": ""})
    page = page.replace("__CSRF__", csrf).replace("__CAN_EDIT__", str(can_edit).lower()).replace("__IS_OWNER__", str(is_owner).lower())
    return HTMLResponse(page, headers={"Cache-Control": "no-store"})


@app.get("/admin/api/discord")
def get_discord_settings(request: Request) -> dict[str, Any]:
    admin_session(request, section="discord")
    owner = is_owner_session(viewer_session(request) or {"id": "", "username": ""})
    settings = config().get("discord", {})
    settings = settings if isinstance(settings, dict) else {}
    return {
        "enabled": bool(settings.get("enabled", False)),
        "webhookUrl": str(settings.get("webhookUrl", "")) if owner else "",
        "webhookConfigured": bool(settings.get("webhookUrl", "")),
        "displayName": str(settings.get("displayName", "Kickbot")),
        "avatarUrl": str(settings.get("avatarUrl", "")),
        "startMessage": str(settings.get("startMessage", "🟢 {channel} is live! {stream_url}")),
    }


@app.put("/admin/api/discord")
async def update_discord_settings(request: Request) -> dict[str, bool]:
    csrf = admin_session(request, section="discord", edit=True)
    require_csrf(request, csrf)
    try:
        supplied = await request.json()
    except Exception as exc:
        raise HTTPException(400, "Invalid JSON.") from exc
    if not isinstance(supplied, dict):
        raise HTTPException(400, "Settings must be a JSON object.")
    enabled = bool(supplied.get("enabled", False))
    webhook_url = str(supplied.get("webhookUrl", "")).strip()
    display_name = str(supplied.get("displayName", "Kickbot")).strip()
    avatar_url = str(supplied.get("avatarUrl", "")).strip()
    start_message = str(supplied.get("startMessage", "")).strip()
    current = config()
    old_settings = current.get("discord", {}) if isinstance(current.get("discord", {}), dict) else {}
    viewer = viewer_session(request) or {"id": "", "username": ""}
    if not is_owner_session(viewer) and not webhook_url:
        webhook_url = str(old_settings.get("webhookUrl", ""))
    if enabled and not discord_webhook_is_valid(webhook_url):
        raise HTTPException(400, "Enter a valid Discord webhook URL from discord.com/api/webhooks/…")
    if len(start_message) > 2000:
        raise HTTPException(400, "Message must be no longer than 2,000 characters.")
    if enabled and not start_message:
        raise HTTPException(400, "Stream start message cannot be empty.")
    if len(display_name) > 80:
        raise HTTPException(400, "Webhook display name must be no longer than 80 characters.")
    if avatar_url:
        try:
            parsed_avatar = urlsplit(avatar_url)
            valid_avatar = parsed_avatar.scheme == "https" and bool(parsed_avatar.hostname) and not parsed_avatar.username and not parsed_avatar.password and not parsed_avatar.fragment
        except ValueError:
            valid_avatar = False
        if not valid_avatar or len(avatar_url) > 500:
            raise HTTPException(400, "Avatar must be a valid public HTTPS URL.")
    try:
        for _, field_name, format_spec, conversion in string.Formatter().parse(start_message):
            if field_name and field_name not in {"channel", "stream_url"}:
                raise ValueError(f"Unknown template variable {{{field_name}}}")
            if format_spec or conversion:
                raise ValueError("Template formatting is not supported.")
    except ValueError as exc:
        raise HTTPException(400, f"Invalid message template: {exc}") from exc
    new_settings = {"enabled": enabled, "webhookUrl": webhook_url, "displayName": display_name, "avatarUrl": avatar_url, "startMessage": start_message}
    current["discord"] = new_settings
    save_config(current)
    changes = []
    if bool(old_settings.get("enabled", False)) != enabled:
        changes.append(("discord.enabled", str(bool(old_settings.get("enabled", False))), str(enabled)))
    if str(old_settings.get("webhookUrl", "")) != webhook_url:
                changes.append(("discord.webhookUrl", "configured" if old_settings.get("webhookUrl") else "not configured", "configured" if webhook_url else "not configured"))
    if str(old_settings.get("startMessage", "")) != start_message:
        changes.append(("discord.startMessage", str(old_settings.get("startMessage", "")), start_message))
    if str(old_settings.get("displayName", "Kickbot")) != display_name:
        changes.append(("discord.displayName", str(old_settings.get("displayName", "Kickbot")), display_name))
    if str(old_settings.get("avatarUrl", "")) != avatar_url:
                changes.append(("discord.avatarUrl", "configured" if old_settings.get("avatarUrl") else "not configured", "configured" if avatar_url else "not configured"))
    if changes:
        actor = viewer_session(request) or {"id": "unknown", "username": "unknown"}
        now = datetime.now(timezone.utc).isoformat()
        with DB_LOCK, connect() as db:
            db.executemany(
                "INSERT INTO settings_audit(actor_id, actor_username, section, field, old_value, new_value, created_at) VALUES(?, ?, ?, ?, ?, ?, ?)",
                [(actor["id"], actor["username"], "discord", field, old_value, new_value, now) for field, old_value, new_value in changes],
            )
    return {"ok": True}


@app.post("/admin/api/discord/test")
def test_discord_webhook(request: Request) -> dict[str, bool]:
    csrf = admin_session(request, owner_only=True)
    require_csrf(request, csrf)
    settings = config().get("discord", {})
    settings = settings if isinstance(settings, dict) else {}
    webhook_url = str(settings.get("webhookUrl", "")).strip()
    display_name = str(settings.get("displayName", "Kickbot"))
    avatar_url = str(settings.get("avatarUrl", ""))
    if not discord_webhook_is_valid(webhook_url):
        raise HTTPException(400, "Save a valid Discord webhook URL first.")
    if not send_discord_webhook("🧪 Kickbot test message — Discord integration is working.", webhook_url, display_name, avatar_url):
        raise HTTPException(502, "Discord did not accept the test message. Check the webhook URL.")
    return {"ok": True}


@app.post("/admin/api/discord/announce")
def announce_discord_stream_start_manual(request: Request) -> dict[str, bool]:
    csrf = admin_session(request, owner_only=True)
    require_csrf(request, csrf)
    if not send_discord_stream_start():
        raise HTTPException(502, "Could not send the Discord notification. Check that the integration is enabled and the webhook is valid.")
    return {"ok": True}


def admin_settings_page(request: Request, section: str) -> HTMLResponse:
    try:
        csrf = admin_session(request, section=section)
    except HTTPException as exc:
        message = "Sign in with an authorized Kick account." if exc.status_code == 401 else "Only approved Kick accounts can access this page."
        page = admin_kick_login_page(message).replace(
            "Administration is available only to the channel owner.",
            "Administration is available only to pre-approved Kick accounts.",
        )
        return HTMLResponse(page, status_code=exc.status_code)
    can_edit = admin_can_edit(request, section)
    csrf_js = csrf
    html = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Kickbot · Administration</title><style>
    *{box-sizing:border-box}body{margin:0;background:#080c15;color:#f3f5f9;font:15px/1.45 Segoe UI,system-ui,sans-serif}.shell{max-width:1050px;margin:auto;padding:28px 20px 70px}.bar{display:flex;align-items:center;justify-content:space-between;margin-bottom:26px}.brand{font-size:19px;font-weight:850}.brand span{color:#f4bd55}.bar a,.bar button{color:#f4bd55}h1{margin:0 0 6px;font-size:30px}h2{font-size:19px;margin:0 0 4px}.lead{margin:0 0 23px;color:#91a2ba}.card{background:#111827;border:1px solid #26344a;border-radius:12px;padding:22px;margin:16px 0;box-shadow:0 5px 20px #2638520a}.sub{color:#91a2ba;font-size:13px;margin:0 0 18px}.list{display:grid;gap:10px}.command,.timer{display:grid;gap:10px;align-items:start;padding:12px;background:#151f31;border:1px solid #26344a;border-radius:9px}.command{grid-template-columns:150px minmax(180px,1fr) 120px 72px 110px 86px}.command .public-desc{grid-column:1/-1}.timer{grid-template-columns:1fr 2fr 125px 125px 82px 82px}.timer input[type=checkbox]{width:auto}.field label{display:block;font-size:12px;color:#91a2ba;margin-bottom:5px}.field input,.field textarea{width:100%;padding:10px;border:1px solid #34445d;border-radius:7px;font:inherit;background:#111827}.field textarea{min-height:42px;resize:vertical}.field input[type=checkbox]{width:auto}.btn{border:0;background:#17253a;color:white;border-radius:7px;padding:10px 14px;font-weight:700;cursor:pointer}.btn.alt{background:#1e2b3d;color:#dce8f5}.btn.danger{background:#3a1c24;color:#ffc3c3}.actions{display:flex;gap:8px;flex-wrap:wrap;margin-top:14px}.status{min-height:21px;color:#78e6a4;font-size:13px}.warn{background:#2c2514;color:#f4d99f;padding:11px 13px;border-radius:8px;margin-top:14px;font-size:13px}.footer{color:#8a96a6;font-size:12px}@media(max-width:800px){.timer{grid-template-columns:1fr 1fr}.timer .wide{grid-column:1/-1}}@media(max-width:560px){.shell{padding:18px 12px}.command{grid-template-columns:1fr}.timer{grid-template-columns:1fr 1fr}.bar{align-items:flex-start}}
    </style></head><body><main class="shell"><header class="bar"><div class="brand">KICKBOT <span>//</span> ADMINISTRATION</div><div><a href="/">Public Leaderboard</a>　<a href="/logout">Log Out Kick Account</a></div></header><h1>Bot Settings</h1><p class="lead">Add commands and automatic chat messages. Changes are saved to Kickbot settings.</p>
    <section class="card"><h2>Chat Commands</h2><p class="sub">Enter the command including its exclamation mark. Set the cooldown in seconds (0 = disabled); moderators are exempt. Each command can be enabled or disabled. Responses can use {username}, {points}, {points_word}, {watchtime}, {rank}, {leaderboard}, {tips_url} and {args}.</p><div id="commands" class="list"></div><div class="actions"><button class="btn alt" id="add-command">＋ Add Command</button></div></section>
    <section class="card"><h2>Thank-You Messages</h2><p class="sub">View and edit messages for follows, subscriptions, gifts, Kicks, and donations. Available placeholders are listed for each message.</p><div id="event-messages" class="list"></div></section>
    <section class="card"><h2>Chat Moderation</h2><p class="sub">Moderators and the broadcaster are exempt from these rules. Timeouts require reconnecting the bot with the moderation:ban scope.</p><div class="list"><label class="field"><input id="mod-links-enabled" type="checkbox"> Time out users without a subscription for posting links</label><label class="field"><input id="mod-spam-enabled" type="checkbox"> Zapnout timeout za spam</label><div class="field"><label for="mod-spam-limit">Spam Message Limit</label><input id="mod-spam-limit" type="number" min="2" max="100"></div><div class="field"><label for="mod-spam-window">Time Window (seconds)</label><input id="mod-spam-window" type="number" min="2" max="300"></div><div class="field"><label for="mod-timeout">Timeout duration (seconds, multiples of 60)</label><input id="mod-timeout" type="number" min="60" max="604800" step="60"></div><div class="field"><label for="mod-link-message">Link message · variables {username}, {seconds}</label><textarea id="mod-link-message"></textarea></div><div class="field"><label for="mod-spam-message">Spam message · variables {username}, {seconds}</label><textarea id="mod-spam-message"></textarea></div></div><div class="warn">The Kick API supports timeouts starting at 60 seconds and applies them in whole-minute increments. The default is 60 seconds. Moderators can post links and send messages without spam restrictions. !permit username allows a user to post links for 1 minute.</div></section>
    <section class="card"><h2>Automatic Messages · Timers</h2><p class="sub">Timers run only while the stream is live. If both a time and message count are set, both conditions must be met. Set either to zero to disable that condition. The default timer runs every 10 minutes.</p><div id="timers" class="list"></div><div class="actions"><button class="btn alt" id="add-timer">＋ Add Timer</button></div><div class="warn">Set a sufficient interval to avoid flooding chat with automatic messages. Save after adding.</div></section>
    <div class="actions"><button class="btn" id="save">Save Changes</button><span id="status" class="status"></span></div><p class="footer">Moderator command: !addpoints username amount. Activity points are awarded only while the stream is live.</p></main><script>
    const csrf=__CSRF__;let settings={};const commands=document.querySelector('#commands'),timers=document.querySelector('#timers'),eventMessages=document.querySelector('#event-messages'),status=document.querySelector('#status');function field(label,value,cls=''){const wrap=document.createElement('div');wrap.className='field '+cls;const l=document.createElement('label');l.textContent=label;wrap.append(l);const input=document.createElement(label==='Response'?'textarea':'input');input.value=value||'';wrap.append(input);return [wrap,input]}function removeButton(parent){const b=document.createElement('button');b.type='button';b.className='btn danger';b.textContent='Remove';b.onclick=()=>parent.remove();return b}function commandRow(name='',response='',enabled=true,cooldownSeconds=0,showPublicly=false,publicDescription=''){const row=document.createElement('div');row.className='command';const [a,ai]=field('Command',name);ai.placeholder='!discord';ai.dataset.key='name';const [b,bi]=field('Response',response);bi.placeholder='Join our Discord: {args}';bi.dataset.key='response';const [c,ci]=field('Cooldown (seconds)',cooldownSeconds);ci.type='number';ci.min='0';ci.max='86400';ci.dataset.key='cooldown';const toggle=document.createElement('label');toggle.className='field';toggle.textContent='Enabled';const check=document.createElement('input');check.type='checkbox';check.checked=enabled;check.dataset.key='enabled';toggle.append(check);const pub=document.createElement('label');pub.className='field';pub.textContent='Show publicly';const pubCheck=document.createElement('input');pubCheck.type='checkbox';pubCheck.checked=showPublicly;pubCheck.dataset.key='public';pub.append(pubCheck);const [d,di]=field('Public description',publicDescription,'public-desc');di.maxLength=160;di.dataset.key='publicDescription';di.placeholder='For example: Link to my Discord server.';if(['!donate','!top','!profile'].includes(name.toLowerCase()))d.hidden=true;ai.addEventListener('input',()=>{d.hidden=['!donate','!top','!profile'].includes(ai.value.trim().toLowerCase())});row.append(a,b,c,toggle,pub,removeButton(row),d);commands.append(row)}function timerRow(t={}){const row=document.createElement('div');row.className='timer';row.dataset.id=t.id||('timer-'+Date.now().toString(36)+'-'+Math.random().toString(36).slice(2));const [a,ai]=field('Name',t.name||'New timer');ai.dataset.key='name';const [b,bi]=field('Automatic message',t.message||'');b.classList.add('wide');bi.dataset.key='message';const [c,ci]=field('Interval (seconds)',t.intervalSeconds??600);ci.type='number';ci.min='0';ci.dataset.key='seconds';const [d,di]=field('Message count',t.intervalMessages??0);di.type='number';di.min='0';di.dataset.key='messages';const toggle=document.createElement('label');toggle.className='field';toggle.textContent='Enabled';const check=document.createElement('input');check.type='checkbox';check.checked=t.enabled!==false;check.dataset.key='enabled';toggle.append(check);row.append(a,b,c,d,toggle,removeButton(row));timers.append(row)}function readRows(parent,kind){return [...parent.children].map(row=>{const get=k=>row.querySelector(`[data-key="${k}"]`);if(kind==='command')return {name:get('name').value.trim(),response:get('response').value,cooldownSeconds:Number(get('cooldown').value||0),enabled:get('enabled').checked,showPublicly:get('public').checked,publicDescription:get('publicDescription').value.trim()};return {id:row.dataset.id,name:get('name').value.trim(),message:get('message').value.trim(),intervalSeconds:Number(get('seconds').value||0),intervalMessages:Number(get('messages').value||0),enabled:get('enabled').checked}})}const eventMessageLabels={follow:'Follow ({username})',subscription:'New subscription ({username})',renewal:'Renewal ({username}, {months}, {month_word}, {points}, {points_word})',giftedSubscription:'Gifted subscription ({username}, {recipient}, {count_label}, {points}, {points_word})',kicks:'Kicks ({username}, {count})',donation:'Donation ({username}, {points}, {amount})',anonymousDonation:'Anonymous donation ({amount})',unlinkedDonation:'Unlinked donation ({username}, {amount})',channelReward:'Kick reward ({username}, {reward}, {points})'};const eventMessageDefaults={follow:'Thanks for following, @{username}! 💛',subscription:'Thanks for subscribing, @{username}! 💛',renewal:'Thanks for renewing, @{username}! You have been subscribed for {months} {month_word}. You received {points} {points_word}. 💛',giftedSubscription:'Thanks @{username} for gifting {count_label} to {recipient}! You received {points} {points_word}. 💛',kicks:'Thanks @{username} for {count} Kicks! 💛',donation:'Thanks for supporting the stream, @{username}! You received {points} {points_word} for your {amount} donation. 💛',anonymousDonation:'Thank you for the anonymous {amount} donation! 💛',unlinkedDonation:'Thanks for your support, @{username}! Points were not awarded because your account is not linked to the community leaderboard.',channelReward:'Thanks @{username} for redeeming {reward}! You received {points} {points_word}. 💛'};function eventMessageRow(key,label,value){const row=document.createElement('div');row.className='event-message';row.dataset.key=key;const [wrap,input]=field(label,value);input.placeholder=value;row.append(wrap);eventMessages.append(row)}async function load(){const r=await fetch('/admin/api/config');if(!r.ok)throw new Error('Could not load settings');settings=await r.json();for(const [name,c] of Object.entries(settings.commands||{}))commandRow(name,c.response,c.enabled!==false,c.cooldownSeconds||0,c.showPublicly===true,c.publicDescription||'');for(const [key,label] of Object.entries(eventMessageLabels))eventMessageRow(key,label,(settings.eventMessages||{})[key]??eventMessageDefaults[key]);for(const t of settings.timers||[])timerRow(t);const m={...settings.moderation};document.querySelector('#mod-links-enabled').checked=m.linksEnabled??true;document.querySelector('#mod-spam-enabled').checked=m.spamEnabled??true;document.querySelector('#mod-spam-limit').value=m.spamMessageLimit??5;document.querySelector('#mod-spam-window').value=m.spamWindowSeconds??8;document.querySelector('#mod-timeout').value=m.timeoutSeconds??60;document.querySelector('#mod-link-message').value=m.linkMessage||'@{username}, only subscribers may post links. You have been timed out for {seconds} seconds.';document.querySelector('#mod-spam-message').value=m.spamMessage||'@{username}, please slow down. You have been timed out for {seconds} seconds.'}document.querySelector('#add-command').onclick=()=>commandRow();document.querySelector('#add-timer').onclick=()=>timerRow();document.querySelector('#save').onclick=async()=>{status.textContent='Saving…';const moderation={linksEnabled:document.querySelector('#mod-links-enabled').checked,spamEnabled:document.querySelector('#mod-spam-enabled').checked,spamMessageLimit:Number(document.querySelector('#mod-spam-limit').value||5),spamWindowSeconds:Number(document.querySelector('#mod-spam-window').value||8),timeoutSeconds:Number(document.querySelector('#mod-timeout').value||60),linkMessage:document.querySelector('#mod-link-message').value,spamMessage:document.querySelector('#mod-spam-message').value};const data={...settings,commands:readRows(commands,'command').reduce((o,c)=>(o[c.name]= {response:c.response,cooldownSeconds:c.cooldownSeconds,enabled:c.enabled,showPublicly:c.showPublicly,publicDescription:c.publicDescription},o),{}),eventMessages:Object.fromEntries([...eventMessages.children].map(row=>[row.dataset.key,row.querySelector('input').value])),timers:readRows(timers,'timer'),moderation};const r=await fetch('/admin/api/config',{method:'PUT',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify(data)});const out=await r.json().catch(()=>({}));status.textContent=r.ok?'Saved.':(out.detail||'Could not save your changes.');if(r.ok)settings=data};load().catch(e=>status.textContent=e.message);
    </script></body></html>"""

    help_limits = minigame_settings()
    help_panel = f"""<aside class="command-help"><h3>Command Reference</h3><p class="help-intro">Built-in chat commands and who can use them:</p><table class="help-table"><thead><tr><th>Command</th><th>Description</th><th>Access</th></tr></thead><tbody><tr><td><code>!donate</code></td><td>Shows the support link configured for this installation.</td><td>Everyone</td></tr><tr><td><code>!profile</code></td><td>Shows the viewer's points, watch time, and rank.</td><td>Everyone</td></tr><tr><td><code>!duel username points</code></td><td>Challenge a viewer to a random duel for up to {help_limits['duel']['maxStake']} points; cooldown {duration_label(help_limits['duel']['restCooldownSeconds'])} after a completed duel.</td><td>Everyone</td></tr><tr><td><code>!accept</code></td><td>Accept a pending duel within {duration_label(help_limits['duel']['acceptTimeoutSeconds'])}.</td><td>Challenged viewer</td></tr><tr><td><code>!dice bet number</code></td><td>Bet {help_limits['dice']['minStake']}–{help_limits['dice']['maxStake']} points on the sum of two dice; cooldown {duration_label(help_limits['dice']['cooldownSeconds'])}.</td><td>Everyone</td></tr><tr><td><code>!roulette</code> / <code>!bet amount choice</code></td><td>Open roulette and place one bet; cooldown {duration_label(help_limits['roulette']['globalCooldownSeconds'])} after a completed round.</td><td>Everyone</td></tr><tr><td><code>!heist</code></td><td>Join an automatic heist while the stream is live.</td><td>Everyone</td></tr><tr><td><code>!addpoints username amount</code></td><td>Add points and record the action in the audit history.</td><td>Broadcaster and moderators</td></tr><tr><td><code>!permit username</code></td><td>Allow a viewer to post links for one minute.</td><td>Broadcaster and moderators</td></tr><tr><td><code>!resetcd username</code></td><td>Reset a viewer's cooldowns.</td><td>Broadcaster and moderators</td></tr><tr><td><code>!resetroulette</code></td><td>Reset the roulette cooldown.</td><td>Broadcaster only</td></tr></tbody></table><h4>Response Variables</h4><table class="help-table"><thead><tr><th>Variable</th><th>Inserts into the response</th></tr></thead><tbody><tr><td><code>{{username}}</code></td><td>Username that used the command.</td></tr><tr><td><code>{{points}}</code></td><td>Current point balance.</td></tr><tr><td><code>{{points_word}}</code></td><td>Singular or plural point name.</td></tr><tr><td><code>{{watchtime}}</code></td><td>Total watch time.</td></tr><tr><td><code>{{rank}}</code></td><td>Current rank.</td></tr><tr><td><code>{{leaderboard}}</code></td><td>Top five on the leaderboard.</td></tr><tr><td><code>{{tips_url}}</code></td><td>Support link configured in administration.</td></tr><tr><td><code>{{args}}</code></td><td>Text entered after the command.</td></tr></tbody></table><p class="help-example">Example: <code>!profile</code> → <code>@{{username}}: {{points}} {{points_word}} · {{watchtime}} · {{rank}}</code></p><p class="help-note">Built-in commands can be edited or disabled above. Use Add Command to create a custom command.</p></aside>"""    help_css = ".command-layout{display:grid;grid-template-columns:minmax(0,1fr) 310px;gap:20px;align-items:start}.command-editor{min-width:0}.command-help{background:#151f31;border:1px solid #26344a;border-radius:10px;padding:16px;min-width:0}.command-help h3{margin:0 0 6px;font-size:17px}.command-help h4{margin:18px 0 8px;font-size:14px}.help-intro,.help-note,.help-example{font-size:12px;color:#91a2ba;margin:0 0 10px}.help-table{width:100%;border-collapse:collapse;font-size:12px}.help-table th,.help-table td{text-align:left;vertical-align:top;padding:7px 6px;border-bottom:1px solid #26344a}.help-table th{color:#91a2ba;font-size:10px;text-transform:uppercase;letter-spacing:.06em}.help-table code{color:#f4bd55;font-family:Consolas,monospace;font-weight:700}.help-example{margin-top:12px}.help-note{margin:9px 0 0}.command{grid-template-columns:112px minmax(120px,1fr) 84px 74px 105px 76px;gap:7px;padding:10px}.command>.btn.danger{padding:8px 7px;font-size:12px}@media(max-width:850px){.command-layout{grid-template-columns:1fr}}@media(max-width:650px){.command{grid-template-columns:1fr}}"
    html = html.replace("</style>", help_css + "</style>")
    html = html.replace(
        '<h2>Chat Commands</h2><p class="sub">Enter the command including its exclamation mark. Set the cooldown in seconds (0 = disabled); moderators are exempt. Each command can be enabled or disabled. Responses can use {username}, {points}, {leaderboard}, {tips_url} and {args}.</p><div id="commands" class="list"></div><div class="actions"><button class="btn alt" id="add-command">＋ Add Command</button></div>',
        '<h2>Chat Commands</h2><div class="command-layout"><div class="command-editor"><p class="sub">Enter the command name including its exclamation mark. Set the cooldown in seconds (0 = disabled); moderators are exempt. Each command can be enabled or disabled. Add a public description and enable “Show publicly” for custom commands.</p><div id="commands" class="list"></div><div class="actions"><button class="btn alt" id="add-command">＋ Add Command</button></div></div>' + help_panel
    )
    html = html.replace(
        "Each command can be enabled or disabled.</p>",
        "Each command can be enabled or disabled. Responses can use {username}, {points}, {points_word}, {watchtime}, {rank}, {leaderboard}, {tips_url} and {args}.</p>",
    )
    minigame_card = '''<section class="card"><h2>Mini-games</h2><p class="sub">Choose a game and edit its limits. Changes take effect immediately after saving; no restart is needed.</p><nav class="mg-tabs"><button type="button" class="btn alt" data-game-tab="duel">Duel</button><button type="button" class="btn alt" data-game-tab="dice">Dice</button><button type="button" class="btn alt" data-game-tab="roulette">Roulette</button><button type="button" class="btn alt" data-game-tab="heist">Heist</button></nav><div class="mg-panel" data-game-panel="duel"><h3>Duel</h3><div class="mg-grid"><div class="field"><label>Challenge Cooldown (seconds)</label><input type="number" min="0" max="86400" data-mg-game="duel" data-mg-key="challengeCooldownSeconds"></div><div class="field"><label>Acceptance Time (seconds)</label><input type="number" min="10" max="600" data-mg-game="duel" data-mg-key="acceptTimeoutSeconds"></div><div class="field"><label>Maximum Bet (points)</label><input type="number" min="1" max="100000" data-mg-game="duel" data-mg-key="maxStake"></div><div class="field"><label>Post-Duel Cooldown (seconds)</label><input type="number" min="0" max="604800" data-mg-game="duel" data-mg-key="restCooldownSeconds"></div></div></div><div class="mg-panel" data-game-panel="dice" hidden><h3>Dice</h3><div class="mg-grid"><div class="field"><label>Minimum Bet (points)</label><input type="number" min="1" max="100000" data-mg-game="dice" data-mg-key="minStake"></div><div class="field"><label>Maximum Bet (points)</label><input type="number" min="1" max="100000" data-mg-game="dice" data-mg-key="maxStake"></div><div class="field"><label>Cooldown (seconds)</label><input type="number" min="0" max="604800" data-mg-game="dice" data-mg-key="cooldownSeconds"></div><div class="field"><label>Lowest Dice Total</label><input type="number" min="2" max="12" data-mg-game="dice" data-mg-key="minNumber"></div><div class="field"><label>Highest Dice Total</label><input type="number" min="2" max="12" data-mg-game="dice" data-mg-key="maxNumber"></div></div></div><div class="mg-panel" data-game-panel="roulette" hidden><h3>Roulette</h3><div class="mg-grid"><div class="field"><label>Betting Window (seconds)</label><input type="number" min="10" max="600" data-mg-game="roulette" data-mg-key="betWindowSeconds"></div><div class="field"><label>Post-Game Cooldown (seconds)</label><input type="number" min="0" max="604800" data-mg-game="roulette" data-mg-key="globalCooldownSeconds"></div><div class="field"><label>Cooldown if Too Few Players Join (seconds)</label><input type="number" min="0" max="86400" data-mg-game="roulette" data-mg-key="insufficientPlayersCooldownSeconds"></div><div class="field"><label>Minimum Players</label><input type="number" min="1" max="100" data-mg-game="roulette" data-mg-key="minPlayers"></div><div class="field"><label>Maximum Players</label><input type="number" min="1" max="100" data-mg-game="roulette" data-mg-key="maxPlayers"></div><div class="field"><label>Minimum Bet (points)</label><input type="number" min="1" max="100000" data-mg-game="roulette" data-mg-key="minStake"></div><div class="field"><label>Maximum Bet (points)</label><input type="number" min="1" max="100000" data-mg-game="roulette" data-mg-key="maxStake"></div></div></div><div class="mg-panel" data-game-panel="heist" hidden><h3>Heist</h3><p class="sub">Automatically starts every 90 minutes of live streaming. Players join with !heist; they do not need to stake their own points.</p><div class="mg-grid"><div class="field"><label>Heist Interval (seconds)</label><input type="number" min="60" max="604800" data-mg-game="heist" data-mg-key="intervalSeconds"></div><div class="field"><label>Join Window (seconds)</label><input type="number" min="10" max="600" data-mg-game="heist" data-mg-key="joinWindowSeconds"></div><div class="field"><label>Minimum Possible Loot (points)</label><input type="number" min="1" max="1000000" data-mg-game="heist" data-mg-key="minPrize"></div><div class="field"><label>Maximum Possible Loot (points)</label><input type="number" min="1" max="1000000" data-mg-game="heist" data-mg-key="maxPrize"></div><div class="field"><label>Minimum Participants</label><input type="number" min="1" max="10" data-mg-game="heist" data-mg-key="minPlayers"></div><div class="field"><label>Maximum Participants</label><input type="number" min="1" max="10" data-mg-game="heist" data-mg-key="maxPlayers"></div></div><h3>Heist Chat Messages</h3><p class="sub">You can edit all messages. The success chance is not shown in chat.</p><div class="mg-grid"><div class="field"><label>Started · variables {prize}, {join_seconds}, {min_players}, {max_players}</label><textarea data-heist-message="started" maxlength="500"></textarea></div><div class="field"><label>Join confirmation · variables {username}, {players}, {max_players}</label><textarea data-heist-message="joined" maxlength="500"></textarea></div><div class="field"><label>Already Signed In · variable {username}</label><textarea data-heist-message="alreadyJoined" maxlength="500"></textarea></div><div class="field"><label>Heist is full · variables {username}, {max_players}</label><textarea data-heist-message="full" maxlength="500"></textarea></div><div class="field"><label>No heist is open · variable {username}</label><textarea data-heist-message="noOpen" maxlength="500"></textarea></div><div class="field"><label>Stream is offline · no variables</label><textarea data-heist-message="offline" maxlength="500"></textarea></div><div class="field"><label>The stream ended during the game · no variables</label><textarea data-heist-message="offlineCancelled" maxlength="500"></textarea></div><div class="field"><label>Not Enough Participants · variables {players}, {min_players}</label><textarea data-heist-message="cancelled" maxlength="500"></textarea></div><div class="field"><label>Successful heist · variables {winners}, {prize}, {players}</label><textarea data-heist-message="success" maxlength="500"></textarea></div><div class="field"><label>Failed heist · variables {prize}, {players}</label><textarea data-heist-message="failure" maxlength="500"></textarea></div><div class="field"><label>Invalid command usage · no variables</label><textarea data-heist-message="usage" maxlength="500"></textarea></div><div class="field"><label>Joining not allowed · variable {username}</label><textarea data-heist-message="restricted" maxlength="500"></textarea></div></div></div></section>'''
    html = html.replace('<section class="card"><h2>Thank-You Messages</h2>', minigame_card + '<section class="card"><h2>Thank-You Messages</h2>')
    html = html.replace('</style>', '.mg-tabs{display:flex;gap:8px;margin:0 0 16px}.mg-tabs button.active{background:#17253a;color:#fff}.mg-panel{padding:16px;background:#151f31;border:1px solid #26344a;border-radius:9px}.mg-panel h3{margin:0 0 12px}.mg-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px}@media(max-width:560px){.mg-grid{grid-template-columns:1fr}}' + '</style>')
    html = html.replace('settings=await r.json();for(const [name,c]', 'settings=await r.json();fillMinigameSettings(settings.minigames||{});fillHeistMessages(settings.minigameMessages?.heist||{});for(const [name,c]')
    html = html.replace('const data={...settings,commands:', 'const data={...settings,minigames:readMinigameSettings(),minigameMessages:{heist:readHeistMessages()},commands:')
    html = html.replace('load().catch(e=>status.textContent=e.message);', '''load().then(()=>{if(!canEdit){document.querySelectorAll('#admin-section-'+activeSection+' input, #admin-section-'+activeSection+' textarea, #admin-section-'+activeSection+' button:not([data-game-tab])').forEach(x=>x.disabled=true);const saveButton=document.querySelector('#save');if(saveButton)saveButton.hidden=true}}).catch(e=>status.textContent=e.message);function fillMinigameSettings(values){document.querySelectorAll('[data-mg-game]').forEach(input=>{const defaults=__MINIGAME_DEFAULTS__[input.dataset.mgGame];input.value=(values[input.dataset.mgGame]||defaults)[input.dataset.mgKey]})}function readMinigameSettings(){const result={};document.querySelectorAll('[data-mg-game]').forEach(input=>{const game=input.dataset.mgGame;result[game]??={};result[game][input.dataset.mgKey]=Number(input.value)});return result}function fillHeistMessages(values){document.querySelectorAll('[data-heist-message]').forEach(input=>input.value=values[input.dataset.heistMessage]??'')}function readHeistMessages(){const result={};document.querySelectorAll('[data-heist-message]').forEach(input=>result[input.dataset.heistMessage]=input.value);return result}function showMinigame(game){document.querySelectorAll('[data-game-panel]').forEach(panel=>panel.hidden=panel.dataset.gamePanel!==game);document.querySelectorAll('[data-game-tab]').forEach(button=>button.classList.toggle('active',button.dataset.gameTab===game))}document.querySelectorAll('[data-game-tab]').forEach(button=>button.addEventListener('click',()=>showMinigame(button.dataset.gameTab)));showMinigame('duel');'''.replace('__MINIGAME_DEFAULTS__', json.dumps(DEFAULT_MINIGAMES)))
    html = html.replace('</aside></section><section class="card"><h2>Thank-You Messages</h2>', '</aside></div></section><section class="card"><h2>Thank-You Messages</h2>')
    html = html.replace(
        "Timers run only while the stream is live. If both a time and message count are set, both conditions must be met. Set either to zero to disable that condition. The default timer runs every 10 minutes.",
        "Timers run only while the stream is live. If both a time and message count are set, both conditions must be met. Set either to zero to disable that condition. The default timer runs every 10 minutes. There is always at least 60 seconds between automatic messages; any additional due timer will be sent later.",
    )
    section_specs = {
        "commands": ("Chat Commands", "Commands chatu"),
        "minigames": ("Mini-games", "Mini-game settings"),
        "messages": ("Thank-You Messages", "Thank-You Messages"),
        "moderation": ("Chat Moderation", "Chat Moderation"),
        "timers": ("Automatic Messages · Timers", "Automatic Messages"),
    }
    page_title = section_specs[section][1]
    for section_key, (heading, _) in section_specs.items():
        section_id = f"admin-section-{section_key}"
        html = html.replace(f'<section class="card"><h2>{heading}</h2>', f'<section class="card admin-section" id="{section_id}"><h2>{heading}</h2>')
    section_id = f"admin-section-{section}"
    html = html.replace("</style>", f".admin-section{{display:none}}#{section_id}{{display:block}}</style>")
    html = html.replace("<body>", f'<body data-active-section="{section}" data-can-edit="{str(can_edit).lower()}">')
    html = html.replace('<header class="bar"><div class="brand">KICKBOT <span>//</span> ADMINISTRATION</div><div><a href="/">Public Leaderboard</a>　<a href="/logout">Log Out Kick Account</a></div></header>', '<header class="bar"><div class="brand">KICKBOT <span>//</span> ADMINISTRATION</div><div><a href="/admin">← Admin Dashboard</a>　<a href="/">Public Leaderboard</a>　<a href="/logout">Log Out Kick Account</a></div></header>')
    html = html.replace('<h1>Bot Settings</h1>', f'<h1>{page_title}</h1>')
    html = html.replace("fetch('/admin/api/config')", "fetch('/admin/api/config?section='+encodeURIComponent(activeSection))")
    html = html.replace("fetch('/admin/api/config',{method:'PUT'", "fetch('/admin/api/config?section='+encodeURIComponent(activeSection),{method:'PUT'")
    html = html.replace("const csrf=__CSRF__;", f"const activeSection='{section}';const canEdit={'true' if can_edit else 'false'};const csrf=decodeURIComponent('__CSRF__');")
    html = html.replace("__CSRF__", csrf_js)
    return HTMLResponse(html, headers={"Cache-Control": "no-store"})


@app.get("/admin/commands", response_class=HTMLResponse)
def admin_commands_page(request: Request) -> HTMLResponse:
    return admin_settings_page(request, "commands")


@app.get("/admin/web-content", response_class=HTMLResponse)
def admin_web_content_page(request: Request) -> HTMLResponse:
    try:
        csrf = admin_session(request, section="web_content")
    except HTTPException as exc:
        message = "Sign in with an authorized Kick account." if exc.status_code == 401 else "You do not have permission to edit homepage content."
        return HTMLResponse(admin_kick_login_page(message), status_code=exc.status_code)
    can_edit = admin_can_edit(request, "web_content")
    page = '''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="theme-color" content="#0b111c"><title>Homepage · Kickbot</title><style>
    *{box-sizing:border-box}body{margin:0;min-height:100vh;background:#080d16 url('/wallpaper-games.png') center top/cover fixed;color:#edf3fb;font:15px/1.5 Segoe UI,system-ui,sans-serif}body:before{content:"";position:fixed;inset:0;z-index:-1;background:linear-gradient(180deg,#07101bdd,#07101df2)}main{width:min(1000px,calc(100% - 32px));margin:34px auto 70px}.card{padding:24px;border:1px solid #ffffff20;border-radius:14px;background:linear-gradient(145deg,#111c2bed,#0a111dee);box-shadow:0 18px 55px #0007}h1{margin:0 0 7px;font-size:30px}h2{font-size:19px;margin:24px 0 5px}.lead,.hint{color:#aebdd0}.field{display:grid;gap:7px;margin:15px 0}.field label{font-weight:750}.field small{color:#95a7be}.field input:not([type=color]):not([type=file]),.field textarea{width:100%;padding:12px 13px;border:1px solid #34465f;border-radius:8px;background:#09121f;color:#f4f7fb;font:inherit}.field textarea{min-height:92px;resize:vertical}.labels{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:4px 18px}.visibility-grid{gap:8px}.visibility-toggle{display:flex;align-items:center;gap:9px;padding:11px;border:1px solid #34465f;border-radius:8px;background:#09121f}.visibility-toggle input{width:auto;margin:0;accent-color:#f4bd55}.colors{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:16px}.field input[type=color]{width:75px;height:44px;padding:4px;border:1px solid #34465f;border-radius:8px;background:#09121f}.actions{display:flex;align-items:center;gap:12px;flex-wrap:wrap;margin-top:22px}.btn{border:1px solid #f4bd5577;border-radius:8px;padding:11px 16px;background:linear-gradient(140deg,#f3bd55,#d99b2c);color:#17120a;font:inherit;font-weight:850;cursor:pointer}.btn.secondary{border-color:#344a65;background:#1a2a40;color:#e5edf8}.status{min-height:22px;color:#8ce4b0}.preview{margin-top:22px;padding:20px;border:1px solid #ffffff14;border-radius:10px;background:#111827ee}.preview h3{margin:0 0 5px;font-size:25px}.preview p{margin:0;color:#aebdd0}.preview-nav{display:flex;gap:8px;flex-wrap:wrap;margin-top:16px}.preview-nav span{padding:8px 11px;border:1px solid #ffffff20;border-radius:7px;background:#19283c;color:#f4f7fb;font-size:12px;font-weight:750}.upload-note{padding:13px;border:1px solid #344a65;border-radius:8px;background:#101b2a;color:#c5d2e2}.upload-state{color:#8ce4b0}.file{margin-top:12px}@media(max-width:650px){main{margin:20px auto}.card{padding:18px}h1{font-size:25px}.labels,.colors{grid-template-columns:1fr}}
    </style></head><body><main><section class="card"><h1>Homepage</h1><p class="lead">Edit the heading, subtitle, and information button labels. The shop link is fixed; ranks are managed in the Ranks section.</p>
    <h2>Intro Text</h2><div class="field"><label for="title">Heading</label><input id="title" maxlength="100" placeholder="Streamer Streamer"></div><div class="field"><label for="subtitle">Subtitle</label><textarea id="subtitle" maxlength="240" placeholder="Points, mini-games, and stream information in one place."></textarea></div>
    <h2>Browser Tab Title</h2><div class="field"><label for="site-title">Website Title</label><input id="site-title" maxlength="100" placeholder="Your Stream · Community Dashboard"><small>Appears in the browser tab next to the favicon.</small></div>
    <h2>Button Labels</h2><div class="labels"><div class="field"><label for="label-points">How to Earn Points</label><input id="label-points" maxlength="40"></div><div class="field"><label for="label-games">Mini-games</label><input id="label-games" maxlength="40"></div><div class="field"><label for="label-setup">Stream setup</label><input id="label-setup" maxlength="40"></div><div class="field"><label for="label-commands">Commands</label><input id="label-commands" maxlength="40"></div></div>
    <h2>Information Dialog Content</h2><p class="upload-note">You can fully edit each dialog. A blank line starts a new paragraph.</p><div class="field"><label for="content-points">How to Earn Points</label><textarea id="content-points" maxlength="6000" rows="8"></textarea></div><div class="field"><label for="content-games">Mini-games</label><textarea id="content-games" maxlength="3000" rows="5"></textarea></div><div class="field"><label for="content-setup">Stream setup</label><textarea id="content-setup" maxlength="3000" rows="8"></textarea></div>
    <h2>Homepage Section Visibility</h2><p class="upload-note">A disabled section is hidden from the menu and its dialog. The shop remains available by direct link.</p><div class="labels visibility-grid"><label class="visibility-toggle"><input type="checkbox" id="visible-points"> How to Earn Points</label><label class="visibility-toggle"><input type="checkbox" id="visible-games"> Mini-games</label><label class="visibility-toggle"><input type="checkbox" id="visible-setup"> Stream setup</label><label class="visibility-toggle"><input type="checkbox" id="visible-ranks"> Ranks</label><label class="visibility-toggle"><input type="checkbox" id="visible-commands"> Commands</label><label class="visibility-toggle"><input type="checkbox" id="visible-shop"> Shop</label></div>
    <h2>Barvy webu</h2><div class="colors"><div class="field"><label for="panel-color">Panel Color</label><input id="panel-color" type="color"></div><div class="field"><label for="accent-color">Accent Color</label><input id="accent-color" type="color"></div></div>
    <h2>Favicon webu</h2><p class="upload-note">Upload a square image <strong>PNG</strong>, at least <strong>64 × 64 px</strong> (recommended 512 × 512 px), up to 2 MB. Transparent backgrounds are supported. The favicon updates in the browser tab; you may need to reload without cache. <span id="favicon-state" class="upload-state"></span></p><div class="field file"><label for="favicon-file">Ikoon webu (PNG)</label><input id="favicon-file" type="file" accept="image/png"></div><div class="actions"><button class="btn secondary" id="upload-favicon" type="button">Upload Favicon</button><button class="btn secondary" id="reset-favicon" type="button">Restore Default Icon</button></div>
    <h2>Website Background</h2><p class="upload-note">Upload a PNG image with a minimum resolution <strong>1920 × 1080 px</strong>. Recommended background aspect ratio: 16:9. Maximum file size: 12 MB. The current background remains active until a new image uploads successfully. <span id="background-state" class="upload-state"></span></p><div class="field file"><label for="background-file">Background Image (PNG)</label><input id="background-file" type="file" accept="image/png"></div><div class="actions"><button class="btn secondary" id="upload-background" type="button">Upload Background</button><button class="btn secondary" id="reset-background" type="button">Restore Default Background</button></div>
    <div class="actions"><button class="btn" id="save" type="button">Save Changes</button><span class="status" id="status" role="status"></span></div><section class="preview"><h3 id="preview-title"></h3><p id="preview-subtitle"></p><nav class="preview-nav"><span id="preview-points"></span><span id="preview-games"></span><span id="preview-setup"></span><span id="preview-ranks">Ranks</span><span id="preview-commands"></span><span id="preview-shop">Shop</span></nav></section></section></main><script>const csrf=__CSRF__,canEdit=__CAN_EDIT__,status=document.querySelector('#status'),textFields={title:document.querySelector('#title'),subtitle:document.querySelector('#subtitle')},labelFields={points:document.querySelector('#label-points'),games:document.querySelector('#label-games'),setup:document.querySelector('#label-setup'),commands:document.querySelector('#label-commands')},contentFields={points:document.querySelector('#content-points'),games:document.querySelector('#content-games'),setup:document.querySelector('#content-setup')},visibilityFields={points:document.querySelector('#visible-points'),games:document.querySelector('#visible-games'),setup:document.querySelector('#visible-setup'),ranks:document.querySelector('#visible-ranks'),commands:document.querySelector('#visible-commands'),shop:document.querySelector('#visible-shop')},panelColor=document.querySelector('#panel-color'),accentColor=document.querySelector('#accent-color');function preview(){document.querySelector('#preview-title').textContent=textFields.title.value;document.querySelector('#preview-subtitle').textContent=textFields.subtitle.value;for(const [key,input] of Object.entries(labelFields))document.querySelector('#preview-'+key).textContent=input.value;for(const [key,input] of Object.entries(visibilityFields)){const item=document.querySelector('#preview-'+key);if(item)item.hidden=!input.checked}document.querySelectorAll('.preview-nav span').forEach(el=>el.style.borderColor=accentColor.value);document.querySelector('.preview').style.background=panelColor.value}async function load(){const response=await fetch('/admin/api/config?section=web_content',{cache:'no-store'}),data=await response.json().catch(()=>({}));if(!response.ok)throw Error(data.detail||'Could not load homepage settings.');const c=data.webContent||{},labels=c.panelLabels||{},contents=c.panelContent||{},visibility=c.visibility||{};document.querySelector('#site-title').value=c.siteTitle??'Your Stream · Community Dashboard';textFields.title.value=c.title??'Streamer Streamer';textFields.subtitle.value=c.subtitle??'Points, mini-games, and stream information in one place.';labelFields.points.value=labels.points??'How to Earn Points';labelFields.games.value=labels.games??'Mini-games';labelFields.setup.value=labels.setup??'Stream setup';labelFields.commands.value=labels.commands??'Commands';for(const [key,input] of Object.entries(contentFields))input.value=contents[key]??'';for(const [key,input] of Object.entries(visibilityFields))input.checked=visibility[key]!==false;panelColor.value=c.panelColor||'#111827';accentColor.value=c.accentColor||'#f4bd55';document.querySelector('#background-state').textContent=data.backgroundConfigured?' A custom background is uploaded.':' The default background is in use.';document.querySelector('#favicon-state').textContent=data.faviconConfigured?' A custom favicon is uploaded.':' The default icon is in use.';preview()}document.querySelectorAll('input,textarea').forEach(el=>el.addEventListener('input',preview));document.querySelector('#save').onclick=async()=>{status.textContent='Saving…';const webContent={title:textFields.title.value,subtitle:textFields.subtitle.value,siteTitle:document.querySelector('#site-title').value,panelLabels:Object.fromEntries(Object.entries(labelFields).map(([k,v])=>[k,v.value])),panelContent:Object.fromEntries(Object.entries(contentFields).map(([k,v])=>[k,v.value])),visibility:Object.fromEntries(Object.entries(visibilityFields).map(([k,v])=>[k,v.checked])),panelColor:panelColor.value,accentColor:accentColor.value};const response=await fetch('/admin/api/config?section=web_content',{method:'PUT',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify({webContent})}),data=await response.json().catch(()=>({}));status.textContent=response.ok?'Saved. Changes are live on the website.':(data.detail||'Could not save your changes.')};document.querySelector('#upload-background').onclick=async()=>{const file=document.querySelector('#background-file').files[0];if(!file){status.textContent='Select a PNG image first.';return}status.textContent='Uploading and checking dimensions…';const response=await fetch('/admin/api/homepage-background',{method:'PUT',headers:{'Content-Type':file.type,'X-CSRF-Token':csrf},body:file}),data=await response.json().catch(()=>({}));status.textContent=response.ok?'Background uploaded and applied.':(data.detail||'Could not upload the background.');if(response.ok)load()};document.querySelector('#reset-background').onclick=async()=>{status.textContent='Restoring the default background…';const response=await fetch('/admin/api/homepage-background',{method:'DELETE',headers:{'X-CSRF-Token':csrf}}),data=await response.json().catch(()=>({}));status.textContent=response.ok?'The default background is in use.':(data.detail||'Could not restore the background.');if(response.ok)load()};document.querySelector('#upload-favicon').onclick=async()=>{const file=document.querySelector('#favicon-file').files[0];if(!file){status.textContent='Select a PNG image first.';return}status.textContent='Uploading and checking the favicon…';const response=await fetch('/admin/api/homepage-favicon',{method:'PUT',headers:{'Content-Type':file.type,'X-CSRF-Token':csrf},body:file}),data=await response.json().catch(()=>({}));status.textContent=response.ok?'Favicon uploaded and applied.':(data.detail||'Could not upload the favicon.');if(response.ok)load()};document.querySelector('#reset-favicon').onclick=async()=>{status.textContent='Restoring the default favicon…';const response=await fetch('/admin/api/homepage-favicon',{method:'DELETE',headers:{'X-CSRF-Token':csrf}}),data=await response.json().catch(()=>({}));status.textContent=response.ok?'The default icon is in use.':(data.detail||'Could not restore the favicon.');if(response.ok)load()};if(!canEdit){document.querySelectorAll('input,textarea,button').forEach(el=>el.disabled=true);document.querySelectorAll('.actions').forEach(el=>el.hidden=true)}load().catch(e=>status.textContent=e.message);</script></body></html>'''
    page = page.replace("__CSRF__", json.dumps(csrf)).replace("__CAN_EDIT__", str(can_edit).lower())
    return HTMLResponse(page, headers={"Cache-Control": "no-store"})


@app.get("/admin/points-name", response_class=HTMLResponse)
def admin_points_name_page(request: Request) -> HTMLResponse:
    try:
        csrf = admin_session(request, section="points_name")
    except HTTPException as exc:
        return HTMLResponse(admin_kick_login_page("You do not have permission to edit point names."), status_code=exc.status_code)
    can_edit = admin_can_edit(request, "points_name")
    page = '''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Point Name</title><style>*{box-sizing:border-box}body{margin:0;min-height:100vh;background:#080d16 url('/wallpaper-games.png') center top/cover fixed;color:#edf3fb;font:15px/1.5 Segoe UI,system-ui,sans-serif}body:before{content:"";position:fixed;inset:0;z-index:-1;background:linear-gradient(180deg,#07101bdd,#07101df2)}main{width:min(760px,calc(100% - 32px));margin:34px auto 70px}.card{padding:24px;border:1px solid #ffffff20;border-radius:14px;background:linear-gradient(145deg,#111c2bed,#0a111dee);box-shadow:0 18px 55px #0007}h1{margin:0 0 7px;font-size:28px}.lead,.hint{color:#aebdd0}.field{display:grid;gap:7px;margin:17px 0}.field label{font-weight:750}.field small{color:#95a7be}.field input{width:100%;padding:12px 13px;border:1px solid #34465f;border-radius:8px;background:#09121f;color:#f4f7fb;font:inherit}.actions{display:flex;align-items:center;gap:12px;flex-wrap:wrap;margin-top:22px}.btn{border:1px solid #f4bd5577;border-radius:8px;padding:11px 16px;background:linear-gradient(140deg,#f3bd55,#d99b2c);color:#17120a;font:inherit;font-weight:850;cursor:pointer}.status{min-height:22px;color:#8ce4b0}.preview{padding:14px;border:1px solid #344a65;border-radius:8px;background:#101b2a;color:#c5d2e2}</style></head><body><main><section class="card"><p><a href="/admin" style="color:#f4bd55">← Back to Admin Dashboard</a></p><h1>Point Name</h1><p class="lead">Rename the points currency here. The name is used across the public website, administration, chat commands, and automatic messages. Changes take effect immediately without a restart.</p><div class="field"><label for="one">Singular Point Name</label><input id="one" maxlength="40" placeholder="point"></div><div class="field"><label for="few">Name for 2–4 Points</label><input id="few" maxlength="40" placeholder="points"></div><div class="field"><label for="many">Name for 5 or More Points</label><input id="many" maxlength="40" placeholder="points"></div><div class="preview" id="preview"></div><div class="actions"><button class="btn" id="save" type="button">Save Name</button><span class="status" id="status" role="status"></span></div></section></main><script>const csrf=__CSRF__,canEdit=__CAN_EDIT__,fields={one:document.querySelector('#one'),few:document.querySelector('#few'),many:document.querySelector('#many')},status=document.querySelector('#status');function preview(){document.querySelector('#preview').textContent='Preview: 1 '+fields.one.value+' · 3 '+fields.few.value+' · 10 '+fields.many.value}Object.values(fields).forEach(x=>x.addEventListener('input',preview));async function load(){const r=await fetch('/admin/api/config?section=points_name',{cache:'no-store'}),d=await r.json().catch(()=>({}));if(!r.ok)throw Error(d.detail||'Could not load point names.');const n=d.pointsNaming||{};for(const [key,input] of Object.entries(fields))input.value=n[key]||'';preview()}document.querySelector('#save').onclick=async()=>{status.textContent='Saving…';const pointsNaming=Object.fromEntries(Object.entries(fields).map(([key,input])=>[key,input.value.trim()]));const r=await fetch('/admin/api/config?section=points_name',{method:'PUT',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify({pointsNaming})}),d=await r.json().catch(()=>({}));status.textContent=r.ok?'Saved. The name is now in use.':(d.detail||'Could not save your changes.')};if(!canEdit){document.querySelector('#save').hidden=true;Object.values(fields).forEach(input=>input.disabled=true)}load().catch(e=>status.textContent=e.message);</script></body></html>'''
    return HTMLResponse(page.replace("__CSRF__", json.dumps(csrf)).replace("__CAN_EDIT__", str(can_edit).lower()), headers={"Cache-Control": "no-store"})


@app.put("/admin/api/homepage-background")
async def admin_upload_homepage_background(request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="web_content", edit=True)
    require_csrf(request, csrf)
    try:
        size = int(request.headers.get("content-length", "0") or 0)
    except ValueError:
        size = 0
    if size > HOMEPAGE_MAX_BACKGROUND_BYTES:
        raise HTTPException(413, "Image must be no larger than 12 MB.")
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "image/png":
        raise HTTPException(415, "Only PNG images are supported.")
    image = await request.body()
    if len(image) > HOMEPAGE_MAX_BACKGROUND_BYTES:
        raise HTTPException(413, "Image must be no larger than 12 MB.")
    if len(image) < 24 or image[:8] != b"\x89PNG\r\n\x1a\n" or image[12:16] != b"IHDR":
        raise HTTPException(415, "The file is not a valid PNG image.")
    width, height = struct.unpack(">II", image[16:24])
    min_width, min_height = HOMEPAGE_MIN_BACKGROUND_SIZE
    if width < min_width or height < min_height:
        raise HTTPException(400, f"Image must be at least {min_width} × {min_height} px; selected image is {width} × {height} px.")
    had_custom_background = HOMEPAGE_BACKGROUND_PATH.is_file()
    HOMEPAGE_UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    temporary_path = HOMEPAGE_UPLOAD_DIR / "background.png.tmp"
    temporary_path.write_bytes(image)
    temporary_path.replace(HOMEPAGE_BACKGROUND_PATH)
    actor = viewer_session(request) or {"id": "unknown", "username": "unknown"}
    with DB_LOCK, connect() as db:
        db.execute(
            "INSERT INTO settings_audit(actor_id, actor_username, section, field, old_value, new_value, created_at) VALUES(?, ?, 'web_content', 'background', ?, ?, ?)",
            (actor["id"], actor["username"], "custom background" if had_custom_background else "default background", f"PNG {width}×{height}", datetime.now(timezone.utc).isoformat()),
        )
    return {"ok": True, "width": width, "height": height}


@app.delete("/admin/api/homepage-background")
def admin_reset_homepage_background(request: Request) -> dict[str, bool]:
    csrf = admin_session(request, section="web_content", edit=True)
    require_csrf(request, csrf)
    if HOMEPAGE_BACKGROUND_PATH.exists():
        HOMEPAGE_BACKGROUND_PATH.unlink()
        actor = viewer_session(request) or {"id": "unknown", "username": "unknown"}
        with DB_LOCK, connect() as db:
            db.execute(
                "INSERT INTO settings_audit(actor_id, actor_username, section, field, old_value, new_value, created_at) VALUES(?, ?, 'web_content', 'background', ?, ?, ?)",
                (actor["id"], actor["username"], "custom background", "default background", datetime.now(timezone.utc).isoformat()),
            )
    return {"ok": True}


@app.put("/admin/api/homepage-favicon")
async def admin_upload_homepage_favicon(request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="web_content", edit=True)
    require_csrf(request, csrf)
    try:
        size = int(request.headers.get("content-length", "0") or 0)
    except ValueError:
        size = 0
    if size > HOMEPAGE_MAX_FAVICON_BYTES:
        raise HTTPException(413, "Favicon must be no larger than 2 MB.")
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "image/png":
        raise HTTPException(415, "Favicon must be a PNG image.")
    image = await request.body()
    if len(image) > HOMEPAGE_MAX_FAVICON_BYTES:
        raise HTTPException(413, "Favicon must be no larger than 2 MB.")
    if len(image) < 24 or image[:8] != b"\x89PNG\r\n\x1a\n" or image[12:16] != b"IHDR":
        raise HTTPException(415, "The file is not a valid PNG image.")
    width, height = struct.unpack(">II", image[16:24])
    if width != height or width < HOMEPAGE_MIN_FAVICON_SIZE[0]:
        raise HTTPException(400, f"Favicon must be square and at least {HOMEPAGE_MIN_FAVICON_SIZE[0]} × {HOMEPAGE_MIN_FAVICON_SIZE[1]} px; selected image is {width} × {height} px.")
    had_custom_favicon = HOMEPAGE_FAVICON_PATH.is_file()
    HOMEPAGE_UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    temporary_path = HOMEPAGE_UPLOAD_DIR / "favicon.png.tmp"
    temporary_path.write_bytes(image)
    temporary_path.replace(HOMEPAGE_FAVICON_PATH)
    actor = viewer_session(request) or {"id": "unknown", "username": "unknown"}
    with DB_LOCK, connect() as db:
        db.execute(
            "INSERT INTO settings_audit(actor_id, actor_username, section, field, old_value, new_value, created_at) VALUES(?, ?, 'web_content', 'favicon', ?, ?, ?)",
            (actor["id"], actor["username"], "custom favicon" if had_custom_favicon else "default favicon", f"PNG {width}×{height}", datetime.now(timezone.utc).isoformat()),
        )
    return {"ok": True, "width": width, "height": height}


@app.delete("/admin/api/homepage-favicon")
def admin_reset_homepage_favicon(request: Request) -> dict[str, bool]:
    csrf = admin_session(request, section="web_content", edit=True)
    require_csrf(request, csrf)
    if HOMEPAGE_FAVICON_PATH.exists():
        HOMEPAGE_FAVICON_PATH.unlink()
        actor = viewer_session(request) or {"id": "unknown", "username": "unknown"}
        with DB_LOCK, connect() as db:
            db.execute(
                "INSERT INTO settings_audit(actor_id, actor_username, section, field, old_value, new_value, created_at) VALUES(?, ?, 'web_content', 'favicon', ?, ?, ?)",
                (actor["id"], actor["username"], "custom favicon", "default favicon", datetime.now(timezone.utc).isoformat()),
            )
    return {"ok": True}


@app.get("/admin/minigames", response_class=HTMLResponse)
def admin_minigames_page(request: Request) -> HTMLResponse:
    return admin_settings_page(request, "minigames")


@app.get("/admin/votes", response_class=HTMLResponse)
def admin_votes_page(request: Request) -> HTMLResponse:
    try:
        csrf = admin_session(request, section="votes")
    except HTTPException as exc:
        message = "Sign in with an authorized Kick account." if exc.status_code == 401 else "You do not have permission to access polls."
        return HTMLResponse(admin_kick_login_page(message), status_code=exc.status_code)
    can_edit = admin_can_edit(request, "votes")
    page = '''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="theme-color" content="#080c15"><title>Polls</title><style>*{box-sizing:border-box}body{margin:0;background:#080c15;color:#f3f5f9;font:15px/1.5 Segoe UI,system-ui,sans-serif}main{max-width:940px;margin:auto;padding:28px 20px 65px}header{display:flex;justify-content:space-between;gap:16px;align-items:center;margin-bottom:25px}a{color:#f4bd55}h1{margin:0 0 4px;font-size:30px}.lead,.hint{color:#68778b}.card{background:#111827;border:1px solid #26344a;border-radius:13px;padding:22px;margin:16px 0;box-shadow:0 5px 20px #2638520a}.grid{display:grid;grid-template-columns:1fr 1fr;gap:13px}.field{display:grid;gap:6px;margin:12px 0}.field.full{grid-column:1/-1}.field label{font-size:13px;font-weight:700}.field input{width:100%;padding:11px;border:1px solid #34445d;border-radius:8px;font:inherit}.btn{border:0;border-radius:8px;background:#17253a;color:white;padding:11px 15px;font:inherit;font-weight:750;cursor:pointer}.btn.alt{background:#1e2b3d;color:#dce8f5}.btn.danger{background:#48232c;color:#ffc3c3}.btn:disabled{opacity:.45;cursor:default}.actions{display:flex;gap:9px;flex-wrap:wrap;margin-top:17px}.status{min-height:24px;color:#78e6a4}.badge{display:inline-flex;border-radius:999px;padding:4px 10px;background:#151f31;font-size:12px;font-weight:800}.badge.open{background:#153a2b;color:#8ce4b5}.choice-grid{display:grid;grid-template-columns:1fr 1fr;gap:13px;margin-top:16px}.choice{background:linear-gradient(145deg,#172438,#101722);color:#f3f6fb;border-radius:12px;padding:17px;border:1px solid #26344a}.choice h3{margin:0 0 8px}.choice strong{color:#f4bd55}.overlay-link{display:flex;gap:8px;flex-wrap:wrap;align-items:center;background:#151f31;padding:12px;border-radius:8px;overflow-wrap:anywhere}.overlay-link a{font-size:13px}.entries{max-height:260px;overflow:auto}.entries table{width:100%;border-collapse:collapse}.entries td,.entries th{text-align:left;padding:8px;border-bottom:1px solid #26344a;font-size:13px}.muted{color:#77869a}@media(max-width:620px){main{padding:18px 12px 45px}.grid,.choice-grid{grid-template-columns:1fr}.field.full{grid-column:auto}header{align-items:flex-start;flex-wrap:wrap}.card{padding:16px}}</style></head><body><main><header><div><a href="/admin">← Back to Administration</a><h1>Polls</h1><p class="lead">Create a two-option question. Viewers vote in chat with the command <code>!vote 1 points</code> or <code>!vote 2 points</code>. They can type instead of a number <code>allin</code>.</p></div><a href="/">Public Leaderboard</a></header><section class="card" id="create-card"><h2>New Poll</h2><p class="hint">Each viewer can vote once. Their stake is deducted immediately and refunded if the poll is cancelled. When the poll ends, select the winning option; voters split the opposing pool proportionally to their stakes.</p><div class="grid"><div class="field full"><label for="question">Question</label><input id="question" maxlength="160" placeholder="Example: Who will win today’s match?"></div><div class="field"><label for="option1">Option 1</label><input id="option1" maxlength="60" placeholder="Team A"></div><div class="field"><label for="option2">Option 2</label><input id="option2" maxlength="60" placeholder="Team B"></div><div class="field"><label for="duration">Poll Duration (minutes)</label><input id="duration" type="number" min="1" max="360" value="5"></div><div class="field"><label for="min-voters">Minimum Voters</label><input id="min-voters" type="number" min="1" max="5000" value="3"></div></div><div class="actions"><button class="btn" id="start">Start Poll</button></div></section><section class="card" id="current-card"><div id="current"><p class="muted">Loading poll…</p></div></section><div class="status" id="status"></div></main><script>const csrf=__CSRF__,canEdit=__CAN_EDIT__;const box=document.querySelector('#current'),status=document.querySelector('#status');function el(tag,text='',cls=''){const x=document.createElement(tag);if(text)x.textContent=text;if(cls)x.className=cls;return x}function button(label,cls,action){const b=el('button',label,'btn '+cls);b.onclick=action;return b}async function call(path,body){const r=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify(body||{})});const d=await r.json().catch(()=>({}));if(!r.ok)throw Error(d.detail||'The operation failed');return d}async function start(){status.textContent='Starting…';try{await call('/admin/api/votes/start',{question:document.querySelector('#question').value,option_one:document.querySelector('#option1').value,option_two:document.querySelector('#option2').value,duration_minutes:Number(document.querySelector('#duration').value),minimum_voters:Number(document.querySelector('#min-voters').value)});status.textContent='Poll started and announced in chat.';await refresh()}catch(e){status.textContent=e.message}}async function extend(id,minutes){status.textContent='Extending the poll…';try{await call('/admin/api/votes/'+id+'/extend',{minutes});status.textContent='Poll time has been extended.';await refresh()}catch(e){status.textContent=e.message}}async function stopTimer(id){if(!confirm('End voting early? Wagers will be refunded if the minimum is not met.'))return;status.textContent='Ending the countdown…';try{await call('/admin/api/votes/'+id+'/stop');status.textContent='Countdown ended.';await refresh()}catch(e){status.textContent=e.message}}async function cancel(id){if(!confirm('Cancel the poll and refund all wagers?'))return;status.textContent='Returning wagers…';try{await call('/admin/api/votes/'+id+'/cancel');status.textContent='Poll cancelled. Wagers have been refunded.';await refresh()}catch(e){status.textContent=e.message}}async function settle(id,key){status.textContent='Closing the poll…';try{await call('/admin/api/votes/'+id+'/result',{winner_option:key});status.textContent='Result saved and winnings distributed.';await refresh()}catch(e){status.textContent=e.message}}function render(v){box.replaceChildren();if(!v){box.append(el('h2','No poll'));box.append(el('p','Create a new poll above.','muted'));document.querySelector('#create-card').hidden=!canEdit;return}document.querySelector('#create-card').hidden=!canEdit||['open','closed'].includes(v.status);const top=document.createElement('div');top.style.display='flex';top.style.justifyContent='space-between';top.style.gap='10px';top.style.flexWrap='wrap';top.append(el('h2',v.question));const label={open:'Accepting votes',closed:'Waiting for the result',finished:'Ended',cancelled:'Cancelled',cancelled_low_turnout:'Cancelled – too few voters'}[v.status]||v.status;top.append(el('span',label,'badge '+(v.status==='open'?'open':'')));box.append(top);const meta=el('p',`${v.total_voters} voters (minimum ${v.minimum_voters}) · ${Number(v.total_points).toLocaleString('en-US')} points wagered`,'hint');if(v.status==='open')meta.textContent+=` · ${Math.max(0,Math.ceil(v.closes_at-Date.now()/1000))} sec remaining`;box.append(meta);if(canEdit&&v.status==="open"){const timerActions=el("div","","actions");timerActions.append(button("Extend by 1 minute","alt",()=>extend(v.id,1)),button("Extend by 5 minutes","alt",()=>extend(v.id,5)),button("End countdown","danger",()=>stopTimer(v.id)));box.append(timerActions)}const choices=el('div','','choice-grid');v.options.forEach(o=>{const card=el('article','','choice');card.append(el('h3',`Option ${o.key}: ${o.label}`));card.append(el('div',`${Number(o.count).toLocaleString('en-US')} voters · `));const amount=el('strong',`${Number(o.points).toLocaleString('en-US')} points`);card.lastChild.append(amount);if(canEdit&&v.status==='closed')card.append(button('Select as the winning option','',()=>settle(v.id,o.key)));choices.append(card)});box.append(choices);if(v.winner_option){const winner=v.options.find(o=>o.key===v.winner_option);box.append(el('p',`Winning option: ${winner?winner.label:''}`,'hint'))}if(v.status==='cancelled'||v.status==='cancelled_low_turnout')box.append(el('p','Wagers have been refunded.','hint'));const link=el('div','','overlay-link');const href=location.origin+'/overlay/vote';const a=el('a',href);a.href=href;a.target='_blank';a.rel='noopener';link.append(el('strong','OBS link: '));link.append(a);const copy=button('Copy link','alt',async()=>{await navigator.clipboard.writeText(href);status.textContent='OBS link copied.'});link.append(copy);box.append(link);const note=el('p','In OBS, add a Browser Source, paste this link, and set it to approximately 900 × 420 px. Do not share the link publicly; anyone with it can view the poll.','muted');box.append(note);if(canEdit&&(v.status==='open'||v.status==='closed'))box.append(button('Cancel the poll and refund wagers','danger',()=>cancel(v.id)));if(v.entries?.length){const section=el('div','','entries');section.style.marginTop='20px';section.append(el('h3','Viewer wagers'));const table=document.createElement('table'),head=document.createElement('tr');['Viewer','Option','Wager'].forEach(x=>head.append(el('th',x)));table.append(head);v.entries.forEach(e=>{const tr=document.createElement('tr');tr.append(el('td',e.username),el('td',e.option==='1'?v.options[0].label:v.options[1].label),el('td',Number(e.stake).toLocaleString('en-US')));table.append(tr)});section.append(table);box.append(section)}}async function refresh(){try{const r=await fetch('/admin/api/votes');if(!r.ok)throw Error('Could not load polls.');const d=await r.json();render(d.vote)}catch(e){box.replaceChildren(el('p',e.message))}}document.querySelector('#start').onclick=start;refresh();setInterval(refresh,2000);</script></main></body></html>'''
    page = page.replace("__CSRF__", json.dumps(csrf)).replace("__CAN_EDIT__", str(can_edit).lower())
    return HTMLResponse(page, headers={"Cache-Control": "no-store"})


@app.get("/admin/api/votes")
def admin_votes_api(request: Request) -> dict[str, Any]:
    admin_session(request, section="votes")
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        expired = db.execute("SELECT id FROM vote_rounds WHERE status='open' AND closes_at<=?", (time.time(),)).fetchall()
    if expired:
        close_expired_votes()
    with connect() as db:
        vote = db.execute("SELECT * FROM vote_rounds ORDER BY CASE WHEN status IN ('open','closed') THEN 0 ELSE 1 END, id DESC LIMIT 1").fetchone()
        return {"vote": _vote_snapshot(db, vote, include_entries=True, include_token=True) if vote else None}


@app.post("/admin/api/votes/start")
async def admin_start_vote(request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="votes", edit=True)
    require_csrf(request, csrf)
    try:
        data = await request.json()
        question = re.sub(r"\s+", " ", str(data.get("question", "")).strip())
        option_one = re.sub(r"\s+", " ", str(data.get("option_one", "")).strip())
        option_two = re.sub(r"\s+", " ", str(data.get("option_two", "")).strip())
        duration = int(data.get("duration_minutes"))
        minimum_voters = int(data.get("minimum_voters", 3))
    except (TypeError, ValueError, AttributeError) as exc:
        raise HTTPException(400, "Enter the question, both options, and the poll duration.") from exc
    if not question or len(question) > 160:
        raise HTTPException(400, "The question must be 1–160 characters long.")
    if not option_one or not option_two or len(option_one) > 60 or len(option_two) > 60:
        raise HTTPException(400, "Each option must be 1–60 characters long.")
    if _fold_text(option_one) == _fold_text(option_two):
        raise HTTPException(400, "The two poll options must be different.")
    if not 1 <= duration <= 360:
        raise HTTPException(400, "The poll duration must be between 1 and 360 minutes.")
    if not 1 <= minimum_voters <= 5000:
        raise HTTPException(400, "Minimum voters must be between 1 and 5,000.")
    actor = viewer_session(request) or {"id": "unknown", "username": "unknown"}
    now = time.time()
    token = secrets.token_urlsafe(32)
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        active = db.execute("SELECT id FROM vote_rounds WHERE status IN ('open','closed') LIMIT 1").fetchone()
        if active:
            raise HTTPException(409, "Finish or cancel the current poll first.")
        cursor = db.execute(
            "INSERT INTO vote_rounds(overlay_token, question, option_one, option_two, created_by_id, created_by_username, started_at, closes_at, minimum_voters, status) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, 'open')",
            (token, question, option_one, option_two, actor["id"], actor["username"], now, now + duration * 60, minimum_voters),
        )
        vote_id = int(cursor.lastrowid)
    safe_send_chat(
        f"🗳️ POLL: {question} | 🔵 1. To choose “{option_one}”, type: !vote 1 amount "
        f"| 🔴 2. To choose “{option_two}”, type: !vote 2 amount | Replace amount with your points or type allin. Ends in {duration} minutes."
    )
    return {"ok": True, "id": vote_id, "overlay_url": str(request.base_url).rstrip("/") + "/overlay/vote"}


@app.post("/admin/api/votes/{vote_id}/cancel")
def admin_cancel_vote(vote_id: int, request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="votes", edit=True)
    require_csrf(request, csrf)
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        vote = db.execute("SELECT * FROM vote_rounds WHERE id=?", (vote_id,)).fetchone()
        if not vote or vote["status"] not in {"open", "closed"}:
            raise HTTPException(409, "This poll can no longer be cancelled.")
        entries = db.execute("SELECT user_id, username, stake FROM vote_entries WHERE round_id=?", (vote_id,)).fetchall()
        for entry in entries:
            db.execute(
                "INSERT INTO viewers(user_id, username, points) VALUES(?, ?, ?) ON CONFLICT(user_id) DO UPDATE SET username=excluded.username, points=viewers.points+excluded.points",
                (entry["user_id"], entry["username"], int(entry["stake"])),
            )
        refunded = sum(int(entry["stake"]) for entry in entries)
        db.execute("UPDATE vote_rounds SET status='cancelled', ended_at=? WHERE id=?", (time.time(), vote_id))
    safe_send_chat(f"🗳️ Poll “{vote['question']}” was cancelled. All {refunded} wagered points have been refunded.")
    return {"ok": True, "refunded": refunded}


@app.post("/admin/api/votes/{vote_id}/extend")
async def admin_extend_vote(vote_id: int, request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="votes", edit=True)
    require_csrf(request, csrf)
    try:
        data = await request.json()
        minutes = int(data.get("minutes")) if isinstance(data, dict) else 0
    except (TypeError, ValueError):
        minutes = 0
    if not 1 <= minutes <= 360:
        raise HTTPException(400, "The extension must be between 1 and 360 minutes.")
    now = time.time()
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        vote = db.execute("SELECT closes_at FROM vote_rounds WHERE id=? AND status='open'", (vote_id,)).fetchone()
        if not vote:
            raise HTTPException(409, "Only a poll that is currently accepting votes can be extended.")
        new_close = max(float(vote["closes_at"]), now) + minutes * 60
        db.execute("UPDATE vote_rounds SET closes_at=? WHERE id=? AND status='open'", (new_close, vote_id))
    return {"ok": True, "closes_at": new_close}


@app.post("/admin/api/votes/{vote_id}/stop")
def admin_stop_vote_timer(vote_id: int, request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="votes", edit=True)
    require_csrf(request, csrf)
    now = time.time()
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        vote = db.execute("SELECT * FROM vote_rounds WHERE id=? AND status='open'", (vote_id,)).fetchone()
        if not vote:
            raise HTTPException(409, "The countdown can only be ended while a poll is accepting votes.")
        status, message = _close_vote_for_attendance(db, vote, now)
    safe_send_chat(message)
    return {"ok": True, "status": status}


@app.post("/admin/api/votes/{vote_id}/result")
async def admin_set_vote_result(vote_id: int, request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="votes", edit=True)
    require_csrf(request, csrf)
    try:
        data = await request.json()
    except Exception:
        data = {}
    if not isinstance(data, dict):
        data = {}
    winner_option = str(data.get("winner_option", ""))
    if winner_option not in {"1", "2"}:
        raise HTTPException(400, "Select the winning option.")
    close_expired_votes()
    now = time.time()
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        vote = db.execute("SELECT * FROM vote_rounds WHERE id=?", (vote_id,)).fetchone()
        if not vote or vote["status"] not in {"open", "closed"}:
            raise HTTPException(409, "This poll result has already been finalized.")
        if vote["status"] == "open":
            raise HTTPException(409, "The poll is still accepting votes. Wait until it closes or cancel it.")
        entries = db.execute("SELECT * FROM vote_entries WHERE round_id=? ORDER BY created_at, user_id", (vote_id,)).fetchall()
        winners = [entry for entry in entries if str(entry["option_key"]) == winner_option]
        losing_pool = sum(int(entry["stake"]) for entry in entries if str(entry["option_key"]) != winner_option)
        winning_stakes = sum(int(entry["stake"]) for entry in winners)
        shares = [0] * len(winners)
        if winners and winning_stakes:
            fractions = [(losing_pool * int(entry["stake"])) % winning_stakes for entry in winners]
            shares = [(losing_pool * int(entry["stake"])) // winning_stakes for entry in winners]
            remainder = losing_pool - sum(shares)
            order = sorted(range(len(winners)), key=lambda index: (-fractions[index], str(winners[index]["user_id"])))
            for index in order[:remainder]:
                shares[index] += 1
        total_paid = 0
        paid_lines: list[str] = []
        for entry, share in zip(winners, shares):
            payout = int(entry["stake"]) + share
            db.execute(
                "INSERT INTO viewers(user_id, username, points) VALUES(?, ?, ?) "
                "ON CONFLICT(user_id) DO UPDATE SET username=excluded.username, points=viewers.points+excluded.points",
                (entry["user_id"], entry["username"], payout),
            )
            total_paid += payout
            paid_lines.append(f"@{entry['username']} +{payout}")
        db.execute("UPDATE vote_rounds SET status='finished', winner_option=?, ended_at=? WHERE id=?", (winner_option, now, vote_id))
        winning_label = str(vote["option_one"] if winner_option == "1" else vote["option_two"])
        question = str(vote["question"])
    if winners:
        safe_send_chat(f"🗳️ Poll result for “{question}”: option {winning_label} won. Points have been distributed among the winners.")
    else:
        safe_send_chat(f"🗳️ Poll result for “{question}”: option {winning_label} won, but nobody chose it. Wagered points were forfeited.")
    return {"ok": True, "winner_option": winner_option, "paid": total_paid, "winners": len(winners)}


@app.get("/overlay/vote", response_class=HTMLResponse)
@app.get("/overlay/vote/{token}", response_class=HTMLResponse)
def vote_overlay_page(token: str = "") -> HTMLResponse:
    if token:
        with connect() as db:
            vote = db.execute("SELECT id FROM vote_rounds WHERE overlay_token=?", (token,)).fetchone()
        if not vote:
            raise HTTPException(404, "Polls nebylo nalezeno.")
    page = '''<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Polls</title><style>*{box-sizing:border-box}html,body{margin:0;width:100%;min-height:100%;background:transparent;color:#f5f7fb;font:700 18px/1.4 Segoe UI,system-ui,sans-serif}.wrap{width:min(900px,96vw);margin:16px auto;padding:20px 22px;border:1px solid #f4bd5577;border-radius:16px;background:linear-gradient(135deg,rgba(9,15,25,.93),rgba(18,29,46,.90));box-shadow:0 14px 46px #0009;backdrop-filter:blur(8px)}.top{display:flex;align-items:center;justify-content:space-between;gap:14px}.brand{font-size:12px;letter-spacing:.2em;text-transform:uppercase;color:#48dbea}.state{font-size:12px;letter-spacing:.12em;text-transform:uppercase;color:#f4bd55}.question{font-size:clamp(22px,4vw,34px);margin:11px 0 16px}.grid{display:grid;grid-template-columns:1fr 1fr;gap:12px}.choice{padding:14px;border-radius:11px;background:#111827ee;border:1px solid #ffffff1c}.label{font-size:17px;overflow-wrap:anywhere}.meta{display:flex;justify-content:space-between;gap:12px;margin:9px 0 7px;color:#b8c5d7;font-size:13px}.bar{height:10px;border-radius:99px;background:#111827ee;overflow:hidden}.fill{height:100%;width:0;background:linear-gradient(90deg,#23d6e8,#f4bd55);transition:width .35s}.foot{display:flex;justify-content:space-between;color:#a8b6ca;font-size:12px;margin-top:13px}.winner{color:#8effbe}@media(max-width:580px){.wrap{padding:14px}.grid{grid-template-columns:1fr}.question{font-size:23px}}</style><main class="wrap" id="wrap" hidden><div id="choices" class="grid"></div></main><script>const token="__TOKEN__";async function refresh(){try{const endpoint=token?'/api/vote-overlay/'+encodeURIComponent(token):'/api/vote-overlay';const r=await fetch(endpoint,{cache:'no-store'});if(!r.ok)return;const data=await r.json();const v=data.vote??data;const wrap=document.querySelector('#wrap');if(!v||!['open','closed'].includes(v.status)){wrap.hidden=true;return}wrap.hidden=false;const max=Math.max(1,...v.options.map(o=>o.points));const choices=document.querySelector('#choices');choices.replaceChildren();v.options.forEach(o=>{const card=document.createElement('article');card.className='choice';const title=document.createElement('div');title.className='label';title.textContent=o.label;card.append(title);const meta=document.createElement('div');meta.className='meta';const votes=document.createElement('span');votes.textContent=Number(o.count).toLocaleString('en-US')+' votes';const points=document.createElement('strong');points.textContent=Number(o.points).toLocaleString('en-US')+' points';meta.append(votes,points);card.append(meta);const bar=document.createElement('div');bar.className='bar';const fill=document.createElement('div');fill.className='fill';fill.style.width=Math.max(0,Math.min(100,Number(o.points)*100/max))+'%';bar.append(fill);card.append(bar);choices.append(card)});}catch(e){}}refresh();setInterval(refresh,1500)</script></html>'''.replace("__TOKEN__", token)
    return HTMLResponse(page, headers={"Cache-Control": "no-store"})


@app.get("/api/reward/status")
def reward_code_status(request: Request) -> dict[str, Any]:
    if not viewer_session(request):
        return {"active": False}
    return reward_code_snapshot(False)


@app.get("/api/reward/overlay")
def reward_code_overlay_api() -> Response:
    return Response(json.dumps(reward_code_snapshot(True), ensure_ascii=False), media_type="application/json", headers={"Cache-Control": "no-store"})


@app.post("/api/reward/claim")
async def claim_reward_code(request: Request) -> dict[str, Any]:
    viewer = viewer_session(request)
    if not viewer:
        raise HTTPException(401, "Sign in with your Kick account first.")
    require_csrf(request, viewer_csrf_token(viewer))
    try:
        data = await request.json()
        code = str(data.get("code", "")).strip().upper()
    except (ValueError, TypeError, AttributeError) as exc:
        raise HTTPException(400, "Enter the five-character code.") from exc
    if len(code) != 5 or not code.isalnum() or not code.isascii():
        raise HTTPException(400, "The code must contain five letters or digits.")

    outcome = ""
    award = 0
    now = time.time()
    if not is_stream_live():
        raise HTTPException(409, "Rewards can only be claimed while the stream is live.")
    with DB_LOCK, connect() as db:
        db.execute("BEGIN IMMEDIATE")
        reward = db.execute("SELECT * FROM reward_code_rounds WHERE status='open' ORDER BY id DESC LIMIT 1").fetchone()
        if not reward or float(reward["expires_at"]) <= now:
            if reward:
                db.execute("UPDATE reward_code_rounds SET status='expired' WHERE id=? AND status='open'", (reward["id"],))
                outcome = "expired"
            else:
                previous = db.execute("SELECT status FROM reward_code_rounds WHERE code=?", (code,)).fetchone()
                outcome = "claimed" if previous and previous["status"] == "claimed" else "expired"
        else:
            attempts_row = db.execute("SELECT attempts FROM reward_code_attempts WHERE round_id=? AND user_id=?", (reward["id"], viewer["id"])).fetchone()
            attempts = int(attempts_row["attempts"]) if attempts_row else 0
            if attempts >= 5:
                outcome = "limit"
            elif not secrets.compare_digest(code, str(reward["code"])):
                previous = db.execute("SELECT status FROM reward_code_rounds WHERE code=?", (code,)).fetchone()
                if previous and previous["status"] == "claimed":
                    outcome = "claimed"
                elif previous and previous["status"] == "expired":
                    outcome = "expired"
                else:
                    db.execute(
                        "INSERT INTO reward_code_attempts(round_id, user_id, attempts, last_attempt_at) VALUES(?, ?, 1, ?) "
                        "ON CONFLICT(round_id, user_id) DO UPDATE SET attempts=attempts+1, last_attempt_at=excluded.last_attempt_at",
                        (reward["id"], viewer["id"], now),
                    )
                    outcome = "wrong"
            else:
                award = int(reward["reward_points"])
                db.execute(
                    "UPDATE reward_code_rounds SET status='claimed', winner_user_id=?, winner_username=?, claimed_at=? WHERE id=? AND status='open'",
                    (viewer["id"], viewer["username"], now, reward["id"]),
                )
                if db.total_changes < 1:
                    outcome = "claimed"
                else:
                    add_points(db, viewer["id"], viewer["username"], award, reward_source="Code reward")
                    outcome = "success"
    if outcome == "expired":
        raise HTTPException(409, "This reward has expired.")
    if outcome == "limit":
        raise HTTPException(429, "You have used all 5 attempts for this reward.")
    if outcome == "wrong":
        raise HTTPException(400, "The code does not match. Check the OBS overlay.")
    if outcome != "success":
        raise HTTPException(409, "You were too late; someone has already claimed the code.")
    return {"ok": True, "points": award}


@app.get("/overlay/reward", response_class=HTMLResponse)
def reward_code_overlay_page() -> HTMLResponse:
    page = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="theme-color" content="transparent"><title>Hourly Reward</title><style>
*{box-sizing:border-box}html,body{margin:0;width:100%;height:100%;background:transparent;color:#f4f6fb;font:700 20px/1.4 Segoe UI,system-ui,sans-serif}.wrap{width:min(620px,96vw);margin:16px auto;padding:18px 22px;border:1px solid #f4bd5580;border-radius:16px;background:linear-gradient(135deg,rgba(9,15,25,.95),rgba(18,29,46,.92));box-shadow:0 14px 46px #0009;backdrop-filter:blur(8px);text-align:center}.code{font:900 clamp(42px,9vw,68px)/1.1 ui-monospace,Consolas,monospace;letter-spacing:.22em;text-indent:.22em;color:#fff;text-shadow:0 0 24px #f4bd5580}.info{display:flex;justify-content:center;gap:16px;flex-wrap:wrap;margin-top:10px;color:#b8c6d8;font-size:14px}.countdown{color:#65e6ef;font-variant-numeric:tabular-nums}#wrap[hidden]{display:none}
</style></head><body><main class="wrap" id="wrap" hidden><div class="code" id="code"></div><div class="info"><span>Reward: <strong id="points"></strong> points</span><span class="countdown">Remaining <strong id="time"></strong> s</span></div></main><script>
async function refresh(){try{const response=await fetch('/api/reward/overlay',{cache:'no-store'});if(!response.ok)return;const data=await response.json();const wrap=document.querySelector('#wrap');if(!data.active){wrap.hidden=true;return}wrap.hidden=false;document.querySelector('#code').textContent=data.code;document.querySelector('#points').textContent=Number(data.reward_points).toLocaleString('en-US');document.querySelector('#time').textContent=Number(data.seconds_remaining)}catch{}}
refresh();setInterval(refresh,1000);
</script></body></html>"""
    return HTMLResponse(page, headers={"Cache-Control": "no-store"})


@app.get("/api/vote-overlay/{token}")
@app.get("/api/vote-overlay")
def vote_overlay_api(token: str | None = None) -> Response:
    with connect() as db:
        if token:
            due = db.execute("SELECT 1 FROM vote_rounds WHERE overlay_token=? AND status='open' AND closes_at<=?", (token, time.time())).fetchone()
        else:
            due = db.execute("SELECT 1 FROM vote_rounds WHERE status='open' AND closes_at<=? LIMIT 1", (time.time(),)).fetchone()
    if due:
        close_expired_votes()
    with connect() as db:
        if token:
            vote = db.execute("SELECT * FROM vote_rounds WHERE overlay_token=?", (token,)).fetchone()
        else:
            vote = db.execute("SELECT * FROM vote_rounds ORDER BY CASE WHEN status IN ('open','closed') THEN 0 ELSE 1 END, id DESC LIMIT 1").fetchone()
        if token and not vote:
            raise HTTPException(404, "Polls nebylo nalezeno.")
        data = _vote_snapshot(db, vote) if vote else None
    if not token:
        data = {"vote": data}
    return Response(json.dumps(data, ensure_ascii=False), media_type="application/json", headers={"Cache-Control": "no-store"})


@app.get("/admin/messages", response_class=HTMLResponse)
def admin_messages_page(request: Request) -> HTMLResponse:
    return admin_settings_page(request, "messages")


@app.get("/admin/moderation", response_class=HTMLResponse)
def admin_moderation_page(request: Request) -> HTMLResponse:
    return admin_settings_page(request, "moderation")


@app.get("/admin/timers", response_class=HTMLResponse)
def admin_timers_page(request: Request) -> HTMLResponse:
    return admin_settings_page(request, "timers")


@app.get("/admin/commands-info", response_class=HTMLResponse)
def admin_commands_info_page(request: Request) -> HTMLResponse:
    admin_session(request, section="commands-info")
    rows = [
        ("!duel username amount", "Challenge a viewer to a points duel.", "Everyone; the streamer has a special advantage."),
        ("!accept", "Accept a pending duel.", "Only the challenged player."),
        ("!dice amount number", "Wager points on the sum of two dice.", "Everyone; requires a live stream (except the streamer and Kickbot)."),
        ("!roulette", "Start roulette and open betting.", "Everyone; requires a live stream (except the streamer and Kickbot)."),
        ("!bet amount choice", "Wager points on a colour or number in the open roulette round.", "Everyone; requires a live stream (except the streamer and Kickbot)."),
        ("!vote 1/2 amount|allin", "Wager points on one of the two options in the open poll.", "Everyone; votes cannot be changed."),
        ("!heist", f"Join the automatically scheduled heist for {games['heist']['minPrize']}–{games['heist']['maxPrize']} points. Every {duration_label(games['heist']['intervalSeconds'])} of live streaming; {games['heist']['minPlayers']}–{games['heist']['maxPlayers']} participants.", "Everyone"),
        ("!addpoints username amount", "Add points to a viewer and record the action in the audit log.", "Streamer and moderators."),
        ("!permit username", "Allow a viewer to post links for one minute.", "Streamer and moderators."),
        ("!resetcd username", "Reset the selected viewer’s cooldowns.", "Streamer and moderators."),
        ("!resetroulette", "Reset the roulette round cooldown.", "Pouze Streamer."),
        ("!profile", "Show a viewer’s points, watch time, and rank.", "Everyone."),
    ]
    body = "".join(f"<tr><td><code>{html_lib.escape(command)}</code></td><td>{html_lib.escape(description)}</td><td>{html_lib.escape(permission)}</td></tr>" for command, description, permission in rows)
    return HTMLResponse(f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Kickbot · Available Commands</title><style>body{{margin:0;background:#080c15;color:#f3f5f9;font:15px/1.45 Segoe UI,system-ui,sans-serif}}main{{max-width:1100px;margin:34px auto;padding:0 18px}}header{{display:flex;justify-content:space-between;align-items:center}}a{{color:#f4bd55}}h1{{font-size:28px}}p{{color:#91a2ba}}.box{{overflow:auto;background:#111827;border:1px solid #26344a;border-radius:12px}}table{{width:100%;border-collapse:collapse;min-width:680px}}th,td{{text-align:left;vertical-align:top;padding:12px 14px;border-bottom:1px solid #26344a}}th{{font-size:12px;text-transform:uppercase;color:#91a2ba;background:#151f31}}td:first-child{{font-weight:700;white-space:nowrap}}code{{font-family:Consolas,monospace}}.note{{font-size:13px}}</style><main><header><h1>Available Commands</h1><a href="/admin">← Back to Administration</a></header><p>Built-in bot commands and their permissions. Custom commands from Chat Commands are managed separately.</p><section class="box"><table><thead><tr><th>Command</th><th>Description</th><th>Who Can Use It</th></tr></thead><tbody>{body}</tbody></table></section></main></html>""")


@app.get("/admin/api/settings-audit")
def admin_settings_audit_api(request: Request, limit: int = 500, section: str = "") -> dict[str, Any]:
    admin_session(request, section="history")
    limit = max(1, min(1000, int(limit)))
    with DB_LOCK, connect() as db:
        rows = db.execute(
            "SELECT actor_id, actor_username, section, field, old_value, new_value, created_at FROM settings_audit ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
    return {"items": [dict(row) for row in rows]}


@app.get("/admin/settings-audit", response_class=HTMLResponse)
def admin_settings_audit_page(request: Request) -> HTMLResponse:
    admin_session(request, owner_only=True)
    return RedirectResponse("/admin/kick/history", status_code=303)
    return HTMLResponse("""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Kickbot · Change History</title><style>body{margin:0;background:#080c15;color:#f3f5f9;font:15px/1.45 Segoe UI,system-ui,sans-serif}main{max-width:1200px;margin:34px auto;padding:0 18px}header{display:flex;justify-content:space-between;align-items:center}a{color:#f4bd55}h1{font-size:28px}p{color:#91a2ba}.box{overflow:auto;background:#111827;border:1px solid #26344a;border-radius:12px}table{width:100%;border-collapse:collapse;min-width:850px}th,td{text-align:left;vertical-align:top;padding:11px 13px;border-bottom:1px solid #26344a}th{font-size:12px;text-transform:uppercase;color:#91a2ba;background:#151f31}td:nth-child(4),td:nth-child(5){font-family:Consolas,monospace;white-space:pre-wrap;max-width:300px;overflow-wrap:anywhere}.empty{padding:18px;color:#91a2ba}</style><main><header><h1>Settings Change History</h1><a href="/admin">← Back to Administration</a></header><p>Records who changed a value and when, including its previous and new values.</p><section class="box"><table><thead><tr><th>When</th><th>Who (Kick ID)</th><th>Section</th><th>Item</th><th>Previous Value</th><th>New Value</th></tr></thead><tbody id="items"></tbody></table><div class="empty" id="empty" hidden>No changes have been recorded yet.</div></section></main><script>fetch('/admin/api/settings-audit').then(r=>r.json()).then(d=>{const body=document.querySelector('#items');d.items.forEach(x=>{const tr=document.createElement('tr');const values=[new Date(x.created_at).toLocaleString('en-US'),x.actor_username+' ('+x.actor_id+')',x.section,x.field,x.old_value??'—',x.new_value??'—'];values.forEach(v=>{const td=document.createElement('td');td.textContent=v;tr.append(td)});body.append(tr)});document.querySelector('#empty').hidden=d.items.length>0})</script></html>""", headers={"Cache-Control": "no-store"})


@app.get("/admin/kick/history", response_class=HTMLResponse)
def admin_combined_history_page(request: Request) -> HTMLResponse:
    admin_session(request, section="history")
    page = """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Kickbot · Change History</title><style>*{box-sizing:border-box}body{margin:0;background:#080c15;color:#f3f5f9;font:15px/1.45 Segoe UI,system-ui,sans-serif}main{max-width:1200px;margin:32px auto;padding:0 18px 60px}header{display:flex;justify-content:space-between;align-items:center}a{color:#f4bd55}h1{font-size:28px}.tabs{display:flex;gap:8px;margin:20px 0}.tabs button,.pager button{border:1px solid #34445d;background:#111827;color:#e5edf8;padding:10px 15px;border-radius:8px;font:inherit;cursor:pointer}.tabs button.active{background:#17253a;color:#fff}.box{overflow:auto;background:#111827;border:1px solid #26344a;border-radius:12px}table{width:100%;border-collapse:collapse;min-width:850px}th,td{text-align:left;vertical-align:top;padding:11px 13px;border-bottom:1px solid #26344a}th{font-size:12px;text-transform:uppercase;color:#91a2ba;background:#151f31}td.mono{font-family:Consolas,monospace;white-space:pre-wrap;max-width:300px;overflow-wrap:anywhere}.status{padding:18px;color:#91a2ba}.history-tools{display:flex;justify-content:space-between;align-items:center;gap:14px;margin:14px 0;flex-wrap:wrap}.history-tools label{font-size:13px;color:#91a2ba}.history-tools input{display:block;width:min(360px,82vw);margin-top:5px;padding:10px 12px;border:1px solid #34445d;border-radius:8px;font:inherit}.pager{display:flex;align-items:center;gap:10px}.pager button:disabled{opacity:.45;cursor:default}.pager span{min-width:145px;text-align:center;color:#91a2ba;font-size:13px}[hidden]{display:none!important}</style><main><header><h1>Change History</h1><a href="/admin">← Back to Administration</a></header><div class="tabs"><button class="active" data-tab="settings">Settings Changes</button><button data-tab="points">Point Edit History</button></div><div class="history-tools" id="points-tools" hidden><label>Search by “Changed By”, source, or operation<input id="points-search" type="search" placeholder="For example: ExampleViewer, !addpoints, Follow…" autocomplete="off"></label><div class="pager"><button id="points-prev" type="button" disabled>← Previous</button><span id="points-page-info">Entries 0–0 of 0</span><button id="points-next" type="button" disabled>Next →</button></div></div><section class="box"><table><thead id="head"></thead><tbody id="items"></tbody></table><div class="status" id="status"></div></section></main><script>const body=document.querySelector('#items'),head=document.querySelector('#head'),status=document.querySelector('#status'),pointsTools=document.querySelector('#points-tools'),pointsSearch=document.querySelector('#points-search'),pointsPrev=document.querySelector('#points-prev'),pointsNext=document.querySelector('#points-next'),pointsPageInfo=document.querySelector('#points-page-info');let pointsOffset=0,pointsTotal=0,pointsQueryTimer;function cell(row,value,mono=false){const td=document.createElement('td');td.textContent=value??'—';if(mono)td.className='mono';row.append(td)}function renderSettings(items){head.innerHTML='<tr><th>When</th><th>Who (Kick ID)</th><th>Section</th><th>Item</th><th>Previous Value</th><th>New Value</th></tr>';items.forEach(x=>{const tr=document.createElement('tr');cell(tr,new Date(x.created_at).toLocaleString('en-US'));cell(tr,x.actor_username+' ('+x.actor_id+')');cell(tr,x.section);cell(tr,x.field,true);cell(tr,x.old_value,true);cell(tr,x.new_value,true);body.append(tr)})}function renderPoints(items){head.innerHTML='<tr><th>When (UTC)</th><th>Changed By</th><th>User</th><th>Source</th><th>Operation / Result</th><th>Change</th></tr>';const modes={set:'Settings',add:'Manual addition',subtract:'Manual deduction',delete:'Deleted',success:'Added',rejected_non_mod:'Rejected: insufficient permissions',invalid_usage:'Invalid usage',invalid_amount:'Invalid amount',target_not_found:'Target username not found',reward:'Automatic award'};items.forEach(x=>{const tr=document.createElement('tr');cell(tr,new Date(x.created_at).toLocaleString('en-US',{timeZone:'UTC'})+' UTC');cell(tr,x.actor);cell(tr,x.username);cell(tr,x.source);cell(tr,x.operation==='addbody'?(modes[x.status]||x.status):(modes[x.operation]||x.operation));let change;if(x.operation==='addbody'){change=x.status==='success'?'+'+Number(x.amount).toLocaleString('en-US')+' points':'—'}else if(x.operation==='reward'){change='+'+Number(x.amount).toLocaleString('en-US')+' points'}else{change=Number(x.old_points).toLocaleString('en-US')+' → '+Number(x.new_points).toLocaleString('en-US')+' points'}cell(tr,change);body.append(tr)})}function updatePager(){const first=pointsTotal?pointsOffset+1:0,last=Math.min(pointsOffset+30,pointsTotal);pointsPageInfo.textContent=`Entries ${first}–${last} of ${pointsTotal}`;pointsPrev.disabled=pointsOffset===0;pointsNext.disabled=pointsOffset+30>=pointsTotal}async function loadSettings(){pointsTools.hidden=true;body.replaceChildren();status.textContent='Loading…';try{const response=await fetch('/admin/api/settings-audit');if(!response.ok)throw Error('Could not load history.');const data=await response.json();renderSettings(data.items);status.textContent=data.items.length?'':'No settings changes have been recorded yet.'}catch(e){status.textContent=e.message}}async function loadPoints(){pointsTools.hidden=false;body.replaceChildren();status.textContent='Loading…';const params=new URLSearchParams({limit:'30',offset:String(pointsOffset),q:pointsSearch.value.trim()});try{const response=await fetch('/admin/api/points/audit?'+params);if(!response.ok)throw Error('Could not load history.');const data=await response.json();pointsTotal=Number(data.total||0);renderPoints(data.items);updatePager();status.textContent=data.items.length?'':'No point changes match this search yet.'}catch(e){status.textContent=e.message}}async function show(tab){document.querySelectorAll('[data-tab]').forEach(b=>b.classList.toggle('active',b.dataset.tab===tab));if(tab==='settings')await loadSettings();else await loadPoints()}pointsSearch.addEventListener('input',()=>{clearTimeout(pointsQueryTimer);pointsQueryTimer=setTimeout(()=>{pointsOffset=0;loadPoints()},200)});pointsPrev.addEventListener('click',()=>{if(pointsOffset>=30){pointsOffset-=30;loadPoints()}});pointsNext.addEventListener('click',()=>{if(pointsOffset+30<pointsTotal){pointsOffset+=30;loadPoints()}});document.querySelectorAll('[data-tab]').forEach(b=>b.addEventListener('click',()=>show(b.dataset.tab)));show('settings')</script></html>"""
    return HTMLResponse(page, headers={"Cache-Control": "no-store"})

def admin_access_page_html(csrf: str) -> str:
    sections = json.dumps(ADMIN_PERMISSION_SECTIONS, ensure_ascii=False)
    defaults = json.dumps({section: "none" for section in ADMIN_PERMISSION_SECTIONS}, ensure_ascii=False)
    groups = json.dumps([
        {"title": "Bot Settings", "items": ["commands", "minigames", "votes", "commands-info", "messages", "moderation", "timers"]},
        {"title": "Community", "items": ["points", "points_name", "ranks", "shop", "web_content"]},
        {"title": "Kick Account", "items": ["stream_rewards", "discord", "history"]},
    ], ensure_ascii=False)
    page = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Moderator Access</title><style>*{box-sizing:border-box}body{margin:0;background:#080c15;color:#f3f5f9;font:15px/1.45 Segoe UI,system-ui,sans-serif}main{max-width:1050px;margin:30px auto;padding:0 18px 60px}header{display:flex;justify-content:space-between;align-items:center;gap:14px}a{color:#f4bd55}h1{margin:14px 0 5px}.lead{color:#68778b;margin:5px 0 18px}.card{background:#111827;border:1px solid #26344a;border-radius:12px;padding:18px;margin:14px 0;box-shadow:0 5px 20px #2638520a}.add-form{display:grid;grid-template-columns:1fr 1fr auto;gap:12px;align-items:end}.field label{display:block;font-size:12px;color:#91a2ba;margin-bottom:5px}input,select{width:100%;padding:10px;border:1px solid #34445d;border-radius:7px;font:inherit;background:#111827}button{border:0;background:#17253a;color:#fff;padding:10px 14px;border-radius:7px;font-weight:700;cursor:pointer}.danger{background:#3a1c24;color:#ffc3c3}.status{min-height:22px;color:#8ce4b5}.account-card{padding:0;overflow:hidden}.account-head{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:16px 18px;background:#151f31;border-bottom:1px solid #26344a}.account-name{font-weight:800;font-size:17px}.account-id{display:block;color:#a9bbd2;font-size:12px;font-weight:500}.account-actions{display:flex;gap:8px;flex-shrink:0}.group-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;padding:14px}.permission-group{border:1px solid #e3e8ef;border-radius:9px;padding:12px;min-width:0}.permission-group h3{font-size:14px;margin:0 0 9px}.permission-row{display:grid;grid-template-columns:minmax(0,1fr) 130px;align-items:center;gap:8px;padding:8px 0;border-top:1px solid #eef1f5}.permission-row:first-of-type{border-top:0}.permission-label{font-size:13px;line-height:1.3}.permission-row select{padding:7px;font-size:12px}.notice{background:#2c2514;border:1px solid #efdfb8;color:#68531d;border-radius:8px;padding:11px 13px;font-size:13px;margin-top:12px}.empty{color:#68778b;padding:18px;border:1px dashed #34445d;border-radius:10px}@media(max-width:850px){.group-grid{grid-template-columns:1fr 1fr}}@media(max-width:600px){main{padding:0 12px 40px}.add-form{grid-template-columns:1fr}.group-grid{grid-template-columns:1fr}.account-head{align-items:flex-start;flex-direction:column}.account-actions{width:100%}.account-actions button{flex:1}.permission-row{grid-template-columns:minmax(0,1fr) 145px}}</style></head><body><main><header><h1>Administration Access</h1><a href="/admin">← Back to Administration</a></header><p class="lead">Set each account's access per section: no access, view only, or edit. Change History is view-only.</p><section class="card"><h2>Add Moderator</h2><div class="add-form"><div class="field"><label for="username">Kick Username</label><input id="username" maxlength="40" autocomplete="off" placeholder="ExampleViewer"></div><div class="field"><label for="kickid">Kick ID</label><input id="kickid" maxlength="32" inputmode="numeric" placeholder="for example "></div><button id="add" type="button">Add Account</button></div><p class="notice">Permissions and bot account connection are reserved for the broadcaster. The bot account retains its own connection access.</p></section><div class="status" id="status"></div><section id="accounts"></section></main><script>const csrf=__CSRF__,sections=__SECTIONS__,defaults=__DEFAULTS__,groups=__GROUPS__,root=document.querySelector('#accounts'),status=document.querySelector('#status');function makeSelect(value,key){const select=document.createElement('select');const options=key==='history'?[['none','No access'],['view','View only']]:[['none','No access'],['view','View only'],['edit','Edit']];for(const [v,label] of options){const option=document.createElement('option');option.value=v;option.textContent=label;select.append(option)}select.value=value;select.dataset.section=key;return select}function accountCard(item){const card=document.createElement('article');card.className='card account-card';const head=document.createElement('div');head.className='account-head';const identity=document.createElement('div');identity.innerHTML='<span class="account-name"></span><span class="account-id"></span>';identity.querySelector('.account-name').textContent=item.username;identity.querySelector('.account-id').textContent='Kick ID '+item.kick_user_id;const actions=document.createElement('div');actions.className='account-actions';const save=document.createElement('button');save.textContent='Save Permissions';save.onclick=()=>saveAccount(item,card);actions.append(save);if(item.kick_user_id!==item.owner_id){const remove=document.createElement('button');remove.textContent='Remove account';remove.className='danger';remove.onclick=()=>removeAccount(item.kick_user_id);actions.append(remove)}head.append(identity,actions);card.append(head);const groupGrid=document.createElement('div');groupGrid.className='group-grid';for(const group of groups){const box=document.createElement('section');box.className='permission-group';const title=document.createElement('h3');title.textContent=group.title;box.append(title);for(const key of group.items){const row=document.createElement('div');row.className='permission-row';const label=document.createElement('span');label.className='permission-label';label.textContent=sections[key];row.append(label,makeSelect((item.permissions||{})[key]||'none',key));box.append(row)}groupGrid.append(box)}card.append(groupGrid);return card}async function load(){const response=await fetch('/admin/api/access');if(!response.ok)throw Error('Could not load accounts.');const data=await response.json();root.replaceChildren();if(!data.items.length){const empty=document.createElement('div');empty.className='empty';empty.textContent='No accounts have been added yet.';root.append(empty);return}data.items.forEach(item=>root.append(accountCard(item)))}async function saveAccount(item,card){const permissions={};card.querySelectorAll('[data-section]').forEach(select=>permissions[select.dataset.section]=select.value);const response=await fetch('/admin/api/access',{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify({kick_id:item.kick_user_id,username:item.username,permissions})});const data=await response.json().catch(()=>({}));status.textContent=response.ok?'Permissions saved for '+item.username+' .':(data.detail||'Saving failed.')}async function removeAccount(id){if(!confirm('Remove this Kick account’s administration access?'))return;const response=await fetch('/admin/api/access/'+encodeURIComponent(id),{method:'DELETE',headers:{'X-CSRF-Token':csrf}});const data=await response.json().catch(()=>({}));status.textContent=response.ok?'Access removed.':(data.detail||'Removal failed.');if(response.ok)load()}document.querySelector('#add').onclick=async()=>{const username=document.querySelector('#username').value.trim(),id=document.querySelector('#kickid').value.trim();if(!username||!id){status.textContent='Enter both the Kick username and Kick ID.';return}const response=await fetch('/admin/api/access',{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify({kick_id:id,username,permissions:defaults})});const data=await response.json().catch(()=>({}));status.textContent=response.ok?'Account added.':(data.detail||'Could not add the account.');if(response.ok){document.querySelector('#username').value='';document.querySelector('#kickid').value='';load()}};load().catch(e=>status.textContent=e.message)</script></body></html>"""
    return (page.replace("__CSRF__", json.dumps(csrf))
            .replace("__SECTIONS__", sections)
            .replace("__DEFAULTS__", defaults)
            .replace("__GROUPS__", groups))


@app.get("/admin/kick/moderation", response_class=HTMLResponse)
def admin_access_page(request: Request) -> HTMLResponse:
    csrf = admin_session(request, owner_only=True)
    return HTMLResponse(admin_access_page_html(csrf), headers={"Cache-Control": "no-store"})


@app.get("/admin/api/access")
def admin_access_list(request: Request) -> dict[str, Any]:
    viewer = viewer_session(request)
    admin_session(request, owner_only=True)
    with connect() as db:
        rows = db.execute("SELECT kick_user_id, username, permissions_json FROM admin_access ORDER BY username COLLATE NOCASE").fetchall()
    items = []
    for row in rows:
        try:
            permissions = json.loads(row["permissions_json"])
        except (TypeError, json.JSONDecodeError):
            permissions = {}
        items.append({"kick_user_id": row["kick_user_id"], "username": row["username"], "permissions": permissions, "owner_id": viewer["id"] if viewer else ""})
    return {"items": items}


@app.post("/admin/api/access")
async def admin_access_save(request: Request) -> dict[str, bool]:
    csrf = admin_session(request, owner_only=True)
    require_csrf(request, csrf)
    try:
        data = await request.json()
    except Exception as exc:
        raise HTTPException(400, "Invalid JSON") from exc
    kick_id = str(data.get("kick_id", "")).strip()
    username = str(data.get("username", "")).strip().lstrip("@").lower()
    supplied = data.get("permissions")
    if not re.fullmatch(r"[0-9]{1,32}", kick_id):
        raise HTTPException(400, "Kick ID must contain digits only")
    if not re.fullmatch(r"[a-zA-Z0-9_.-]{1,40}", username):
        raise HTTPException(400, "Enter a valid Kick account name")
    if is_streamer_account(kick_id, username):
        raise HTTPException(400, "The owner account cannot be managed as a moderator")
    if not isinstance(supplied, dict):
        raise HTTPException(400, "Permissions must be an object")
    permissions = {}
    for key in ADMIN_PERMISSION_SECTIONS:
        value = supplied.get(key, "none")
        if value not in ({"none", "view"} if key == "history" else {"none", "view", "edit"}):
            raise HTTPException(400, f"Invalid permission for section {key}")
        permissions[key] = value
    actor = viewer_session(request) or {"username": "Streamer"}
    with DB_LOCK, connect() as db:
        db.execute(
            "INSERT INTO admin_access(kick_user_id, username, permissions_json, updated_by, updated_at) VALUES(?, ?, ?, ?, ?) "
            "ON CONFLICT(kick_user_id) DO UPDATE SET username=excluded.username, permissions_json=excluded.permissions_json, updated_by=excluded.updated_by, updated_at=excluded.updated_at",
            (kick_id, username, json.dumps(permissions, ensure_ascii=False), actor["username"], datetime.now(timezone.utc).isoformat()),
        )
    return {"ok": True}


@app.delete("/admin/api/access/{kick_id}")
def admin_access_remove(kick_id: str, request: Request) -> dict[str, bool]:
    csrf = admin_session(request, owner_only=True)
    require_csrf(request, csrf)
    if is_streamer_account(kick_id, ""):
        raise HTTPException(400, "The owner account cannot be removed")
    with DB_LOCK, connect() as db:
        db.execute("DELETE FROM admin_access WHERE kick_user_id=?", (kick_id,))
    return {"ok": True}


@app.get("/admin/kick/connect")
def kick_connect(request: Request) -> Response:
    viewer = viewer_session(request)
    if not ADMIN_SESSION_SECRET:
        raise HTTPException(503, "Admin access is not configured")
    if not viewer:
        raise HTTPException(401, "Kick login required")
    if not is_owner_session(viewer) and not is_bot_connect_session(viewer):
        raise HTTPException(403, "Only Streamer or the Kickbot account can connect the bot")
    if not KICK_CLIENT_ID or not KICK_CLIENT_SECRET:
        return HTMLResponse(
            "<h1>Set up your Kick Developer application first</h1><p>Set KICK_CLIENT_ID and KICK_CLIENT_SECRET in your local .env file. The redirect URL must match KICK_REDIRECT_URI.</p><p><a href='/admin'>Back to Administration</a></p>",
            status_code=503,
        )
    state = secrets.token_urlsafe(32)
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
    OAUTH_PENDING[state] = (verifier, time.time() + 600)
    query = urlencode({
        "client_id": KICK_CLIENT_ID,
        "response_type": "code",
        "redirect_uri": KICK_REDIRECT_URI,
        "scope": "user:read channel:read chat:write events:subscribe moderation:ban channel:rewards:write",
        "state": state,
        "code_challenge": challenge,
        "code_challenge_method": "S256",
    })
    return RedirectResponse(f"https://id.kick.com/oauth/authorize?{query}", status_code=302)


@app.get("/login/kick")
def viewer_kick_login() -> Response:
    if not KICK_CLIENT_ID or not KICK_CLIENT_SECRET or not ADMIN_SESSION_SECRET:
        return HTMLResponse("<h1>Kick sign-in is not configured</h1><p>Return to <a href='/'>public leaderboard</a>.</p>", status_code=503)
    state = secrets.token_urlsafe(32)
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
    VIEWER_OAUTH_PENDING[state] = (verifier, time.time() + 600)
    query = urlencode({
        "client_id": KICK_CLIENT_ID,
        "response_type": "code",
        "redirect_uri": KICK_REDIRECT_URI,
        "scope": "user:read",
        "state": state,
        "code_challenge": challenge,
        "code_challenge_method": "S256",
    })
    return RedirectResponse(f"https://id.kick.com/oauth/authorize?{query}", status_code=302)


@app.get("/logout")
def viewer_logout() -> Response:
    response = RedirectResponse("/", status_code=303)
    response.delete_cookie("kickbot_viewer", path="/", secure=ADMIN_COOKIE_SECURE, httponly=True, samesite="lax")
    return response


@app.get("/oauth/callback", response_class=HTMLResponse)
def kick_oauth_callback(code: str = "", state: str = "", error: str = "") -> Response:
    global KICK_TOKEN, KICK_REFRESH_TOKEN, KICK_TOKEN_EXPIRES_AT, TOKEN_DATA, BROADCASTER_ID
    viewer_pending = VIEWER_OAUTH_PENDING.pop(state, None)
    if viewer_pending is not None:
        if error:
            return HTMLResponse(f"<h1>Kick sign-in failed</h1><p>{html_lib.escape(error)}</p><a href='/'>Back to Leaderboard</a>", status_code=400)
        if not code or viewer_pending[1] < time.time():
            return HTMLResponse("<h1>Kick sign-in expired</h1><p><a href='/login/kick'>Zkusit znovu</a></p>", status_code=400)
        try:
            token_data = oauth_token_request({
                "grant_type": "authorization_code",
                "client_id": KICK_CLIENT_ID,
                "client_secret": KICK_CLIENT_SECRET,
                "redirect_uri": KICK_REDIRECT_URI,
                "code_verifier": viewer_pending[0],
                "code": code,
            })
            viewer_token = str(token_data.get("access_token", ""))
            user_data = kick_api_request("users", bearer_token_override=viewer_token)
            users = user_data.get("data", []) if isinstance(user_data, dict) else []
            user = users[0] if isinstance(users, list) and users else users
            user_id = str(user.get("user_id", user.get("id", ""))) if isinstance(user, dict) else ""
            username = str(user.get("name", user.get("username", ""))) if isinstance(user, dict) else ""
            if not viewer_token or not user_id or not username:
                raise RuntimeError("Kick did not return the identity of the signed-in account")
            with DB_LOCK, connect() as db:
                linked_at = datetime.now(timezone.utc).isoformat()
                db.execute(
                    "INSERT INTO linked_kick_accounts(kick_user_id, username, linked_at) VALUES(?, ?, ?) "
                    "ON CONFLICT(kick_user_id) DO UPDATE SET username=excluded.username, linked_at=excluded.linked_at",
                    (user_id, username, linked_at),
                )
                merge_botrix_placeholder(db, user_id, username)
                db.execute("UPDATE viewers SET username=?, kick_id=? WHERE user_id=?", (username, user_id, user_id))
                db.execute("UPDATE admin_access SET username=? WHERE kick_user_id=?", (username, user_id))
            response = RedirectResponse("/", status_code=303)
            response.set_cookie(
                "kickbot_viewer", make_viewer_session(user_id, username), max_age=30 * 86400,
                httponly=True, secure=ADMIN_COOKIE_SECURE, samesite="lax", path="/",
            )
            return response
        except Exception as exc:
            print(f"Viewer Kick OAuth failed: {type(exc).__name__}")
            return HTMLResponse(
                f"<h1>Kick sign-in failed</h1><p>{html_lib.escape(str(exc))}</p><p><a href='/login/kick'>Zkusit znovu</a></p>",
                status_code=400,
            )
    if error:
        return HTMLResponse(f"<h1>Kick sign-in failed</h1><p>{html_lib.escape(error)}</p><a href='/admin'>Back</a>", status_code=400)
    pending = OAUTH_PENDING.pop(state, None)
    if not code or not pending or pending[1] < time.time():
        return HTMLResponse("<h1>Kick sign-in expired</h1><p>Reconnect the account in administration.</p><a href='/admin'>Back</a>", status_code=400)
    try:
        token_data = oauth_token_request({
            "grant_type": "authorization_code",
            "client_id": KICK_CLIENT_ID,
            "client_secret": KICK_CLIENT_SECRET,
            "redirect_uri": KICK_REDIRECT_URI,
            "code_verifier": pending[0],
            "code": code,
        })
        KICK_TOKEN = str(token_data["access_token"])
        KICK_REFRESH_TOKEN = str(token_data.get("refresh_token", ""))
        KICK_TOKEN_EXPIRES_AT = int(time.time()) + int(token_data.get("expires_in", 0) or 0)
        TOKEN_DATA = {
            "access_token": KICK_TOKEN,
            "refresh_token": KICK_REFRESH_TOKEN,
            "expires_at": KICK_TOKEN_EXPIRES_AT,
            "scope": token_data.get("scope", ""),
        }
        save_token_data(TOKEN_DATA)
        user_data = kick_api_request("users")
        user_rows = user_data.get("data", []) if isinstance(user_data, dict) else []
        bot_account = user_rows[0] if isinstance(user_rows, list) and user_rows else user_rows
        bot_name = str(bot_account.get("name", "Kickbot")) if isinstance(bot_account, dict) else "Kickbot"
        TOKEN_DATA["account_name"] = bot_name
        save_token_data(TOKEN_DATA)
        channel_id = resolve_broadcaster_id()
        subscription_ok = False
        subscription_note = ""
        if channel_id:
            try:
                events = [
                    "chat.message.sent", "channel.followed", "channel.subscription.new",
                    "channel.subscription.renewal", "channel.subscription.gifts", "kicks.gifted",
                    "livestream.status.updated", "channel.reward.redemption.updated",
                ]
                event_token = app_access_token()
                kick_api_request("events/subscriptions", "POST", {
                    "broadcaster_user_id": int(channel_id),
                    "method": "webhook",
                    "events": [{"name": name, "version": 1} for name in events],
                }, bearer_token_override=event_token)
                subscription_ok = True
            except Exception as exc:
                subscription_note = f"Could not subscribe to webhooks: {html_lib.escape(str(exc))}. Check the webhook URL in your Kick Developer application."
        else:
            subscription_note = f"The account is connected, but channel {KICK_CHANNEL_SLUG} could not be found. Check the channel:read scope or set its numeric ID in KICK_BROADCASTER_USER_ID."
        if subscription_ok:
            message = f"Account {html_lib.escape(bot_name)} is connected and subscribed to events for {html_lib.escape(KICK_CHANNEL_SLUG)}. Make sure the bot account is a moderator in that channel."
        else:
            message = f"Account {html_lib.escape(bot_name)} is connected. {subscription_note}"
        return HTMLResponse(f"<h1>Kickbot · Connection</h1><p>{message}</p><p>The token is stored locally outside the project. Never share it.</p><a href='/admin'>Continue to Administration</a>")
    except Exception as exc:
        print(f"Kick OAuth callback failed: {exc}")
        detail = html_lib.escape(str(exc))
        return HTMLResponse(f"<h1>Could not connect the Kick account</h1><p>{detail}</p><p>Check the application credentials and redirect URL. Never share your client secret.</p><a href='/admin'>Back to Administration</a>", status_code=400)


@app.get("/admin/api/addbod-log")
def addbod_log_api(request: Request, limit: int = 200) -> dict[str, Any]:
    admin_session(request, owner_only=True)
    limit = max(1, min(1000, limit))
    with connect() as db:
        rows = db.execute(
            "SELECT command, actor_username, target_username, points, status, created_at "
            "FROM addbod_audit ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
    return {"items": [dict(row) for row in rows]}


@app.get("/admin/audit", response_class=HTMLResponse)
def addbod_audit_page(request: Request) -> HTMLResponse:
    admin_session(request, owner_only=True)
    html = """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Kickbot · Point Audit</title><style>body{margin:0;background:#080c15;color:#f3f5f9;font:15px Segoe UI,system-ui,sans-serif}.wrap{max-width:1050px;margin:36px auto;padding:0 18px}header{display:flex;justify-content:space-between;align-items:center}a{color:#f4bd55}h1{font-size:28px}p{color:#91a2ba}.box{overflow:auto;background:#111827;border:1px solid #26344a;border-radius:12px}table{width:100%;border-collapse:collapse;min-width:700px}th,td{text-align:left;padding:12px 14px;border-bottom:1px solid #26344a}th{font-size:12px;text-transform:uppercase;color:#91a2ba;background:#151f31}td:nth-child(4){font-variant-numeric:tabular-nums;font-weight:700}.success{color:#78e6a4}.failure{color:#a33b33}</style><main class="wrap"><header><h1>Point Audit</h1><a href="/admin">← Back to Administration</a></header><p>Recorded uses of !addpoints. The latest 5,000 entries are kept.</p><section class="box"><table><thead><tr><th>Time (UTC)</th><th>Submitted by</th><th>Command</th><th>Points</th><th>Target username</th><th>Result</th></tr></thead><tbody id="items"></tbody></table></section></main><script>const labels={success:'Added',rejected_non_mod:'Rejected: insufficient permissions',invalid_usage:'Invalid usage',invalid_amount:'Invalid amount',target_not_found:'Username not found'};fetch('/admin/api/addbod-log').then(r=>r.json()).then(d=>{const body=document.querySelector('#items');d.items.forEach(x=>{const tr=document.createElement('tr');[new Date(x.created_at).toLocaleString('en-US',{timeZone:'UTC'})+' UTC',x.actor_username,x.command,x.points===null?'—':String(x.points),x.target_username||'—',labels[x.status]||x.status].forEach((v,i)=>{const td=document.createElement('td');td.textContent=v;if(i===5)td.className=x.status==='success'?'success':'failure';tr.append(td)});body.append(tr)});if(!d.items.length){const tr=document.createElement('tr'),td=document.createElement('td');td.colSpan=6;td.textContent='No attempts have been recorded yet.';tr.append(td);body.append(tr)}})</script></html>"""
    return HTMLResponse(html, headers={"Cache-Control": "no-store"})


@app.get("/admin/api/points")
def admin_points_search(request: Request, q: str = "", limit: int = 200) -> dict[str, Any]:
    admin_session(request, section="points")
    limit = max(1, min(500, limit))
    query = f"%{q.strip()}%"
    with connect() as db:
        rows = db.execute(
            "SELECT user_id, username, kick_id, points, watchtime_minutes FROM viewers WHERE username LIKE ? "
            "ORDER BY points DESC, username COLLATE NOCASE LIMIT ?",
            (query, limit),
        ).fetchall()
    items = []
    for row in rows:
        item = dict(row)
        item["rank"] = viewer_rank(int(item["points"]))["name"]
        items.append(item)
    return {"items": items}


@app.post("/admin/api/points/watchtime")
async def admin_update_watchtime(request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="points", edit=True)
    require_csrf(request, csrf)
    try:
        data = await request.json()
        user_id = str(data.get("user_id", ""))
        minutes = int(data.get("minutes"))
    except (ValueError, TypeError, AttributeError) as exc:
        raise HTTPException(400, "Enter a user and a whole number of watch-time minutes.") from exc
    if not 0 <= minutes <= 100000000:
        raise HTTPException(400, "Watch time must be between 0 and 100,000,000 minutes.")
    with DB_LOCK, connect() as db:
        user = db.execute("SELECT username, watchtime_minutes FROM viewers WHERE user_id=?", (user_id,)).fetchone()
        if not user:
            raise HTTPException(404, "User was not found in the points database.")
        old_minutes = int(user["watchtime_minutes"])
        db.execute("UPDATE viewers SET watchtime_minutes=? WHERE user_id=?", (minutes, user_id))
    return {"ok": True, "username": user["username"], "old_minutes": old_minutes, "watchtime_minutes": minutes}


@app.post("/admin/api/points")
async def admin_update_points(request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="points", edit=True)
    require_csrf(request, csrf)
    actor_session = viewer_session(request) or {"id": "unknown", "username": "unknown"}
    actor_name = f"{actor_session['username']} ({actor_session['id']})"
    try:
        data = await request.json()
        user_id = str(data.get("user_id", ""))
        mode = str(data.get("mode", "set"))
        amount = int(data.get("amount"))
    except (ValueError, TypeError, AttributeError) as exc:
        raise HTTPException(400, "Enter a user and a whole number of points.") from exc
    if mode not in {"set", "add", "subtract"}:
        raise HTTPException(400, "Unknown operation.")
    if amount < 0 or amount > 10000000:
        raise HTTPException(400, "The amount must be between 0 and 10,000,000.")
    with DB_LOCK, connect() as db:
        user = db.execute("SELECT username, points FROM viewers WHERE user_id=?", (user_id,)).fetchone()
        if not user:
            raise HTTPException(404, "User was not found in the points database.")
        old_points = int(user["points"])
        if mode == "set":
            new_points = amount
        elif mode == "add":
            new_points = old_points + amount
        else:
            new_points = old_points - amount
        if not 0 <= new_points <= 10000000:
            raise HTTPException(400, "The resulting amount must be between 0 and 10,000,000.")
        db.execute("UPDATE viewers SET points=? WHERE user_id=?", (new_points, user_id))
        db.execute(
            "INSERT INTO points_audit(actor, user_id, username, operation, old_points, new_points, created_at) "
            "VALUES(?, ?, ?, ?, ?, ?, ?)",
            (actor_name, user_id, user["username"], mode, old_points, new_points, datetime.now(timezone.utc).isoformat()),
        )
        db.execute("DELETE FROM points_audit WHERE id NOT IN (SELECT id FROM points_audit ORDER BY id DESC LIMIT 5000)")
    return {"ok": True, "username": user["username"], "old_points": old_points, "points": new_points}


@app.delete("/admin/api/points/{user_id}")
async def admin_delete_points_user(user_id: str, request: Request) -> dict[str, Any]:
    csrf = admin_session(request, section="points", edit=True)
    require_csrf(request, csrf)
    actor_session = viewer_session(request) or {"id": "unknown", "username": "unknown"}
    actor_name = f"{actor_session['username']} ({actor_session['id']})"
    with DB_LOCK, connect() as db:
        user = db.execute("SELECT username, points FROM viewers WHERE user_id=?", (user_id,)).fetchone()
        if not user:
            raise HTTPException(404, "User was not found in the points database.")
        db.execute(
            "INSERT INTO points_audit(actor, user_id, username, operation, old_points, new_points, created_at) "
            "VALUES(?, ?, ?, ?, ?, ?, ?)",
            (actor_name, user_id, user["username"], "delete", int(user["points"]), 0, datetime.now(timezone.utc).isoformat()),
        )
        db.execute("DELETE FROM watchtime_presence WHERE user_id=?", (user_id,))
        db.execute("DELETE FROM watchtime_presence_windows WHERE user_id=?", (user_id,))
        db.execute("DELETE FROM watchtime_awards WHERE user_id=?", (user_id,))
        db.execute("DELETE FROM linked_kick_accounts WHERE kick_user_id=?", (user_id,))
        db.execute("DELETE FROM viewers WHERE user_id=?", (user_id,))
        db.execute("DELETE FROM points_audit WHERE id NOT IN (SELECT id FROM points_audit ORDER BY id DESC LIMIT 5000)")
    return {"ok": True, "username": user["username"]}


@app.get("/admin/api/points/audit")
def admin_points_audit(request: Request, limit: int = 30, offset: int = 0, q: str = "") -> dict[str, Any]:
    admin_session(request, section="history")
    limit = max(1, min(30, limit))
    offset = max(0, min(1000000, offset))
    query = q.strip()[:40]
    pattern = f"%{query}%"
    fetch_limit = offset + limit
    with connect() as db:
        manual_where = "(? = '%%' OR actor LIKE ? COLLATE NOCASE OR 'Administration' LIKE ? COLLATE NOCASE OR operation LIKE ? COLLATE NOCASE OR CASE operation WHEN 'set' THEN 'Settings' WHEN 'add' THEN 'Manual addition' WHEN 'subtract' THEN 'Manual deduction' WHEN 'delete' THEN 'Deleted' ELSE operation END LIKE ? COLLATE NOCASE)"
        command_where = "(? = '%%' OR actor_username LIKE ? COLLATE NOCASE OR 'Chat · !addpoints' LIKE ? COLLATE NOCASE OR 'addbody' LIKE ? COLLATE NOCASE OR status LIKE ? COLLATE NOCASE OR CASE status WHEN 'success' THEN 'Added' WHEN 'rejected_non_mod' THEN 'Rejected: insufficient permissions' WHEN 'invalid_usage' THEN 'Invalid usage' WHEN 'invalid_amount' THEN 'Invalid amount' WHEN 'target_not_found' THEN 'Target username not found' ELSE status END LIKE ? COLLATE NOCASE)"
        reward_where = "(? = '%%' OR 'Kickbot' LIKE ? COLLATE NOCASE OR source LIKE ? COLLATE NOCASE OR ('Bot · ' || source) LIKE ? COLLATE NOCASE OR 'reward' LIKE ? COLLATE NOCASE OR 'Automatic award' LIKE ? COLLATE NOCASE)"
        manual_params = (pattern, pattern, pattern, pattern, pattern)
        command_params = (pattern, pattern, pattern, pattern, pattern, pattern)
        reward_params = (pattern, pattern, pattern, pattern, pattern, pattern)
        manual_count = int(db.execute(f"SELECT COUNT(*) FROM points_audit WHERE {manual_where}", manual_params).fetchone()[0])
        command_count = int(db.execute(f"SELECT COUNT(*) FROM addbod_audit WHERE {command_where}", command_params).fetchone()[0])
        reward_count = int(db.execute(f"SELECT COUNT(*) FROM point_reward_audit WHERE {reward_where}", reward_params).fetchone()[0])
        manual_rows = db.execute(
            f"SELECT actor, username, operation, old_points, new_points, created_at FROM points_audit WHERE {manual_where} ORDER BY id DESC LIMIT ?",
            (*manual_params, fetch_limit),
        ).fetchall()
        command_rows = db.execute(
            f"SELECT actor_username, target_username, points, status, created_at FROM addbod_audit WHERE {command_where} ORDER BY id DESC LIMIT ?",
            (*command_params, fetch_limit),
        ).fetchall()
        reward_rows = db.execute(
            f"SELECT username, source, points, created_at FROM point_reward_audit WHERE {reward_where} ORDER BY id DESC LIMIT ?",
            (*reward_params, fetch_limit),
        ).fetchall()
    items = [
        {**dict(row), "source": "Administration", "amount": None, "status": "success"}
        for row in manual_rows
    ]
    items.extend(
        {
            "actor": row["actor_username"],
            "username": row["target_username"] or "—",
            "operation": "addbody",
            "old_points": None,
            "new_points": None,
            "created_at": row["created_at"],
            "source": "Chat · !addpoints",
            "amount": row["points"],
            "status": row["status"],
        }
        for row in command_rows
    )
    items.extend(
        {
            "actor": "Kickbot",
            "username": row["username"],
            "operation": "reward",
            "old_points": None,
            "new_points": None,
            "created_at": row["created_at"],
            "source": "Bot · " + str(row["source"]),
            "amount": int(row["points"]),
            "status": "success",
        }
        for row in reward_rows
    )
    items.sort(key=lambda item: str(item["created_at"]), reverse=True)
    return {"items": items[offset:offset + limit], "total": manual_count + command_count + reward_count, "limit": limit, "offset": offset}


@app.get("/admin/points", response_class=HTMLResponse)
def admin_points_page(request: Request) -> HTMLResponse:
    try:
        csrf = admin_session(request, section="points")
    except HTTPException as exc:
        page = admin_kick_login_page("Only approved Kick accounts can access this page.").replace(
            "Administration is available only to the channel owner.",
            "Administration is available only to pre-approved Kick accounts.",
        )
        return HTMLResponse(page, status_code=exc.status_code)
    csrf_js = json.dumps(csrf)
    can_edit = admin_can_edit(request, "points")
    html = """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Points Management</title><style>*{box-sizing:border-box}body{margin:0;background:#080c15;color:#f3f5f9;font:15px/1.45 Segoe UI,system-ui,sans-serif}.wrap{max-width:1050px;margin:32px auto;padding:0 18px 60px}header{display:flex;justify-content:space-between;align-items:center}a{color:#f4bd55}h1{margin:10px 0}p{color:#91a2ba}.toolbar{display:flex;gap:10px;margin:20px 0}.toolbar input{flex:1;max-width:480px;padding:12px;border:1px solid #34445d;border-radius:8px;font:inherit}.box{background:#111827;border:1px solid #26344a;border-radius:12px;overflow:auto}table{width:100%;border-collapse:collapse;min-width:700px}th,td{text-align:left;padding:12px;border-bottom:1px solid #26344a}th{background:#151f31;color:#91a2ba;font-size:12px;text-transform:uppercase}.points{font-variant-numeric:tabular-nums;font-weight:800}.actions{display:flex;gap:5px}.actions input{width:100px;padding:8px;border:1px solid #34445d;border-radius:6px}.btn{border:0;border-radius:6px;background:#17253a;color:#fff;padding:8px 10px;font-weight:700;cursor:pointer}.btn.alt{background:#1e2b3d;color:#dce8f5}.btn.danger{background:#3a1c24;color:#ffc3c3}.status{min-height:24px;color:#78e6a4}.audit{margin-top:32px}.empty{padding:24px;color:#768398}@media(max-width:600px){.wrap{padding:0 12px 45px}.toolbar{flex-wrap:wrap}header{align-items:flex-start}}
    </style><main class="wrap"><header><a href="/admin">← Back to Administration</a><a href="/admin/audit">!addpoints Audit</a></header><h1>Points Management</h1><p>Search for a user and set their total points, or add or subtract points. Each manual change is recorded in the audit log.</p><div class="toolbar"><input id="search" placeholder="Search by username…" autocomplete="off"></div><div class="status" id="status"></div><section class="box"><table><thead><tr><th>User</th><th>Kick ID</th><th>Points</th><th>Rank</th><th>Watch Time (min)</th><th>Amount</th><th>Actions</th></tr></thead><tbody id="players"></tbody></table></section><section class="audit"><h2>Latest Manual Changes</h2><div class="box"><table><thead><tr><th>Time (UTC)</th><th>User</th><th>Operation</th><th>Before</th><th>After</th></tr></thead><tbody id="history"></tbody></table></div></section></main><script>const csrf=__CSRF__,canEdit=__CAN_EDIT__;const players=document.querySelector('#players'),search=document.querySelector('#search'),status=document.querySelector('#status');let queryTimer;function td(row,text,cls=''){const c=document.createElement('td');c.textContent=text;if(cls)c.className=cls;row.append(c);return c}async function loadPlayers(){const d=await fetch('/admin/api/points?q='+encodeURIComponent(search.value.trim())).then(r=>r.json());players.replaceChildren();d.items.forEach(p=>{const row=document.createElement('tr');td(row,p.username);td(row,p.kick_id||'—');td(row,Number(p.points).toLocaleString('en-US'),'points');td(row,p.rank||'—');const watchCell=td(row,Number(p.watchtime_minutes).toLocaleString('en-US'));if(canEdit){const watchInput=document.createElement('input');watchInput.type='number';watchInput.min='0';watchInput.max='100000000';watchInput.value=String(p.watchtime_minutes);watchInput.setAttribute('aria-label','Watch time in minutes');const watchButton=document.createElement('button');watchButton.className='btn alt';watchButton.textContent='Save time';watchButton.onclick=()=>changeWatchTime(p.user_id,Number(watchInput.value));watchCell.replaceChildren(watchInput,watchButton);const input=document.createElement('input');input.type='number';input.min='0';input.max='10000000';input.value='0';const amount=document.createElement('td');amount.append(input);row.append(amount);const cell=document.createElement('td'),actions=document.createElement('div');actions.className='actions';[['Set','set'],['+ Add','add'],['− Subtract','subtract']].forEach(([label,mode])=>{const button=document.createElement('button');button.className='btn '+(mode==='set'?'':'alt');button.textContent=label;button.onclick=()=>changePoints(p.user_id,mode,Number(input.value));actions.append(button)});const remove=document.createElement('button');remove.className='btn danger';remove.textContent='🗑';remove.title='Delete user';remove.setAttribute('aria-label','Delete user');remove.onclick=()=>deletePointsUser(p.user_id,p.username);actions.append(remove);cell.append(actions);row.append(cell)}players.append(row)});if(!d.items.length){const row=document.createElement('tr'),cell=td(row,'No matching users.');cell.colSpan=canEdit?7:5;players.append(row)}}async function changeWatchTime(user_id,minutes){status.textContent='Saving watch time…';const response=await fetch('/admin/api/points/watchtime',{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify({user_id,minutes})});const data=await response.json().catch(()=>({}));if(!response.ok){status.textContent=data.detail||'Could not save watch time.';return}status.textContent=`${data.username}: watchtime ${data.old_minutes} → ${data.watchtime_minutes} min.`;await loadPlayers()}async function changePoints(user_id,mode,amount){status.textContent='Saving changes…';const response=await fetch('/admin/api/points',{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify({user_id,mode,amount})});const data=await response.json().catch(()=>({}));if(!response.ok){status.textContent=data.detail||'Could not save changes.';return}status.textContent=`${data.username}: ${data.old_points} → ${data.points} points.`;await loadPlayers();await loadHistory()}async function deletePointsUser(user_id,username){if(!window.confirm(`Delete user ${username} and their points?`))return;status.textContent='Deleting user…';const response=await fetch('/admin/api/points/'+encodeURIComponent(user_id),{method:'DELETE',headers:{'X-CSRF-Token':csrf}});const data=await response.json().catch(()=>({}));if(!response.ok){status.textContent=data.detail||'Could not delete the user.';return}status.textContent=`${data.username} was removed from the points table.`;await loadPlayers();await loadHistory()}async function loadHistory(){const d=await fetch('/admin/api/points/audit').then(r=>r.json()),body=document.querySelector('#history');body.replaceChildren();d.items.forEach(x=>{const row=document.createElement('tr'),mode={set:'set',add:'added',subtract:'subtracted',delete:'deleted'}[x.operation]||x.operation;td(row,new Date(x.created_at).toLocaleString('en-US',{timeZone:'UTC'})+' UTC');td(row,x.username);td(row,mode);td(row,Number(x.old_points).toLocaleString('en-US'));td(row,Number(x.new_points).toLocaleString('en-US'));body.append(row)});if(!d.items.length){const row=document.createElement('tr'),cell=td(row,'No manual changes yet.');cell.colSpan=5;body.append(row)}}search.addEventListener('input',()=>{clearTimeout(queryTimer);queryTimer=setTimeout(()=>loadPlayers().catch(e=>status.textContent=e.message),200)});loadPlayers();if(canEdit)loadHistory();</script></html>""".replace("__CSRF__", csrf_js).replace("__CAN_EDIT__", str(can_edit).lower())
    html = re.sub(r'<section class="audit">.*?</section>', "", html, count=1, flags=re.DOTALL)
    html = html.replace('<a href="/admin/audit">!addpoints Audit</a>', "")
    html = html.replace("Active Chat (min)", "Watch Time (min)")
    html = html.replace("await loadHistory()", "").replace("if(canEdit)loadHistory();", "")
    return HTMLResponse(html, headers={"Cache-Control": "no-store"})



@app.get("/admin/kick/rewards", response_class=HTMLResponse)
def admin_stream_rewards_page(request: Request) -> HTMLResponse:
    csrf = admin_session(request, section="stream_rewards")
    can_edit = admin_can_edit(request, "stream_rewards")
    reward_settings = config().get("points", {})
    defaults = {"follow": 10, "subscriptionNew": 100, "subscriptionRenewal": 100, "giftedSubscription": 100, "kicksGiftedPerKick": 1, "donationPerKc": 1}
    values = {key: max(0, int(reward_settings.get(key, default))) for key, default in defaults.items()}
    page = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Stream Rewards</title><style>*{box-sizing:border-box}body{margin:0;background:#080c15;color:#f3f5f9;font:15px/1.5 Segoe UI,system-ui,sans-serif}main{max-width:900px;margin:32px auto;padding:0 18px 50px}header{display:flex;justify-content:space-between}a{color:#f4bd55}.intro{color:#91a2ba;margin:8px 0 22px}.card{background:#111827;border:1px solid #26344a;border-radius:12px;padding:22px;box-shadow:0 5px 20px #2638520a}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:16px}.field{display:grid;gap:6px}.field strong{font-size:14px}.field small{color:#91a2ba}.field input{width:100%;padding:11px;border:1px solid #34445d;border-radius:7px;font:inherit}.actions{display:flex;align-items:center;gap:16px;margin-top:20px}button{border:0;border-radius:8px;background:#17253a;color:white;padding:12px 18px;font-weight:750;cursor:pointer}.status{color:#78e6a4;min-height:22px}.note{font-size:13px;color:#91a2ba;margin-top:20px}@media(max-width:620px){.grid{grid-template-columns:1fr}main{margin-top:20px}}</style></head><body><main><header><a href="/admin">← Back to Administration</a><a href="/">Public Website</a></header><h1>Stream Rewards</h1><p class="intro">Set how many points the bot awards for each event. Changes take effect immediately; a restart is not needed. Set an event to zero to disable its reward.</p><section class="card"><div class="grid"><label class="field"><strong>Follow · points</strong><small>One-time reward for a user's first follow.</small><input id="follow" type="number" min="0" max="100000" step="1" value="__FOLLOW__"></label><label class="field"><strong>Donation · points per currency unit</strong><small>Donation amount × rate. For example, a rate of 2 awards 200 points for a donation of 100.</small><input id="donationPerKc" type="number" min="0" max="1000" step="1" value="__DONATE__"></label><label class="field"><strong>New Subscription · points</strong><small>Reward for a new subscription.</small><input id="subscriptionNew" type="number" min="0" max="100000" step="1" value="__SUBNEW__"></label><label class="field"><strong>Subscription Renewal · points</strong><small>Reward for a subscription renewal.</small><input id="subscriptionRenewal" type="number" min="0" max="100000" step="1" value="__SUBRENEW__"></label><label class="field"><strong>Gifted Subscription · points per sub</strong><small>The reward goes to the gifter.</small><input id="giftedSubscription" type="number" min="0" max="100000" step="1" value="__GIFTSUB__"></label><label class="field"><strong>Kicks · points za 1 Kick</strong><small>Reward for each gifted Kick.</small><input id="kicksGiftedPerKick" type="number" min="0" max="100000" step="1" value="__KICKS__"></label></div><div class="actions"><button id="save">Save Rewards</button><span class="status" id="status"></span></div><p class="note">Every edit is recorded in Change History with the previous and new value, timestamp, and account that made the change.</p></section></main><script>const csrf=__CSRF__,canEdit=__CAN_EDIT__;if(!canEdit){document.querySelectorAll('input, #save').forEach(el=>el.disabled=true);document.querySelector('#save').hidden=true}document.querySelector('#save').addEventListener('click',async()=>{const status=document.querySelector('#status');status.textContent='Saving…';const keys=['follow','donationPerKc','subscriptionNew','subscriptionRenewal','giftedSubscription','kicksGiftedPerKick'];const rewards=Object.fromEntries(keys.map(k=>[k,Number(document.querySelector('#'+k).value)]));const response=await fetch('/admin/api/stream-rewards',{method:'PUT',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify(rewards)});const result=await response.json().catch(()=>({}));status.textContent=response.ok?'Saved. Changes take effect immediately.':(result.detail||'Could not save rewards.')});</script></body></html>"""
    replacements = {"__FOLLOW__": str(values["follow"]), "__DONATE__": str(values.get("donationPerKc", 1)), "__SUBNEW__": str(values["subscriptionNew"]), "__SUBRENEW__": str(values["subscriptionRenewal"]), "__GIFTSUB__": str(values["giftedSubscription"]), "__KICKS__": str(values["kicksGiftedPerKick"]), "__CSRF__": json.dumps(csrf), "__CAN_EDIT__": str(can_edit).lower()}
    for marker, value in replacements.items():
        page = page.replace(marker, value)
    return HTMLResponse(page, headers={"Cache-Control": "no-store"})


@app.put("/admin/api/stream-rewards")
async def update_admin_stream_rewards(request: Request) -> dict[str, bool]:
    csrf = admin_session(request, section="stream_rewards", edit=True)
    require_csrf(request, csrf)
    try:
        data = await request.json()
    except Exception as exc:
        raise HTTPException(400, "Invalid data.") from exc
    limits = {"follow": 100000, "donationPerKc": 1000, "subscriptionNew": 100000, "subscriptionRenewal": 100000, "giftedSubscription": 100000, "kicksGiftedPerKick": 100000}
    labels = {"follow": "Follow", "donationPerKc": "Donation points per CZK 1", "subscriptionNew": "New subscription", "subscriptionRenewal": "Subscription renewal", "giftedSubscription": "Points per gifted subscription", "kicksGiftedPerKick": "Kicks za jeden Kick"}
    if not isinstance(data, dict):
        raise HTTPException(400, "Reward settings were expected.")
    new_values = {}
    for key, maximum in limits.items():
        try:
            value = int(data.get(key))
        except (TypeError, ValueError) as exc:
            raise HTTPException(400, f"“{labels[key]}” must be a whole number.") from exc
        if isinstance(data.get(key), bool) or not 0 <= value <= maximum:
            raise HTTPException(400, f"“{labels[key]}” must be between 0 and {maximum}.")
        new_values[key] = value
    current = config()
    points = current.get("points", {})
    if not isinstance(points, dict):
        points = {}
    old_values = {"follow": int(points.get("follow", 10)), "donationPerKc": int(points.get("donationPerKc", 1)), "subscriptionNew": int(points.get("subscriptionNew", 100)), "subscriptionRenewal": int(points.get("subscriptionRenewal", 100)), "giftedSubscription": int(points.get("giftedSubscription", 100)), "kicksGiftedPerKick": int(points.get("kicksGiftedPerKick", 1))}
    points.update(new_values)
    current["points"] = points
    save_config(current)
    actor = viewer_session(request) or {"id": "unknown", "username": "unknown"}
    changes = [(key, old_values[key], new_values[key]) for key in limits if old_values[key] != new_values[key]]
    if changes:
        now = datetime.now(timezone.utc).isoformat()
        with DB_LOCK, connect() as db:
            db.executemany("INSERT INTO settings_audit(actor_id, actor_username, section, field, old_value, new_value, created_at) VALUES(?, ?, 'stream_rewards', ?, ?, ?, ?)", [(actor["id"], actor["username"], labels[key], str(old), str(new), now) for key, old, new in changes])
    return {"ok": True}


@app.get("/admin/ranks", response_class=HTMLResponse)
def admin_ranks_page(request: Request) -> HTMLResponse:
    try:
        csrf = admin_session(request, section="ranks")
    except HTTPException as exc:
        return HTMLResponse(admin_kick_login_page("Only approved Kick accounts can access this page."), status_code=exc.status_code)
    can_edit = admin_can_edit(request, "ranks")
    disabled = "" if can_edit else "disabled"
    rows = "".join(
        f'<tr><td>{rank["rank"]}</td><td><input data-name value="{html_lib.escape(rank["name"], quote=True)}" maxlength="40" {disabled}></td><td><textarea data-description maxlength="300" rows="3" {disabled}>{html_lib.escape(rank["description"])}</textarea></td><td><input data-threshold type="number" min="0" max="10000000" value="{rank["threshold"]}" {disabled}></td></tr>'
        for rank in configured_ranks()
    )
    button = '<button id="save">Save Ranks</button>' if can_edit else ""
    csrf_js = json.dumps(csrf)
    editable = str(can_edit).lower()
    page = '''<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Ranks · Streamer</title><style>body{margin:0;background:#080c15;color:#f3f5f9;font:15px/1.45 Segoe UI,system-ui,sans-serif}main{max-width:1180px;margin:32px auto;padding:0 18px 50px}header{display:flex;justify-content:space-between}a{color:#f4bd55}.box{background:#111827;border:1px solid #26344a;border-radius:12px;overflow:auto}table{width:100%;border-collapse:collapse;min-width:820px}th,td{padding:12px;text-align:left;border-bottom:1px solid #26344a;vertical-align:top}th{background:#151f31}input,textarea{width:100%;padding:9px;border:1px solid #34445d;border-radius:7px;font:inherit}textarea{resize:vertical;min-height:70px}button{margin-top:15px;border:0;border-radius:7px;background:#17253a;color:white;padding:11px 16px;font-weight:700;cursor:pointer}.status{min-height:24px;color:#78e6a4}p{color:#91a2ba}</style><main><header><a href="/admin">← Back to Administration</a><a href="/">Public Leaderboard</a></header><h1>Community Ranks</h1><p>Rank 1 is the highest and Rank 10 the lowest. Each rank has a lower points threshold. Descriptions appear on the public page; !profile displays the rank name only.</p><section class="box"><table><thead><tr><th>Rank</th><th>Rank Name</th><th>Rank Description</th><th>Points Required</th></tr></thead><tbody>__ROWS__</tbody></table></section><div class="status" id="status"></div>__BUTTON__<script>const csrf=__CSRF__,canEdit=__EDIT__;document.querySelector('#save')?.addEventListener('click',async()=>{const ranks=[...document.querySelectorAll('tbody tr')].map((r,i)=>({rank:i+1,name:r.querySelector('[data-name]').value,description:r.querySelector('[data-description]').value,threshold:Number(r.querySelector('[data-threshold]').value)}));const status=document.querySelector('#status');status.textContent='Saving…';const response=await fetch('/admin/api/config?section=ranks',{method:'PUT',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify({ranks})});const data=await response.json().catch(()=>({}));status.textContent=response.ok?'Ranks saved and active immediately.':(data.detail||'Could not save your changes.')});</script></main></html>'''
    page = page.replace("__ROWS__", rows).replace("__BUTTON__", button).replace("__CSRF__", csrf_js).replace("__EDIT__", editable)
    return HTMLResponse(page, headers={"Cache-Control": "no-store"})


@app.get("/admin/api/config")
def get_admin_config(request: Request, section: str = "") -> dict[str, Any]:
    section_keys = {"commands": "commands", "minigames": "minigames", "messages": "eventMessages", "moderation": "moderation", "timers": "timers", "ranks": "ranks", "web_content": "webContent", "points_name": "pointsNaming"}
    if not section:
        admin_session(request, owner_only=True)
        return {}
    if section not in section_keys:
        raise HTTPException(404, "Unknown admin section")
    admin_session(request, section=section)
    settings = config()
    settings["minigames"] = minigame_settings()
    result = {section_keys[section]: homepage_settings(settings) if section == "web_content" else settings.get(section_keys[section], {})}
    if section == "web_content":
        result["backgroundConfigured"] = HOMEPAGE_BACKGROUND_PATH.is_file()
        result["faviconConfigured"] = HOMEPAGE_FAVICON_PATH.is_file()
    if section == "points_name":
        result["pointsNaming"] = points_naming(settings)
    if section == "minigames":
        result["minigameMessages"] = {"heist": heist_messages()}
    return result


@app.put("/admin/api/config")
async def update_admin_config(request: Request, section: str = "") -> dict[str, bool]:
    section_keys = {"commands": "commands", "minigames": "minigames", "messages": "eventMessages", "moderation": "moderation", "timers": "timers", "ranks": "ranks", "web_content": "webContent", "points_name": "pointsNaming"}
    if section not in section_keys:
        raise HTTPException(400, "A valid admin section is required")
    csrf = admin_session(request, section=section, edit=True)
    require_csrf(request, csrf)
    try:
        data = await request.json()
    except Exception as exc:
        raise HTTPException(400, "Invalid JSON") from exc
    if not isinstance(data, dict):
        raise HTTPException(400, "Configuration must be an object")
    current = config()
    current["minigames"] = minigame_settings()
    key = section_keys[section]
    if section == "web_content":
        supplied = data.get("webContent")
        if not isinstance(supplied, dict):
            raise HTTPException(400, "The homepage text must include a heading and a subtitle.")
        previous = homepage_settings(current)
        title = str(supplied.get("title", previous["title"])).strip()
        subtitle = str(supplied.get("subtitle", previous["subtitle"])).strip()
        if not title or len(title) > 100:
            raise HTTPException(400, "The heading must be 1–100 characters long.")
        if len(subtitle) > 240:
            raise HTTPException(400, "The subtitle can be up to 240 characters long.")
        site_title = str(supplied.get("siteTitle", previous["siteTitle"])).strip()
        if not site_title or len(site_title) > 100:
            raise HTTPException(400, "The browser tab title must be 1–100 characters long.")
        supplied_labels = supplied.get("panelLabels", previous["panelLabels"])
        if not isinstance(supplied_labels, dict):
            raise HTTPException(400, "Button labels must be a valid object.")
        labels = {}
        for label_key, default_label in DEFAULT_WEB_CONTENT["panelLabels"].items():
            label = str(supplied_labels.get(label_key, previous["panelLabels"].get(label_key, default_label))).strip()
            if not label or len(label) > 40:
                raise HTTPException(400, "Each information button label must be 1–40 characters long.")
            labels[label_key] = label
        supplied_content = supplied.get("panelContent", previous["panelContent"])
        if not isinstance(supplied_content, dict):
            raise HTTPException(400, "Information dialog content must be a valid object.")
        panel_content = {}
        for content_key, default_content in DEFAULT_WEB_CONTENT["panelContent"].items():
            value = str(supplied_content.get(content_key, previous["panelContent"].get(content_key, default_content))).strip()
            limit = 6000 if content_key == "points" else 3000
            if not value or len(value) > limit:
                raise HTTPException(400, f"The {content_key} section must be 1–{limit} characters long.")
            panel_content[content_key] = value
        supplied_visibility = supplied.get("visibility", previous["visibility"])
        if not isinstance(supplied_visibility, dict):
            raise HTTPException(400, "Item visibility must be a valid object.")
        visibility = {}
        for visibility_key, default_visibility in DEFAULT_WEB_CONTENT["visibility"].items():
            value = supplied_visibility.get(visibility_key, previous["visibility"].get(visibility_key, default_visibility))
            if not isinstance(value, bool):
                raise HTTPException(400, f"Visibility for {visibility_key} must be enabled or disabled.")
            visibility[visibility_key] = value
        panel_color = str(supplied.get("panelColor", previous["panelColor"])).lower()
        accent_color = str(supplied.get("accentColor", previous["accentColor"])).lower()
        if not re.fullmatch(r"#[0-9a-f]{6}", panel_color) or not re.fullmatch(r"#[0-9a-f]{6}", accent_color):
            raise HTTPException(400, "Colours must be valid hexadecimal colour values.")
        new_content = {"title": title, "subtitle": subtitle, "siteTitle": site_title, "panelLabels": labels, "panelContent": panel_content, "visibility": visibility, "panelColor": panel_color, "accentColor": accent_color}
        old_content = previous
        current["webContent"] = new_content
        save_config(current)
        actor = viewer_session(request) or {"id": "unknown", "username": "unknown"}
        with DB_LOCK, connect() as db:
            for field in ("title", "subtitle", "siteTitle", "panelLabels", "panelContent", "visibility", "panelColor", "accentColor"):
                old_value = old_content.get(field)
                new_value = new_content[field]
                if old_value != new_value:
                    db.execute(
                        "INSERT INTO settings_audit(actor_id, actor_username, section, field, old_value, new_value, created_at) VALUES(?, ?, ?, ?, ?, ?, ?)",
                        (actor["id"], actor["username"], "web_content", field, str(old_value or ""), new_value, datetime.now(timezone.utc).isoformat()),
                    )
        return {"ok": True}
    if section == "points_name":
        supplied = data.get("pointsNaming")
        if not isinstance(supplied, dict):
            raise HTTPException(400, "Enter singular, few, and plural point names.")
        previous = points_naming(current)
        updated: dict[str, str] = {}
        for field, label in (("one", "1 point"), ("few", "2–4 points"), ("many", "5 or more points")):
            value = str(supplied.get(field, previous[field])).strip()
            if not value or len(value) > 40:
                raise HTTPException(400, f"The name for {label} must be 1–40 characters long.")
            updated[field] = value
        current["pointsNaming"] = updated
        save_config(current)
        actor = viewer_session(request) or {"id": "unknown", "username": "unknown"}
        with DB_LOCK, connect() as db:
            for field in ("one", "few", "many"):
                if previous[field] != updated[field]:
                    db.execute(
                        "INSERT INTO settings_audit(actor_id, actor_username, section, field, old_value, new_value, created_at) VALUES(?, ?, 'points_name', ?, ?, ?, ?)",
                        (actor["id"], actor["username"], field, previous[field], updated[field], datetime.now(timezone.utc).isoformat()),
                    )
        return {"ok": True}
    if section == "ranks":
        supplied = data.get("ranks")
        if not isinstance(supplied, list) or len(supplied) != 10:
            raise HTTPException(400, "Exactly 10 ranks must be provided.")
        ranks = []
        for index, item in enumerate(supplied, 1):
            if not isinstance(item, dict):
                raise HTTPException(400, "Each rank must have a name and a threshold.")
            name = str(item.get("name", "")).strip()
            description = str(item.get("description", "")).strip()
            try:
                threshold = int(item.get("threshold"))
            except (TypeError, ValueError) as exc:
                raise HTTPException(400, f"The points threshold for rank {index} must be a whole number.") from exc
            if not name or len(name) > 40 or not 0 <= threshold <= 10000000:
                raise HTTPException(400, f"Rank {index}: the name must be 1–40 characters long and the threshold must be between 0 and 10,000,000.")
            if len(description) > 300:
                raise HTTPException(400, f"The description for rank {index} can be up to 300 characters long.")
            ranks.append({"rank": index, "name": name, "description": description, "threshold": threshold})
        if any(ranks[i]["threshold"] <= ranks[i + 1]["threshold"] for i in range(9)):
            raise HTTPException(400, "Rank 1 must have the highest threshold and rank 10 the lowest.")
        old_ranks = current.get("ranks", DEFAULT_RANKS)
        current["ranks"] = ranks
        save_config(current)
        actor = viewer_session(request) or {"id": "unknown", "username": "unknown"}
        with DB_LOCK, connect() as db:
            for index, (old_rank, new_rank) in enumerate(zip(old_ranks, ranks), 1):
                for field in ("name", "description", "threshold"):
                    if old_rank.get(field) != new_rank.get(field):
                        db.execute(
                            "INSERT INTO settings_audit(actor_id, actor_username, section, field, old_value, new_value, created_at) VALUES(?, ?, ?, ?, ?, ?, ?)",
                            (actor["id"], actor["username"], "ranks", f"{index}.{field}", str(old_rank.get(field)), str(new_rank[field]), datetime.now(timezone.utc).isoformat()),
                        )
        return {"ok": True}
    supplied_heist_messages = data.get("minigameMessages", current.get("minigameMessages", {}))
    data = {key: data.get(key, current.get(key, [] if key == "timers" else {}))}
    new_commands: dict[str, dict[str, Any]] = {}
    for name, item in (data.get("commands", current.get("commands", {})) or {}).items():
        command = str(name).strip().lower()
        response = str(item.get("response", "")) if isinstance(item, dict) else ""
        try:
            cooldown_seconds = int(item.get("cooldownSeconds", 0)) if isinstance(item, dict) else 0
        except (TypeError, ValueError) as exc:
            raise HTTPException(400, f"The cooldown for {command} must be a whole number of seconds") from exc
        if not 0 <= cooldown_seconds <= 86400:
            raise HTTPException(400, f"The cooldown for {command} must be between 0 and 86,400 seconds")
        if not re.fullmatch(r"![a-z0-9_]{1,24}", command):
            raise HTTPException(400, f"Invalid command: {command}")
        if command in {"!addbod", "!addbot", "!addpoints", "!permit", "!duel", "!accept", "!dice", "!roulette", "!bet", "!resetcd", "!resetroulette", "!watchtime"}:
            raise HTTPException(400, f"{command} is a reserved moderator command")
        if command in new_commands:
            raise HTTPException(400, f"Duplicate command: {command}")
        if not response.strip() or len(response) > 500:
            raise HTTPException(400, f"The response for {command} must be 1–500 characters long")
        try:
            for _, field_name, _, _ in string.Formatter().parse(response):
                if field_name and field_name not in {"username", "points", "points_word", "leaderboard", "tips_url", "watchtime", "rank", "args"}:
                    raise ValueError(f"Unknown template variable {{{field_name}}}")
        except ValueError as exc:
            raise HTTPException(400, f"Invalid template for command {command}: {exc}") from exc
        public_description = str(item.get("publicDescription", "")).strip() if isinstance(item, dict) else ""
        if len(public_description) > 160:
            raise HTTPException(400, f"The public description for command {command} can be up to 160 characters long")
        new_commands[command] = {
            "response": response,
            "enabled": bool(item.get("enabled", True)) if isinstance(item, dict) else True,
            "showPublicly": bool(item.get("showPublicly", False)) if isinstance(item, dict) else False,
            "publicDescription": public_description,
            "cooldownSeconds": cooldown_seconds,
        }
    supplied_event_messages = data.get("eventMessages", current.get("eventMessages", {})) or {}
    if not isinstance(supplied_event_messages, dict):
        raise HTTPException(400, "Thank-you messages must be an object")
    new_event_messages: dict[str, str] = {}
    for key, default in DEFAULT_EVENT_MESSAGES.items():
        message = str(supplied_event_messages.get(key, default))
        if len(message) > 500:
            raise HTTPException(400, f"Text for {key} can be up to 500 characters long")
        try:
            for _, field_name, format_spec, conversion in string.Formatter().parse(message):
                if field_name and field_name not in EVENT_MESSAGE_FIELDS[key]:
                    raise ValueError(f"Unknown template variable {{{field_name}}}")
                if format_spec or conversion:
                    raise ValueError("Template formatting is not supported.")
        except ValueError as exc:
            raise HTTPException(400, f"Invalid template for {key}: {exc}") from exc
        new_event_messages[key] = message
    supplied_moderation = data.get("moderation", current.get("moderation", DEFAULT_MODERATION)) or {}
    if not isinstance(supplied_moderation, dict):
        raise HTTPException(400, "Moderation settings must be an object")
    try:
        spam_limit = int(supplied_moderation.get("spamMessageLimit", DEFAULT_MODERATION["spamMessageLimit"]))
        spam_window = int(supplied_moderation.get("spamWindowSeconds", DEFAULT_MODERATION["spamWindowSeconds"]))
        timeout_seconds = int(supplied_moderation.get(
            "timeoutSeconds",
            int(supplied_moderation.get("timeoutMinutes", DEFAULT_MODERATION["timeoutSeconds"] // 60)) * 60,
        ))
    except (TypeError, ValueError) as exc:
        raise HTTPException(400, "Moderation limits must be whole numbers") from exc
    if not 2 <= spam_limit <= 100:
        raise HTTPException(400, "The spam limit must be between 2 and 100 messages")
    if not 2 <= spam_window <= 300:
        raise HTTPException(400, "The spam time window must be between 2 and 300 seconds")
    if not 60 <= timeout_seconds <= 604800 or timeout_seconds % 60:
        raise HTTPException(400, "Timeout must be specified in seconds, between 60 and 604,800, in whole-minute increments (a multiple of 60)")
    new_moderation: dict[str, Any] = {
        "linksEnabled": bool(supplied_moderation.get("linksEnabled", True)),
        "spamEnabled": bool(supplied_moderation.get("spamEnabled", True)),
        "spamMessageLimit": spam_limit,
        "spamWindowSeconds": spam_window,
        "timeoutSeconds": timeout_seconds,
    }
    for key in ("linkMessage", "spamMessage"):
        default = DEFAULT_MODERATION[key]
        message = str(supplied_moderation.get(key, default))
        if not message.strip() or len(message) > 500:
            raise HTTPException(400, f"Moderation text for {key} must be 1–500 characters long")
        try:
            for _, field_name, format_spec, conversion in string.Formatter().parse(message):
                if field_name and field_name not in MODERATION_MESSAGE_FIELDS:
                    raise ValueError(f"Unknown template variable {{{field_name}}}")
                if format_spec or conversion:
                    raise ValueError("Template formatting is not supported.")
        except ValueError as exc:
            raise HTTPException(400, f"Invalid moderation template for {key}: {exc}") from exc
        new_moderation[key] = message
    new_timers: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for item in data.get("timers", current.get("timers", [])) or []:
        if not isinstance(item, dict):
            raise HTTPException(400, "A timer must be an object")
        timer_id = str(item.get("id") or secrets.token_hex(12))
        name = str(item.get("name", "Timer")).strip()[:60]
        message = str(item.get("message", "")).strip()
        try:
            seconds = int(item.get("intervalSeconds", 0))
            messages = int(item.get("intervalMessages", 0))
        except (TypeError, ValueError) as exc:
            raise HTTPException(400, "Time and message count must be whole numbers") from exc
        if timer_id in seen_ids:
            raise HTTPException(400, "Timer IDs must be unique")
        seen_ids.add(timer_id)
        if not message or len(message) > 500:
            raise HTTPException(400, "A timer message must be 1–500 characters long")
        if seconds < 0 or messages < 0 or (seconds == 0 and messages == 0):
            raise HTTPException(400, "Each timer must have a time interval or message count configured")
        if seconds > 60 * 60 * 24 * 30 or messages > 1000000:
            raise HTTPException(400, "The timer is outside the allowed range")
        new_timers.append({
            "id": timer_id,
            "name": name or "Timer",
            "message": message,
            "intervalSeconds": seconds,
            "intervalMessages": messages,
            "enabled": bool(item.get("enabled", True)),
        })
    supplied_minigames = data.get("minigames", current.get("minigames", DEFAULT_MINIGAMES)) or {}
    if not isinstance(supplied_minigames, dict):
        raise HTTPException(400, "Mini-game settings must be an object")
    bounds = {
        "duel": {"challengeCooldownSeconds": (0, 86400), "acceptTimeoutSeconds": (10, 600), "maxStake": (1, 100000), "restCooldownSeconds": (0, 604800)},
        "dice": {"cooldownSeconds": (0, 604800), "minStake": (1, 100000), "maxStake": (1, 100000), "minNumber": (2, 12), "maxNumber": (2, 12)},
        "roulette": {"betWindowSeconds": (10, 600), "globalCooldownSeconds": (0, 604800), "insufficientPlayersCooldownSeconds": (0, 86400), "minPlayers": (1, 100), "maxPlayers": (1, 100), "minStake": (1, 100000), "maxStake": (1, 100000)},
        "heist": {"intervalSeconds": (60, 604800), "joinWindowSeconds": (10, 600), "minPrize": (1, 1000000), "maxPrize": (1, 1000000), "minPlayers": (1, 10), "maxPlayers": (1, 10)},
    }
    new_minigames: dict[str, dict[str, int]] = {}
    for game, defaults in DEFAULT_MINIGAMES.items():
        supplied = supplied_minigames.get(game, {})
        if not isinstance(supplied, dict):
            raise HTTPException(400, f"Settings for {game} must be an object")
        values: dict[str, int] = {}
        for key, default in defaults.items():
            try:
                value = int(supplied.get(key, default))
            except (TypeError, ValueError) as exc:
                raise HTTPException(400, f"{game}.{key} must be a whole number") from exc
            lower, upper = bounds[game][key]
            if not lower <= value <= upper:
                raise HTTPException(400, f"{game}.{key} must be between {lower} and {upper}")
            values[key] = value
        if game == "dice" and values["minStake"] > values["maxStake"]:
            raise HTTPException(400, "The minimum dice wager cannot exceed the maximum")
        if game == "dice" and values["minNumber"] > values["maxNumber"]:
            raise HTTPException(400, "The minimum dice value cannot exceed the maximum")
        if game == "roulette" and values["minPlayers"] > values["maxPlayers"]:
            raise HTTPException(400, "The roulette minimum player count cannot exceed the maximum")
        if game == "roulette" and values["minStake"] > values["maxStake"]:
            raise HTTPException(400, "The minimum roulette wager cannot exceed the maximum")
        if game == "heist" and values["minPrize"] > values["maxPrize"]:
            raise HTTPException(400, "The minimum loot cannot exceed the maximum")
        if game == "heist" and values["minPlayers"] > values["maxPlayers"]:
            raise HTTPException(400, "The heist minimum participant count cannot exceed the maximum")
        new_minigames[game] = values
    if not isinstance(supplied_heist_messages, dict):
        raise HTTPException(400, "Heist messages must be an object")
    supplied_heist_messages = supplied_heist_messages.get("heist", supplied_heist_messages)
    if not isinstance(supplied_heist_messages, dict):
        raise HTTPException(400, "Heist messages must be an object")
    allowed_heist_fields = {
        "started": {"prize", "join_seconds", "min_players", "max_players"},
        "joined": {"username", "players", "max_players"},
        "alreadyJoined": {"username"}, "full": {"username", "max_players"},
        "noOpen": {"username"}, "offline": set(), "offlineCancelled": set(),
        "cancelled": {"players", "min_players"}, "success": {"winners", "prize", "players"},
        "failure": {"prize", "players"}, "usage": set(), "restricted": {"username"},
    }
    new_heist_messages: dict[str, str] = {}
    for message_key, default_message in DEFAULT_HEIST_MESSAGES.items():
        template = str(supplied_heist_messages.get(message_key, default_message))
        if len(template) > 500:
            raise HTTPException(400, f"Heist text {message_key} can be up to 500 characters long")
        try:
            for _, field_name, format_spec, conversion in string.Formatter().parse(template):
                if field_name and field_name not in allowed_heist_fields[message_key]:
                    raise ValueError(f"Unknown template variable {{{field_name}}}")
                if format_spec or conversion:
                    raise ValueError("Template formatting is not supported.")
        except ValueError as exc:
            raise HTTPException(400, f"Invalid template for heist text {message_key}: {exc}") from exc
        new_heist_messages[message_key] = template
    old = current
    old["commands"] = new_commands
    old["eventMessages"] = new_event_messages
    old["moderation"] = new_moderation
    old["timers"] = new_timers
    old["minigames"] = new_minigames
    old["minigameMessages"] = {"heist": new_heist_messages}
    actor = viewer_session(request) or {"id": "unknown", "username": "unknown"}
    managed_sections = ("commands", "eventMessages", "moderation", "timers", "minigames", "minigameMessages")
    changes: list[tuple[str, str, str | None, str | None]] = []
    def flatten(value: Any, prefix: str = "") -> dict[str, Any]:
        if isinstance(value, dict):
            flat: dict[str, Any] = {}
            for child, nested in value.items():
                flat.update(flatten(nested, f"{prefix}.{child}" if prefix else str(child)))
            return flat
        return {prefix: value}
    def audit_value(value: Any) -> str | None:
        if value is None:
            return None
        return json.dumps(value, ensure_ascii=False) if isinstance(value, (dict, list)) else str(value)
    for section in managed_sections:
        old_fields = flatten(config().get(section, {} if section != "timers" else []))
        new_fields = flatten(old.get(section, {} if section != "timers" else []))
        for field in sorted(set(old_fields) | set(new_fields)):
            old_value, new_value = old_fields.get(field), new_fields.get(field)
            if old_value != new_value:
                changes.append((section, field, audit_value(old_value), audit_value(new_value)))
    save_config(old)
    sync_timer_state()
    if changes:
        with DB_LOCK, connect() as db:
            db.executemany(
                "INSERT INTO settings_audit(actor_id, actor_username, section, field, old_value, new_value, created_at) VALUES(?, ?, ?, ?, ?, ?, ?)",
                [(actor["id"], actor["username"], section, field, old_value, new_value, datetime.now(timezone.utc).isoformat()) for section, field, old_value, new_value in changes],
            )
            db.execute("DELETE FROM settings_audit WHERE id NOT IN (SELECT id FROM settings_audit ORDER BY id DESC LIMIT 10000)")
    return {"ok": True}
