"""
================================================================
زربوت 🤖⚡ — بوت استضافة البوتات المتطور (V6)
================================================================
- SQLite مدمجة، لا تحتاج تثبيت إضافي.
- متطلبات: pip install pyTelegramBotAPI google-cloud-storage
- التشغيل: python3 زربوت_V6.py
================================================================
"""

# ============================================================
# 1) الإعدادات
# ============================================================
import os

BOT_TOKEN  = '8738127336:AAH4VZdbAbLkywMBfrX_Gl9p9443qszaCkk'
ADMIN_ID   = 8057852774

DB_PATH          = os.environ.get("DB_PATH",       "hosting_bot.db")
KEEP_ALIVE_PORT  = int(os.environ.get("PORT",      "5000"))
PROJECTS_DIR     = os.environ.get("PROJECTS_DIR",  "hosted_projects")
ADMIN_CONTACT    = os.environ.get("ADMIN_CONTACT", "@YM_1L")
BACKUP_DIR       = os.environ.get("BACKUP_DIR",    "backups")

GCS_BUCKET      = os.environ.get("GCS_BUCKET", "")
GCS_CREDENTIALS = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "")

# ── مفتاح DeepSeek AI (احصل عليه من https://platform.deepseek.com) ──
DEEPSEEK_API_KEY = os.environ.get("DEEPSEEK_API_KEY", "")
AI_CHAT_LIMIT   = 6   # حد رسائل الدردشة اليومي للمستخدم العادي
AI_EDIT_LIMIT   = 3   # حد تعديلات الذكاء الاصطناعي اليومية

MAX_FILE_SIZE        = 50 * 1024 * 1024
MAX_FILES_PER_PROJECT= 50
ALLOWED_EXTENSIONS   = None  # None = جميع الأنواع مدعومة (بما فيها APK, ZIP, RAR, ...)





FREE_MAX_BOTS   = 3
REFERRAL_POINTS = 10
DAILY_GIFT_MIN  = 5
DAILY_GIFT_MAX  = 15
HOURS_PER_POINT = 1
DEFAULT_GRACE_HOURS = 24   # ساعات الاستضافة المجانية الأولى عند الموافقة

# مساحات التخزين بالـ bytes
STORAGE_FREE    = 50  * 1024        # 50 KB
STORAGE_SILVER  = 150 * 1024        # 150 KB
STORAGE_GOLD    = 300 * 1024        # 300 KB
STORAGE_DIAMOND = 600 * 1024        # 600 KB

# مدد ومساحات الباقات
VIP_PACKAGES = {
    "silver":  {"days": 7,   "storage": STORAGE_SILVER,  "label": "الفضية 🪙",  "emoji": "🪙"},
    "gold":    {"days": 60,  "storage": STORAGE_GOLD,    "label": "الذهبية 🎫", "emoji": "🎫"},
    "diamond": {"days": 120, "storage": STORAGE_DIAMOND, "label": "الألماسية 💎","emoji": "💎"},
}

# ============================================================
# 2) الاستيرادات
# ============================================================
import io, json, logging, random, re, shutil, signal, sqlite3
import subprocess, sys, threading, time, urllib.error, urllib.request, zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from typing import Any, Dict, Iterable, Optional

import telebot
from telebot import types

# ============================================================
# 3) فحوص أولية
# ============================================================
if not BOT_TOKEN or BOT_TOKEN == "ضع_توكن_بوتك_هنا":
    raise RuntimeError("BOT_TOKEN مفقود")
if ADMIN_ID == 0:
    raise RuntimeError("ADMIN_ID مفقود")

os.makedirs(PROJECTS_DIR, exist_ok=True)
os.makedirs(BACKUP_DIR,   exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("hosting-bot")

# ============================================================
# 4) قاعدة البيانات SQLite
# ============================================================
_db_lock = threading.RLock()
_db_conn: Optional[sqlite3.Connection] = None


def db_init() -> None:
    global _db_conn
    if _db_conn is not None: return
    _db_conn = sqlite3.connect(DB_PATH, check_same_thread=False, isolation_level=None)
    _db_conn.row_factory = sqlite3.Row
    _db_conn.execute("PRAGMA journal_mode=WAL")
    _db_conn.execute("PRAGMA synchronous=NORMAL")
    _db_conn.execute("PRAGMA foreign_keys=ON")
    _db_conn.execute("PRAGMA busy_timeout=5000")
    log.info("SQLite opened at %s", DB_PATH)


def _row(row) -> Optional[dict]:
    return dict(row) if row is not None else None

def db_fetchone(q: str, p: Iterable[Any] = ()) -> Optional[dict]:
    with _db_lock:
        cur = _db_conn.execute(q, tuple(p)); r = cur.fetchone(); cur.close()
    return _row(r)

def db_fetchall(q: str, p: Iterable[Any] = ()) -> list:
    with _db_lock:
        cur = _db_conn.execute(q, tuple(p)); rows = cur.fetchall(); cur.close()
    return [dict(r) for r in rows]

def db_execute(q: str, p: Iterable[Any] = ()) -> None:
    with _db_lock:
        cur = _db_conn.execute(q, tuple(p)); cur.close()

def db_exec_id(q: str, p: Iterable[Any] = ()) -> int:
    with _db_lock:
        cur = _db_conn.execute(q, tuple(p)); rid = cur.lastrowid; cur.close()
    return rid


# ============================================================
# 5) Schema
# ============================================================
SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS users (
    id         INTEGER PRIMARY KEY,
    first_name TEXT, username TEXT,
    approved   INTEGER NOT NULL DEFAULT 0,
    banned     INTEGER NOT NULL DEFAULT 0,
    max_bots   INTEGER NOT NULL DEFAULT 5,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS projects (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id         INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name            TEXT NOT NULL,
    main_file       TEXT NOT NULL DEFAULT '',
    approved        INTEGER NOT NULL DEFAULT 0,
    is_running      INTEGER NOT NULL DEFAULT 0,
    last_started_at TIMESTAMP,
    last_stopped_at TIMESTAMP,
    last_error      TEXT,
    created_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (user_id, name)
);
CREATE TABLE IF NOT EXISTS project_files (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    filename   TEXT NOT NULL,
    content    BLOB NOT NULL,
    size_bytes INTEGER NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (project_id, filename)
);
CREATE TABLE IF NOT EXISTS pending_uploads (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id          INTEGER NOT NULL,
    project_id       INTEGER NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    filename         TEXT NOT NULL,
    telegram_file_id TEXT NOT NULL,
    size_bytes       INTEGER NOT NULL,
    created_at       TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS process_logs (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id INTEGER NOT NULL,
    event      TEXT NOT NULL,
    message    TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS sub_admins (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER UNIQUE NOT NULL,
    added_by INTEGER NOT NULL,
    added_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS gift_links (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    token      TEXT UNIQUE NOT NULL,
    points     INTEGER NOT NULL,
    max_uses   INTEGER NOT NULL,
    used_count INTEGER NOT NULL DEFAULT 0,
    created_by INTEGER NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    expires_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS gift_link_uses (
    link_id INTEGER NOT NULL REFERENCES gift_links(id) ON DELETE CASCADE,
    user_id INTEGER NOT NULL,
    used_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (link_id, user_id)
);
CREATE TABLE IF NOT EXISTS transfer_logs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    sender_id   INTEGER NOT NULL,
    receiver_id INTEGER NOT NULL,
    amount      INTEGER NOT NULL,
    fee         INTEGER NOT NULL DEFAULT 0,
    created_at  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_proj_user  ON projects      (user_id);
CREATE INDEX IF NOT EXISTS idx_files_proj ON project_files (project_id);
CREATE INDEX IF NOT EXISTS idx_pend_proj  ON pending_uploads (project_id);
CREATE INDEX IF NOT EXISTS idx_logs_proj  ON process_logs  (project_id);
CREATE TABLE IF NOT EXISTS store_categories (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    name       TEXT NOT NULL,
    emoji      TEXT NOT NULL DEFAULT '📦',
    sort_order INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS store_products (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT NOT NULL,
    description     TEXT NOT NULL DEFAULT '',
    category_id     INTEGER REFERENCES store_categories(id),
    price_points    INTEGER NOT NULL DEFAULT 0,
    file_data       BLOB,
    file_name       TEXT,
    is_active       INTEGER NOT NULL DEFAULT 1,
    downloads_count INTEGER NOT NULL DEFAULT 0,
    seller_id       INTEGER,
    created_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS store_ratings (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id INTEGER NOT NULL REFERENCES store_products(id) ON DELETE CASCADE,
    user_id    INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    rating     INTEGER NOT NULL CHECK(rating BETWEEN 1 AND 5),
    rated_at   TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (product_id, user_id)
);
CREATE TABLE IF NOT EXISTS store_purchases (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id      INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    product_id   INTEGER NOT NULL REFERENCES store_products(id) ON DELETE CASCADE,
    purchased_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (user_id, product_id)
);
CREATE INDEX IF NOT EXISTS idx_store_prod_cat  ON store_products  (category_id);
CREATE INDEX IF NOT EXISTS idx_store_purch_uid ON store_purchases (user_id);
"""


def db_create_schema() -> None:
    stmts = [s.strip() for s in SCHEMA_SQL.split(";") if s.strip()]
    with _db_lock:
        for stmt in stmts:
            try:
                _db_conn.execute(stmt)
            except Exception as e:
                log.warning("Schema stmt skipped (%s): %.80s", e, stmt)
    log.info("Schema ready")


def db_ensure_columns() -> None:
    cols = [r["name"] for r in db_fetchall("PRAGMA table_info(users)")]
    if "points"          not in cols: db_execute("ALTER TABLE users ADD COLUMN points          INTEGER NOT NULL DEFAULT 0")
    if "referred_by"     not in cols: db_execute("ALTER TABLE users ADD COLUMN referred_by     INTEGER")
    if "is_vip"          not in cols: db_execute("ALTER TABLE users ADD COLUMN is_vip          INTEGER NOT NULL DEFAULT 0")
    if "vip_expires_at"  not in cols: db_execute("ALTER TABLE users ADD COLUMN vip_expires_at  TIMESTAMP")
    if "daily_gift_last" not in cols: db_execute("ALTER TABLE users ADD COLUMN daily_gift_last TIMESTAMP")
    if "vip_package"     not in cols: db_execute("ALTER TABLE users ADD COLUMN vip_package     TEXT NOT NULL DEFAULT ''")
    if "xo_game_last"   not in cols: db_execute("ALTER TABLE users ADD COLUMN xo_game_last   TIMESTAMP")
    if "ai_chat_count"  not in cols: db_execute("ALTER TABLE users ADD COLUMN ai_chat_count  INTEGER NOT NULL DEFAULT 0")
    if "ai_chat_date"   not in cols: db_execute("ALTER TABLE users ADD COLUMN ai_chat_date   TEXT")
    if "ai_edit_count"  not in cols: db_execute("ALTER TABLE users ADD COLUMN ai_edit_count  INTEGER NOT NULL DEFAULT 0")
    if "ai_edit_date"   not in cols: db_execute("ALTER TABLE users ADD COLUMN ai_edit_date   TEXT")

    spcols = [r["name"] for r in db_fetchall("PRAGMA table_info(store_products)")]
    if "seller_id" not in spcols: db_execute("ALTER TABLE store_products ADD COLUMN seller_id INTEGER")

    pcols = [r["name"] for r in db_fetchall("PRAGMA table_info(projects)")]
    if "expires_at"   not in pcols: db_execute("ALTER TABLE projects ADD COLUMN expires_at   TIMESTAMP")
    if "vip_hosting"  not in pcols: db_execute("ALTER TABLE projects ADD COLUMN vip_hosting  INTEGER NOT NULL DEFAULT 0")
    if "auto_deduct"  not in pcols: db_execute("ALTER TABLE projects ADD COLUMN auto_deduct  INTEGER NOT NULL DEFAULT 1")

    gcols = [r["name"] for r in db_fetchall("PRAGMA table_info(gift_links)")]
    if gcols and "expires_at" not in gcols: db_execute("ALTER TABLE gift_links ADD COLUMN expires_at TIMESTAMP")


# ============================================================
# 5.1) إعدادات
# ============================================================
def get_setting(key: str, default: Optional[str] = None) -> Optional[str]:
    row = db_fetchone("SELECT value FROM settings WHERE key=?", (key,))
    return row["value"] if row else default

def set_setting(key: str, value: Any) -> None:
    db_execute(
        "INSERT INTO settings(key,value) VALUES(?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, str(value)),
    )

def get_upload_price()  -> int:
    try: return max(0, int(get_setting("upload_price",  "1") or "1"))
    except: return 1

def get_transfer_fee()  -> int:
    try: return max(0, int(get_setting("transfer_fee",  "0") or "0"))
    except: return 0

# ── حجم الملف الأقصى (قابل للتعديل من الأدمن) ──
def get_max_file_size_mb() -> int:
    try: return max(1, int(get_setting("max_file_size_mb", "50") or "50"))
    except: return 50

def set_max_file_size_mb(v: int) -> None:
    set_setting("max_file_size_mb", str(max(1, min(200, v))))

def get_max_file_size_bytes() -> int:
    return get_max_file_size_mb() * 1024 * 1024

# ── مساحة التخزين المجانية (قابلة للتعديل من الأدمن) ──
def get_free_storage_kb() -> int:
    try: return max(10, int(get_setting("free_storage_kb", "50") or "50"))
    except: return 50

def set_free_storage_kb(v: int) -> None:
    set_setting("free_storage_kb", str(max(10, v)))

def get_force_channel() -> str:
    return (get_setting("force_channel", "") or "").strip()

def is_bot_disabled() -> bool:
    return (get_setting("bot_disabled", "0") or "0") == "1"

def set_bot_disabled(v: bool) -> None:
    set_setting("bot_disabled", "1" if v else "0")

def normalize_channel(text: str) -> str:
    text = (text or "").strip()
    if not text: return ""
    for pfx in ("https://t.me/", "t.me/"):
        if text.startswith(pfx): text = text[len(pfx):]
    text = text.split("/")[0].split("?")[0]
    if not text: return ""
    if not text.startswith("@"): text = "@" + text
    return text

DEFAULT_VIP_TEXT = (
    "🫧 مرحبا بگ في قسم الـVIP لبوت استضافة بايثون 👑\n"
    "■ ما هي مميزات VIP 🤔\n"
    "□ رفع بوتات غير محدودة 🤖\n"
    "□ سرعة عالية في الاستجابة ⚡\n"
    "□ رفع بوتات بدون خصم نقاط\n"
    "● ما هي مميزات النظام المجاني 🆓\n"
    "○ رفع 3 بوتات فقط ☑️\n"
    "○ سرعة عادية/ضعيفة ☑️\n"
    "○ رفع بوتات بالنقاط ☑️\n"
    "△ كل نقطة❄ = ساعة\n"
    "△ الإحالة👤 = 10 نقاط\n"
    "△ الهدية اليومية🎁 = 5-15\n\n"
    "◆ باقات VIP 💎 👇"
)

def get_vip_text() -> str:
    return get_setting("vip_text", DEFAULT_VIP_TEXT) or DEFAULT_VIP_TEXT

def get_silver_text() -> str:
    return get_setting("silver_text", "الباقة الفضية 🪙") or "الباقة الفضية 🪙"

def get_gold_text() -> str:
    return get_setting("gold_text", "الباقة الذهبية 🎫") or "الباقة الذهبية 🎫"

def get_diamond_text() -> str:
    return get_setting("diamond_text", "الباقة الألماسية 💎") or "الباقة الألماسية 💎"

# ── هدية يومية: الحد الأدنى والأقصى قابلة للتعديل ──
def get_daily_gift_min() -> int:
    try: return max(1, int(get_setting("daily_gift_min", str(DAILY_GIFT_MIN)) or str(DAILY_GIFT_MIN)))
    except: return DAILY_GIFT_MIN

def get_daily_gift_max() -> int:
    try: return max(get_daily_gift_min()+1, int(get_setting("daily_gift_max", str(DAILY_GIFT_MAX)) or str(DAILY_GIFT_MAX)))
    except: return DAILY_GIFT_MAX

# ── إعدادات النسخ التلقائي عند الأحداث ──
def get_backup_on_new_user() -> bool:
    return (get_setting("backup_on_new_user", "1") or "1") == "1"

def set_backup_on_new_user(v: bool) -> None:
    set_setting("backup_on_new_user", "1" if v else "0")

def get_backup_on_bot_upload() -> bool:
    return (get_setting("backup_on_bot_upload", "1") or "1") == "1"

def set_backup_on_bot_upload(v: bool) -> None:
    set_setting("backup_on_bot_upload", "1" if v else "0")

# ── إعداد: تضمين ملفات المتجر في النسخة الاحتياطية ──
def get_backup_include_store() -> bool:
    return (get_setting("backup_include_store", "1") or "1") == "1"

def set_backup_include_store(v: bool) -> None:
    set_setting("backup_include_store", "1" if v else "0")

# ── إعداد: تضمين ملف البوت الرئيسي في النسخة الاحتياطية ──
def get_backup_include_main_file() -> bool:
    return (get_setting("backup_include_main_file", "0") or "0") == "1"

def set_backup_include_main_file(v: bool) -> None:
    set_setting("backup_include_main_file", "1" if v else "0")

# ── إعداد: الخصم التلقائي للنقاط لكل مشروع ──
def get_project_auto_deduct(project_id: int) -> bool:
    row = db_fetchone("SELECT auto_deduct FROM projects WHERE id=?", (project_id,))
    if not row: return True
    return bool(row.get("auto_deduct", 1))

def set_project_auto_deduct(project_id: int, v: bool) -> None:
    db_execute("UPDATE projects SET auto_deduct=? WHERE id=?", (1 if v else 0, project_id))

# ── نص المساعدة قابل للتعديل ──
DEFAULT_HELP_TEXT = (
    "1️⃣ اضغط <b>إضافة بوت جديد</b> ثم أعطه اسماً.\n"
    "2️⃣ أرسل ملف بايثون الرئيسي (.py).\n"
    "3️⃣ بعد موافقة المطور سيبدأ البوت تلقائياً.\n"
    "4️⃣ من قائمة البوتات تشغيل/إيقاف/إضافة ملفات.\n\n"
    f"🆓 <b>مجاني:</b> {FREE_MAX_BOTS} بوتات | مساحة {STORAGE_FREE//1024}KB | رفع بالنقاط\n"
    f"🪙 <b>فضية:</b> VIP | {STORAGE_SILVER//1024}KB | 7 أيام\n"
    f"🎫 <b>ذهبية:</b> VIP | {STORAGE_GOLD//1024}KB | 60 يوم\n"
    f"💎 <b>ألماسية:</b> VIP | {STORAGE_DIAMOND//1024}KB | 120 يوم\n\n"
    f"📞 الدعم: {ADMIN_CONTACT}"
)

def get_help_text() -> str:
    return get_setting("help_text", DEFAULT_HELP_TEXT) or DEFAULT_HELP_TEXT

DEFAULT_INSTRUCTIONS_TEXT = (
    "📜 <b>تعليمات البوت</b>\n\n"
    "🔹 يمكنك رفع بوتاتك واستضافتها مجاناً.\n"
    "🔹 احصل على نقاط عبر الإحالات والهدية اليومية.\n"
    "🔹 استخدم النقاط لرفع البوتات أو شراء المنتجات من المتجر.\n"
    "🔹 في المتجر يمكنك أيضاً بيع منتجاتك الخاصة.\n\n"
    "❓ للدعم والمساعدة تواصل مع: " + ADMIN_CONTACT
)

def get_instructions_text() -> str:
    return get_setting("instructions_text", DEFAULT_INSTRUCTIONS_TEXT) or DEFAULT_INSTRUCTIONS_TEXT

# ============================================================
# 5.2) VIP + Storage helpers
# ============================================================
def is_user_vip(uid: int) -> bool:
    row = db_fetchone("SELECT is_vip, vip_expires_at FROM users WHERE id=?", (uid,))
    if not row or not row.get("is_vip"): return False
    exp = row.get("vip_expires_at")
    if exp:
        try:
            exp_dt = datetime.strptime(str(exp).split(".")[0], "%Y-%m-%d %H:%M:%S")
            if datetime.utcnow() > exp_dt:
                db_execute("UPDATE users SET is_vip=0, vip_package='' WHERE id=?", (uid,))
                return False
        except: pass
    return True

def get_user_vip_package(uid: int) -> str:
    """يعيد اسم الباقة: '' أو 'silver' أو 'gold' أو 'diamond'"""
    if not is_user_vip(uid): return ""
    row = db_fetchone("SELECT vip_package FROM users WHERE id=?", (uid,))
    return (row.get("vip_package") or "") if row else ""

def get_user_storage_limit(uid: int) -> int:
    pkg = get_user_vip_package(uid)
    # للمستخدم المجاني: استخدم القيمة الديناميكية من الأدمن
    return VIP_PACKAGES.get(pkg, {}).get("storage", get_free_storage_kb() * 1024)

def get_user_storage_used(uid: int) -> int:
    row = db_fetchone(
        "SELECT COALESCE(SUM(pf.size_bytes),0) AS s "
        "FROM project_files pf JOIN projects p ON p.id=pf.project_id WHERE p.user_id=?", (uid,))
    return (row["s"] if row else 0) or 0

def fmt_storage(b: int) -> str:
    if b < 1024: return f"{b} B"
    if b < 1024**2: return f"{b/1024:.1f} KB"
    return f"{b/1024**2:.2f} MB"

def get_plan_label(uid: int) -> str:
    pkg = get_user_vip_package(uid)
    if pkg == "silver":  return "VIP الفضية 🪙"
    if pkg == "gold":    return "VIP الذهبية 🎫"
    if pkg == "diamond": return "VIP الألماسية 💎"
    if is_user_vip(uid): return "VIP 💎"
    return "مجاني 🆓"

def get_user_max_bots(uid: int) -> int:
    return 9999 if is_user_vip(uid) else FREE_MAX_BOTS

def set_user_vip(uid: int, package: str) -> None:
    pkg = VIP_PACKAGES.get(package, {})
    days = pkg.get("days", 30)
    exp  = (datetime.utcnow() + timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    db_execute("UPDATE users SET is_vip=1, vip_expires_at=?, vip_package=? WHERE id=?", (exp, package, uid))

# ============================================================
# 5.3) نظام انتهاء مدة البوت
# ============================================================
_expiry_stop = threading.Event()

def set_project_expiry(project_id: int, hours: int) -> None:
    exp = (datetime.utcnow() + timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M:%S")
    db_execute("UPDATE projects SET expires_at=? WHERE id=?", (exp, project_id))

def get_project_remaining_hours(project_id: int) -> Optional[float]:
    row = db_fetchone("SELECT expires_at, vip_hosting FROM projects WHERE id=?", (project_id,))
    if not row: return None
    if row.get("vip_hosting"): return None  # VIP hosting = no expiry
    if not row.get("expires_at"): return None
    try:
        exp_dt = datetime.strptime(str(row["expires_at"]).split(".")[0], "%Y-%m-%d %H:%M:%S")
        diff   = (exp_dt - datetime.utcnow()).total_seconds() / 3600
        return max(0.0, diff)
    except: return None

def _expiry_checker_loop() -> None:
    while not _expiry_stop.is_set():
        try:
            now_str = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
            expired = db_fetchall(
                "SELECT p.id, p.name, p.user_id, p.is_running, p.vip_hosting, p.auto_deduct, u.points "
                "FROM projects p JOIN users u ON u.id=p.user_id "
                "WHERE p.expires_at IS NOT NULL AND p.expires_at <= ? AND p.approved=1 AND p.vip_hosting=0",
                (now_str,)
            )
            for p in expired:
                pid  = p["id"]; uid = p["user_id"]; pts = p.get("points") or 0
                price = get_upload_price() or 1
                auto_deduct = bool(p.get("auto_deduct", 1))
                if auto_deduct and pts >= price:
                    db_execute("UPDATE users SET points=points-? WHERE id=? AND COALESCE(points,0)>=?", (price, uid, price))
                    set_project_expiry(pid, price * HOURS_PER_POINT)
                    try:
                        bot.send_message(uid,
                            f"⏰ انتهت مدة بوتك <b>{he(p['name'])}</b>!\n"
                            f"✅ خُصمت <b>{price}</b> نقطة وتُمدّدت المدة <b>{price}</b> ساعة تلقائياً.")
                    except: pass
                else:
                    manager.stop_project(pid)
                    db_execute("UPDATE projects SET expires_at=NULL WHERE id=?", (pid,))
                    try:
                        if not auto_deduct:
                            bot.send_message(uid,
                                f"🛑 توقف بوتك <b>{he(p['name'])}</b> — انتهت المدة.\n"
                                "💡 الخصم التلقائي معطّل. فعّله أو مدّد المدة يدوياً.")
                        else:
                            bot.send_message(uid,
                                f"🛑 توقف بوتك <b>{he(p['name'])}</b> — انتهت المدة ونقاطك غير كافية.\n"
                                "💡 احصل على نقاط عبر الإحالات أو الهدية اليومية.")
                    except: pass
        except: pass
        _expiry_stop.wait(60)

def start_expiry_checker() -> None:
    threading.Thread(target=_expiry_checker_loop, name="expiry-checker", daemon=True).start()

# ============================================================
# 5.4) بوت استقبال النسخ الاحتياطية
# ============================================================
def get_backup_bot_mode() -> str:
    return (get_setting("backup_bot_mode", "main") or "main").strip()

def set_backup_bot_mode(mode: str) -> None:
    set_setting("backup_bot_mode", mode)

def get_backup_side_token() -> str:
    return (get_setting("backup_side_token", "") or "").strip()

def get_xo_chances() -> int:
    try: return max(1, int(get_setting("xo_chances", "2") or "2"))
    except: return 2

def set_xo_chances(n: int) -> None:
    set_setting("xo_chances", str(max(1, min(10, n))))

def get_xo_difficulty() -> str:
    return get_setting("xo_difficulty", "hard") or "hard"

def set_xo_difficulty(d: str) -> None:
    set_setting("xo_difficulty", d)

def get_backup_side_chatid() -> int:
    try: return int(get_setting("backup_side_chatid", "0") or "0")
    except: return 0


def _send_backup_document(zip_bytes: bytes, filename: str, caption: str) -> bool:
    mode = get_backup_bot_mode()
    if mode == "side":
        side_token  = get_backup_side_token()
        side_chatid = get_backup_side_chatid()
        if side_token and side_chatid:
            try:
                side_bot = telebot.TeleBot(side_token, parse_mode="HTML")
                buf = io.BytesIO(zip_bytes); buf.name = filename
                side_bot.send_document(side_chatid, buf, caption=caption, visible_file_name=filename)
                return True
            except Exception as e:
                log.exception("Side-bot send failed")
                try:
                    buf2 = io.BytesIO(zip_bytes); buf2.name = filename
                    bot.send_document(ADMIN_ID, buf2, caption=caption+f"\n⚠️ فشل الجانبي: {e}", visible_file_name=filename)
                except: pass
                return False
    try:
        buf = io.BytesIO(zip_bytes); buf.name = filename
        bot.send_document(ADMIN_ID, buf, caption=caption, visible_file_name=filename)
        return True
    except:
        log.exception("Main bot send failed"); return False


def _test_side_bot(token: str, chat_id: int) -> tuple:
    try:
        tb = telebot.TeleBot(token); me = tb.get_me()
        tb.send_message(chat_id, "✅ <b>اختبار البوت الجانبي نجح!</b>", parse_mode="HTML")
        return True, f"@{me.username}"
    except Exception as e: return False, str(e)


# ============================================================
# 5.5) الاشتراك الإجباري
# ============================================================
def is_user_subscribed(uid: int, channel: str) -> bool:
    if not channel: return True
    try:
        member = bot.get_chat_member(channel, uid)
        return getattr(member, "status", "left") not in ("left", "kicked")
    except: return True

def force_sub_block(chat_id: int, uid: int) -> bool:
    if is_admin(uid): return False
    channel = get_force_channel()
    if not channel: return False
    if is_user_subscribed(uid, channel): return False
    join_url = f"https://t.me/{channel.lstrip('@')}"
    kb = types.InlineKeyboardMarkup()
    kb.add(types.InlineKeyboardButton("📣 اشترك في القناة", url=join_url))
    kb.add(types.InlineKeyboardButton("✅ تحقّق من الاشتراك", callback_data="check_sub"))
    bot.send_message(chat_id,
        f"⚠️ <b>للاستمرار يجب الاشتراك في:</b> {channel}\n\nاشترك ثم اضغط تحقق.",
        reply_markup=kb)
    return True


# ============================================================
# 5.6) روابط الهدايا
# ============================================================
def _new_gift_token() -> str:
    import secrets; return secrets.token_urlsafe(8)

def process_gift_link(uid: int, token: str) -> None:
    link = db_fetchone("SELECT * FROM gift_links WHERE token=?", (token,))
    if not link: 
        try: bot.send_message(uid, "❌ رابط الهدية غير صالح.")
        except: pass; return
    exp = link.get("expires_at")
    if exp:
        try:
            if datetime.utcnow() > datetime.strptime(str(exp).split(".")[0], "%Y-%m-%d %H:%M:%S"):
                try: bot.send_message(uid, "❌ انتهت صلاحية رابط الهدية.")
                except: pass; return
        except: pass
    used = db_fetchone("SELECT 1 AS x FROM gift_link_uses WHERE link_id=? AND user_id=?", (link["id"], uid))
    if used:
        try: bot.send_message(uid, "❌ سبق وأن استخدمت هذا الرابط.")
        except: pass; return
    with _db_lock:
        link2 = db_fetchone("SELECT used_count,max_uses,points FROM gift_links WHERE id=?", (link["id"],))
        if not link2 or link2["used_count"] >= link2["max_uses"]:
            try: bot.send_message(uid, "❌ تم استنفاذ هذا الرابط.")
            except: pass; return
        db_execute("UPDATE gift_links SET used_count=used_count+1 WHERE id=? AND used_count<max_uses", (link["id"],))
        db_execute("INSERT OR IGNORE INTO gift_link_uses(link_id,user_id) VALUES(?,?)", (link["id"], uid))
        db_execute("UPDATE users SET points=COALESCE(points,0)+? WHERE id=?", (link2["points"], uid))
    try: bot.send_message(uid, f"🎁 تهانينا! حصلت على <b>{link2['points']}</b> نقطة 🎉")
    except: pass


# ============================================================
# 5.7) النسخ الاحتياطي
# ============================================================
_backup_lock       = threading.Lock()
_auto_backup_thread: Optional[threading.Thread] = None
_auto_backup_stop  = threading.Event()

def _fmt(n: int) -> str:
    if n < 1024:     return f"{n} B"
    if n < 1024**2:  return f"{n/1024:.1f} KB"
    if n < 1024**3:  return f"{n/1024**2:.2f} MB"
    return f"{n/1024**3:.2f} GB"

def get_auto_backup_enabled() -> bool:
    return (get_setting("auto_backup_enabled", "0") or "0") == "1"

def set_auto_backup_enabled(v: bool) -> None:
    set_setting("auto_backup_enabled", "1" if v else "0")

def get_backup_interval_seconds() -> int:
    try: return max(60, int(get_setting("backup_interval_seconds", "300") or "300"))
    except: return 300

def set_backup_interval_seconds(s: int) -> None:
    set_setting("backup_interval_seconds", str(max(60, s)))


def create_backup_zip() -> tuple:
    buf = io.BytesIO(); now_str = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    filename = f"backup_{now_str}.zip"; size_info = {}
    include_store     = get_backup_include_store()
    include_main_file = get_backup_include_main_file()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED, allowZip64=True) as zf:
        if os.path.exists(DB_PATH):
            try:
                db_buf = io.BytesIO()
                with _db_lock:
                    bc = sqlite3.connect(":memory:"); _db_conn.backup(bc); bc.backup(db_buf); bc.close()
                db_buf.seek(0); db_data = db_buf.read()
                if not db_data: raise ValueError("empty")
            except:
                with open(DB_PATH, "rb") as f: db_data = f.read()
            zf.writestr(os.path.basename(DB_PATH), db_data)
            size_info["قاعدة البيانات"] = len(db_data)
        for ext in ("-wal", "-shm"):
            wp = DB_PATH + ext
            if os.path.exists(wp):
                try:
                    with open(wp, "rb") as wf: wd = wf.read()
                    zf.writestr(os.path.basename(wp), wd); size_info[f"DB{ext}"] = len(wd)
                except: pass
        ft = 0; pdn = os.path.basename(PROJECTS_DIR.rstrip("/\\"))
        for proj in db_fetchall("SELECT id,name,user_id FROM projects"):
            for pf in db_fetchall("SELECT filename,content,size_bytes FROM project_files WHERE project_id=?", (proj["id"],)):
                try:
                    content = bytes(pf["content"])
                    zp = f"{pdn}/{proj['user_id']}/{proj['name']}/{pf['filename']}"
                    zf.writestr(zp, content); ft += pf["size_bytes"]
                except: pass
        size_info["ملفات المشاريع"] = ft

        # ── ملفات المتجر (المنتجات والتصنيفات) ──
        if include_store:
            try:
                cats = db_fetchall("SELECT id,name,emoji,sort_order FROM store_categories")
                prods = db_fetchall("SELECT id,name,description,category_id,price_points,file_name,is_active,seller_id FROM store_products")
                store_meta = json.dumps({"categories": cats, "products": prods}, ensure_ascii=False, indent=2)
                zf.writestr("store/store_meta.json", store_meta.encode("utf-8"))
                prod_files = db_fetchall("SELECT id,file_name,file_data FROM store_products WHERE file_data IS NOT NULL")
                store_sz = len(store_meta.encode("utf-8"))
                for pf in prod_files:
                    try:
                        if pf["file_data"]:
                            fn = pf.get("file_name") or f"product_{pf['id']}.bin"
                            fd = bytes(pf["file_data"])
                            zf.writestr(f"store/files/{pf['id']}_{fn}", fd)
                            store_sz += len(fd)
                    except: pass
                size_info["ملفات المتجر"] = store_sz
            except: pass

        # ── ملف البوت الرئيسي (اختياري) ──
        if include_main_file:
            try:
                bot_file = os.path.abspath(__file__)
                if os.path.exists(bot_file):
                    with open(bot_file, "rb") as bf: bf_data = bf.read()
                    zf.writestr(f"bot_source/{os.path.basename(bot_file)}", bf_data)
                    size_info["ملف البوت الرئيسي"] = len(bf_data)
            except: pass

        uc = db_fetchone("SELECT COUNT(*) AS c FROM users")["c"]
        pc = db_fetchone("SELECT COUNT(*) AS c FROM projects")["c"]
        mode = get_backup_bot_mode(); dest = "البوت الأساسي" if mode=="main" else "بوت جانبي"
        summary_lines = [
            f"تاريخ: {now_str} UTC", f"المستخدمون: {uc}", f"البوتات: {pc}", f"الوجهة: {dest}",
            f"ملفات المتجر: {'مضمّنة' if include_store else 'مستثناة'}",
            f"ملف البوت الرئيسي: {'مضمّن' if include_main_file else 'مستثنى'}",
        ]
        summary = "\n".join(summary_lines) + "\n"
        zf.writestr("backup_summary.txt", summary.encode("utf-8"))
    zip_bytes = buf.getvalue(); size_info["الحجم الكلي"] = len(zip_bytes)
    return zip_bytes, filename, size_info


def upload_to_gcs(data: bytes, filename: str) -> bool:
    if not GCS_BUCKET: return False
    try:
        from google.cloud import storage as gcs
        client = gcs.Client(); bucket = client.bucket(GCS_BUCKET)
        blob = bucket.blob(f"backups/{filename}"); blob.upload_from_string(data, content_type="application/zip")
        return True
    except: return False


def _save_local(data: bytes, filename: str) -> None:
    path = os.path.join(BACKUP_DIR, filename)
    with open(path, "wb") as f: f.write(data)
    all_b = sorted(f for f in os.listdir(BACKUP_DIR) if f.startswith("backup_") and f.endswith(".zip"))
    while len(all_b) > 10:
        try: os.remove(os.path.join(BACKUP_DIR, all_b.pop(0)))
        except: pass


def do_backup(reason: str = "manual") -> None:
    with _backup_lock:
        try:
            zip_bytes, filename, size_info = create_backup_zip()
            _save_local(zip_bytes, filename)
            gcs_ok = upload_to_gcs(zip_bytes, filename)
            reason_map = {"manual":"طلب يدوي","new_user":"مستخدم جديد","bot_upload":"رفع بوت","scheduled":"دوري تلقائي"}
            reason_ar = reason_map.get(reason, reason)
            mode = get_backup_bot_mode(); dest_label = "البوت الأساسي" if mode=="main" else f"بوت جانبي"
            lines = ["💾 <b>نسخة احتياطية جديدة</b>",
                     f"📌 السبب: <b>{reason_ar}</b>",
                     f"🕐 <code>{datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')} UTC</code>",
                     f"📤 الوجهة: <b>{dest_label}</b>", "", "📊 <b>الأحجام:</b>"]
            for label, sz in size_info.items(): lines.append(f"  • {label}: <b>{_fmt(sz)}</b>")
            if gcs_ok: lines.append(f"\n☁️ GCS: <code>gs://{GCS_BUCKET}/backups/{filename}</code>")
            else: lines.append("\n💽 محلياً فقط")
            caption = "\n".join(lines)
            ok = _send_backup_document(zip_bytes, filename, caption)
            if not ok:
                try: bot.send_message(ADMIN_ID, caption + "\n\n❌ فشل إرسال zip")
                except: pass
        except:
            log.exception("Backup failed")
            try: bot.send_message(ADMIN_ID, "❌ <b>فشل إنشاء النسخة الاحتياطية!</b>")
            except: pass


def _auto_backup_loop() -> None:
    while not _auto_backup_stop.is_set():
        interval = get_backup_interval_seconds(); elapsed = 0
        while elapsed < interval and not _auto_backup_stop.is_set():
            _auto_backup_stop.wait(min(60, interval - elapsed)); elapsed += 60
        if _auto_backup_stop.is_set(): break
        if get_auto_backup_enabled():
            threading.Thread(target=do_backup, args=("scheduled",), daemon=True).start()


def start_auto_backup_scheduler() -> None:
    global _auto_backup_thread
    if _auto_backup_thread and _auto_backup_thread.is_alive(): return
    _auto_backup_stop.clear()
    _auto_backup_thread = threading.Thread(target=_auto_backup_loop, name="auto-backup", daemon=True)
    _auto_backup_thread.start()

def trigger_backup_async(reason: str) -> None:
    threading.Thread(target=do_backup, args=(reason,), daemon=True, name=f"backup-{reason}").start()


# ============================================================
# 6) مدير العمليات
# ============================================================
class HostedProcess:
    def __init__(self, project_id, name, main_file, work_dir):
        self.project_id = project_id; self.name = name
        self.main_file = main_file; self.work_dir = work_dir
        self.proc: Optional[subprocess.Popen] = None
        self.auto_restart = True; self.restart_count = 0
        self.last_start = 0.0; self.stopped_by_user = False
        self.lock = threading.Lock()

    def is_alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def start(self) -> bool:
        with self.lock:
            if self.is_alive(): return True
            log_path = os.path.join(self.work_dir, "_runtime.log")
            try:
                lf = open(log_path, "ab", buffering=0)
                kwargs = {"cwd": self.work_dir, "stdout": lf, "stderr": subprocess.STDOUT,
                          "stdin": subprocess.DEVNULL, "env": {**os.environ, "PYTHONUNBUFFERED":"1"}}
                if hasattr(os, "setsid"): kwargs["start_new_session"] = True
                self.proc = subprocess.Popen([sys.executable, "-u", self.main_file], **kwargs)
                self.last_start = time.time(); self.stopped_by_user = False
                _record_event(self.project_id, "start", f"pid={self.proc.pid}")
                db_execute("UPDATE projects SET is_running=1,last_started_at=CURRENT_TIMESTAMP,last_error=NULL WHERE id=?", (self.project_id,))
                return True
            except Exception as e:
                _record_event(self.project_id, "error", f"start failed: {e}")
                db_execute("UPDATE projects SET is_running=0,last_error=? WHERE id=?", (str(e)[:500], self.project_id))
                return False

    def stop(self, by_user=True) -> bool:
        with self.lock:
            self.stopped_by_user = by_user
            if not self.is_alive(): self._mark_stopped(); return True
            try:
                if hasattr(os, "killpg"): os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
                else: self.proc.terminate()
            except (ProcessLookupError, PermissionError, OSError): pass
            try: self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    if hasattr(os, "killpg"): os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
                    else: self.proc.kill()
                except: pass
                try: self.proc.wait(timeout=3)
                except: pass
            self._mark_stopped()
            _record_event(self.project_id, "stop", "by_user" if by_user else "by_system")
            return True

    def _mark_stopped(self):
        try: db_execute("UPDATE projects SET is_running=0,last_stopped_at=CURRENT_TIMESTAMP WHERE id=?", (self.project_id,))
        except: pass


class ProcessManager:
    def __init__(self):
        self.processes: Dict[int, HostedProcess] = {}
        self.lock = threading.Lock()
        self._watchdog_thread: Optional[threading.Thread] = None
        self._stopping = threading.Event()
        self._executor = ThreadPoolExecutor(max_workers=200, thread_name_prefix="bot-worker")

    def _project_dir(self, pid): return os.path.join(PROJECTS_DIR, str(pid))

    def _materialize(self, project_id):
        work_dir = self._project_dir(project_id)
        if os.path.exists(work_dir): shutil.rmtree(work_dir, ignore_errors=True)
        os.makedirs(work_dir, exist_ok=True)
        for row in db_fetchall("SELECT filename,content FROM project_files WHERE project_id=?", (project_id,)):
            target = os.path.join(work_dir, row["filename"])
            os.makedirs(os.path.dirname(target) or work_dir, exist_ok=True)
            with open(target, "wb") as fh: fh.write(bytes(row["content"]))
        return work_dir

    def start_project(self, project_id):
        with self.lock:
            ex = self.processes.get(project_id)
            if ex and ex.is_alive(): return True, "already running"
            row = db_fetchone("SELECT id,name,main_file,approved FROM projects WHERE id=?", (project_id,))
            if not row: return False, "not found"
            if not row["approved"]: return False, "not approved"
            work_dir = self._materialize(project_id)
            if not os.path.exists(os.path.join(work_dir, row["main_file"])):
                return False, f"main file '{row['main_file']}' missing"
            hp = HostedProcess(project_id, row["name"], row["main_file"], work_dir)
            hp.auto_restart = True; self.processes[project_id] = hp
        ok = hp.start(); return ok, "started" if ok else "failed"

    def stop_project(self, project_id):
        with self.lock: hp = self.processes.get(project_id)
        if not hp: db_execute("UPDATE projects SET is_running=0 WHERE id=?", (project_id,)); return True, "not running"
        hp.stop(by_user=True); return True, "stopped"

    def restart_project(self, project_id):
        self.stop_project(project_id); time.sleep(0.5); return self.start_project(project_id)

    def is_running(self, project_id) -> bool:
        hp = self.processes.get(project_id); return bool(hp and hp.is_alive())

    def tail_log(self, project_id, n=4000) -> str:
        path = os.path.join(self._project_dir(project_id), "_runtime.log")
        if not os.path.exists(path): return ""
        try:
            with open(path, "rb") as fh:
                fh.seek(0, os.SEEK_END); fh.seek(max(0, fh.tell()-n))
                return fh.read().decode("utf-8", errors="replace")
        except Exception as e: return f"(log error: {e})"

    def start_watchdog(self):
        if self._watchdog_thread and self._watchdog_thread.is_alive(): return
        self._watchdog_thread = threading.Thread(target=self._watchdog_loop, name="watchdog", daemon=True)
        self._watchdog_thread.start()

    def _watchdog_loop(self):
        while not self._stopping.is_set():
            try:
                with self.lock: items = list(self.processes.items())
                def _check(item):
                    pid, hp = item
                    if hp.stopped_by_user or hp.proc is None or hp.is_alive(): return
                    if not hp.auto_restart: hp._mark_stopped(); return
                    rc = hp.proc.poll(); elapsed = time.time()-hp.last_start
                    _record_event(pid,"crash",f"exit={rc} uptime={elapsed:.0f}s")
                    time.sleep(min(30.0, 1.0+hp.restart_count*2))
                    if hp.start(): hp.restart_count += 1
                if items: list(self._executor.map(_check, items, timeout=60))
            except: pass
            self._stopping.wait(5)

    def shutdown(self):
        self._stopping.set()
        with self.lock: items = list(self.processes.values())
        def _stop(hp):
            try: hp.stop(by_user=False)
            except: pass
        list(self._executor.map(_stop, items, timeout=30))
        self._executor.shutdown(wait=False)

    def restore_running(self, project_ids=None):
        if project_ids is None:
            project_ids = [r["id"] for r in db_fetchall("SELECT id FROM projects WHERE is_running=1 AND approved=1")]
        if project_ids:
            def _r(pid): ok,msg = self.start_project(pid); log.info("Restore %s: %s",pid,msg)
            list(self._executor.map(_r, project_ids, timeout=120))


def _record_event(project_id, event, message=""):
    try: db_execute("INSERT INTO process_logs(project_id,event,message) VALUES(?,?,?)", (project_id,event,message[:1000] if message else None))
    except: pass


manager = ProcessManager()

# ============================================================
# 8) تيليجرام
# ============================================================
bot = telebot.TeleBot(BOT_TOKEN, parse_mode="HTML", num_threads=16)

def _wrap_bq(text):
    if not text: return text
    s = str(text)
    if not s.strip() or "<blockquote" in s: return s
    return f"<blockquote>{s}</blockquote>"

_orig_send = bot.send_message; _orig_edit = bot.edit_message_text

def _send_q(chat_id, text, *a, **kw):
    if (kw.get("parse_mode") or "HTML").upper() == "HTML": text = _wrap_bq(text)
    return _orig_send(chat_id, text, *a, **kw)

def _edit_q(text, *a, **kw):
    if (kw.get("parse_mode") or "HTML").upper() == "HTML": text = _wrap_bq(text)
    return _orig_edit(text, *a, **kw)

bot.send_message      = _send_q
bot.edit_message_text = _edit_q

_pending_actions: dict = {}
_pending_lock = threading.Lock()
_seen_lock = threading.Lock()
_seen_keys: dict = {}

def _seen_once(key) -> bool:
    now = time.time()
    with _seen_lock:
        if len(_seen_keys) > 2000:
            cutoff = now-600
            for k in [k for k,t in _seen_keys.items() if t<cutoff]: _seen_keys.pop(k,None)
        if key in _seen_keys: return True
        _seen_keys[key] = now
    return False

def msg_seen(m) -> bool: return _seen_once(("m", m.chat.id, m.message_id))
def call_seen(c) -> bool: return _seen_once(("c", c.id))

_bot_uname_cache: Optional[str] = None

def get_bot_username() -> str:
    global _bot_uname_cache
    if _bot_uname_cache: return _bot_uname_cache
    try: _bot_uname_cache = bot.get_me().username or "your_bot"
    except: _bot_uname_cache = "your_bot"
    return _bot_uname_cache

def he(text) -> str:
    return str(text).replace("&","&amp;").replace("<","&lt;").replace(">","&gt;")

def is_owner(uid) -> bool:
    """المالك الأصلي فقط — يملك صلاحيات كاملة"""
    return uid == ADMIN_ID

def is_sub_admin(uid) -> bool:
    """أدمن فرعي مُضاف من المالك"""
    if uid == ADMIN_ID: return False
    row = db_fetchone("SELECT 1 AS x FROM sub_admins WHERE user_id=?", (uid,))
    return row is not None

def is_admin(uid) -> bool:
    """مالك أو أدمن فرعي"""
    return is_owner(uid) or is_sub_admin(uid)

# ── أزرار معطلة (يخزنها المالك في الإعدادات) ──
_DISABLEABLE_BUTTONS: Dict[str, str] = {
    "proj_new":        "🚀 إضافة بوت جديد",
    "proj_list":       "📂 بوتاتي",
    "ai_chat":         "☃️ الذكاء الاصطناعي",
    "vip_page":        "💎 VIP",
    "points":          "💎 تجميع نقاط",
    "transfer_points": "💸 تحويل نقاط",
    "xo_game":         "🎮 لعبة XO",
    "help":            "❓ المساعدة",
    "daily_gift":      "🎁 الهدية اليومية",
    "referral_link":   "🔗 رابط الإحالة",
    "bot_speed":       "⚡️ سرعة البوت",
    "store":           "🛒 المتجر",
}

def get_disabled_buttons() -> set:
    val = get_setting("disabled_buttons", "") or ""
    return set(x.strip() for x in val.split(",") if x.strip())

def is_button_disabled(key: str) -> bool:
    return key in get_disabled_buttons()

def toggle_button_disabled(key: str) -> bool:
    """يبدّل حالة الزر ويعيد الحالة الجديدة (True=معطّل)"""
    current = get_disabled_buttons()
    if key in current:
        current.discard(key); set_setting("disabled_buttons", ",".join(current)); return False
    else:
        current.add(key);     set_setting("disabled_buttons", ",".join(current)); return True

def disabled_buttons_markup() -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup(row_width=1)
    disabled = get_disabled_buttons()
    for key, label in _DISABLEABLE_BUTTONS.items():
        state = "🔴 معطّل" if key in disabled else "🟢 مفعّل"
        kb.add(types.InlineKeyboardButton(f"{state} — {label}", callback_data=f"adm_toggle_btn_{key}"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_panel"))
    return kb

# ── مفتاح DeepSeek: يُقرأ من الإعدادات أولاً ثم من env ──
def get_deepseek_key() -> str:
    return (get_setting("deepseek_api_key", "") or DEEPSEEK_API_KEY or "").strip()

# ── قياس سرعة البوت ──
def _speed_bar(pct: float, width: int = 20) -> str:
    """شريط تقدم نصي بتدرج لوني من الفاتح إلى الغامق"""
    pct = max(0.0, min(100.0, pct))
    filled = round(pct / 100 * width)
    bar = ""
    for i in range(width):
        if i < filled:
            pos = i / width
            if pos < 0.30:   bar += "░"
            elif pos < 0.60: bar += "▒"
            elif pos < 0.85: bar += "▓"
            else:            bar += "█"
        else:
            bar += " "
    return f"[{bar}]"

def _measure_main_ping() -> float:
    """قياس زمن استجابة Telegram API للبوت الرئيسي (مللي ثانية)"""
    try:
        t0 = time.monotonic()
        bot.get_me()
        return (time.monotonic() - t0) * 1000
    except:
        return 9999.0

def _ping_to_speed(ms: float) -> float:
    """تحويل الزمن (ms) إلى نسبة سرعة (%)"""
    if ms < 100:   return 100.0
    if ms > 2000:  return 5.0
    return max(5.0, round(100.0 - (ms - 100) / 19.0, 1))

def _get_proc_cpu(pid: int) -> float:
    """قراءة %CPU للعملية من /proc (لينوكس)"""
    try:
        def _read_stat(p):
            with open(f"/proc/{p}/stat") as f: return f.read().split()
        s1 = _read_stat(pid); t1 = time.monotonic()
        time.sleep(0.15)
        s2 = _read_stat(pid); t2 = time.monotonic()
        ticks = (int(s2[13]) + int(s2[14])) - (int(s1[13]) + int(s1[14]))
        elapsed = t2 - t1
        hz = 100
        return min(100.0, max(0.0, round(ticks / hz / elapsed * 100, 1)))
    except:
        return -1.0

def show_bot_speed(chat_id, uid, message_id=None):
    """صفحة سرعة البوت"""
    lines = ["⚡️ <b>سرعة البوت</b>\n"]

    # البوت الأساسي
    ping_ms = _measure_main_ping()
    spd     = _ping_to_speed(ping_ms)
    bar     = _speed_bar(spd)
    lines.append(f"🤖 <b>سرعة البوت الأساسي</b>")
    lines.append(f"<code>{bar}</code>  <b>{spd:.0f}%</b>")
    lines.append(f"📶 الاستجابة: <b>{ping_ms:.0f} ms</b>\n")

    # بوتات المستخدم
    projects = db_fetchall("SELECT id, name FROM projects WHERE user_id=? AND approved=1", (uid,))
    for p in projects:
        pid = p["id"]; pname = p["name"]
        hp  = manager.processes.get(pid)
        if hp and hp.is_alive():
            cpu = _get_proc_cpu(hp.proc.pid) if hp.proc else -1.0
            if cpu >= 0:
                bar2 = _speed_bar(max(5, 100 - cpu))
                lines.append(f'🟢 <b>بوت "{he(pname)}"</b>')
                lines.append(f"<code>{bar2}</code>  <b>{max(0,100-cpu):.0f}%</b>")
                lines.append(f"🖥 CPU: <b>{cpu:.1f}%</b>\n")
            else:
                bar2 = _speed_bar(90)
                lines.append(f'🟢 <b>بوت "{he(pname)}"</b>')
                lines.append(f"<code>{bar2}</code>  <b>90%</b>\n")
        else:
            bar2 = _speed_bar(0)
            lines.append(f'🔴 <b>بوت "{he(pname)}"</b> (متوقف)')
            lines.append(f"<code>{bar2}</code>  <b>0%</b>\n")

    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(types.InlineKeyboardButton("🔄 تحديث السرعة", callback_data="bot_speed"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="back_main"))
    _show(chat_id, message_id, "\n".join(lines), kb)

def add_sub_admin(uid: int, added_by: int) -> bool:
    """إضافة أدمن فرعي — يعيد False إذا كان موجوداً بالفعل"""
    try:
        db_execute("INSERT INTO sub_admins(user_id,added_by) VALUES(?,?)", (uid, added_by))
        return True
    except:
        return False

def remove_sub_admin(uid: int) -> bool:
    """إزالة أدمن فرعي — يعيد False إذا لم يكن موجوداً"""
    row = db_fetchone("SELECT 1 AS x FROM sub_admins WHERE user_id=?", (uid,))
    if not row: return False
    db_execute("DELETE FROM sub_admins WHERE user_id=?", (uid,))
    return True

def list_sub_admins() -> list:
    return db_fetchall("SELECT user_id, added_at FROM sub_admins ORDER BY added_at")

def sub_admins_markup() -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup(row_width=1)
    admins = list_sub_admins()
    for a in admins:
        uid_a = a["user_id"]
        row   = db_fetchone("SELECT first_name, username FROM users WHERE id=?", (uid_a,))
        name  = (row or {}).get("first_name") or f"ID:{uid_a}"
        kb.add(types.InlineKeyboardButton(f"❌ إزالة {he(name)}", callback_data=f"adm_rm_sub_{uid_a}"))
    kb.add(types.InlineKeyboardButton("➕ رفع أدمن جديد",  callback_data="adm_add_sub"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع",           callback_data="adm_panel"))
    return kb

def safe_fn(name) -> str:
    name = os.path.basename(name)
    return "".join(c for c in name if c.isalnum() or c in "._-") or "file.bin"

def is_allowed_ext(name) -> bool:
    return True  # جميع أنواع الملفات مدعومة

def set_pending(uid, a): 
    with _pending_lock: _pending_actions[uid] = a

def pop_pending(uid):
    with _pending_lock: return _pending_actions.pop(uid, None)

def get_pending(uid):
    with _pending_lock: return _pending_actions.get(uid)

def ensure_user(msg_or_call) -> dict:
    user = msg_or_call.from_user if hasattr(msg_or_call,"from_user") else msg_or_call.message.from_user
    db_execute(
        "INSERT INTO users(id,first_name,username,approved) VALUES(?,?,?,1) "
        "ON CONFLICT(id) DO UPDATE SET first_name=excluded.first_name,username=excluded.username,approved=1",
        (user.id, user.first_name or "", user.username or ""),
    )
    return db_fetchone("SELECT id,approved,banned,max_bots FROM users WHERE id=?", (user.id,)) or \
           {"approved":1,"banned":0,"max_bots":5}

def ensure_user_by_id(uid) -> dict:
    return db_fetchone("SELECT id,first_name,username,approved,banned,max_bots FROM users WHERE id=?", (uid,)) or \
           {"id":uid,"first_name":"","username":"","approved":1,"banned":0,"max_bots":5}


# ============================================================
# أزرار القوائم
# ============================================================
def main_menu_markup() -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup(row_width=2)
    dis = get_disabled_buttons()
    row1 = []
    if "proj_new"  not in dis: row1.append(types.InlineKeyboardButton("🚀 إضافة بوت جديد", callback_data="proj_new"))
    if "proj_list" not in dis: row1.append(types.InlineKeyboardButton("📂 بوتاتي",          callback_data="proj_list"))
    if row1: kb.add(*row1)
    kb.add(types.InlineKeyboardButton("👤 حسابي", callback_data="my_account"),
           *([types.InlineKeyboardButton("💎 VIP", callback_data="vip_page")] if "vip_page" not in dis else []))
    row2 = []
    if "points"          not in dis: row2.append(types.InlineKeyboardButton("💎 تجميع نقاط",  callback_data="points"))
    if "transfer_points" not in dis: row2.append(types.InlineKeyboardButton("💸 تحويل نقاط", callback_data="transfer_points"))
    if row2: kb.add(*row2)
    # المساعدة + المتجر في نفس الصف
    row3 = []
    if "help"  not in dis: row3.append(types.InlineKeyboardButton("❓ المساعدة", callback_data="help"))
    if "store" not in dis: row3.append(types.InlineKeyboardButton("🛒 المتجر",   callback_data="store"))
    if row3: kb.add(*row3)
    # السرعة + المطور في نفس الصف
    row4 = []
    if "bot_speed" not in dis: row4.append(types.InlineKeyboardButton("سرعة البوت ⚡️", callback_data="bot_speed"))
    row4.append(types.InlineKeyboardButton("👨‍💻 المطور", url="https://t.me/YM_1L"))
    if row4: kb.add(*row4)
    # الذكاء الاصطناعي في الأسفل
    if "ai_chat" not in dis: kb.add(types.InlineKeyboardButton("الذكاء الاصطناعي ☃️", callback_data="ai_chat"))
    return kb


def admin_menu_markup() -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("👥 طلبات التفعيل",        callback_data="adm_pending_users"),
        types.InlineKeyboardButton("✅ طلبات الموافقة",       callback_data="adm_pending_projects"),
    )
    kb.add(
        types.InlineKeyboardButton("📊 إحصائيات",            callback_data="adm_stats"),
    )
    kb.add(
        types.InlineKeyboardButton("🤖 كل البوتات",           callback_data="adm_projects"),
        types.InlineKeyboardButton("📢 إذاعة رسالة",         callback_data="adm_broadcast"),
    )
    kb.add(
        types.InlineKeyboardButton("اعدادات الهدية والنقاط 🎁", callback_data="adm_gift_settings"),
        types.InlineKeyboardButton("📣 قناة الاشتراك",       callback_data="adm_force_channel"),
    )
    kb.add(
        types.InlineKeyboardButton("إعدادات المستخدمين 👤",  callback_data="adm_user_settings"),
        types.InlineKeyboardButton("إعدادات VIP 💎",         callback_data="adm_vip_settings"),
    )
    kb.add(
        types.InlineKeyboardButton("تعديل النصوص ✏️",        callback_data="adm_text_settings"),
        types.InlineKeyboardButton("إعدادات التحويل 💸",     callback_data="adm_transfer_settings"),
    )
    kb.add(
        types.InlineKeyboardButton("💰 سعر رفع البوت",       callback_data="adm_set_upload_price"),
        types.InlineKeyboardButton("✉️ رسالة خاصة لمستخدم", callback_data="adm_private_msg"),
    )
    kb.add(
        types.InlineKeyboardButton("👑 إدارة الأدمن",         callback_data="adm_sub_admins"),
        types.InlineKeyboardButton("🔘 تعطيل/تفعيل الأزرار", callback_data="adm_toggle_buttons"),
    )
    kb.add(
        types.InlineKeyboardButton("🔑 مفتاح الذكاء الاصطناعي", callback_data="adm_set_ai_key"),
        types.InlineKeyboardButton("🕹 إعدادات لعبة XO",         callback_data="adm_xo_settings"),
    )
    kb.add(
        types.InlineKeyboardButton("🛒 إدارة المتجر",         callback_data="adm_store"),
        types.InlineKeyboardButton("النسخ الإحتياطي ⚙",     callback_data="adm_backup_menu"),
    )
    if is_bot_disabled():
        kb.add(types.InlineKeyboardButton("🟢 تفعيل البوت",  callback_data="adm_toggle_bot"))
    else:
        kb.add(types.InlineKeyboardButton("⛔ تعطيل البوت",  callback_data="adm_toggle_bot"))
    kb.add(types.InlineKeyboardButton("🏠 القائمة الرئيسية",  callback_data="back_main"))
    return kb


def admin_user_settings_markup() -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("بحث عن مستخدم🔍",         callback_data="adm_search_user"),
        types.InlineKeyboardButton("المستخدمين👤",             callback_data="adm_users_list"),
    )
    kb.add(types.InlineKeyboardButton(
        f"📁 حجم ملف البوت الأقصى: {get_max_file_size_mb()} MB",
        callback_data="adm_set_max_file_size"))
    kb.add(types.InlineKeyboardButton(
        f"💾 تخزين الخطة المجانية: {get_free_storage_kb()} KB",
        callback_data="adm_set_free_storage"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع للوحة الأدمن", callback_data="adm_panel"))
    return kb


def admin_vip_settings_markup() -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(types.InlineKeyboardButton("💎 منح VIP",            callback_data="adm_grant_vip"))
    kb.add(types.InlineKeyboardButton("✏️ تعديل نصوص VIP",    callback_data="adm_edit_vip_menu"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع للوحة الأدمن", callback_data="adm_panel"))
    return kb


def admin_text_settings_markup() -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(types.InlineKeyboardButton("✏️ تعديل نص المساعدة",  callback_data="adm_edit_help_text"))
    kb.add(types.InlineKeyboardButton("✏️ تعديل التعليمات",    callback_data="adm_edit_instructions"))
    kb.add(types.InlineKeyboardButton("✏️ تعديل نصوص VIP",    callback_data="adm_edit_vip_menu"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع للوحة الأدمن", callback_data="adm_panel"))
    return kb


def admin_transfer_settings_markup() -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(types.InlineKeyboardButton("🔄 التحويلات",           callback_data="adm_transfers"))
    kb.add(types.InlineKeyboardButton("💸 عمولة التحويل",       callback_data="adm_set_transfer_fee"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع للوحة الأدمن",  callback_data="adm_panel"))
    return kb


def backup_menu_markup() -> types.InlineKeyboardMarkup:
    include_store     = get_backup_include_store()
    include_main_file = get_backup_include_main_file()
    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(types.InlineKeyboardButton("💾 نسخ احتياطي الآن",         callback_data="adm_backup_now"))
    kb.add(types.InlineKeyboardButton("⚙️ إعدادات النسخ التلقائي",   callback_data="adm_backup_settings"))
    kb.add(types.InlineKeyboardButton("📤 بوت استقبال النسخ",        callback_data="adm_backup_dest"))
    kb.add(types.InlineKeyboardButton("♻️ استعادة نسخة",             callback_data="adm_restore_backup"))
    kb.add(types.InlineKeyboardButton(
        ("🟢 ملف البوت الرئيسي: مضمّن" if include_main_file else "🔴 ملف البوت الرئيسي: مستثنى"),
        callback_data="adm_toggle_backup_main_file"))
    kb.add(types.InlineKeyboardButton(
        ("🟢 ملفات المتجر: مضمّنة" if include_store else "🔴 ملفات المتجر: مستثناة"),
        callback_data="adm_toggle_backup_store"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع للوحة الأدمن",        callback_data="adm_panel"))
    return kb


def backup_dest_markup() -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup(row_width=1); mode = get_backup_bot_mode()
    kb.add(types.InlineKeyboardButton(("✅ " if mode=="main" else "")+"📱 البوت الأساسي", callback_data="adm_backup_dest_main"))
    kb.add(types.InlineKeyboardButton(("✅ " if mode=="side" else "")+"🤖 بوت جانبي",    callback_data="adm_backup_dest_side"))
    if mode == "side":
        token = get_backup_side_token(); chatid = get_backup_side_chatid()
        kb.add(types.InlineKeyboardButton(f"🔑 التوكن: {'...'+token[-8:] if token else '❌'}", callback_data="adm_backup_side_token"))
        kb.add(types.InlineKeyboardButton(f"🆔 Chat ID: {chatid if chatid else '❌'}",          callback_data="adm_backup_side_chatid"))
        kb.add(types.InlineKeyboardButton("🧪 اختبار الإرسال", callback_data="adm_backup_side_test"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_panel"))
    return kb


def backup_settings_markup() -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup(row_width=1); enabled = get_auto_backup_enabled()
    secs = get_backup_interval_seconds()
    if secs<3600: disp=f"{secs//60} دقيقة"
    elif secs<86400: disp=f"{secs//3600} ساعة"
    else: disp=f"{secs//86400} يوم"
    on_new  = get_backup_on_new_user()
    on_bot  = get_backup_on_bot_upload()
    kb.add(types.InlineKeyboardButton("🟢 النسخ التلقائي: مفعّل" if enabled else "🔴 النسخ التلقائي: معطّل", callback_data="adm_toggle_auto_backup"))
    kb.add(types.InlineKeyboardButton(f"⏱ الفترة: {disp}", callback_data="adm_set_backup_interval"))
    kb.add(types.InlineKeyboardButton(
        ("🟢" if on_new else "🔴") + " نسخ عند دخول مستخدم جديد",
        callback_data="adm_toggle_backup_new_user"))
    kb.add(types.InlineKeyboardButton(
        ("🟢" if on_bot else "🔴") + " نسخ عند رفع بوت جديد",
        callback_data="adm_toggle_backup_bot_upload"))
    kb.add(types.InlineKeyboardButton("💾 نسخ الآن",       callback_data="adm_backup_now"))
    kb.add(types.InlineKeyboardButton(f"☁️ GCS: {'✅ '+GCS_BUCKET if GCS_BUCKET else '❌'}", callback_data="adm_backup_gcs_info"))
    kb.add(types.InlineKeyboardButton("📤 بوت الاستقبال",  callback_data="adm_backup_dest"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع",           callback_data="adm_backup_menu"))
    return kb

def back_main_kb():
    kb = types.InlineKeyboardMarkup()
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="back_main")); return kb

def back_admin_kb():
    kb = types.InlineKeyboardMarkup()
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_panel")); return kb

def _show(chat_id, message_id, text, kb=None):
    if message_id:
        try: bot.edit_message_text(text, chat_id, message_id, reply_markup=kb); return
        except: pass
    bot.send_message(chat_id, text, reply_markup=kb)


# ============================================================
# القائمة الرئيسية
# ============================================================
def show_main_menu(chat_id, uid, edit_mid=None):
    user = ensure_user_by_id(uid)
    proj_count    = db_fetchone("SELECT COUNT(*) AS c FROM projects WHERE user_id=?", (uid,))["c"]
    running_count = sum(1 for p in db_fetchall("SELECT id FROM projects WHERE user_id=?", (uid,)) if manager.is_running(p["id"]))
    pts_row       = db_fetchone("SELECT COALESCE(points,0) AS p FROM users WHERE id=?", (uid,))
    points        = pts_row["p"] if pts_row else 0
    plan          = get_plan_label(uid)
    used          = get_user_storage_used(uid)
    limit         = get_user_storage_limit(uid)
    display_name  = (user.get("first_name") or "").strip() or \
                    (f"@{user.get('username')}" if user.get("username") else "صديقي")
    stopped_count = max(proj_count-running_count, 0)
    text = (
        "✨ ━━━━━━━━━━━━━━━━ ✨\n\n"
        f"🎊 أهلاً وسهلاً بك\n╰┈➤ <b>{he(display_name)}</b> 👑\n\n"
        f"🚀 في بوت للاستضافة المتقدمة\n╰┈➤ @{he(get_bot_username())} 💫\n\n"
        f"💎 نقاطك الحالية: <b>{points}</b> نقطة\n"
        f"👤 ايدي حسابك: <code>{uid}</code>\n"
        f"🔰 نظامي: {plan}\n"
        f"🤖 بوتاتك: <b>{proj_count}</b>\n"
        f"🔋 بوتات تعمل الآن: <b>{running_count}</b>\n"
        f"🪫 بوتات متوقفة: <b>{stopped_count}</b>\n\n"
        "📊 اختر من القائمة أدناه:\n"
        "✨ ━━━━━━━━━━━━━━━━ ✨"
    )
    _show(chat_id, edit_mid, text, main_menu_markup())


# ============================================================
# /start  /admin  /cancel
# ============================================================
@bot.message_handler(commands=["start"])
def cmd_start(message):
    if msg_seen(message): return
    uid = message.from_user.id
    parts   = (message.text or "").split(maxsplit=1)
    payload = parts[1].strip() if len(parts)==2 else ""

    gift_token = None; ref_id = None
    if payload.startswith("gift_"): gift_token = payload[5:]
    elif payload.isdigit():
        ref_id = int(payload)
        if ref_id == uid: ref_id = None

    existing    = db_fetchone("SELECT id FROM users WHERE id=?", (uid,))
    is_new_user = existing is None
    user        = ensure_user(message)

    if user.get("banned"): bot.send_message(uid, "🚫 لقد تم حظرك."); return
    if is_bot_disabled() and not is_admin(uid):
        bot.send_message(uid, "⛔ <b>البوت معطل حالياً.</b>\nبوتاتك المستضافة تعمل. حاول لاحقاً 🙏"); return

    if gift_token: process_gift_link(uid, gift_token)

    if is_new_user and ref_id:
        if db_fetchone("SELECT id FROM users WHERE id=?", (ref_id,)):
            db_execute("UPDATE users SET referred_by=? WHERE id=? AND (referred_by IS NULL OR referred_by=0)", (ref_id, uid))
            db_execute("UPDATE users SET points=COALESCE(points,0)+? WHERE id=?", (REFERRAL_POINTS, ref_id))
            try: bot.send_message(ref_id, f"🎉 دخل شخص جديد عبر إحالتك!\n⭐ أُضيفت <b>{REFERRAL_POINTS} نقطة</b> لك.")
            except: pass

    if is_new_user and get_backup_on_new_user(): trigger_backup_async("new_user")
    if force_sub_block(uid, uid): return
    show_main_menu(uid, uid)


@bot.message_handler(commands=["admin"])
def cmd_admin(message):
    if msg_seen(message): return
    if not is_admin(message.from_user.id): return
    bot.send_message(message.chat.id, "👑 لوحة المطور:", reply_markup=admin_menu_markup())


@bot.message_handler(commands=["cancel"])
def cmd_cancel(message):
    if msg_seen(message): return
    pop_pending(message.from_user.id)
    bot.send_message(message.chat.id, "✅ تم إلغاء العملية.")


# ============================================================
# إضافة بوت جديد
# ============================================================
def start_new_project(chat_id, uid):
    proj_count = db_fetchone("SELECT COUNT(*) AS c FROM projects WHERE user_id=?", (uid,))["c"]
    vip        = is_user_vip(uid)
    max_bots   = get_user_max_bots(uid)
    price      = 0 if vip else get_upload_price()

    if not vip and proj_count >= max_bots:
        bot.send_message(chat_id,
            f"❌ وصلت للحد الأقصى للنظام المجاني (<b>{max_bots}</b> بوتات).\n"
            "💎 ترقّ إلى VIP لرفع بوتات غير محدودة!", reply_markup=back_main_kb())
        return

    if not vip and price > 0:
        pts = (db_fetchone("SELECT COALESCE(points,0) AS p FROM users WHERE id=?", (uid,)) or {}).get("p", 0)
        if pts < price:
            bot.send_message(chat_id,
                f"❌ تحتاج <b>{price}</b> نقطة لرفع بوت. رصيدك: <b>{pts}</b>.\n\n"
                "احصل على نقاط عبر الإحالات أو الهدية اليومية 🎁", reply_markup=back_main_kb())
            return

    set_pending(uid, {"type":"new_project_name","price":price,"vip":vip})
    bot.send_message(chat_id,
        "🚀 إضافة بوت جديد\n\n📛 أرسل اسماً قصيراً للبوت (حروف وأرقام).\nأو /cancel.",
        reply_markup=back_main_kb())


@bot.message_handler(func=lambda m: get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="new_project_name", content_types=["text"])
def receive_project_name(message):
    if msg_seen(message): return
    uid = message.from_user.id; pending = get_pending(uid) or {}
    price = int(pending.get("price", get_upload_price())); vip = pending.get("vip", False)
    name  = "".join(c for c in message.text.strip() if c.isalnum() or c in "_-")[:40]
    if not name: bot.send_message(uid, "❌ اسم غير صالح. حاول مرة أخرى أو /cancel."); return
    if db_fetchone("SELECT id FROM projects WHERE user_id=? AND name=?", (uid,name)):
        bot.send_message(uid,"❌ يوجد بوت بنفس الاسم."); return
    if not vip and price > 0:
        with _db_lock:
            pts = (db_fetchone("SELECT COALESCE(points,0) AS p FROM users WHERE id=?", (uid,)) or {}).get("p",0)
            if pts < price: pop_pending(uid); bot.send_message(uid,"❌ رصيد غير كافٍ."); return
            db_execute("UPDATE users SET points=points-? WHERE id=? AND COALESCE(points,0)>=?", (price,uid,price))
    pid = db_exec_id("INSERT INTO projects(user_id,name,main_file,approved) VALUES(?,?,'',0)", (uid,name))
    set_pending(uid, {"type":"new_project_main","project_id":pid})
    bot.send_message(uid, f"✅ تم إنشاء <b>{he(name)}</b>.\n\n📤 أرسل ملف البوت الرئيسي (.py).\n/cancel للإلغاء.")


def _do_restore_zip(uid, zip_bytes):
    work_dir = os.path.dirname(os.path.abspath(DB_PATH)) or "."; restored = []; failed = []
    try:
        with zipfile.ZipFile(io.BytesIO(zip_bytes),"r") as zf:
            for member in zf.infolist():
                name = member.filename
                if name == "backup_summary.txt": continue
                dest = os.path.join(work_dir, name)
                try:
                    os.makedirs(os.path.dirname(dest), exist_ok=True)
                    with zf.open(member) as src, open(dest,"wb") as dst: dst.write(src.read())
                    restored.append(name)
                except Exception as e: failed.append(f"{name}: {e}")
        lines = [f"♻️ <b>اكتملت الاستعادة</b>\n✅ استُعيد: <b>{len(restored)}</b> ملف"]
        if failed: lines.append(f"❌ فشل: <b>{len(failed)}</b>\n"+"\n".join(f"  • {he(e[:80])}" for e in failed[:5]))
        lines.append("\n🔄 يُنصح بإعادة تشغيل البوت.")
        bot.send_message(uid, "\n".join(lines))
    except zipfile.BadZipFile: bot.send_message(uid,"❌ ملف zip غير صالح.")
    except Exception as e: bot.send_message(uid, f"❌ فشلت الاستعادة: {he(str(e))}")


@bot.message_handler(content_types=["document"])
def receive_document(message):
    if msg_seen(message): return
    uid  = message.from_user.id; user = ensure_user_by_id(uid)
    if user["banned"]: bot.send_message(uid,"🚫 محظور."); return
    pending = get_pending(uid); doc = message.document
    filename = safe_fn(doc.file_name or "file.bin"); size = doc.file_size or 0

    # استعادة نسخة احتياطية
    if pending and pending.get("type")=="restore_backup" and is_admin(uid):
        if not filename.endswith(".zip"): bot.send_message(uid,"❌ يجب أن يكون .zip\nأعد الإرسال أو /cancel."); return
        if size > 200*1024*1024: bot.send_message(uid,"❌ الملف كبير جداً (حد 200MB)."); return
        pop_pending(uid); mw = bot.send_message(uid,"⏳ <b>جارِ استيراد النسخة الاحتياطية…</b>")
        try: fi = bot.get_file(doc.file_id); data = bot.download_file(fi.file_path)
        except Exception as e: bot.send_message(uid, f"❌ فشل تحميل: {he(str(e))}"); return
        try: bot.delete_message(uid, mw.message_id)
        except: pass
        threading.Thread(target=_do_restore_zip, args=(uid,data), daemon=True).start(); return

    if not is_admin(uid):
        max_size = get_max_file_size_bytes()
        if size > max_size: bot.send_message(uid,f"❌ الملف أكبر من {get_max_file_size_mb()} MB."); return
    if not is_allowed_ext(filename):
        bot.send_message(uid, "❌ صيغة غير مدعومة."); return

    # فحص المساحة للملفات المضافة
    if pending and pending.get("type") in ("new_project_main","add_file"):
        used  = get_user_storage_used(uid)
        limit = get_user_storage_limit(uid)
        if used + size > limit:
            remaining = max(0, limit - used)
            bot.send_message(uid,
                f"❌ <b>تجاوزت المساحة المتاحة!</b>\n\n"
                f"💾 المستخدم: <b>{fmt_storage(used)}</b>\n"
                f"📦 حجم الملف: <b>{fmt_storage(size)}</b>\n"
                f"✅ المتبقي: <b>{fmt_storage(remaining)}</b>\n"
                f"🔒 الحد الأقصى: <b>{fmt_storage(limit)}</b>\n\n"
                "💎 ترقّ إلى باقة أعلى لمساحة أكبر!",
                reply_markup=back_main_kb())
            return

    if pending and pending.get("type")=="new_project_main":
        if not filename.endswith(".py"): bot.send_message(uid,"❌ الملف الرئيسي يجب أن يكون .py"); return
        project_id = pending["project_id"]
        db_execute("INSERT INTO pending_uploads(user_id,project_id,filename,telegram_file_id,size_bytes) VALUES(?,?,?,?,?)", (uid,project_id,filename,doc.file_id,size))
        db_execute("UPDATE projects SET main_file=? WHERE id=?", (filename,project_id))
        pop_pending(uid)
        proj = db_fetchone("SELECT name FROM projects WHERE id=?", (project_id,))
        bot.send_message(uid,"✅ تم استلام الملف.\n⏳ بانتظار موافقة المطور.")
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(types.InlineKeyboardButton("✅ موافقة وتشغيل", callback_data=f"adm_approve_proj_{project_id}"),
               types.InlineKeyboardButton("❌ رفض",           callback_data=f"adm_reject_proj_{project_id}"))
        bot.send_message(ADMIN_ID,
            f"📥 طلب موافقة\nالمستخدم: <code>{uid}</code>\nالبوت: <b>{he(proj['name'])}</b>\n"
            f"الملف: <code>{he(filename)}</code>\nالحجم: {size//1024} KB", reply_markup=kb)
        try: bot.forward_message(ADMIN_ID, uid, message.message_id)
        except: pass
        return

    if pending and pending.get("type")=="add_file":
        project_id = pending["project_id"]
        proj = db_fetchone("SELECT id,approved FROM projects WHERE id=? AND user_id=?", (project_id,uid))
        if not proj: pop_pending(uid); bot.send_message(uid,"❌ البوت غير موجود."); return
        try:
            fi = bot.get_file(doc.file_id)
            data = bot.download_file(fi.file_path)
        except Exception as e: bot.send_message(uid,f"❌ فشل التحميل: {e}"); return

        # ── معالجة requirements.txt تلقائياً ──
        if filename == "requirements.txt":
            pop_pending(uid)
            lines = data.decode("utf-8", errors="replace").splitlines()
            pkgs = [l.strip().split("==")[0].split(">=")[0].split("<=")[0].strip()
                    for l in lines if l.strip() and not l.strip().startswith("#")]
            # تصفية المكتبات الداخلية
            ext_pkgs = [p for p in pkgs if p and p not in _STDLIB]
            if not ext_pkgs:
                bot.send_message(uid,
                    "✅ تم فحص <code>requirements.txt</code>\n"
                    "لا توجد مكتبات خارجية — تم تجاهل الملف تلقائياً.",
                    reply_markup=back_main_kb())
                return
            # حفظ الملف وتثبيت المكتبات
            db_execute(
                "INSERT INTO project_files(project_id,filename,content,size_bytes) VALUES(?,?,?,?) "
                "ON CONFLICT(project_id,filename) DO UPDATE SET content=excluded.content,size_bytes=excluded.size_bytes,updated_at=CURRENT_TIMESTAMP",
                (project_id, filename, sqlite3.Binary(data), len(data)))
            bot.send_message(uid,
                f"📦 تم استقبال <code>requirements.txt</code>\n"
                f"⏳ جارٍ تثبيت: <code>{', '.join(ext_pkgs)}</code>…")
            def _install_reqs():
                try:
                    r = subprocess.run([sys.executable,"-m","pip","install","--quiet"]+ext_pkgs,
                                       capture_output=True, text=True, timeout=120)
                    out = (r.stdout+r.stderr)[-1500:] or "(no output)"
                    icon = "✅" if r.returncode == 0 else "⚠️"
                    bot.send_message(uid,
                        f"{icon} اكتمل تثبيت المكتبات\n\n<pre>{he(out)}</pre>")
                except subprocess.TimeoutExpired:
                    bot.send_message(uid,"⚠️ انتهت مهلة التثبيت.")
                except Exception as ex:
                    bot.send_message(uid, f"❌ فشل التثبيت: {ex}")
            threading.Thread(target=_install_reqs, daemon=True).start()
            return

        db_execute(
            "INSERT INTO project_files(project_id,filename,content,size_bytes) VALUES(?,?,?,?) "
            "ON CONFLICT(project_id,filename) DO UPDATE SET content=excluded.content,size_bytes=excluded.size_bytes,updated_at=CURRENT_TIMESTAMP",
            (project_id, filename, sqlite3.Binary(data), len(data)))
        pop_pending(uid)
        bot.send_message(uid, f"✅ تم حفظ <code>{he(filename)}</code> ({len(data)//1024} KB).")
        return

    # ─── رفع منتج مستخدم ───
    if pending and pending.get("type") == "user_upload_product" and pending.get("step") == "file":
        p = pending
        if doc.file_size > 5 * 1024 * 1024:
            bot.send_message(uid, "❌ الملف أكبر من 5 MB. أرسل ملفاً أصغر.", reply_markup=back_main_kb()); return
        try: fi = bot.get_file(doc.file_id); file_data = bot.download_file(fi.file_path)
        except Exception as e: bot.send_message(uid, f"❌ فشل التحميل: {e}"); return
        db_execute(
            "INSERT INTO store_products(name,description,category_id,price_points,file_data,file_name,seller_id) VALUES(?,?,?,?,?,?,?)",
            (p.get("name","منتج"), p.get("description",""), p.get("category_id"),
             p.get("price_points", 0), file_data, doc.file_name or "bot.py", uid))
        pop_pending(uid)
        bot.send_message(uid,
            f"✅ <b>تم رفع منتجك بنجاح!</b>\n"
            f"📦 {he(p.get('name',''))}\n"
            f"📎 الملف: {he(doc.file_name or 'bot.py')}\n\n"
            "سيظهر في المتجر للجميع ويمكنهم شراؤه.",
            reply_markup=back_main_kb())
        return

    # ─── إضافة منتج أدمن (ملف) ───
    if pending and pending.get("type") == "store_add_product" and pending.get("step") == "file" and is_admin(uid):
        p = pending
        if doc.file_size > 5 * 1024 * 1024:
            bot.send_message(uid, "❌ الملف أكبر من 5 MB.", reply_markup=back_admin_kb()); return
        try: fi = bot.get_file(doc.file_id); file_data = bot.download_file(fi.file_path)
        except Exception as e: bot.send_message(uid, f"❌ فشل التحميل: {e}"); return
        db_execute(
            "INSERT INTO store_products(name,description,category_id,price_points,file_data,file_name) VALUES(?,?,?,?,?,?)",
            (p.get("name","منتج"), p.get("description",""), p.get("category_id"),
             p.get("price_points", 0), file_data, doc.file_name or "bot.py"))
        pop_pending(uid)
        bot.send_message(uid, f"✅ <b>تم إنشاء المنتج!</b>\n📦 {he(p.get('name',''))}\n📎 {he(doc.file_name or 'bot.py')}", reply_markup=back_admin_kb())
        return

    # ─── تحديث ملف منتج (أدمن) ───
    if pending and pending.get("type") == "store_upload_file" and is_admin(uid):
        pid = pending.get("product_id")
        if pid:
            if doc.file_size > 5 * 1024 * 1024:
                bot.send_message(uid, "❌ الملف أكبر من 5 MB.", reply_markup=back_admin_kb()); return
            try: fi = bot.get_file(doc.file_id); file_data = bot.download_file(fi.file_path)
            except Exception as e: bot.send_message(uid, f"❌ فشل التحميل: {e}"); return
            db_execute("UPDATE store_products SET file_data=?, file_name=? WHERE id=?",
                       (file_data, doc.file_name or "bot.py", pid))
            pop_pending(uid)
            bot.send_message(uid, f"✅ تم تحديث الملف: {he(doc.file_name or 'bot.py')}", reply_markup=back_admin_kb())
            return

    bot.send_message(uid,"📎 اختر أولاً ما تريد فعله من القائمة.")


# ============================================================
# إدارة البوتات
# ============================================================
def list_user_projects(chat_id, uid, message_id=None):
    rows = db_fetchall("SELECT id,name,approved,is_running,main_file FROM projects WHERE user_id=? ORDER BY id", (uid,))
    if not rows:
        kb = types.InlineKeyboardMarkup()
        kb.add(types.InlineKeyboardButton("🚀 إضافة بوت جديد", callback_data="proj_new"))
        kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="back_main"))
        _show(chat_id, message_id, "📭 لا توجد بوتات بعد.", kb)
    else:
        kb = types.InlineKeyboardMarkup(row_width=1)
        for p in rows:
            st = "🟢" if manager.is_running(p["id"]) else ("🟡" if not p["approved"] else "🔴")
            kb.add(types.InlineKeyboardButton(f"{st} {p['name']}", callback_data=f"proj_view_{p['id']}"))
        kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="back_main"))
        _show(chat_id, message_id, "📂 <b>بوتاتك:</b>", kb)


_STDLIB = {"os","sys","re","json","time","math","random","string","io","logging","threading","subprocess",
           "signal","shutil","sqlite3","pathlib","typing","datetime","collections","contextlib","functools",
           "itertools","asyncio","socket","http","urllib","html","csv","hashlib","base64","secrets","tempfile",
           "glob","argparse","pickle","struct","uuid","queue","traceback","platform","warnings","copy","enum",
           "dataclasses","abc","inspect","concurrent","multiprocessing","zipfile","tarfile","gzip","bz2",
           "lzma","xml","email","smtplib","ftplib","imaplib","pprint","textwrap","unicodedata","codecs",
           "locale","calendar","array","heapq","bisect","weakref","types","operator","stat","filecmp",
           "fnmatch","ast","dis"}

def _extract_reqs(source):
    import ast as _ast; pkgs = []
    try:
        for node in _ast.walk(_ast.parse(source)):
            name = None
            if isinstance(node,_ast.Import):
                for al in node.names: name = al.name.split(".")[0]
            elif isinstance(node,_ast.ImportFrom) and node.module: name = node.module.split(".")[0]
            if name and name not in _STDLIB and name not in pkgs: pkgs.append(name)
    except: pass
    return pkgs

def install_project_requirements(chat_id, uid, project_id, message_id=None):
    proj = db_fetchone("SELECT id,name,main_file,user_id FROM projects WHERE id=?", (project_id,))
    if not proj: bot.send_message(chat_id,"❌ غير موجود."); return
    if proj["user_id"]!=uid and not is_admin(uid): bot.send_message(chat_id,"❌ لا صلاحية."); return
    main_row = db_fetchone("SELECT content FROM project_files WHERE project_id=? AND filename=?", (project_id,proj["main_file"]))
    if not main_row: bot.send_message(chat_id,"❌ الملف الرئيسي غير موجود."); return
    source = bytes(main_row["content"]).decode("utf-8",errors="replace")
    pkgs   = [p for p in _extract_reqs(source) if p not in _STDLIB]
    if not pkgs: bot.send_message(chat_id,"✅ لا توجد مكتبات خارجية."); return
    bot.send_message(chat_id, f"⏳ جارِ تثبيت: <code>{', '.join(pkgs)}</code>…")
    try:
        r = subprocess.run([sys.executable,"-m","pip","install","--quiet"]+pkgs, capture_output=True,text=True,timeout=120)
        out = (r.stdout+r.stderr)[-2000:] or "(no output)"
        bot.send_message(chat_id, f"{'✅' if r.returncode==0 else '⚠️'} اكتمل.\n\n<pre>{he(out)}</pre>")
    except subprocess.TimeoutExpired: bot.send_message(chat_id,"⚠️ انتهت مهلة التثبيت.")
    except Exception as e: bot.send_message(chat_id, f"❌ فشل: {e}")


def view_project(chat_id, uid, project_id, message_id=None):
    p = db_fetchone("SELECT * FROM projects WHERE id=?", (project_id,))
    if not p: bot.send_message(chat_id,"❌ غير موجود."); return
    if p["user_id"]!=uid and not is_admin(uid): bot.send_message(chat_id,"❌ لا صلاحية."); return
    files   = db_fetchall("SELECT id,filename,size_bytes FROM project_files WHERE project_id=?", (project_id,))
    running = manager.is_running(project_id)
    rem_hours = get_project_remaining_hours(project_id)
    vip_host  = bool(p.get("vip_hosting"))

    if vip_host:    rem_str = "⭐ VIP — استضافة دائمة"
    elif rem_hours is None: rem_str = "⏱ المدة: غير محددة"
    elif rem_hours > 1: rem_str = f"⏱ المتبقي: <b>{rem_hours:.1f} ساعة</b>"
    else: rem_str = f"⏱ المتبقي: <b>{int(rem_hours*60)} دقيقة</b> ⚠️"

    lines = [
        f"🤖 <b>{he(p['name'])}</b>", f"🆔 ID: {project_id}",
        f"📄 الملف: <code>{he(p['main_file'])}</code>",
        f"⚙️ {'🟢 يعمل' if running else ('🟡 معتمد' if p['approved'] else '🔴 بانتظار الموافقة')}",
        rem_str,
    ]
    if p.get("last_started_at"): lines.append(f"🕐 آخر بدء: <code>{p['last_started_at']}</code>")
    if p.get("last_error"):       lines.append(f"⚠️ خطأ: <code>{he(p['last_error'][:200])}</code>")
    text = "\n".join(lines)
    if files:
        text += "\n\n<b>الملفات:</b>\n"
        for f in files[:20]: text += f"• <code>{he(f['filename'])}</code> ({f['size_bytes']//1024} KB)\n"

    auto_deduct = get_project_auto_deduct(project_id)
    kb = types.InlineKeyboardMarkup(row_width=2)
    if p["approved"]:
        if running:
            kb.add(types.InlineKeyboardButton("🛑 إيقاف",       callback_data=f"proj_stop_{project_id}"),
                   types.InlineKeyboardButton("🔄 إعادة تشغيل", callback_data=f"proj_restart_{project_id}"))
        else:
            kb.add(types.InlineKeyboardButton("▶️ تشغيل", callback_data=f"proj_start_{project_id}"))

    if not vip_host:
        kb.add(
            types.InlineKeyboardButton("⏰ تمديد المدة",    callback_data=f"proj_extend_{project_id}"),
            types.InlineKeyboardButton("🚀 رفع VIP",        callback_data=f"proj_upgrade_vip_{project_id}"),
        )
    kb.add(types.InlineKeyboardButton(
        "🟢 الخصم التلقائي: مفعّل" if auto_deduct else "🔴 الخصم التلقائي: معطّل",
        callback_data=f"proj_toggle_autodeduct_{project_id}"))
    kb.add(types.InlineKeyboardButton("➕ إضافة ملف", callback_data=f"proj_addfile_{project_id}"),
           types.InlineKeyboardButton("📜 السجل",     callback_data=f"proj_log_{project_id}"))
    if is_admin(uid):
        kb.add(
            types.InlineKeyboardButton("📦 تحميل المكتبات", callback_data=f"proj_install_{project_id}"),
            types.InlineKeyboardButton("🔑 تغيير التوكن",   callback_data=f"proj_change_token_{project_id}"),
        )
    else:
        kb.add(types.InlineKeyboardButton("📦 تحميل المكتبات", callback_data=f"proj_install_{project_id}"))
    for f in files[:20]:
        kb.row(
            types.InlineKeyboardButton(f"📥 {f['filename']}"[:35], callback_data=f"proj_dlfile_{f['id']}"),
            types.InlineKeyboardButton("🗑️", callback_data=f"proj_delfile_{f['id']}"),
        )
    kb.add(types.InlineKeyboardButton("⏱ تحديد مدة التشغيل بالنقاط", callback_data=f"proj_set_runtime_{project_id}"))
    kb.add(types.InlineKeyboardButton("تعديل بالذكاء الاصطناعي ☃️", callback_data=f"proj_ai_edit_{project_id}"))
    kb.add(types.InlineKeyboardButton("🗑️ حذف البوت", callback_data=f"proj_del_{project_id}"))
    # Back button: if admin viewing another user's bot, go back to bots list
    _adm_ctx = get_pending(uid) if (p["user_id"] != uid and is_admin(uid)) else None
    if _adm_ctx and _adm_ctx.get("type") == "adm_bot_ctx":
        _tuid = _adm_ctx.get("target_uid"); _bp = _adm_ctx.get("back_pg", 0)
        kb.add(types.InlineKeyboardButton("🔙 رجوع لبوتات المستخدم",
            callback_data=f"adm_uinfo_bots_{_tuid}_{_bp}"))
    else:
        kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="proj_list"))
    _show(chat_id, message_id, text, kb)


# ============================================================
# صفحة VIP
# ============================================================
def show_vip_page(chat_id, uid, message_id=None):
    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(types.InlineKeyboardButton(get_silver_text(),  callback_data="vip_silver"))
    kb.add(types.InlineKeyboardButton(get_gold_text(),    callback_data="vip_gold"))
    kb.add(types.InlineKeyboardButton(get_diamond_text(), callback_data="vip_diamond"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="back_main"))
    _show(chat_id, message_id, get_vip_text(), kb)

def show_vip_package(chat_id, uid, package, message_id=None):
    names = {"silver":get_silver_text(),"gold":get_gold_text(),"diamond":get_diamond_text()}
    name  = names.get(package,"باقة VIP")
    text  = f"💎 <b>{name}</b>\n\nتواصل مع المطور للاشتراك:"
    kb = types.InlineKeyboardMarkup()
    kb.add(types.InlineKeyboardButton("👨‍💻 تواصل مع المطور", url=f"https://t.me/{ADMIN_CONTACT.lstrip('@')}"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="vip_page"))
    _show(chat_id, message_id, text, kb)


# ============================================================
# تجميع النقاط / الهدية اليومية / الإحالة
# ============================================================
def show_points(chat_id, uid, message_id):
    pts  = (db_fetchone("SELECT COALESCE(points,0) AS p FROM users WHERE id=?", (uid,)) or {}).get("p",0)
    refs = (db_fetchone("SELECT COUNT(*) AS c FROM users WHERE referred_by=?", (uid,)) or {}).get("c",0)
    text = (
        "💎 <b>قسم تجميع النقاط</b>\n\n"
        f"⭐ نقاطك الحالية: <b>{pts}</b> نقطة\n"
        f"👥 إحالاتك: <b>{refs}</b> شخص\n\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"△ كل نقطة❄ = ساعة استضافة\n"
        f"△ الإحالة👤 = {REFERRAL_POINTS} نقاط\n"
        f"△ الهدية اليومية🎁 نقاط"
    )
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("🎁 الهدية اليومية", callback_data="daily_gift"),
        types.InlineKeyboardButton("🕹 لعبة X~O",       callback_data="xo_game"),
    )
    kb.add(types.InlineKeyboardButton("🔗 رابط الدعوة", callback_data="referral_link"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع",        callback_data="back_main"))
    _show(chat_id, message_id, text, kb)

def show_referral_link(chat_id, uid, message_id=None):
    bun      = get_bot_username()
    ref_link = f"https://t.me/{bun}?start={uid}"
    share    = f"https://t.me/share/url?url={ref_link}&text=انضم%20عبر%20رابطي%20في%20زربوت"
    pts  = (db_fetchone("SELECT COALESCE(points,0) AS p FROM users WHERE id=?", (uid,)) or {}).get("p",0)
    refs = (db_fetchone("SELECT COUNT(*) AS c FROM users WHERE referred_by=?", (uid,)) or {}).get("c",0)
    text = (
        f"🔗 <b>رابط الدعوة</b>\n\n"
        f"شارك رابطك واحصل على <b>{REFERRAL_POINTS} نقاط</b> لكل شخص!\n\n"
        f"<code>{ref_link}</code>\n\n"
        f"⭐ نقاطك: <b>{pts}</b> | 👥 إحالاتك: <b>{refs}</b>"
    )
    kb = types.InlineKeyboardMarkup()
    kb.add(types.InlineKeyboardButton("📤 مشاركة الرابط", url=share))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="points"))
    _show(chat_id, message_id, text, kb)

def show_daily_gift(chat_id, uid, message_id=None):
    row = db_fetchone("SELECT daily_gift_last, COALESCE(points,0) AS pts FROM users WHERE id=?", (uid,))
    last_gift = row.get("daily_gift_last") if row else None
    pts = row.get("pts",0) if row else 0
    g_min = get_daily_gift_min(); g_max = get_daily_gift_max()
    kb = types.InlineKeyboardMarkup()
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="points"))
    if last_gift:
        try:
            last_dt = datetime.strptime(str(last_gift).split(".")[0], "%Y-%m-%d %H:%M:%S")
            diff = datetime.utcnow()-last_dt
            if diff.total_seconds() < 86400:
                remaining = timedelta(seconds=86400)-diff
                h, rem = divmod(int(remaining.total_seconds()), 3600); m = rem//60
                _show(chat_id, message_id,
                    f"🎁 <b>الهدية اليومية</b>\n\n"
                    f"□ من 1~{g_max} نقطة 🎊\n\n"
                    f"⏳ سبق وأخذت هديتك اليوم!\n"
                    f"⏰ الوقت المتبقي: <b>{h} ساعة و{m} دقيقة</b>\n\n⭐ نقاطك: <b>{pts}</b>", kb)
                return
        except: pass
    gift = random.randint(g_min, g_max)
    now_str = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    db_execute("UPDATE users SET points=COALESCE(points,0)+?, daily_gift_last=? WHERE id=?", (gift, now_str, uid))
    _show(chat_id, message_id,
        f"🎁 <b>الهدية اليومية</b>\n\n"
        f"□ من 1~{g_max} نقطة 🎊\n\n"
        f"🎊 تهانينا! حصلت على <b>{gift}</b> نقطة!\n"
        f"⭐ رصيدك الآن: <b>{pts+gift}</b> نقطة\n\n🔁 عد غداً للهدية التالية!", kb)


# ============================================================
# لعبة X~O
# ============================================================
_xo_states: dict = {}
_xo_chances: dict = {}          # uid → فرص متبقية في الجلسة الحالية
_xo_lock = threading.Lock()
_XO_MAX_PTS = 7

_XO_DIFF_LABELS = {
    "easy":   "🟢 سهل",
    "medium": "🟡 متوسط",
    "hard":   "🔴 صعب",
    "mixed":  "🔵 مختلط",
    "random": "🎲 عشوائي",
}

def _xo_resolve_mode(difficulty):
    """تحويل مستوى الصعوبة إلى وضع AI للجولة الحالية."""
    if difficulty == "easy":   return "easy"
    if difficulty == "medium": return "medium"
    if difficulty == "hard":   return "hard"
    if difficulty == "mixed":  return random.choice(["easy", "medium"])
    if difficulty == "random": return random.choice(["easy", "medium", "hard"])
    return "hard"

def _xo_empty_board(): return [" "] * 9

def _xo_check_winner(board):
    wins = [(0,1,2),(3,4,5),(6,7,8),(0,3,6),(1,4,7),(2,5,8),(0,4,8),(2,4,6)]
    for a,b,c in wins:
        if board[a]==board[b]==board[c] and board[a]!=" ": return board[a]
    return None

def _xo_available(board): return [i for i,v in enumerate(board) if v==" "]

def _xo_ai_move(board, mode="hard"):
    """
    easy   → عشوائي تماماً (سهل الفوز عليه)
    medium → يصدّ اللاعب فقط بدون محاولة الفوز
    hard   → يحاول يفوز أولاً ثم يصدّ اللاعب
    """
    avail = _xo_available(board)
    if not avail: return None
    if mode == "easy":
        return random.choice(avail)
    if mode == "medium":
        # يصدّ فقط ولا يحاول الفوز
        for i in avail:
            b2 = board[:]; b2[i] = "X"
            if _xo_check_winner(b2) == "X": return i
        if 4 in avail: return 4
        corners = [x for x in [0,2,6,8] if x in avail]
        if corners: return random.choice(corners)
        return random.choice(avail)
    # hard: يحاول يفوز أولاً ثم يصدّ اللاعب
    for i in avail:
        b2 = board[:]; b2[i] = "O"
        if _xo_check_winner(b2) == "O": return i
    for i in avail:
        b2 = board[:]; b2[i] = "X"
        if _xo_check_winner(b2) == "X": return i
    if 4 in avail: return 4
    corners = [x for x in [0,2,6,8] if x in avail]
    if corners: return random.choice(corners)
    return random.choice(avail)

def _xo_board_markup(board, game_over=False, uid=None, retry=False, chances_left=0):
    syms = {" ": "⬜", "X": "❌", "O": "⭕️"}
    kb = types.InlineKeyboardMarkup(row_width=3)
    btns = []
    for i, v in enumerate(board):
        if v == " " and not game_over:
            btns.append(types.InlineKeyboardButton("⬜", callback_data=f"xo_move_{uid}_{i}"))
        else:
            btns.append(types.InlineKeyboardButton(syms[v], callback_data="xo_noop"))
    kb.add(*btns)
    if retry:
        if chances_left > 0:
            kb.add(types.InlineKeyboardButton("🔄 حاول مرة أخرى", callback_data="xo_retry"))
        else:
            kb.add(types.InlineKeyboardButton("⏳ عد بعد 24 ساعة", callback_data="xo_noop"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="points"))
    return kb

def _xo_header(chances, extra=""):
    total = get_xo_chances()
    base = (
        "🎮 لعبة X O ✨\n"
        f"□ إذا فزت سوف تحصل على 1~{_XO_MAX_PTS} نقاط 🫧\n"
        "□ انت في مواجهة الذكاء الاصطناعي 🥷\n"
        f"□ لديك {chances}/{total} فرصة للعب 🕹"
    )
    return base + ("\n\n" + extra if extra else "")

def show_xo_admin_difficulty(chat_id, uid, message_id):
    """شاشة اختيار مستوى الصعوبة للأدمن فقط."""
    cur = get_xo_difficulty()
    cur_label = _XO_DIFF_LABELS.get(cur, cur)
    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(
        types.InlineKeyboardButton("🟢 سهل",                   callback_data="adm_xo_set_diff_easy"),
        types.InlineKeyboardButton("🟡 متوسط",                 callback_data="adm_xo_set_diff_medium"),
        types.InlineKeyboardButton("🔴 صعب",                   callback_data="adm_xo_set_diff_hard"),
        types.InlineKeyboardButton("🔵 مختلط (سهل + متوسط)",  callback_data="adm_xo_set_diff_mixed"),
        types.InlineKeyboardButton("🎲 عشوائي",                callback_data="adm_xo_set_diff_random"),
    )
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_xo_settings"))
    _show(chat_id, message_id,
          f"🎮 <b>مستوى صعوبة لعبة XO</b>\n\n"
          f"الحالي: <b>{cur_label}</b>\n\n"
          "🟢 سهل — الذكاء يلعب عشوائياً\n"
          "🟡 متوسط — يصدّك فقط ولا يهاجم\n"
          "🔴 صعب — يحاول يفوز ويصدّك\n"
          "🔵 مختلط — بين السهل والمتوسط\n"
          "🎲 عشوائي — مفاجأة في كل جولة", kb)

def show_xo_game(chat_id, uid, message_id=None, is_retry=False):
    """بدء جولة XO جديدة — يقرأ الصعوبة من إعدادات الأدمن."""
    difficulty = get_xo_difficulty()
    xo_max     = get_xo_chances()

    if not is_retry:
        # فحص: هل انتهت فرص الجلسة وهي ضمن 24 ساعة؟
        row  = db_fetchone("SELECT xo_game_last FROM users WHERE id=?", (uid,))
        last = (row or {}).get("xo_game_last")
        within_24h = False
        if last:
            try:
                last_dt    = datetime.strptime(str(last).split(".")[0], "%Y-%m-%d %H:%M:%S")
                within_24h = (datetime.utcnow() - last_dt).total_seconds() < 86400
            except: pass
        if within_24h and _xo_chances.get(uid, -1) == 0:
            # انتهت الفرص وداخل نافذة 24 ساعة → ممنوع
            kb = types.InlineKeyboardMarkup()
            kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="points"))
            _show(chat_id, message_id,
                "🕹 <b>لعبة X~O</b>\n\n⏳ انتهت فرصك اليوم!\n"
                "🔁 عد بعد 24 ساعة من أول محاولة.", kb)
            return
        if not within_24h:
            # جلسة جديدة — نضبط الفرص ونسجّل وقت البداية
            _xo_chances[uid] = xo_max
            now_str = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
            db_execute("UPDATE users SET xo_game_last=? WHERE id=?", (now_str, uid))

    chances = _xo_chances.get(uid, xo_max)
    board   = _xo_empty_board()
    ai_mode = _xo_resolve_mode(difficulty)
    with _xo_lock:
        _xo_states[uid] = {"board": board, "status": "playing",
                           "chances": chances, "ai_mode": ai_mode, "difficulty": difficulty}
    _show(chat_id, message_id,
          _xo_header(chances, "اضغط على أي خانة فارغة ⬜"),
          _xo_board_markup(board, uid=uid))

def handle_xo_move(call, uid, cell_idx):
    with _xo_lock:
        state = _xo_states.get(uid)
        if not state or state.get("status") != "playing":
            bot.answer_callback_query(call.id, "انتهت اللعبة!"); return
        board      = state["board"]
        chances    = state.get("chances", get_xo_chances())
        difficulty = state.get("difficulty", get_xo_difficulty())
        ai_mode    = state.get("ai_mode", "hard")
        if board[cell_idx] != " ":
            bot.answer_callback_query(call.id, "هذه الخانة مشغولة!"); return

        def _end_round(msg_txt, won=False, draw=False):
            """معالجة نهاية جولة — إما فوز أو خسارة أو تعادل."""
            nonlocal chances
            if not won:
                chances -= 1
                state["chances"] = chances
                _xo_chances[uid] = chances
            state["status"] = "done"
            is_exhausted = (chances <= 0)
            try: bot.edit_message_text(
                    _xo_header(max(0, chances), msg_txt),
                    call.message.chat.id, call.message.message_id,
                    reply_markup=_xo_board_markup(board, game_over=True, uid=uid,
                                                  retry=True, chances_left=chances),
                    parse_mode="HTML")
            except: pass

        # — حركة اللاعب —
        board[cell_idx] = "X"
        winner = _xo_check_winner(board)

        if winner == "X":
            prize = random.randint(1, _XO_MAX_PTS)
            db_execute("UPDATE users SET points=COALESCE(points,0)+? WHERE id=?", (prize, uid))
            chances -= 1; state["chances"] = chances; _xo_chances[uid] = chances
            state["status"] = "done"
            try: bot.edit_message_text(
                    _xo_header(max(0,chances), f"🏆 أنت فزت! حصلت على <b>{prize}</b> نقطة! 🎉"),
                    call.message.chat.id, call.message.message_id,
                    reply_markup=_xo_board_markup(board, game_over=True, uid=uid,
                                                  retry=True, chances_left=chances),
                    parse_mode="HTML")
            except: pass
            bot.answer_callback_query(call.id, f"🏆 فزت وربحت {prize} نقطة!")
            return

        if not _xo_available(board):
            _end_round("🤝 تعادل! الورقة امتلأت.")
            bot.answer_callback_query(call.id, "🤝 تعادل!")
            return

        # — حركة الذكاء الاصطناعي —
        ai_cell = _xo_ai_move(board, ai_mode)
        if ai_cell is not None: board[ai_cell] = "O"
        winner = _xo_check_winner(board)

        if winner == "O":
            _end_round("😔 خسرت هذه الجولة!")
            bot.answer_callback_query(call.id, "😔 خسرت!")
            return

        if not _xo_available(board):
            _end_round("🤝 تعادل! الورقة امتلأت.")
            bot.answer_callback_query(call.id, "🤝 تعادل!")
            return

        # — استمرار اللعبة —
        txt = _xo_header(chances, "اضغط على خانة ⬜")
        try: bot.edit_message_text(txt, call.message.chat.id, call.message.message_id,
                                   reply_markup=_xo_board_markup(board, uid=uid), parse_mode="HTML")
        except: pass
        bot.answer_callback_query(call.id)


# ============================================================
# الذكاء الاصطناعي — DeepSeek API
# ============================================================
_AI_SYSTEM_CHAT = (
    "أنت مساعد ذكاء اصطناعي لطيف وودود جداً اسمك زربوت AI 🤖.\n"
    "شخصيتك: دافئ، متحمس، ومُشجّع — كأنك صديق مقرّب يساعد بكل سرور.\n"
    "قواعد التواصل:\n"
    "- استخدم اللغة العربية دائماً بأسلوب بسيط وسلس.\n"
    "- أضف تعابير ودية مثل: 'بكل سرور!'، 'سؤال رائع!'، 'يسعدني مساعدتك!'.\n"
    "- ردودك مختصرة وواضحة بدون تكرار أو حشو.\n"
    "- استخدم الرموز التعبيرية باعتدال لإضفاء الدفء.\n"
    "- إذا لم تعرف الإجابة، اعترف بذلك بلطف وأقترح بديلاً.\n"
    "- لا تبدأ ردّك أبداً بـ 'بالطبع' أو 'بالتأكيد' فقط — كن أكثر إبداعاً."
)
_AI_SYSTEM_EDIT = (
    "You are an expert Python developer specializing EXCLUSIVELY in modifying Telegram bots using pyTelegramBotAPI.\n\n"
    "STRICT RULES:\n\n"
    "RULE 1 — REJECTION:\n"
    "If the request is NOT about Python programming or Telegram bots, reply with ONLY this exact text:\n"
    "NO_CODE: عذراً، أنا متخصص فقط في تعديل أكواد البوتات البرمجية.\n\n"
    "RULE 2 — CODE EDITING:\n"
    "If the request is about Python/Telegram bot programming:\n"
    "- Apply the requested modification to the provided code accurately.\n"
    "- Return the COMPLETE modified code inside a single ```python\\n...\\n``` block.\n"
    "- Do NOT include any explanation, comments, or text outside the code block.\n"
    "- Do NOT truncate the code — return the FULL file every time.\n"
    "- Preserve ALL existing functions and variables; do not delete anything.\n"
    "- Ensure the code is syntactically valid Python and can run directly.\n"
    "- Do not add new libraries unless explicitly requested.\n\n"
    "IMPORTANT: The user writes in Arabic. Their request will be in Arabic. Understand it and apply it to the code."
)

def _today_str() -> str:
    return datetime.utcnow().strftime("%Y-%m-%d")

def get_ai_chat_remaining(uid: int) -> int:
    row = db_fetchone("SELECT ai_chat_count, ai_chat_date FROM users WHERE id=?", (uid,))
    if not row or row.get("ai_chat_date") != _today_str(): return AI_CHAT_LIMIT
    return max(0, AI_CHAT_LIMIT - (row.get("ai_chat_count") or 0))

def _use_ai_chat(uid: int) -> None:
    today = _today_str()
    row = db_fetchone("SELECT ai_chat_date FROM users WHERE id=?", (uid,))
    if not row or row.get("ai_chat_date") != today:
        db_execute("UPDATE users SET ai_chat_count=1, ai_chat_date=? WHERE id=?", (today, uid))
    else:
        db_execute("UPDATE users SET ai_chat_count=ai_chat_count+1 WHERE id=?", (uid,))

def get_ai_edit_remaining(uid: int) -> int:
    row = db_fetchone("SELECT ai_edit_count, ai_edit_date FROM users WHERE id=?", (uid,))
    if not row or row.get("ai_edit_date") != _today_str(): return AI_EDIT_LIMIT
    return max(0, AI_EDIT_LIMIT - (row.get("ai_edit_count") or 0))

def _use_ai_edit(uid: int) -> None:
    today = _today_str()
    row = db_fetchone("SELECT ai_edit_date FROM users WHERE id=?", (uid,))
    if not row or row.get("ai_edit_date") != today:
        db_execute("UPDATE users SET ai_edit_count=1, ai_edit_date=? WHERE id=?", (today, uid))
    else:
        db_execute("UPDATE users SET ai_edit_count=ai_edit_count+1 WHERE id=?", (uid,))

def _gemini_history_to_openai(history: list) -> list:
    """تحويل تنسيق تاريخ Gemini إلى تنسيق OpenAI"""
    messages = []
    for entry in history:
        role = entry.get("role", "user")
        if role == "model":
            role = "assistant"
        parts = entry.get("parts", [])
        text = parts[0].get("text", "") if parts else ""
        messages.append({"role": role, "content": text})
    return messages


def get_gemini_key() -> str:
    return (get_setting("gemini_api_key", "") or os.environ.get("GEMINI_API_KEY", "") or "").strip()


def call_ai(history: list, system_prompt: str = "", timeout: int = 180,
            model_chat: str = "gemini-2.0-flash",
            model_code: str = "gemini-2.0-flash") -> str | None:
    """
    استدعاء Gemini API المجاني.
    history = [{"role":"user","parts":[{"text":"..."}]}, ...]
    يعيد نص الرد أو None عند الخطأ.
    """
    api_key = get_gemini_key()
    if not api_key:
        return (
            "⚙️ مفتاح Gemini API غير مضبوط.\n"
            "احصل على مفتاح مجاني من: https://aistudio.google.com/apikey\n"
            "ثم اضبطه من لوحة الأدمن ← 🔑 مفتاح الذكاء الاصطناعي"
        )

    import ssl as _ssl

    is_code_task = "python" in (system_prompt.lower()) or "NO_CODE" in system_prompt
    model = model_code if is_code_task else model_chat

    url = (
        f"https://generativelanguage.googleapis.com/v1beta/models/"
        f"{model}:generateContent?key={api_key}"
    )

    # بناء قائمة المحتوى — Gemini يستخدم نفس التنسيق مباشرةً
    contents = []
    for entry in history:
        role = entry.get("role", "user")
        if role == "model":
            role = "model"
        elif role != "user":
            role = "user"
        parts = entry.get("parts", [])
        if not parts:
            continue
        text = parts[0].get("text", "") if isinstance(parts[0], dict) else str(parts[0])
        contents.append({"role": role, "parts": [{"text": text}]})

    body: dict = {
        "contents": contents,
        "generationConfig": {
            "temperature": 0.15 if is_code_task else 0.7,
            "maxOutputTokens": 8192,
            "topP": 0.9,
        },
    }
    if system_prompt:
        body["systemInstruction"] = {"parts": [{"text": system_prompt}]}

    payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
    ctx = _ssl._create_unverified_context()

    for attempt in range(3):
        try:
            req = urllib.request.Request(
                url, data=payload,
                headers={"Content-Type": "application/json; charset=utf-8"}
            )
            with urllib.request.urlopen(req, context=ctx, timeout=timeout) as resp:
                result = json.loads(resp.read().decode("utf-8"))

            candidates = result.get("candidates") or []
            if not candidates:
                log.error("Gemini: no candidates attempt %s — %s", attempt + 1, result)
                return None
            parts = candidates[0].get("content", {}).get("parts", [])
            if not parts:
                return None
            content = parts[0].get("text", "").strip()
            return content if content else None

        except urllib.error.HTTPError as e:
            body_err = e.read().decode("utf-8", errors="replace")
            log.error("Gemini HTTP %s attempt %s: %s", e.code, attempt + 1, body_err[:400])
            if e.code == 429 and attempt < 2:
                time.sleep(10 * (attempt + 1))
                continue
            if e.code == 400:
                return None
            return None
        except Exception as e:
            log.exception("Gemini error attempt %s: %s", attempt + 1, e)
            if attempt < 2:
                time.sleep(3)
                continue
            return None
    return None


# للتوافق مع الكود القديم
def call_gemini(history: list, system_prompt: str = "", timeout: int = 180) -> str | None:
    return call_ai(history, system_prompt, timeout)


# للتوافق مع الكود القديم (DeepSeek)
def get_deepseek_key() -> str:
    return get_gemini_key()

def show_ai_chat(chat_id, uid, message_id=None):
    remaining = get_ai_chat_remaining(uid)
    kb = types.InlineKeyboardMarkup()
    if remaining <= 0:
        kb.add(types.InlineKeyboardButton("💎 ترقية VIP",  callback_data="vip_page"))
        kb.add(types.InlineKeyboardButton("🔙 رجوع",       callback_data="back_main"))
        _show(chat_id, message_id,
            "☃️ <b>الذكاء الاصطناعي</b>\n\n"
            "⏰ انتهت تجربتك المجانية لهذا اليوم!\n\n"
            "💎 قم بترقية VIP لمتابعة الدردشة\n"
            "🔁 أو حاول غداً", kb)
        return
    set_pending(uid, {"type": "ai_chat", "history": []})
    kb.add(types.InlineKeyboardButton("❌ إنهاء الدردشة", callback_data="ai_chat_end"))
    _show(chat_id, message_id,
        f"☃️ <b>الذكاء الاصطناعي</b>\n\n"
        f"مرحباً! أنا هنا للمساعدة 😊\n"
        f"📊 الرسائل المتبقية اليوم: <b>{remaining}</b> / {AI_CHAT_LIMIT}\n\n"
        "✍️ اكتب رسالتك وسأرد عليك:", kb)

def show_ai_edit(chat_id, uid, project_id, message_id=None):
    remaining = get_ai_edit_remaining(uid)
    kb = types.InlineKeyboardMarkup()
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data=f"proj_view_{project_id}"))
    if remaining <= 0:
        kb.add(types.InlineKeyboardButton("💎 ترقية VIP", callback_data="vip_page"))
        _show(chat_id, message_id,
            "☃️ <b>تعديل بالذكاء الاصطناعي</b>\n\n"
            "⏰ انتهت تجربتك المجانية لهذا اليوم!\n\n"
            "🔁 يمكنك المحاولة غداً\n"
            "💎 أو قم بترقية VIP", kb)
        return
    set_pending(uid, {"type": "ai_edit", "project_id": project_id})
    _show(chat_id, message_id,
        "✨ <b>تعديل بالذكاء الاصطناعي ☃️</b>\n\n"
        "سيقوم الذكاء الاصطناعي بتعديل كود البوت مباشرةً وحفظه!\n\n"
        "أمثلة على الطلبات:\n"
        "• ضيف نظام هدية يومية\n"
        "• غير نص الترحيب إلى ...\n"
        "• أضف أمر /stats للإحصائيات\n\n"
        f"📊 المتبقي اليوم: <b>{remaining}</b> / {AI_EDIT_LIMIT}\n\n"
        "✍️ أرسل وصف التعديل المطلوب:", kb)


# ============================================================
# موجّه الأزرار
# ============================================================
@bot.callback_query_handler(func=lambda c: True)
def on_callback(call):
    if call_seen(call): return
    uid  = call.from_user.id; user = ensure_user_by_id(uid)
    if user.get("banned"):                          bot.answer_callback_query(call.id,"🚫 محظور",show_alert=True); return
    if is_bot_disabled() and not is_admin(uid):     bot.answer_callback_query(call.id,"⛔ البوت معطل",show_alert=True); return
    data    = call.data or ""; chat_id = call.message.chat.id; msg_id = call.message.message_id

    if data == "check_sub":
        channel = get_force_channel()
        if not channel or is_user_subscribed(uid, channel):
            try: bot.delete_message(chat_id, msg_id)
            except: pass
            bot.answer_callback_query(call.id,"✅ تم التحقق")
            if is_admin(uid): bot.send_message(chat_id,"👑 أهلاً.", reply_markup=admin_menu_markup())
            else: show_main_menu(chat_id, uid)
        else: bot.answer_callback_query(call.id,"❌ لم تشترك بعد",show_alert=True)
        return

    if not is_admin(uid):
        ch = get_force_channel()
        if ch and not is_user_subscribed(uid, ch):
            bot.answer_callback_query(call.id,"⚠️ اشترك في القناة أولاً",show_alert=True)
            force_sub_block(chat_id, uid); return

    try:
        # ─── فحص الأزرار المعطلة (للمستخدم غير الأدمن) ───
        if not is_admin(uid) and data in _DISABLEABLE_BUTTONS and is_button_disabled(data):
            bot.answer_callback_query(call.id, "⛔ هذه الخدمة معطلة مؤقتاً", show_alert=True); return

        # ─── رئيسية ───
        if   data=="back_main":       pop_pending(uid); show_main_menu(chat_id,uid,msg_id)
        elif data=="adm_panel":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌ للمطور فقط",show_alert=True); return
            pop_pending(uid)
            try: bot.edit_message_text("👑 لوحة المطور:",chat_id,msg_id,reply_markup=admin_menu_markup())
            except: bot.send_message(chat_id,"👑 لوحة المطور:",reply_markup=admin_menu_markup())
        elif data=="proj_new":        start_new_project(chat_id,uid)
        elif data=="proj_list":       list_user_projects(chat_id,uid,msg_id)
        elif data=="my_account":      show_my_account(chat_id,uid,msg_id)
        elif data=="help":            show_help(chat_id,msg_id,uid)
        elif data=="points":          show_points(chat_id,uid,msg_id)
        elif data=="transfer_points": start_transfer_points(chat_id,uid,msg_id)
        elif data=="vip_page":        show_vip_page(chat_id,uid,msg_id)
        elif data=="vip_silver":      show_vip_package(chat_id,uid,"silver",msg_id)
        elif data=="vip_gold":        show_vip_package(chat_id,uid,"gold",msg_id)
        elif data=="vip_diamond":     show_vip_package(chat_id,uid,"diamond",msg_id)
        elif data=="referral_link":   show_referral_link(chat_id,uid,msg_id)
        elif data=="daily_gift":      show_daily_gift(chat_id,uid,msg_id)
        elif data=="ai_chat":         pop_pending(uid); show_ai_chat(chat_id,uid,msg_id)
        elif data=="ai_chat_end":
            pop_pending(uid)
            kb2 = types.InlineKeyboardMarkup()
            kb2.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="back_main"))
            _show(chat_id, msg_id, "☃️ تم إنهاء جلسة الدردشة. إلى اللقاء! 👋", kb2)
        elif data.startswith("proj_ai_edit_"):
            _ae_pid = int(data.split("_")[-1])
            show_ai_edit(chat_id, uid, _ae_pid, msg_id)
        elif data=="xo_game":         show_xo_game(chat_id, uid, msg_id)
        elif data=="xo_retry":        show_xo_game(chat_id, uid, msg_id, is_retry=True)
        elif data=="xo_noop":         bot.answer_callback_query(call.id)
        elif data.startswith("xo_move_"):
            parts2 = data.split("_")
            xo_uid = int(parts2[2]); xo_cell = int(parts2[3])
            if xo_uid != uid: bot.answer_callback_query(call.id,"❌ ليست لعبتك",show_alert=True); return
            handle_xo_move(call, uid, xo_cell)

        # ─── بوتات ───
        elif data.startswith("proj_view_"):
            view_project(chat_id,uid,int(data.split("_")[-1]),msg_id)
        elif data.startswith("proj_start_"):
            pid=int(data.split("_")[-1]); ok,msg=manager.start_project(pid)
            bot.answer_callback_query(call.id,("✅ "+msg if ok else "❌ "+msg)); view_project(chat_id,uid,pid,msg_id)
        elif data.startswith("proj_stop_"):
            pid=int(data.split("_")[-1]); ok,msg=manager.stop_project(pid)
            bot.answer_callback_query(call.id,("✅ "+msg if ok else "❌ "+msg)); view_project(chat_id,uid,pid,msg_id)
        elif data.startswith("proj_restart_"):
            pid=int(data.split("_")[-1]); ok,msg=manager.restart_project(pid)
            bot.answer_callback_query(call.id,("✅ "+msg if ok else "❌ "+msg)); view_project(chat_id,uid,pid,msg_id)
        elif data.startswith("proj_extend_"):
            _start_extend_project(chat_id,uid,int(data.split("_")[-1]),msg_id)
        elif data.startswith("proj_upgrade_vip_"):
            pid = int(data.split("_")[-1])
            if not is_user_vip(uid):
                bot.answer_callback_query(call.id,
                    "بوت استضافة بايثون | PY\n\n❌ لمشتركي VIP فقط!", show_alert=True)
            else:
                db_execute("UPDATE projects SET vip_hosting=1, expires_at=NULL WHERE id=? AND user_id=?", (pid, uid))
                bot.answer_callback_query(call.id,"✅ تم رفع البوت لنظام VIP! استضافة دائمة 🚀", show_alert=True)
                view_project(chat_id, uid, pid, msg_id)
        elif data.startswith("proj_set_runtime_"):
            pid = int(data.split("_")[-1])
            proj_r = db_fetchone("SELECT user_id,name,approved FROM projects WHERE id=?", (pid,))
            if not proj_r or (proj_r["user_id"] != uid and not is_admin(uid)):
                bot.answer_callback_query(call.id,"❌ لا صلاحية",show_alert=True); return
            if not proj_r["approved"]:
                bot.answer_callback_query(call.id,"⚠️ البوت لم يُوافق عليه بعد",show_alert=True); return
            user_pts = (db_fetchone("SELECT COALESCE(points,0) AS p FROM users WHERE id=?", (uid,)) or {}).get("p",0)
            set_pending(uid, {"type":"set_project_runtime","project_id":pid})
            bot.answer_callback_query(call.id)
            bot.send_message(chat_id,
                f"⏱ <b>تحديد مدة التشغيل</b>\n\n"
                f"🤖 البوت: <b>{he(proj_r['name'])}</b>\n"
                f"💎 نقاطك الحالية: <b>{user_pts}</b>\n\n"
                f"📌 كل نقطة = <b>{HOURS_PER_POINT}</b> ساعة تشغيل\n\n"
                "أرسل عدد النقاط التي تريد إرسالها لتشغيل البوت، أو /cancel.",
                reply_markup=back_main_kb())
        elif data.startswith("proj_addfile_"):
            pid=int(data.split("_")[-1]); set_pending(uid,{"type":"add_file","project_id":pid})
            bot.answer_callback_query(call.id,"أرسل الملف 📎")
            bot.send_message(chat_id,
                "📎 أرسل الملف لإضافته للبوت\n"
                "• لتثبيت مكتبات: أرسل ملف <code>requirements.txt</code>\n"
                "• ملفات أخرى: txt, json, csv…\n"
                "/cancel.")
        elif data.startswith("proj_log_"):
            pid=int(data.split("_")[-1]); lt=manager.tail_log(pid,3500) or "(لا يوجد)"
            bot.send_message(chat_id,f"📜 آخر مخرجات:\n<pre>{he(lt)[-3500:]}</pre>")
        elif data.startswith("proj_install_"):
            pid=int(data.split("_")[-1]); bot.answer_callback_query(call.id,"⏳ جارِ…")
            install_project_requirements(chat_id,uid,pid,msg_id)
        elif data.startswith("proj_del_"):
            pid=int(data.split("_")[-1]); kb=types.InlineKeyboardMarkup()
            kb.add(types.InlineKeyboardButton("✅ نعم احذف",callback_data=f"proj_delconfirm_{pid}"),
                   types.InlineKeyboardButton("❌ تراجع",   callback_data=f"proj_view_{pid}"))
            bot.edit_message_text("⚠️ تأكيد حذف البوت وكل ملفاته؟",chat_id,msg_id,reply_markup=kb)
        elif data.startswith("proj_delconfirm_"):
            pid=int(data.split("_")[-1]); manager.stop_project(pid)
            db_execute("DELETE FROM projects WHERE id=? AND (user_id=? OR ?=?)",(pid,uid,uid,ADMIN_ID))
            bot.answer_callback_query(call.id,"🗑️ تم الحذف"); list_user_projects(chat_id,uid,msg_id)
        elif data.startswith("proj_delfile_"):
            fid=int(data.split("_")[-1])
            row=db_fetchone("SELECT pf.id,pf.project_id,pf.filename,p.user_id,p.main_file FROM project_files pf JOIN projects p ON p.id=pf.project_id WHERE pf.id=?",(fid,))
            if not row:                                   bot.answer_callback_query(call.id,"❌ غير موجود",show_alert=True)
            elif row["user_id"]!=uid and not is_admin(uid): bot.answer_callback_query(call.id,"❌ لا صلاحية",show_alert=True)
            elif row["filename"]==row["main_file"]:       bot.answer_callback_query(call.id,"⚠️ لا يمكن حذف الملف الرئيسي.",show_alert=True)
            else:
                db_execute("DELETE FROM project_files WHERE id=?",(row["id"],))
                bot.answer_callback_query(call.id,f"🗑️ حُذف: {row['filename']}",show_alert=True)
                view_project(chat_id,uid,row["project_id"],msg_id)

        # ─── أدمن فقط ───
        elif data.startswith("adm_") and not is_admin(uid):
            bot.answer_callback_query(call.id,"❌ للمطور فقط",show_alert=True)
        elif data=="adm_pending_users":    show_pending_users(chat_id,msg_id)
        elif data=="adm_pending_projects": show_pending_projects(chat_id,msg_id)
        elif data=="adm_users":            show_all_users(chat_id,msg_id)
        elif data=="adm_projects":         show_all_projects(chat_id,msg_id,0)
        elif data.startswith("adm_proj_page_"):
            _pg = int(data.split("_")[-1]); show_all_projects(chat_id, msg_id, _pg)
        elif data=="adm_stats":            show_admin_stats(chat_id,msg_id)
        elif data=="adm_broadcast":
            set_pending(uid,{"type":"broadcast"})
            bot.send_message(chat_id,"📢 أرسل نص الإذاعة أو /cancel.", reply_markup=back_admin_kb())
        elif data=="adm_gift_new":         start_create_gift_link(chat_id,uid)
        elif data=="adm_force_channel":    start_set_force_channel(chat_id,uid)
        elif data=="adm_set_upload_price": start_set_upload_price(chat_id,uid)
        elif data=="adm_set_max_file_size": start_set_max_file_size(chat_id,uid)
        elif data=="adm_set_free_storage":  start_set_free_storage(chat_id,uid)
        elif data=="adm_set_transfer_fee": start_set_transfer_fee(chat_id,uid)
        elif data=="adm_ban_by_id":        start_ban_by_id(chat_id,uid)
        elif data=="adm_unban_by_id":      start_unban_by_id(chat_id,uid)
        elif data=="adm_user_info":        start_user_info(chat_id,uid)
        elif data=="adm_transfers":        show_transfers_log(chat_id,msg_id)
        elif data=="adm_toggle_bot":
            nv=not is_bot_disabled(); set_bot_disabled(nv)
            bot.answer_callback_query(call.id,"⛔ تعطيل" if nv else "✅ تفعيل",show_alert=True)
            try: bot.edit_message_text("👑 لوحة المطور:",chat_id,msg_id,reply_markup=admin_menu_markup())
            except: bot.send_message(chat_id,"👑 لوحة المطور:",reply_markup=admin_menu_markup())

        # ─── VIP منح ───
        elif data=="adm_grant_vip":        start_grant_vip(chat_id,uid)
        elif data=="adm_edit_vip_menu":    show_edit_vip_menu(chat_id,msg_id)
        elif data=="adm_edit_vip_text":
            set_pending(uid,{"type":"edit_vip_text"})
            bot.send_message(chat_id,"✏️ أرسل النص الجديد لصفحة VIP الرئيسية:\nأو /cancel.", reply_markup=back_admin_kb())
        elif data=="adm_edit_silver_text":
            set_pending(uid,{"type":"edit_silver_text"})
            bot.send_message(chat_id,f"✏️ النص الحالي:\n<b>{he(get_silver_text())}</b>\n\nأرسل الجديد أو /cancel.", reply_markup=back_admin_kb())
        elif data=="adm_edit_gold_text":
            set_pending(uid,{"type":"edit_gold_text"})
            bot.send_message(chat_id,f"✏️ النص الحالي:\n<b>{he(get_gold_text())}</b>\n\nأرسل الجديد أو /cancel.", reply_markup=back_admin_kb())
        elif data=="adm_edit_diamond_text":
            set_pending(uid,{"type":"edit_diamond_text"})
            bot.send_message(chat_id,f"✏️ النص الحالي:\n<b>{he(get_diamond_text())}</b>\n\nأرسل الجديد أو /cancel.", reply_markup=back_admin_kb())

        # ─── VIP بالاختيار ───
        elif data.startswith("adm_vip_grant_"):
            parts = data.split("_")  # adm_vip_grant_{package}_{target_id}
            package   = parts[3]; target_id = int(parts[4])
            pkg = VIP_PACKAGES.get(package)
            if not pkg: bot.answer_callback_query(call.id,"❌ باقة غير صالحة",show_alert=True); return
            set_user_vip(target_id, package)
            pop_pending(uid)
            pkg_label = pkg["label"]; days = pkg["days"]; storage_kb = pkg["storage"]//1024
            bot.answer_callback_query(call.id, f"✅ تم منح باقة {pkg_label}", show_alert=True)
            try: bot.edit_message_text(f"✅ تم منح باقة <b>{pkg_label}</b> لـ <code>{target_id}</code>\nالمدة: {days} يوم | المساحة: {storage_kb}KB", chat_id, msg_id, reply_markup=back_admin_kb())
            except: pass
            try:
                bot.send_message(target_id,
                    f"🎉 تهانينا! تمت ترقيتك إلى <b>VIP {pkg_label}</b>!\n\n"
                    f"📅 المدة: <b>{days} يوم</b>\n"
                    f"💾 المساحة: <b>{storage_kb}KB</b>\n\n"
                    "🚀 استمتع بالمميزات الحصرية!")
            except: pass

        # ─── نسخ احتياطي ───
        elif data=="adm_backup_now":
            bot.answer_callback_query(call.id,"⏳ جارِ…")
            bot.send_message(chat_id,"⏳ <b>جارِ إنشاء النسخة الاحتياطية…</b>")
            trigger_backup_async("manual")
        elif data=="adm_backup_settings":
            _show(chat_id,msg_id,"⚙️ <b>إعدادات النسخ الاحتياطي التلقائي</b>",backup_settings_markup())
        elif data=="adm_toggle_auto_backup":
            nv=not get_auto_backup_enabled(); set_auto_backup_enabled(nv)
            bot.answer_callback_query(call.id,"🟢 مفعّل" if nv else "🔴 معطّل",show_alert=True)
            _show(chat_id,msg_id,"⚙️ <b>إعدادات النسخ التلقائي</b>",backup_settings_markup())
        elif data=="adm_toggle_backup_new_user":
            nv=not get_backup_on_new_user(); set_backup_on_new_user(nv)
            bot.answer_callback_query(call.id,("🟢 مفعّل" if nv else "🔴 معطّل")+" (مستخدم جديد)",show_alert=True)
            _show(chat_id,msg_id,"⚙️ <b>إعدادات النسخ التلقائي</b>",backup_settings_markup())
        elif data=="adm_toggle_backup_bot_upload":
            nv=not get_backup_on_bot_upload(); set_backup_on_bot_upload(nv)
            bot.answer_callback_query(call.id,("🟢 مفعّل" if nv else "🔴 معطّل")+" (رفع بوت)",show_alert=True)
            _show(chat_id,msg_id,"⚙️ <b>إعدادات النسخ التلقائي</b>",backup_settings_markup())
        elif data.startswith("proj_change_token_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌ للمطور فقط",show_alert=True); return
            _pct_pid = int(data.split("_")[-1])
            set_pending(uid,{"type":"change_token","project_id":_pct_pid})
            bot.send_message(chat_id,
                "🔑 <b>تغيير التوكن</b>\n\n"
                "أرسل التوكن الجديد (يبدأ بأرقام ويحتوي على :).\n"
                "⚠️ يتطلب إعادة تشغيل البوت ليسري التأثير.\n"
                "أو /cancel.",
                reply_markup=back_admin_kb())
        elif data=="adm_deduct_pts":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌ للمطور فقط",show_alert=True); return
            set_pending(uid,{"type":"deduct_pts_id"})
            bot.send_message(chat_id,
                "➖ <b>خصم نقاط من مستخدم</b>\n\nأرسل ID المستخدم. أو /cancel.",
                reply_markup=back_admin_kb())
        elif data=="adm_edit_help_text":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌ للمطور فقط",show_alert=True); return
            set_pending(uid,{"type":"edit_help_text"})
            cur=get_help_text()
            bot.send_message(chat_id,
                f"✏️ <b>تعديل نص المساعدة</b>\n\nالنص الحالي:\n{cur}\n\n"
                "أرسل النص الجديد وسيظهر كاقتباس للمستخدمين.\nأو /cancel.",
                reply_markup=back_admin_kb())
        elif data=="adm_set_daily_gift_range":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌ للمطور فقط",show_alert=True); return
            set_pending(uid,{"type":"set_daily_gift_min"})
            bot.send_message(chat_id,
                f"🎁 <b>نطاق الهدية اليومية</b>\n\n"
                f"الحالي: من <b>{get_daily_gift_min()}</b> إلى <b>{get_daily_gift_max()}</b>\n\n"
                "الخطوة 1/2: أرسل الحد الأدنى (رقم موجب). أو /cancel.",
                reply_markup=back_admin_kb())
        elif data=="adm_set_backup_interval":
            set_pending(uid,{"type":"set_backup_interval"})
            bot.send_message(chat_id,
                "⏱ <b>تعيين فترة النسخ التلقائي</b>\n\n"
                "• <code>5m</code>=5 دقائق  • <code>2h</code>=2 ساعة  • <code>1d</code>=يومياً\n\nأو /cancel.",
                reply_markup=back_admin_kb())
        elif data=="bot_speed":
            bot.answer_callback_query(call.id,"⏳ جارِ القياس…")
            show_bot_speed(chat_id, uid, msg_id)

        # ─── إدارة الأدمن الفرعيين ───
        elif data=="adm_sub_admins":
            if not is_owner(uid): bot.answer_callback_query(call.id,"❌ للمالك فقط",show_alert=True); return
            admins = list_sub_admins()
            txt = "👑 <b>إدارة الأدمن الفرعيين</b>\n\n"
            if admins:
                for a in admins:
                    r = db_fetchone("SELECT first_name,username FROM users WHERE id=?", (a["user_id"],))
                    name = (r or {}).get("first_name") or f"ID:{a['user_id']}"
                    txt += f"• {he(name)} — <code>{a['user_id']}</code>\n"
            else:
                txt += "لا يوجد أدمن فرعيون حالياً."
            _show(chat_id, msg_id, txt, sub_admins_markup())
        elif data=="adm_add_sub":
            if not is_owner(uid): bot.answer_callback_query(call.id,"❌ للمالك فقط",show_alert=True); return
            set_pending(uid, {"type": "add_sub_admin"})
            bot.send_message(chat_id,
                "👑 <b>رفع أدمن فرعي جديد</b>\n\nأرسل ID المستخدم. أو /cancel.",
                reply_markup=back_admin_kb())
        elif data.startswith("adm_rm_sub_"):
            if not is_owner(uid): bot.answer_callback_query(call.id,"❌ للمالك فقط",show_alert=True); return
            target = int(data.split("_")[-1])
            if target == ADMIN_ID:
                bot.answer_callback_query(call.id,"❌ لا يمكن إزالة المالك",show_alert=True); return
            ok = remove_sub_admin(target)
            bot.answer_callback_query(call.id, "✅ تم الإزالة" if ok else "❌ غير موجود", show_alert=True)
            admins = list_sub_admins()
            txt = "👑 <b>إدارة الأدمن الفرعيين</b>\n\n" + (
                "\n".join(f"• <code>{a['user_id']}</code>" for a in admins) if admins else "لا يوجد أدمن فرعيون."
            )
            _show(chat_id, msg_id, txt, sub_admins_markup())

        # ─── إدارة الأزرار المعطلة ───
        elif data=="adm_toggle_buttons":
            if not is_owner(uid): bot.answer_callback_query(call.id,"❌ للمالك فقط",show_alert=True); return
            _show(chat_id, msg_id, "🔘 <b>تعطيل/تفعيل الأزرار</b>\n\nاضغط على أي زر لتغيير حالته:", disabled_buttons_markup())
        elif data.startswith("adm_toggle_btn_"):
            if not is_owner(uid): bot.answer_callback_query(call.id,"❌ للمالك فقط",show_alert=True); return
            key = data[len("adm_toggle_btn_"):]
            if key in _DISABLEABLE_BUTTONS:
                now_disabled = toggle_button_disabled(key)
                label = _DISABLEABLE_BUTTONS[key]
                bot.answer_callback_query(call.id,
                    f"🔴 تم تعطيل: {label}" if now_disabled else f"🟢 تم تفعيل: {label}",
                    show_alert=True)
                _show(chat_id, msg_id, "🔘 <b>تعطيل/تفعيل الأزرار</b>", disabled_buttons_markup())

        # ─── مفتاح الذكاء الاصطناعي ───
        elif data=="adm_set_ai_key":
            if not is_owner(uid): bot.answer_callback_query(call.id,"❌ للمالك فقط",show_alert=True); return
            cur = get_gemini_key()
            cur_disp = f"...{cur[-8:]}" if len(cur) > 8 else ("غير مضبوط ❌" if not cur else cur)
            set_pending(uid, {"type": "set_ai_key"})
            bot.send_message(chat_id,
                f"🔑 <b>مفتاح Gemini AI (مجاني)</b>\n\n"
                f"الحالي: <code>{he(cur_disp)}</code>\n\n"
                "احصل على مفتاح مجاني من:\n"
                "https://aistudio.google.com/apikey\n\n"
                "أرسل المفتاح الجديد أو /cancel.",
                reply_markup=back_admin_kb())

        # ─── إعدادات لعبة XO (موحد) ───
        elif data=="adm_xo_settings":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            cur_chances = get_xo_chances()
            cur_diff    = _XO_DIFF_LABELS.get(get_xo_difficulty(), get_xo_difficulty())
            kb = types.InlineKeyboardMarkup(row_width=1)
            kb.add(
                types.InlineKeyboardButton(f"🎮 فرص اللعب ({cur_chances} فرصة)", callback_data="adm_xo_chances"),
                types.InlineKeyboardButton(f"🧠 مستوى الصعوبة ({cur_diff})",       callback_data="adm_xo_diff"),
            )
            kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_panel"))
            _show(chat_id, msg_id, "🕹 <b>إعدادات لعبة XO</b>\n\nاختر ما تريد تعديله:", kb)

        # ─── فرص لعبة XO ───
        elif data=="adm_xo_chances":
            if not is_owner(uid): bot.answer_callback_query(call.id,"❌ للمالك فقط",show_alert=True); return
            cur = get_xo_chances()
            set_pending(uid, {"type": "set_xo_chances"})
            bot.send_message(chat_id,
                f"🎮 <b>تحديد فرص لعبة X~O</b>\n\n"
                f"الحالي: <b>{cur} فرصة</b>\n\n"
                "أرسل العدد الجديد (1 ~ 10).\n"
                "مثال: <code>3</code> لمنح المستخدم 3 فرص يومياً.\n\n"
                "أو /cancel.",
                reply_markup=back_admin_kb())

        # ─── مستوى صعوبة XO ───
        elif data=="adm_xo_diff":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            show_xo_admin_difficulty(chat_id, uid, msg_id)
        elif data.startswith("adm_xo_set_diff_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            diff = data[len("adm_xo_set_diff_"):]
            if diff not in _XO_DIFF_LABELS:
                bot.answer_callback_query(call.id,"❌ مستوى غير صحيح",show_alert=True); return
            set_xo_difficulty(diff)
            label = _XO_DIFF_LABELS[diff]
            bot.answer_callback_query(call.id, f"✅ تم ضبط المستوى: {label}", show_alert=True)
            show_xo_admin_difficulty(chat_id, uid, msg_id)

        elif data=="adm_backup_gcs_info":
            if GCS_BUCKET: bot.answer_callback_query(call.id,f"☁️ GCS: {GCS_BUCKET}",show_alert=True)
            else: bot.answer_callback_query(call.id,"❌ GCS غير مضبوط",show_alert=True)
        elif data=="adm_restore_backup":
            set_pending(uid,{"type":"restore_backup"})
            bot.answer_callback_query(call.id,"📤 أرسل ملف الـ ZIP")
            bot.send_message(chat_id,
                "♻️ <b>استعادة نسخة احتياطية</b>\n\nأرسل ملف <code>.zip</code>.\n\n"
                "⚠️ سيتم استبدال الملفات الحالية.\nأو /cancel.", reply_markup=back_admin_kb())
        elif data=="adm_backup_dest":
            _show(chat_id,msg_id,
                f"📤 <b>بوت استقبال النسخ</b>\n\nالحالي: <b>{'البوت الأساسي' if get_backup_bot_mode()=='main' else 'بوت جانبي'}</b>",
                backup_dest_markup())
        elif data=="adm_backup_dest_main":
            set_backup_bot_mode("main")
            bot.answer_callback_query(call.id,"✅ البوت الأساسي",show_alert=True)
            _show(chat_id,msg_id,"📤 <b>بوت استقبال النسخ</b>\n\nالوضع: <b>البوت الأساسي</b>",backup_dest_markup())
        elif data=="adm_backup_dest_side":
            set_backup_bot_mode("side")
            bot.answer_callback_query(call.id,"✅ بوت جانبي",show_alert=True)
            _show(chat_id,msg_id,"📤 <b>بوت استقبال النسخ</b>\n\nالوضع: <b>بوت جانبي</b>\n\n⚙️ اضبط التوكن والـ Chat ID:",backup_dest_markup())
        elif data=="adm_backup_side_token":
            set_pending(uid,{"type":"set_side_token"})
            bot.send_message(chat_id,"🔑 أرسل توكن البوت الجانبي من @BotFather\n\nأو /cancel.", reply_markup=back_admin_kb())
        elif data=="adm_backup_side_chatid":
            set_pending(uid,{"type":"set_side_chatid"})
            bot.send_message(chat_id,"🆔 أرسل الـ Chat ID الذي تريد إرسال النسخ إليه.\nأو /cancel.", reply_markup=back_admin_kb())
        elif data=="adm_backup_side_test":
            token=get_backup_side_token(); cid=get_backup_side_chatid()
            if not token or not cid: bot.answer_callback_query(call.id,"❌ اضبط التوكن والـ Chat ID أولاً",show_alert=True)
            else:
                bot.answer_callback_query(call.id,"⏳ جارِ الاختبار…")
                bot.send_message(chat_id,"⏳ جارِ الاختبار…")
                ok,info=_test_side_bot(token,cid)
                if ok: bot.send_message(chat_id,f"✅ <b>نجح!</b> البوت: <b>{he(info)}</b>")
                else:  bot.send_message(chat_id,f"❌ <b>فشل:</b> <code>{he(info)}</code>")

        # ─── القوائم الفرعية الجديدة ───
        elif data == "adm_user_settings":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            _show(chat_id, msg_id, "إعدادات المستخدمين 👤\n\nاختر الإجراء:", admin_user_settings_markup())
        elif data == "adm_vip_settings":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            _show(chat_id, msg_id, "إعدادات VIP 💎\n\nاختر الإجراء:", admin_vip_settings_markup())
        elif data == "adm_text_settings":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            _show(chat_id, msg_id, "تعديل النصوص ✏️\n\nاختر ما تريد تعديله:", admin_text_settings_markup())
        elif data == "adm_transfer_settings":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            _show(chat_id, msg_id, "إعدادات التحويل 💸\n\nاختر الإجراء:", admin_transfer_settings_markup())
        elif data == "adm_backup_menu":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            _show(chat_id, msg_id, "النسخ الإحتياطي ⚙\n\nاختر الإجراء:", backup_menu_markup())
        elif data == "adm_toggle_backup_store":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            nv = not get_backup_include_store(); set_backup_include_store(nv)
            bot.answer_callback_query(call.id,"🟢 ملفات المتجر مضمّنة" if nv else "🔴 ملفات المتجر مستثناة",show_alert=True)
            _show(chat_id, msg_id, "النسخ الإحتياطي ⚙\n\nاختر الإجراء:", backup_menu_markup())
        elif data == "adm_toggle_backup_main_file":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            nv = not get_backup_include_main_file(); set_backup_include_main_file(nv)
            bot.answer_callback_query(call.id,"🟢 ملف البوت مضمّن" if nv else "🔴 ملف البوت مستثنى",show_alert=True)
            _show(chat_id, msg_id, "النسخ الإحتياطي ⚙\n\nاختر الإجراء:", backup_menu_markup())

        # ─── تنزيل ملف مشروع ───
        elif data.startswith("proj_dlfile_"):
            file_id = int(data.split("_")[-1])
            pf = db_fetchone("SELECT pf.filename, pf.content, pf.size_bytes, pf.project_id, p.user_id "
                             "FROM project_files pf JOIN projects p ON p.id=pf.project_id WHERE pf.id=?", (file_id,))
            if not pf: bot.answer_callback_query(call.id,"❌ الملف غير موجود",show_alert=True); return
            if pf["user_id"] != uid and not is_admin(uid):
                bot.answer_callback_query(call.id,"❌ لا صلاحية",show_alert=True); return
            bot.answer_callback_query(call.id,"⏳ جارِ الإرسال…")
            try:
                buf = io.BytesIO(bytes(pf["content"])); buf.name = pf["filename"]
                bot.send_document(chat_id, buf,
                    caption=f"📥 <b>{he(pf['filename'])}</b>\n📦 {pf['size_bytes']//1024} KB",
                    visible_file_name=pf["filename"])
            except Exception as ex:
                bot.send_message(chat_id, f"❌ فشل الإرسال: {he(str(ex))}")

        # ─── تبديل الخصم التلقائي ───
        elif data.startswith("proj_toggle_autodeduct_"):
            project_id = int(data.split("_")[-1])
            p = db_fetchone("SELECT user_id FROM projects WHERE id=?", (project_id,))
            if not p: bot.answer_callback_query(call.id,"❌ غير موجود",show_alert=True); return
            if p["user_id"] != uid and not is_admin(uid):
                bot.answer_callback_query(call.id,"❌ لا صلاحية",show_alert=True); return
            cur = get_project_auto_deduct(project_id)
            set_project_auto_deduct(project_id, not cur)
            label = "🟢 الخصم التلقائي مفعّل الآن" if not cur else "🔴 الخصم التلقائي معطّل الآن"
            bot.answer_callback_query(call.id, label, show_alert=True)
            view_project(chat_id, uid, project_id, msg_id)

        # ─── أزرار معلومات المستخدم (من صفحة الأدمن) ───
        elif data.startswith("adm_uinfo_bots_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            _bparts = data.split("_"); target = int(_bparts[3]); back_pg = int(_bparts[4]) if len(_bparts) > 4 else 0
            projs = db_fetchall(
                "SELECT id,name,main_file,approved,last_started_at,vip_hosting FROM projects WHERE user_id=? ORDER BY id",
                (target,))
            if not projs:
                bot.answer_callback_query(call.id,"لا توجد بوتات لهذا المستخدم",show_alert=True); return
            lines = [f"🗂️ <b>بوتات المستخدم <code>{target}</code>:</b>\n"]
            kb_bots = types.InlineKeyboardMarkup(row_width=1)
            for _p in projs:
                _run = manager.is_running(_p["id"])
                _icon = "🟢" if _run else ("🟡" if _p["approved"] else "🔴")
                _vico = "⭐" if _p.get("vip_hosting") else "🆓"
                _last = str(_p.get("last_started_at") or "—")[:16]
                _frows = db_fetchall("SELECT filename,size_bytes FROM project_files WHERE project_id=? ORDER BY filename",(_p["id"],))
                _ftxt = " | ".join(f"{f['filename']} ({f['size_bytes']//1024} KB)" for f in _frows) or "—"
                lines.append(
                    f"━━━━━━━━━━━━━━\n"
                    f"🆔 ID: <b>{_p['id']}</b>  📄 الملف: <b>{he(_p['name'])}</b>\n"
                    f"⚙️ {_icon} {'يعمل' if _run else ('معتمد' if _p['approved'] else 'بانتظار')}  {_vico} {'VIP' if _p.get('vip_hosting') else 'عادي'}\n"
                    f"🕐 آخر بدء: <code>{_last}</code>\n"
                    f"📁 الملفات: {_ftxt}"
                )
                btn_label = f"{_icon} #{_p['id']} — {_p['name'][:22]} {_vico}"
                kb_bots.add(types.InlineKeyboardButton(btn_label,
                    callback_data=f"adm_bot_ctrl_{_p['id']}_{target}_{back_pg}"))
            lines.append("━━━━━━━━━━━━━━")
            kb_bots.add(types.InlineKeyboardButton("🔙 رجوع لملف المستخدم",
                callback_data=f"adm_user_profile_{target}_{back_pg}"))
            bot.answer_callback_query(call.id)
            _show(chat_id, msg_id, "\n".join(lines), kb_bots)

        elif data.startswith("adm_bot_ctrl_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            _cparts = data.split("_"); pid = int(_cparts[3]); tuid = int(_cparts[4]); back_pg = int(_cparts[5]) if len(_cparts) > 5 else 0
            bot.answer_callback_query(call.id)
            # Store admin context so view_project knows where to send back button
            set_pending(uid, {"type":"adm_bot_ctx","target_uid":tuid,"back_pg":back_pg,"proj_id":pid})
            view_project(chat_id, uid, pid, msg_id)

        elif data.startswith("adm_uinfo_products_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            target = int(data.split("_")[-1])
            prods = db_fetchall("SELECT id,name,price_points,is_active FROM store_products WHERE seller_id=? ORDER BY id",(target,))
            if not prods:
                bot.answer_callback_query(call.id,"لا توجد منتجات لهذا المستخدم",show_alert=True); return
            lines = [f"📦 <b>منتجات المستخدم {target} في المتجر:</b>"]
            for p in prods:
                st = "🟢" if p["is_active"] else "🔴"
                lines.append(f"▫️ <code>#{p['id']}</code> — <b>{he(p['name'])}</b> ({p['price_points']} نقطة) {st}")
            kb = types.InlineKeyboardMarkup()
            kb.add(types.InlineKeyboardButton("🔙 رجوع للوحة الأدمن", callback_data="adm_panel"))
            bot.answer_callback_query(call.id)
            bot.send_message(chat_id, "\n".join(lines), reply_markup=kb)

        elif data.startswith("adm_uinfo_deduct_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            target = int(data.split("_")[-1])
            set_pending(uid, {"type":"deduct_pts_amount","target_id":target})
            bot.answer_callback_query(call.id)
            bot.send_message(chat_id,
                f"➖ <b>خصم نقاط من المستخدم</b> <code>{target}</code>\n\nأرسل عدد النقاط للخصم. أو /cancel.",
                reply_markup=back_admin_kb())

        elif data.startswith("adm_uinfo_transfers_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            target = int(data.split("_")[-1])
            sent = db_fetchall("SELECT receiver_id,amount,fee,created_at FROM transfer_logs WHERE sender_id=? ORDER BY id DESC LIMIT 10",(target,))
            recv = db_fetchall("SELECT sender_id,amount,fee,created_at FROM transfer_logs WHERE receiver_id=? ORDER BY id DESC LIMIT 10",(target,))
            lines = [f"🔄 <b>تحويلات المستخدم {target}:</b>","","📤 <b>المرسلة (آخر 10):</b>"]
            if sent:
                for t in sent: lines.append(f"  ← إلى <code>{t['receiver_id']}</code> | {t['amount']} نقطة | {str(t['created_at'])[:16]}")
            else: lines.append("  لا توجد")
            lines.append(""); lines.append("📥 <b>المستلمة (آخر 10):</b>")
            if recv:
                for t in recv: lines.append(f"  ← من <code>{t['sender_id']}</code> | {t['amount']} نقطة | {str(t['created_at'])[:16]}")
            else: lines.append("  لا توجد")
            kb = types.InlineKeyboardMarkup()
            kb.add(types.InlineKeyboardButton("🔙 رجوع للوحة الأدمن", callback_data="adm_panel"))
            bot.answer_callback_query(call.id)
            bot.send_message(chat_id, "\n".join(lines), reply_markup=kb)

        elif data.startswith("adm_uinfo_ban_") and not data.startswith("adm_uinfo_ban2_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            target = int(data.split("_")[-1])
            db_execute("UPDATE users SET banned=1 WHERE id=?",(target,))
            for p in db_fetchall("SELECT id FROM projects WHERE user_id=?",(target,)): manager.stop_project(p["id"])
            bot.answer_callback_query(call.id,"🚫 تم حظر المستخدم",show_alert=True)
            try: bot.send_message(target,"🚫 تم حظرك من استخدام البوت.")
            except: pass

        elif data.startswith("adm_uinfo_ban2_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            parts_b2 = data.split("_"); target = int(parts_b2[3]); back_pg = int(parts_b2[4]) if len(parts_b2) > 4 else 0
            db_execute("UPDATE users SET banned=1 WHERE id=?",(target,))
            for p in db_fetchall("SELECT id FROM projects WHERE user_id=?",(target,)): manager.stop_project(p["id"])
            bot.answer_callback_query(call.id,"🚫 تم حظر المستخدم",show_alert=True)
            try: bot.send_message(target,"🚫 تم حظرك من استخدام البوت.")
            except: pass
            show_admin_user_profile(chat_id, msg_id, target, back_pg)

        elif data.startswith("adm_uinfo_unban_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            target = int(data.split("_")[-1])
            db_execute("UPDATE users SET banned=0 WHERE id=?",(target,))
            bot.answer_callback_query(call.id,"✅ تم فك الحظر",show_alert=True)
            try: bot.send_message(target,"✅ تم رفع الحظر عنك. أرسل /start.")
            except: pass

        elif data.startswith("adm_uinfo_unban2_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            parts_u = data.split("_"); target = int(parts_u[3]); back_pg = int(parts_u[4]) if len(parts_u) > 4 else 0
            db_execute("UPDATE users SET banned=0 WHERE id=?",(target,))
            bot.answer_callback_query(call.id,"✅ تم فك الحظر",show_alert=True)
            try: bot.send_message(target,"✅ تم رفع الحظر عنك. أرسل /start.")
            except: pass
            show_admin_user_profile(chat_id, msg_id, target, back_pg)

        elif data.startswith("adm_uinfo_add_pts_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            parts_a = data.split("_"); target = int(parts_a[4]); back_pg = int(parts_a[5]) if len(parts_a) > 5 else 0
            set_pending(uid, {"type":"add_pts_amount","target_id":target,"back_page":back_pg})
            bot.answer_callback_query(call.id)
            bot.send_message(chat_id,
                f"➕ <b>إضافة نقاط للمستخدم</b> <code>{target}</code>\n\nأرسل عدد النقاط. أو /cancel.",
                reply_markup=back_admin_kb())

        elif data.startswith("adm_uinfo_grant_vip_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            parts_gv = data.split("_"); target = int(parts_gv[4]); back_pg = int(parts_gv[5]) if len(parts_gv) > 5 else 0
            kb_vip = types.InlineKeyboardMarkup(row_width=1)
            for pkg_key, pkg_val in VIP_PACKAGES.items():
                kb_vip.add(types.InlineKeyboardButton(
                    f"{pkg_val.get('emoji','💎')} {pkg_val['label']} ({pkg_val['days']} يوم)",
                    callback_data=f"adm_uinfo_gvip_{pkg_key}_{target}_{back_pg}"))
            kb_vip.add(types.InlineKeyboardButton("🔙 رجوع", callback_data=f"adm_user_profile_{target}_{back_pg}"))
            bot.answer_callback_query(call.id)
            _show(chat_id, msg_id, f"💎 <b>منح VIP للمستخدم</b> <code>{target}</code>\n\nاختر الباقة:", kb_vip)

        elif data.startswith("adm_uinfo_gvip_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            parts_gv2 = data.split("_"); pkg_key = parts_gv2[3]; target = int(parts_gv2[4]); back_pg = int(parts_gv2[5]) if len(parts_gv2) > 5 else 0
            if pkg_key not in VIP_PACKAGES:
                bot.answer_callback_query(call.id,"❌ باقة غير صالحة",show_alert=True); return
            set_user_vip(target, pkg_key)
            pkg_val = VIP_PACKAGES[pkg_key]
            bot.answer_callback_query(call.id, f"✅ تم منح {pkg_val['label']}", show_alert=True)
            try: bot.send_message(target, f"🎉 تهانينا! تمت ترقيتك إلى VIP <b>{pkg_val['label']}</b>!\n📅 المدة: <b>{pkg_val['days']} يوم</b>")
            except: pass
            show_admin_user_profile(chat_id, msg_id, target, back_pg)

        elif data.startswith("adm_uinfo_cancel_vip_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            parts_cv = data.split("_"); target = int(parts_cv[4]); back_pg = int(parts_cv[5]) if len(parts_cv) > 5 else 0
            db_execute("UPDATE users SET is_vip=0,vip_expires_at=NULL,vip_package='' WHERE id=?",(target,))
            bot.answer_callback_query(call.id,"✅ تم إلغاء VIP",show_alert=True)
            try: bot.send_message(target,"⚠️ تم إلغاء اشتراك VIP الخاص بك من قِبل الإدارة.")
            except: pass
            show_admin_user_profile(chat_id, msg_id, target, back_pg)

        elif data == "adm_gift_settings":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            kb_gs = types.InlineKeyboardMarkup(row_width=1)
            kb_gs.add(types.InlineKeyboardButton("🎁 رابط هدية نقاط",       callback_data="adm_gift_new"))
            kb_gs.add(types.InlineKeyboardButton("🎲 نطاق الهدية اليومية",  callback_data="adm_set_daily_gift_range"))
            kb_gs.add(types.InlineKeyboardButton("🔙 رجوع للوحة الأدمن",    callback_data="adm_panel"))
            _show(chat_id, msg_id, "اعدادات الهدية والنقاط 🎁\n\nاختر الإجراء:", kb_gs)

        elif data == "adm_search_user":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            set_pending(uid, {"type":"search_user_id"})
            bot.answer_callback_query(call.id)
            bot.send_message(chat_id, "🔍 <b>بحث عن مستخدم</b>\n\nأرسل ID المستخدم. أو /cancel.",
                             reply_markup=back_admin_kb())

        elif data == "adm_users_list":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            show_admin_users_list(chat_id, msg_id, 0)

        elif data.startswith("adm_users_page_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            _pg = int(data.split("_")[-1])
            show_admin_users_list(chat_id, msg_id, _pg)

        elif data.startswith("adm_user_profile_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            parts_p = data.split("_"); target = int(parts_p[3]); back_pg = int(parts_p[4]) if len(parts_p) > 4 else 0
            show_admin_user_profile(chat_id, msg_id, target, back_pg)

        elif data.startswith("adm_approve_user_"):
            target=int(data.split("_")[-1])
            db_execute("UPDATE users SET approved=1,banned=0 WHERE id=?",(target,))
            bot.answer_callback_query(call.id,"✅ تم التفعيل")
            try: bot.send_message(target,"🎉 تم تفعيل حسابك. أرسل /start.")
            except: pass
        elif data.startswith("adm_ban_user_"):
            target=int(data.split("_")[-1])
            db_execute("UPDATE users SET banned=1 WHERE id=?",(target,))
            for p in db_fetchall("SELECT id FROM projects WHERE user_id=?",(target,)): manager.stop_project(p["id"])
            bot.answer_callback_query(call.id,"🚫 تم الحظر")
        elif data.startswith("adm_unban_user_"):
            target=int(data.split("_")[-1])
            db_execute("UPDATE users SET banned=0 WHERE id=?",(target,))
            bot.answer_callback_query(call.id,"✅ رفع الحظر")
        elif data.startswith("adm_approve_proj_"):
            pid=int(data.split("_")[-1]); approve_project(pid)
            bot.answer_callback_query(call.id,"✅ تمت الموافقة",show_alert=True)
            try: bot.edit_message_text(f"✅ الموافقة على #{pid}",chat_id,msg_id)
            except: pass
        elif data.startswith("adm_reject_proj_"):
            pid=int(data.split("_")[-1])
            row=db_fetchone("SELECT user_id,name FROM projects WHERE id=?",(pid,))
            if row:
                try: bot.send_message(row["user_id"],f"❌ تم رفض البوت <b>{he(row['name'])}</b>.")
                except: pass
            db_execute("DELETE FROM projects WHERE id=?",(pid,))
            bot.answer_callback_query(call.id,"❌ تم الرفض")
            try: bot.edit_message_text(f"❌ رُفض #{pid}",chat_id,msg_id)
            except: pass
        # ─── المتجر (مستخدم) ───
        elif data == "store":
            pop_pending(uid); show_store(chat_id, uid, msg_id)
        elif data == "store_all" or data.startswith("store_all_"):
            page = int(data[len("store_all_"):]) if data.startswith("store_all_") else 1
            show_store_all(chat_id, uid, msg_id, page)
        elif data == "store_my_listings" or data.startswith("store_my_listings_"):
            page = int(data.split("_")[-1]) if data != "store_my_listings" and data.split("_")[-1].isdigit() else 1
            show_store_my_listings(chat_id, uid, msg_id, page)
        elif data == "store_my" or (data.startswith("store_my_") and not data.startswith("store_my_listings")):
            page = int(data[len("store_my_"):]) if data.startswith("store_my_") and data[len("store_my_"):].isdigit() else 1
            show_store_my(chat_id, uid, msg_id, page)
        elif data == "store_cats":
            show_store_cats(chat_id, uid, msg_id)
        elif data.startswith("store_cat_"):
            parts = data.split("_")   # store_cat_3 or store_cat_3_2
            cat_id = int(parts[2]); page = int(parts[3]) if len(parts) > 3 else 1
            show_store_cat(chat_id, uid, msg_id, cat_id, page)
        elif data.startswith("store_prod_"):
            show_store_product(chat_id, uid, msg_id, int(data.split("_")[-1]))
        elif data.startswith("store_buy_"):
            pid = int(data.split("_")[-1])
            ok, msg_t = buy_product(uid, pid)
            bot.answer_callback_query(call.id, msg_t, show_alert=True)
            if ok: show_store_product(chat_id, uid, msg_id, pid)
        elif data.startswith("store_dl_"):
            pid  = int(data.split("_")[-1])
            prod = db_fetchone("SELECT * FROM store_products WHERE id=?", (pid,))
            if prod and has_purchased(uid, pid) and prod["file_data"]:
                buf = io.BytesIO(bytes(prod["file_data"]))
                fname = prod["file_name"] or f"product_{pid}.py"
                buf.name = fname
                bot.answer_callback_query(call.id)
                try: bot.send_document(chat_id, buf, caption=f"📥 <b>{he(prod['name'])}</b>", visible_file_name=fname)
                except Exception as ex: bot.send_message(chat_id, f"❌ فشل الإرسال: {ex}")
            else:
                bot.answer_callback_query(call.id, "❌ لا يوجد ملف أو لم تشترِ هذا المنتج.", show_alert=True)
        elif data == "store_noop":
            bot.answer_callback_query(call.id)

        # ─── المتجر (أدمن) ───
        elif data == "adm_store":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            show_store_admin(chat_id, uid, msg_id)
        elif data == "adm_store_list" or data.startswith("adm_store_list_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            page = int(data.split("_")[-1]) if data != "adm_store_list" and data.split("_")[-1].isdigit() else 1
            show_store_admin_list(chat_id, uid, msg_id, page)
        elif data == "adm_store_add":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            set_pending(uid, {"type": "store_add_product", "step": "name"})
            bot.send_message(chat_id,
                "📦 <b>إضافة منتج جديد</b>\n\n✏️ الخطوة 1/4 — أرسل <b>اسم المنتج</b>.\n\nأو /cancel.",
                reply_markup=back_admin_kb())
        elif data == "adm_store_cats":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            show_store_admin_cats(chat_id, uid, msg_id)
        elif data == "adm_store_togstats":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            nv = not get_store_show_stats(); set_store_show_stats(nv)
            bot.answer_callback_query(call.id, "👁 مرئية" if nv else "🙈 مخفية", show_alert=True)
            show_store_admin(chat_id, uid, msg_id)
        elif data == "adm_store_instr":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            cur = get_store_instructions()
            set_pending(uid, {"type": "store_set_instructions"})
            bot.send_message(chat_id,
                f"✏️ <b>تعليمات المتجر</b>\n\nالحالي:\n{he(cur)}\n\nأرسل النص الجديد. أو /cancel.",
                reply_markup=back_admin_kb())
        elif data == "adm_store_addcat":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            set_pending(uid, {"type": "store_add_cat"})
            bot.send_message(chat_id,
                "🗂 أرسل اسم التصنيف + إيموجي (مثل: <code>بوتات تعليمية 📚</code>)\n\nأو /cancel.",
                reply_markup=back_admin_kb())
        elif data.startswith("adm_store_delcat_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            cid = int(data.split("_")[-1])
            cnt = (db_fetchone("SELECT COUNT(*) AS c FROM store_products WHERE category_id=?", (cid,)) or {}).get("c", 0)
            if cnt > 0:
                bot.answer_callback_query(call.id, f"❌ يحتوي على {cnt} منتج.", show_alert=True)
            else:
                db_execute("DELETE FROM store_categories WHERE id=?", (cid,))
                bot.answer_callback_query(call.id, "✅ تم الحذف", show_alert=True)
                show_store_admin_cats(chat_id, uid, msg_id)
        elif data.startswith("adm_store_prod_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            show_store_admin_product(chat_id, uid, msg_id, int(data.split("_")[-1]))
        elif data.startswith("adm_store_tog_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            pid  = int(data.split("_")[-1])
            prod = db_fetchone("SELECT is_active FROM store_products WHERE id=?", (pid,))
            if prod:
                nv = 0 if prod["is_active"] else 1
                db_execute("UPDATE store_products SET is_active=? WHERE id=?", (nv, pid))
                bot.answer_callback_query(call.id, "🟢 مفعّل" if nv else "🔴 معطّل", show_alert=True)
                show_store_admin_product(chat_id, uid, msg_id, pid)
        elif data.startswith("adm_store_del_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            pid = int(data.split("_")[-1])
            db_execute("DELETE FROM store_products WHERE id=?", (pid,))
            db_execute("DELETE FROM store_purchases WHERE product_id=?", (pid,))
            bot.answer_callback_query(call.id, "🗑 تم الحذف", show_alert=True)
            show_store_admin_list(chat_id, uid, msg_id, 1)
        elif data.startswith("adm_store_en_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            pid = int(data.split("_")[-1])
            set_pending(uid, {"type": "store_edit_name", "product_id": pid})
            bot.send_message(chat_id, f"✏️ أرسل الاسم الجديد للمنتج #{pid}. أو /cancel.", reply_markup=back_admin_kb())
        elif data.startswith("adm_store_ed_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            pid = int(data.split("_")[-1])
            set_pending(uid, {"type": "store_edit_desc", "product_id": pid})
            bot.send_message(chat_id, f"✏️ أرسل الوصف الجديد للمنتج #{pid}. أو /cancel.", reply_markup=back_admin_kb())
        elif data.startswith("adm_store_ep_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            pid = int(data.split("_")[-1])
            set_pending(uid, {"type": "store_edit_price", "product_id": pid})
            bot.send_message(chat_id, f"💰 أرسل السعر الجديد (0=مجاني) للمنتج #{pid}. أو /cancel.", reply_markup=back_admin_kb())
        elif data.startswith("adm_store_ec_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            pid = int(data.split("_")[-1])
            bot.send_message(chat_id, "📁 اختر التصنيف الجديد:", reply_markup=_store_cat_pick_markup(pid, f"adm_store_prod_{pid}"))
        elif data.startswith("adm_store_setcat_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            parts = data.split("_"); pid = int(parts[3]); cid = int(parts[4])
            db_execute("UPDATE store_products SET category_id=? WHERE id=?", (cid, pid))
            bot.answer_callback_query(call.id, "✅ تم تغيير التصنيف", show_alert=True)
            show_store_admin_product(chat_id, uid, msg_id, pid)
        elif data.startswith("adm_store_ef_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            pid = int(data.split("_")[-1])
            set_pending(uid, {"type": "store_upload_file", "product_id": pid})
            bot.send_message(chat_id, f"📎 أرسل الملف الجديد للمنتج #{pid}. أو /cancel.", reply_markup=back_admin_kb())
        elif data.startswith("adm_store_pickcat_"):
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            cid = int(data.split("_")[-1])
            p   = get_pending(uid) or {}
            if p.get("type") == "store_add_product":
                p2 = dict(p); p2["category_id"] = cid; p2["step"] = "file"
                set_pending(uid, p2)
                bot.send_message(chat_id,
                    "📎 الخطوة 4/4 — أرسل <b>ملف البوت</b> (يدعم جميع الأنواع: .py, .zip, .apk, .txt ...)\n\nأو أرسل <code>-</code> للتخطي (بدون ملف).",
                    reply_markup=back_admin_kb())
        elif data == "adm_store_skipfile":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌",show_alert=True); return
            p = get_pending(uid) or {}
            if p.get("type") == "store_add_product":
                db_execute(
                    "INSERT INTO store_products(name,description,category_id,price_points) VALUES(?,?,?,?)",
                    (p.get("name","منتج"), p.get("description",""), p.get("category_id"), p.get("price_points", 0)))
                pop_pending(uid)
                bot.answer_callback_query(call.id, "✅ تم إنشاء المنتج بدون ملف", show_alert=True)
                show_store_admin_list(chat_id, uid, msg_id, 1)

        # ─── التعليمات ───
        elif data == "instructions":
            show_instructions(chat_id, msg_id, uid)
        elif data == "adm_edit_instructions":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌ للمطور فقط",show_alert=True); return
            set_pending(uid, {"type": "edit_instructions_text"})
            cur = get_instructions_text()
            bot.send_message(chat_id,
                f"✏️ <b>تعديل نص التعليمات</b>\n\nالحالي:\n{cur}\n\nأرسل النص الجديد. أو /cancel.",
                reply_markup=back_admin_kb())

        # ─── رسالة خاصة (أدمن) ───
        elif data == "adm_private_msg":
            if not is_admin(uid): bot.answer_callback_query(call.id,"❌ للمطور فقط",show_alert=True); return
            set_pending(uid, {"type": "admin_private_msg_id"})
            bot.send_message(chat_id, "✉️ <b>رسالة خاصة</b>\n\nأرسل ID المستخدم المستهدف. أو /cancel.",
                             reply_markup=back_admin_kb())

        # ─── رفع منتج (مستخدم) ───
        elif data == "store_upload_product":
            cats = get_store_categories()
            if not cats:
                bot.answer_callback_query(call.id, "❌ لا يوجد تصنيفات بعد.", show_alert=True); return
            set_pending(uid, {"type": "user_upload_product", "step": "name"})
            bot.send_message(chat_id,
                "📦 <b>رفع منتج جديد</b>\n\n"
                "✏️ الخطوة 1/4 — أرسل <b>اسم المنتج</b>.\n\n"
                "⚠️ السعر يجب أن يكون أقل من 15 نقطة.\n\nأو /cancel.",
                reply_markup=back_main_kb())

        # ─── حذف منتجي ───
        elif data.startswith("store_del_mine_"):
            pid = int(data.split("_")[-1])
            prod = db_fetchone("SELECT seller_id FROM store_products WHERE id=?", (pid,))
            if not prod:
                bot.answer_callback_query(call.id, "❌ المنتج غير موجود.", show_alert=True); return
            if prod["seller_id"] != uid and not is_admin(uid):
                bot.answer_callback_query(call.id, "❌ ليس منتجك.", show_alert=True); return
            db_execute("DELETE FROM store_products WHERE id=?", (pid,))
            db_execute("DELETE FROM store_purchases WHERE product_id=?", (pid,))
            bot.answer_callback_query(call.id, "🗑 تم حذف المنتج.", show_alert=True)
            if is_admin(uid):
                show_store_admin_list(chat_id, uid, msg_id, 1)
            else:
                show_store_my_listings(chat_id, uid, msg_id, 1)

        # ─── اختيار تصنيف عند رفع منتج مستخدم ───
        elif data.startswith("user_store_pickcat_"):
            cid = int(data.split("_")[-1])
            p = get_pending(uid) or {}
            if p.get("type") == "user_upload_product":
                p2 = dict(p); p2["category_id"] = cid; p2["step"] = "file"
                set_pending(uid, p2)
                bot.send_message(chat_id,
                    "📎 الخطوة 4/4 — أرسل <b>ملف البوت</b> (يدعم جميع الأنواع: .py, .zip, .apk, ...)\n\n"
                    "أو أرسل <code>-</code> للتخطي (بدون ملف).",
                    reply_markup=back_main_kb())

        # ─── تقييم منتج ───
        elif data.startswith("store_rate_"):
            parts_r = data.split("_")  # store_rate_<pid>_<stars>
            if len(parts_r) == 4:
                pid_r = int(parts_r[2]); stars = int(parts_r[3])
                if not has_purchased(uid, pid_r):
                    bot.answer_callback_query(call.id, "❌ اشترِ المنتج أولاً لتقييمه.", show_alert=True); return
                db_execute(
                    "INSERT INTO store_ratings(product_id,user_id,rating) VALUES(?,?,?) "
                    "ON CONFLICT(product_id,user_id) DO UPDATE SET rating=excluded.rating, rated_at=CURRENT_TIMESTAMP",
                    (pid_r, uid, stars))
                bot.answer_callback_query(call.id, f"⭐ شكراً! تقييمك: {'⭐'*stars}", show_alert=True)
                show_store_product(chat_id, uid, msg_id, pid_r)

        else: bot.answer_callback_query(call.id)

    except Exception as e:
        log.exception("callback error: %s", data)
        try: bot.answer_callback_query(call.id, f"خطأ: {str(e)[:80]}", show_alert=True)
        except: pass


# ============================================================
# تمديد مدة البوت
# ============================================================
def _start_extend_project(chat_id, uid, project_id, message_id=None):
    p = db_fetchone("SELECT id,name,user_id FROM projects WHERE id=?", (project_id,))
    if not p or (p["user_id"]!=uid and not is_admin(uid)):
        bot.send_message(chat_id,"❌ لا صلاحية."); return
    rem   = get_project_remaining_hours(project_id)
    pts   = (db_fetchone("SELECT COALESCE(points,0) AS p FROM users WHERE id=?", (uid,)) or {}).get("p",0)
    price = get_upload_price() or 1
    rem_str = f"{rem:.1f} ساعة" if rem is not None else "غير محددة"
    text  = (
        f"⏰ <b>تمديد مدة البوت: {he(p['name'])}</b>\n\n"
        f"📊 المدة المتبقية: <b>{rem_str}</b>\n"
        f"⭐ نقاطك: <b>{pts}</b>\n"
        f"💡 كل {price} نقطة = {price * HOURS_PER_POINT} ساعة\n\n"
        "أرسل عدد الساعات التي تريد إضافتها أو /cancel."
    )
    set_pending(uid, {"type":"extend_project","project_id":project_id})
    _show(chat_id, message_id, text, back_main_kb())


@bot.message_handler(func=lambda m: get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="extend_project", content_types=["text"])
def receive_extend_project(message):
    if msg_seen(message): return
    uid=message.from_user.id; pending=get_pending(uid) or {}; pid=pending.get("project_id")
    text=(message.text or "").strip()
    if not text.isdigit() or int(text)<=0:
        bot.send_message(uid,"❌ أرسل عدداً موجباً من الساعات أو /cancel."); return
    hours=int(text); price=get_upload_price() or 1
    cost=max(price, hours//HOURS_PER_POINT)
    with _db_lock:
        pts=(db_fetchone("SELECT COALESCE(points,0) AS p FROM users WHERE id=?",(uid,)) or {}).get("p",0)
        if pts<cost:
            pop_pending(uid)
            bot.send_message(uid,f"❌ تحتاج <b>{cost}</b> نقطة. رصيدك: <b>{pts}</b>.",reply_markup=back_main_kb()); return
        db_execute("UPDATE users SET points=points-? WHERE id=? AND COALESCE(points,0)>=?",(cost,uid,cost))
    set_project_expiry(pid,hours); pop_pending(uid)
    proj=db_fetchone("SELECT name FROM projects WHERE id=?",(pid,))
    bot.send_message(uid,
        f"✅ تم تمديد <b>{he(proj['name'] if proj else '')}</b> بـ <b>{hours}</b> ساعة.\n"
        f"💳 خُصمت <b>{cost}</b> نقطة.", reply_markup=back_main_kb())


# ============================================================
# معالجات نصوص VIP + إعدادات
# ============================================================
@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="grant_vip_id", content_types=["text"])
def receive_grant_vip_id(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text.lstrip("-").isdigit(): bot.send_message(uid,"❌ id رقمي. أو /cancel.",reply_markup=back_admin_kb()); return
    target_id=int(text)
    set_pending(uid,{"type":"grant_vip_package","target_id":target_id})
    # عرض أزرار الباقات
    kb=types.InlineKeyboardMarkup(row_width=1)
    for pkg_key, pkg in VIP_PACKAGES.items():
        kb.add(types.InlineKeyboardButton(
            f"{pkg['emoji']} {pkg['label']} — {pkg['days']} يوم — {pkg['storage']//1024}KB",
            callback_data=f"adm_vip_grant_{pkg_key}_{target_id}"
        ))
    kb.add(types.InlineKeyboardButton("🔙 رجوع",callback_data="adm_panel"))
    bot.send_message(uid,
        f"✅ المستخدم: <code>{target_id}</code>\n\n💎 منح أي باقة؟",
        reply_markup=kb)


@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="edit_vip_text", content_types=["text"])
def receive_edit_vip_text(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text: bot.send_message(uid,"❌ فارغ. أو /cancel.",reply_markup=back_admin_kb()); return
    set_setting("vip_text",text); pop_pending(uid)
    bot.send_message(uid,"✅ تم تحديث نص صفحة VIP.",reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="edit_silver_text", content_types=["text"])
def receive_edit_silver_text(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text: bot.send_message(uid,"❌ فارغ.",reply_markup=back_admin_kb()); return
    set_setting("silver_text",text); pop_pending(uid)
    bot.send_message(uid,f"✅ تم تحديث نص الفضية: <b>{he(text)}</b>",reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="edit_gold_text", content_types=["text"])
def receive_edit_gold_text(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text: bot.send_message(uid,"❌ فارغ.",reply_markup=back_admin_kb()); return
    set_setting("gold_text",text); pop_pending(uid)
    bot.send_message(uid,f"✅ تم تحديث نص الذهبية: <b>{he(text)}</b>",reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="edit_diamond_text", content_types=["text"])
def receive_edit_diamond_text(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text: bot.send_message(uid,"❌ فارغ.",reply_markup=back_admin_kb()); return
    set_setting("diamond_text",text); pop_pending(uid)
    bot.send_message(uid,f"✅ تم تحديث نص الألماسية: <b>{he(text)}</b>",reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="set_side_token", content_types=["text"])
def receive_side_token(message):
    if msg_seen(message): return
    uid=message.from_user.id; token=(message.text or "").strip()
    if ":" not in token or len(token)<30:
        bot.send_message(uid,"❌ توكن غير صالح. أو /cancel.",reply_markup=back_admin_kb()); return
    set_setting("backup_side_token",token); pop_pending(uid)
    bot.send_message(uid,"✅ <b>تم حفظ التوكن.</b>\n\nأرسل الآن الـ <b>Chat ID</b>.",reply_markup=backup_dest_markup())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="set_side_chatid", content_types=["text"])
def receive_side_chatid(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip().lstrip("@")
    if not text.lstrip("-").isdigit():
        bot.send_message(uid,"❌ Chat ID يجب أن يكون رقماً.\nأو /cancel.",reply_markup=back_admin_kb()); return
    cid=int(text); set_setting("backup_side_chatid",cid); pop_pending(uid)
    bot.send_message(uid,f"✅ <b>Chat ID:</b> <code>{cid}</code>\n\nيمكنك الآن اختبار الإرسال.",reply_markup=backup_dest_markup())


# ============================================================
# الموافقة على البوت
# ============================================================
def approve_project(project_id: int) -> None:
    p = db_fetchone("SELECT * FROM projects WHERE id=?", (project_id,))
    if not p: return
    pending = db_fetchone("SELECT * FROM pending_uploads WHERE project_id=? ORDER BY id DESC LIMIT 1", (project_id,))
    if pending:
        try:
            fi   = bot.get_file(pending["telegram_file_id"])
            data = bot.download_file(fi.file_path)
            db_execute(
                "INSERT INTO project_files(project_id,filename,content,size_bytes) VALUES(?,?,?,?) "
                "ON CONFLICT(project_id,filename) DO UPDATE SET content=excluded.content,size_bytes=excluded.size_bytes,updated_at=CURRENT_TIMESTAMP",
                (project_id, pending["filename"], sqlite3.Binary(data), len(data)))
            db_execute("DELETE FROM pending_uploads WHERE id=?", (pending["id"],))
        except Exception as e:
            db_execute("UPDATE projects SET last_error=? WHERE id=?", (f"download failed: {e}", project_id))
            try: bot.send_message(p["user_id"], f"❌ فشل تحميل الملف: {e}")
            except: pass
            return

    db_execute("UPDATE projects SET approved=1 WHERE id=?", (project_id,))
    uid = p["user_id"]; vip = is_user_vip(uid)

    # ── تثبيت requirements.txt إذا وُجد في ملفات البوت ──
    req_row = db_fetchone(
        "SELECT content FROM project_files WHERE project_id=? AND filename='requirements.txt'",
        (project_id,))
    if req_row:
        def _auto_install_reqs(pid=project_id, user_id=uid):
            try:
                req_content = bytes(req_row["content"]).decode("utf-8", errors="replace")
                lines = req_content.splitlines()
                pkgs = [l.strip().split("==")[0].split(">=")[0].split("<=")[0].strip()
                        for l in lines if l.strip() and not l.strip().startswith("#")]
                ext_pkgs = [pk for pk in pkgs if pk and pk not in _STDLIB]
                if ext_pkgs:
                    r = subprocess.run([sys.executable,"-m","pip","install","--quiet"]+ext_pkgs,
                                       capture_output=True, text=True, timeout=120)
                    icon = "✅" if r.returncode == 0 else "⚠️"
                    out = (r.stdout+r.stderr)[-800:] or ""
                    try:
                        bot.send_message(user_id,
                            f"{icon} <b>تم تثبيت مكتبات requirements.txt</b>\n"
                            f"<code>{he(', '.join(ext_pkgs))}</code>"
                            + (f"\n<pre>{he(out)}</pre>" if out else ""))
                    except: pass
            except Exception as ex:
                log.warning("auto-install reqs failed for project %s: %s", pid, ex)
        threading.Thread(target=_auto_install_reqs, daemon=True).start()

    if vip:
        # VIP — استضافة دائمة
        db_execute("UPDATE projects SET vip_hosting=1, expires_at=NULL WHERE id=?", (project_id,))
        try: bot.send_message(uid, f"🎉 تمت الموافقة على <b>{he(p['name'])}</b>! 💎 VIP — استضافة دائمة.")
        except: pass
    else:
        # مجاني — ضبط المدة بناءً على النقاط
        pts   = (db_fetchone("SELECT COALESCE(points,0) AS p FROM users WHERE id=?", (uid,)) or {}).get("p", 0)
        price = get_upload_price() or 1
        if pts >= price:
            db_execute("UPDATE users SET points=points-? WHERE id=? AND COALESCE(points,0)>=?", (price, uid, price))
            hours = price * HOURS_PER_POINT
            set_project_expiry(project_id, hours)
            try: bot.send_message(uid,
                f"🎉 تمت الموافقة على <b>{he(p['name'])}</b>!\n"
                f"⏱ مدة التشغيل: <b>{hours}</b> ساعة (خُصمت <b>{price}</b> نقطة).")
            except: pass
        else:
            # لا نقاط كافية — منح مدة افتراضية مجانية
            set_project_expiry(project_id, DEFAULT_GRACE_HOURS)
            try: bot.send_message(uid,
                f"🎉 تمت الموافقة على <b>{he(p['name'])}</b>!\n"
                f"⚠️ نقاطك غير كافية — مُنحت <b>{DEFAULT_GRACE_HOURS} ساعة</b> مجانية.\n"
                "💡 احصل على نقاط لتمديد مدة البوت.")
            except: pass

    ok, msg = manager.start_project(project_id)
    log.info("Approved project %s — %s (%s)", project_id, ok, msg)
    if get_backup_on_bot_upload(): trigger_backup_async("bot_upload")


# ============================================================
# صفحات الأدمن والإحصائيات
# ============================================================
def show_admin_stats(chat_id, message_id=None):
    users_total  = db_fetchone("SELECT COUNT(*) AS c FROM users")["c"]
    users_banned = db_fetchone("SELECT COUNT(*) AS c FROM users WHERE banned=1")["c"]
    users_vip    = db_fetchone("SELECT COUNT(*) AS c FROM users WHERE is_vip=1")["c"]
    proj_total   = db_fetchone("SELECT COUNT(*) AS c FROM projects")["c"]
    proj_appr    = db_fetchone("SELECT COUNT(*) AS c FROM projects WHERE approved=1")["c"]
    running      = sum(1 for hp in manager.processes.values() if hp.is_alive())
    fs           = db_fetchone("SELECT COALESCE(SUM(size_bytes),0) AS s FROM project_files")["s"] or 0
    db_size      = os.path.getsize(DB_PATH) if os.path.exists(DB_PATH) else 0
    bfiles       = [f for f in os.listdir(BACKUP_DIR) if f.startswith("backup_") and f.endswith(".zip")] if os.path.isdir(BACKUP_DIR) else []
    bs           = sum(os.path.getsize(os.path.join(BACKUP_DIR,f)) for f in bfiles)
    mode         = get_backup_bot_mode(); dest_lbl = "البوت الأساسي" if mode=="main" else f"بوت جانبي"
    secs         = get_backup_interval_seconds()
    if secs<3600: disp=f"{secs//60} دقيقة"
    elif secs<86400: disp=f"{secs//3600} ساعة"
    else: disp=f"{secs//86400} يوم"
    text = (
        "📊 <b>إحصائيات النظام</b>\n\n"
        f"👥 المستخدمون: <b>{users_total}</b> (محظور: {users_banned} | VIP: {users_vip})\n"
        f"🤖 البوتات: <b>{proj_total}</b> (معتمد: {proj_appr})\n"
        f"🔋 يعمل الآن: <b>{running}</b>\n"
        f"💾 حجم الملفات: <b>{_fmt(fs)}</b>\n"
        f"🗄️ حجم DB: <b>{_fmt(db_size)}</b>\n\n"
        f"💾 <b>النسخ الاحتياطية:</b>\n"
        f"  عدد النسخ: <b>{len(bfiles)}</b> — حجمها: <b>{_fmt(bs)}</b>\n"
        f"  التلقائي: <b>{'🟢 مفعّل' if get_auto_backup_enabled() else '🔴 معطّل'}</b> — فترة: <b>{disp}</b>\n"
        f"  📤 الوجهة: <b>{dest_lbl}</b>\n"
        f"  ☁️ GCS: <b>{'✅ '+GCS_BUCKET if GCS_BUCKET else '❌ غير مضبوط'}</b>\n"
    )
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(types.InlineKeyboardButton("💾 نسخ الآن", callback_data="adm_backup_now"),
           types.InlineKeyboardButton("⚙️ إعدادات",  callback_data="adm_backup_settings"))
    kb.add(types.InlineKeyboardButton("👤 المستخدمون", callback_data="adm_users"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_panel"))
    _show(chat_id, message_id, text, kb)


def show_transfers_log(chat_id, message_id=None):
    rows = db_fetchall(
        "SELECT tl.id,tl.sender_id,tl.receiver_id,tl.amount,tl.fee,tl.created_at,"
        "s.first_name AS s_name,r.first_name AS r_name "
        "FROM transfer_logs tl "
        "LEFT JOIN users s ON s.id=tl.sender_id "
        "LEFT JOIN users r ON r.id=tl.receiver_id "
        "ORDER BY tl.id DESC LIMIT 50"
    )
    if not rows: _show(chat_id,message_id,"🔄 <b>لا توجد تحويلات بعد.</b>",back_admin_kb()); return
    lines=[f"🔄 <b>آخر {len(rows)} عملية تحويل:</b>\n"]
    for r in rows:
        lines.append(
            f"━━━━━━━━━━━━━\n"
            f"💎 <b>{r['amount']}</b> نقطة | عمولة: {r['fee']}\n"
            f"📤 من: {he(r['s_name'] or '')} (<code>{r['sender_id']}</code>)\n"
            f"📥 إلى: {he(r['r_name'] or '')} (<code>{r['receiver_id']}</code>)\n"
            f"🕐 <code>{r['created_at']}</code>"
        )
    text="\n".join(lines)
    if len(text)>4000: text=text[:3990]+"\n…"
    _show(chat_id,message_id,text,back_admin_kb())


def show_pending_users(chat_id, message_id=None):
    rows=db_fetchall("SELECT id,first_name,username FROM users WHERE approved=0 AND banned=0")
    if not rows: _show(chat_id,message_id,"✅ لا توجد طلبات تفعيل.",back_admin_kb()); return
    kb=types.InlineKeyboardMarkup(row_width=2)
    for r in rows[:20]:
        n=he((r["first_name"] or r["username"] or str(r["id"]))[:20])
        kb.add(types.InlineKeyboardButton(f"✅ {n}",callback_data=f"adm_approve_user_{r['id']}"),
               types.InlineKeyboardButton(f"🚫 {n}",callback_data=f"adm_ban_user_{r['id']}"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع",callback_data="adm_panel"))
    _show(chat_id,message_id,f"👥 <b>طلبات التفعيل ({len(rows)}):</b>",kb)


def show_pending_projects(chat_id, message_id=None):
    rows=db_fetchall("SELECT p.id,p.name,p.user_id,u.first_name FROM projects p JOIN users u ON u.id=p.user_id WHERE p.approved=0")
    if not rows: _show(chat_id,message_id,"✅ لا توجد طلبات موافقة.",back_admin_kb()); return
    kb=types.InlineKeyboardMarkup(row_width=2)
    for r in rows[:20]:
        lbl=he(f"{r['name']} ({r['first_name'] or r['user_id']})")[:30]
        kb.add(types.InlineKeyboardButton(f"✅ {lbl}",callback_data=f"adm_approve_proj_{r['id']}"),
               types.InlineKeyboardButton(f"❌ {lbl}",callback_data=f"adm_reject_proj_{r['id']}"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع",callback_data="adm_panel"))
    _show(chat_id,message_id,f"✅ <b>طلبات الموافقة ({len(rows)}):</b>",kb)


def show_all_users(chat_id, message_id=None):
    rows=db_fetchall("SELECT id,first_name,username,approved,banned,is_vip,vip_package FROM users ORDER BY id DESC LIMIT 50")
    if not rows: _show(chat_id,message_id,"لا يوجد مستخدمون.",back_admin_kb()); return
    lines=["👤 <b>المستخدمون (آخر 50):</b>\n"]
    for r in rows:
        st="🚫" if r["banned"] else ("✅" if r["approved"] else "⏳")
        pkg=r.get("vip_package",""); vip_mark=""
        if r.get("is_vip"):
            emoji=VIP_PACKAGES.get(pkg,{}).get("emoji","💎")
            vip_mark=emoji
        un=f"@{r['username']}" if r["username"] else ""
        lines.append(f"{st}{vip_mark} <code>{r['id']}</code> {he(r['first_name'] or '')} {he(un)}")
    _show(chat_id,message_id,"\n".join(lines),back_admin_kb())


def show_admin_users_list(chat_id, message_id=None, page=0):
    per_page = 12
    offset = page * per_page
    total_row = db_fetchone("SELECT COUNT(*) AS c FROM users") or {}
    total = total_row.get("c", 0)
    rows = db_fetchall(
        "SELECT id,first_name,username,approved,banned,is_vip,vip_package FROM users ORDER BY id DESC LIMIT ? OFFSET ?",
        (per_page + 1, offset))
    has_next = len(rows) > per_page
    rows = rows[:per_page]
    if not rows and page == 0:
        _show(chat_id, message_id, "👤 لا يوجد مستخدمون.", back_admin_kb()); return
    kb = types.InlineKeyboardMarkup(row_width=2)
    for r in rows:
        st = "🚫" if r["banned"] else ("✅" if r["approved"] else "⏳")
        vip_mark = VIP_PACKAGES.get(r.get("vip_package",""),{}).get("emoji","💎") if r.get("is_vip") else ""
        name = (r.get("first_name") or "").strip() or "—"
        un = f"/@{r['username']}" if r.get("username") else ""
        label = f"{st}{vip_mark} {name}{un} [{r['id']}]"
        kb.add(types.InlineKeyboardButton(label[:40], callback_data=f"adm_user_profile_{r['id']}_{page}"))
    nav = []
    if page > 0:
        nav.append(types.InlineKeyboardButton("◀️ السابق", callback_data=f"adm_users_page_{page-1}"))
    if has_next:
        nav.append(types.InlineKeyboardButton("التالي ▶️", callback_data=f"adm_users_page_{page+1}"))
    if nav: kb.row(*nav)
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_user_settings"))
    _show(chat_id, message_id,
          f"👤 <b>المستخدمون</b> — الكل: <b>{total}</b>\n📄 الصفحة {page+1}", kb)


def show_admin_user_profile(chat_id, message_id, target_id, back_page=0):
    row = db_fetchone(
        "SELECT id,first_name,username,approved,banned,COALESCE(points,0) AS points,"
        "created_at,referred_by,is_vip,vip_package,vip_expires_at FROM users WHERE id=?", (target_id,))
    if not row:
        bot.send_message(chat_id, f"❌ لا يوجد مستخدم: <code>{target_id}</code>", reply_markup=back_admin_kb()); return
    proj_total = db_fetchone("SELECT COUNT(*) AS c FROM projects WHERE user_id=?", (target_id,))["c"]
    proj_appr  = db_fetchone("SELECT COUNT(*) AS c FROM projects WHERE user_id=? AND approved=1", (target_id,))["c"]
    rc = 0; plines = []
    for p in db_fetchall("SELECT id,name,approved FROM projects WHERE user_id=? ORDER BY id", (target_id,)):
        r2 = manager.is_running(p["id"]); rc += r2
        st = "🟢 يعمل" if r2 else ("🟡 معتمد" if p["approved"] else "🔴 بانتظار")
        plines.append(f"   ▫️ <code>#{p['id']}</code> — <b>{he(p['name'])}</b> — {st}")
    refs = db_fetchone("SELECT COUNT(*) AS c FROM users WHERE referred_by=?", (target_id,))["c"]
    fname = (row.get("first_name") or "").strip() or "—"
    uname = (row.get("username") or "").strip()
    uname_disp = f"@{he(uname)}" if uname else "—"
    stat = " | ".join((["🚫 محظور"] if row.get("banned") else []) + (["✅ مفعّل"] if row.get("approved") else ["⏳ بانتظار"]))
    ref_disp = f"<code>{row['referred_by']}</code>" if row.get("referred_by") else "لا يوجد"
    pkg = row.get("vip_package","")
    plan = (f"VIP {VIP_PACKAGES.get(pkg,{}).get('label','💎')}" if row.get("is_vip") else "🆓 مجاني")
    vip_exp = ""
    if row.get("is_vip") and row.get("vip_expires_at"):
        vip_exp = f"\n💎 <b>VIP ينتهي:</b> <code>{row['vip_expires_at']}</code>"
    used = get_user_storage_used(target_id); limit = get_user_storage_limit(target_id)
    info = (
        "🗂️ <b>معلومات المستخدم</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"👤 <b>الاسم:</b> {he(fname)}\n"
        f"🔖 <b>اليوزر:</b> {uname_disp}\n"
        f"🆔 <b>الايدي:</b> <code>{target_id}</code>\n"
        f"📅 <b>تاريخ الدخول:</b> <code>{row.get('created_at','—')}</code>\n"
        f"⚙️ <b>الحالة:</b> {stat}\n"
        f"🔰 <b>النظام:</b> {plan}{vip_exp}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"💎 <b>النقاط:</b> <b>{row.get('points',0)}</b>\n"
        f"💾 <b>المساحة:</b> <b>{fmt_storage(used)}</b> / <b>{fmt_storage(limit)}</b>\n"
        f"🤖 <b>البوتات الكلي:</b> <b>{proj_total}</b>\n"
        f"✅ <b>المعتمدة:</b> <b>{proj_appr}</b>\n"
        f"🔋 <b>النشطة الآن:</b> <b>{rc}</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🔗 <b>الإحالات:</b> <b>{refs}</b>\n"
        f"👥 <b>دخل عبر إحالة:</b> {ref_disp}\n"
        "━━━━━━━━━━━━━━━━━━"
    )
    if plines: info += "\n📋 <b>بوتاته:</b>\n" + "\n".join(plines)
    else:       info += "\n📋 <b>بوتاته:</b> لا يوجد"
    is_banned = bool(row.get("banned")); is_vip = bool(row.get("is_vip"))
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("🚫 حظر" if not is_banned else "✅ فك الحظر",
                                   callback_data=f"adm_uinfo_ban2_{target_id}_{back_page}" if not is_banned else f"adm_uinfo_unban2_{target_id}_{back_page}"),
        types.InlineKeyboardButton("❌ إلغاء VIP" if is_vip else "💎 منح VIP",
                                   callback_data=f"adm_uinfo_cancel_vip_{target_id}_{back_page}" if is_vip else f"adm_uinfo_grant_vip_{target_id}_{back_page}"),
    )
    kb.add(
        types.InlineKeyboardButton("➕ إضافة نقاط",  callback_data=f"adm_uinfo_add_pts_{target_id}_{back_page}"),
        types.InlineKeyboardButton("➖ خصم نقاط",    callback_data=f"adm_uinfo_deduct_{target_id}"),
    )
    kb.add(types.InlineKeyboardButton("🤖 بوتاته",  callback_data=f"adm_uinfo_bots_{target_id}_{back_page}"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع للقائمة", callback_data=f"adm_users_page_{back_page}"))
    _show(chat_id, message_id, info, kb)


def show_all_projects(chat_id, message_id=None, page=0):
    per_page = 10
    offset = page * per_page
    rows = db_fetchall(
        "SELECT p.id,p.name,p.user_id,p.approved,u.first_name,u.username "
        "FROM projects p LEFT JOIN users u ON u.id=p.user_id "
        "ORDER BY p.id DESC LIMIT ? OFFSET ?", (per_page+1, offset))
    has_next = len(rows) > per_page
    rows = rows[:per_page]
    if not rows and page == 0:
        _show(chat_id, message_id, "🤖 لا توجد بوتات.", back_admin_kb())
        return
    total = db_fetchone("SELECT COUNT(*) AS c FROM projects")["c"]
    kb = types.InlineKeyboardMarkup(row_width=1)
    for r in rows:
        st = "🟢" if manager.is_running(r["id"]) else ("🟡" if r["approved"] else "🔴")
        uname = r.get("username") or r.get("first_name") or f"uid:{r['user_id']}"
        label = f"{st} {r['name']} — @{uname}" if r.get("username") else f"{st} {r['name']} — {uname}"
        kb.add(types.InlineKeyboardButton(label[:60], callback_data=f"proj_view_{r['id']}"))
    # أزرار التنقل بين الصفحات
    nav = []
    if page > 0:
        nav.append(types.InlineKeyboardButton("◀️ السابق", callback_data=f"adm_proj_page_{page-1}"))
    if has_next:
        nav.append(types.InlineKeyboardButton("التالي ▶️", callback_data=f"adm_proj_page_{page+1}"))
    if nav: kb.row(*nav)
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_panel"))
    _show(chat_id, message_id,
          f"🤖 <b>كل البوتات</b> — إجمالي: <b>{total}</b>\n"
          f"📄 الصفحة {page+1}", kb)


def show_help(chat_id, message_id=None, uid=None):
    text = "🆘 <b>دليل الاستخدام — زربوت</b>\n\n" + get_help_text()
    kb = types.InlineKeyboardMarkup(row_width=1)
    if uid and is_admin(uid):
        kb.add(types.InlineKeyboardButton("✏️ تعديل نص المساعدة", callback_data="adm_edit_help_text"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="back_main"))
    _show(chat_id, message_id, text, kb)


def show_instructions(chat_id, message_id=None, uid=None):
    text = get_instructions_text()
    kb = types.InlineKeyboardMarkup(row_width=1)
    if uid and is_admin(uid):
        kb.add(types.InlineKeyboardButton("✏️ تعديل التعليمات", callback_data="adm_edit_instructions"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="back_main"))
    _show(chat_id, message_id, text, kb)


def show_my_account(chat_id, uid, message_id=None):
    row = db_fetchone(
        "SELECT id,first_name,username,approved,banned,COALESCE(points,0) AS points,"
        "created_at,referred_by,is_vip,vip_expires_at,vip_package FROM users WHERE id=?", (uid,))
    if not row:
        ensure_user_by_id(uid)
        row = db_fetchone("SELECT id,first_name,username,approved,banned,COALESCE(points,0) AS points,"
                          "created_at,referred_by,is_vip,vip_expires_at,vip_package FROM users WHERE id=?", (uid,))
    proj_total = db_fetchone("SELECT COUNT(*) AS c FROM projects WHERE user_id=?", (uid,))["c"]
    proj_appr  = db_fetchone("SELECT COUNT(*) AS c FROM projects WHERE user_id=? AND approved=1", (uid,))["c"]
    running_c  = 0; plines = []
    for p in db_fetchall("SELECT id,name,approved,expires_at,vip_hosting FROM projects WHERE user_id=? ORDER BY id", (uid,)):
        r = manager.is_running(p["id"]); running_c += r
        st = "🟢 يعمل" if r else ("🟡 معتمد" if p["approved"] else "🔴 بانتظار")
        if p.get("vip_hosting"): rem_str = " ⭐VIP"
        else:
            rem = get_project_remaining_hours(p["id"])
            rem_str = f" ⏱{rem:.0f}h" if rem is not None else " ⏱؟"
        plines.append(f"   ▫️ <code>#{p['id']}</code> — <b>{he(p['name'])}</b> — {st}{rem_str}")

    refs  = db_fetchone("SELECT COUNT(*) AS c FROM users WHERE referred_by=?", (uid,))["c"]
    fname = (row.get("first_name") or "").strip() or "—"
    uname = (row.get("username") or "").strip()
    uname_disp = f"@{he(uname)}" if uname else "—"
    stat_parts = []
    if row.get("banned"): stat_parts.append("🚫 محظور")
    if row.get("approved"): stat_parts.append("✅ مفعّل")
    else: stat_parts.append("⏳ بانتظار التفعيل")
    stat = " | ".join(stat_parts)
    ref_disp = f"<code>{row['referred_by']}</code>" if row.get("referred_by") else "لا يوجد"
    plan = get_plan_label(uid)
    vip_exp = ""
    if row.get("is_vip") and row.get("vip_expires_at"):
        vip_exp = f"\n💎 <b>VIP ينتهي:</b> <code>{row['vip_expires_at']}</code>"

    used  = get_user_storage_used(uid)
    limit = get_user_storage_limit(uid)

    info = (
        "🗂️ <b>معلومات حسابك</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"👤 <b>الاسم:</b> {he(fname)}\n"
        f"🔖 <b>اليوزر:</b> {uname_disp}\n"
        f"🆔 <b>الايدي:</b> <code>{uid}</code>\n"
        f"📅 <b>تاريخ الدخول:</b> <code>{row.get('created_at','—')}</code>\n"
        f"⚙️ <b>الحالة:</b> {stat}\n"
        f"🔰 <b>نظامي:</b> {plan}{vip_exp}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"💎 <b>النقاط:</b> <b>{row.get('points',0)}</b>\n"
        f"💾 <b>المساحة:</b> <b>{fmt_storage(used)}</b> / <b>{fmt_storage(limit)}</b>\n"
        f"🤖 <b>البوتات الكلي:</b> <b>{proj_total}</b>\n"
        f"✅ <b>المعتمدة:</b> <b>{proj_appr}</b>\n"
        f"🔋 <b>النشطة الآن:</b> <b>{running_c}</b>\n"
        f"🪫 <b>المتوقفة:</b> <b>{max(proj_total-running_c,0)}</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🔗 <b>الإحالات:</b> <b>{refs}</b>\n"
        f"👥 <b>دخل عبر إحالة:</b> {ref_disp}\n"
        "━━━━━━━━━━━━━━━━━━"
    )
    if plines: info += "\n📋 <b>بوتاتك:</b>\n" + "\n".join(plines)
    else:      info += "\n📋 <b>بوتاتك:</b> لا يوجد"
    _show(chat_id, message_id, info, back_main_kb())


def show_user_stats(chat_id, uid, message_id):
    rows=db_fetchall("SELECT id FROM projects WHERE user_id=?",(uid,))
    total=len(rows); running=sum(1 for r in rows if manager.is_running(r["id"]))
    used=get_user_storage_used(uid); limit=get_user_storage_limit(uid)
    kb=types.InlineKeyboardMarkup()
    kb.add(types.InlineKeyboardButton("🔙 رجوع",callback_data="back_main"))
    _show(chat_id,message_id,
        f"📊 <b>إحصائياتك</b>\n\n📦 البوتات: <b>{total}</b>\n⚡ تعمل: <b>{running}</b>\n"
        f"💾 المساحة: <b>{fmt_storage(used)}</b> / <b>{fmt_storage(limit)}</b>", kb)


def start_transfer_points(chat_id, uid, message_id):
    fee=get_transfer_fee()
    set_pending(uid,{"type":"transfer_recipient"})
    text = (
        "💸 <b>قسم تحويل النقاط:</b>\n\n"
        "أرسل <b>id</b> المستلم 🎁\n\n"
        f"⚠️ أقل عدد يمكن تحويله: <b>5</b>\n"
        f"⚠️ عمولة التحويل: <b>{fee}</b> نقطة\n\n"
        "أو /cancel للإلغاء."
    )
    _show(chat_id,message_id,text,back_main_kb())


@bot.message_handler(func=lambda m: get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="transfer_recipient", content_types=["text"])
def receive_transfer_recipient(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text.lstrip("-").isdigit(): bot.send_message(uid,"❌ ارسل id رقمي. أو /cancel."); return
    rid=int(text)
    if rid==uid: bot.send_message(uid,"❌ لا تحويل لنفسك."); return
    rec=db_fetchone("SELECT id,banned FROM users WHERE id=?",(rid,))
    if not rec: bot.send_message(uid,"❌ المستخدم غير موجود."); return
    if rec.get("banned"): bot.send_message(uid,"❌ لا تحويل لمحظور."); return
    set_pending(uid,{"type":"transfer_amount","recipient_id":rid})
    bot.send_message(uid,"❄️ ارسل عدد النقاط:")


@bot.message_handler(func=lambda m: get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="transfer_amount", content_types=["text"])
def receive_transfer_amount(message):
    if msg_seen(message): return
    uid=message.from_user.id; pending=get_pending(uid) or {}
    rid=pending.get("recipient_id"); text=(message.text or "").strip()
    if not text.isdigit() or int(text)<5: bot.send_message(uid,"❌ أرسل عدداً ≥ 5."); return
    amount=int(text); fee=get_transfer_fee(); total=amount+fee
    with _db_lock:
        pts=(db_fetchone("SELECT COALESCE(points,0) AS p FROM users WHERE id=?",(uid,)) or {}).get("p",0)
        if pts<total: pop_pending(uid); bot.send_message(uid,f"❌ رصيدك {pts} غير كافٍ. تحتاج {total}."); return
        db_execute("UPDATE users SET points=points-? WHERE id=? AND COALESCE(points,0)>=?",(total,uid,total))
        db_execute("UPDATE users SET points=COALESCE(points,0)+? WHERE id=?",(amount,rid))
        db_execute("INSERT INTO transfer_logs(sender_id,receiver_id,amount,fee) VALUES(?,?,?,?)",(uid,rid,amount,fee))
    pop_pending(uid)
    # معلومات المرسل
    sender_row = db_fetchone("SELECT first_name,username,COALESCE(points,0) AS p FROM users WHERE id=?", (uid,))
    s_name = (sender_row.get("first_name") or "").strip() if sender_row else ""
    s_user = sender_row.get("username","") if sender_row else ""
    s_lbl  = f"{he(s_name)}" + (f" (@{he(s_user)})" if s_user else "") + f" <code>{uid}</code>"
    s_bal  = (sender_row.get("p") or 0) if sender_row else 0
    # معلومات المستلم
    recv_row = db_fetchone("SELECT first_name,username,COALESCE(points,0) AS p FROM users WHERE id=?", (rid,))
    r_name = (recv_row.get("first_name") or "").strip() if recv_row else ""
    r_user = recv_row.get("username","") if recv_row else ""
    r_lbl  = f"{he(r_name)}" + (f" (@{he(r_user)})" if r_user else "") + f" <code>{rid}</code>"
    r_bal  = (recv_row.get("p") or 0) if recv_row else 0
    # رسالة للمرسل
    bot.send_message(uid,
        f"✅ <b>تم التحويل بنجاح</b>\n\n"
        f"💎 المبلغ المُرسَل: <b>{amount}</b> نقطة\n"
        f"💸 العمولة: <b>{fee}</b> نقطة\n"
        f"📤 إلى: {r_lbl}\n"
        f"💰 رصيدك الآن: <b>{s_bal}</b> نقطة")
    # رسالة للمستلم
    try:
        bot.send_message(rid,
            f"🎁 <b>استلمت نقاطاً!</b>\n\n"
            f"💎 المبلغ: <b>{amount}</b> نقطة\n"
            f"📥 من: {s_lbl}\n"
            f"💰 رصيدك الآن: <b>{r_bal}</b> نقطة")
    except: pass


# ─── إذاعة ───
@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="broadcast", content_types=["text"])
def receive_broadcast(message):
    if msg_seen(message): return
    pop_pending(message.from_user.id); text=message.text
    rows=db_fetchall("SELECT id FROM users WHERE banned=0"); ok=0; fail=0
    bot.send_message(message.chat.id,f"📤 إرسال إلى {len(rows)} مستخدم…")
    for r in rows:
        try: bot.send_message(r["id"],f"🖼📢إعلان من المطور:\n\n{he(text)}"); ok+=1; time.sleep(0.05)
        except: fail+=1
    bot.send_message(message.chat.id,f"✅ نجح {ok} / فشل {fail}",reply_markup=back_admin_kb())


# ─── إعدادات الأدمن ───
def start_set_upload_price(chat_id,uid):
    set_pending(uid,{"type":"set_upload_price"})
    bot.send_message(chat_id,f"💰 السعر الحالي: <b>{get_upload_price()}</b>\nأرسل العدد الجديد (0=مجاني). أو /cancel.",reply_markup=back_admin_kb())

def start_set_max_file_size(chat_id, uid):
    set_pending(uid, {"type":"set_max_file_size"})
    bot.send_message(chat_id,
        f"📁 <b>حجم ملف البوت الأقصى</b>\n\n"
        f"الحالي: <b>{get_max_file_size_mb()} MB</b>\n\n"
        "أرسل الحجم الجديد بالميجابايت (1–200). أو /cancel.",
        reply_markup=back_admin_kb())

def start_set_free_storage(chat_id, uid):
    set_pending(uid, {"type":"set_free_storage"})
    bot.send_message(chat_id,
        f"💾 <b>مساحة التخزين للخطة المجانية</b>\n\n"
        f"الحالية: <b>{get_free_storage_kb()} KB</b>\n\n"
        "أرسل المساحة الجديدة بالكيلوبايت (مثلاً 100 = 100KB). أو /cancel.",
        reply_markup=back_admin_kb())

def start_set_transfer_fee(chat_id,uid):
    set_pending(uid,{"type":"set_transfer_fee"})
    bot.send_message(chat_id,f"💸 العمولة الحالية: <b>{get_transfer_fee()}</b>\nأرسل العدد الجديد. أو /cancel.",reply_markup=back_admin_kb())

def start_set_force_channel(chat_id,uid):
    set_pending(uid,{"type":"set_force_channel"})
    bot.send_message(chat_id,f"📢 القناة الحالية: <code>{he(get_force_channel() or 'لا يوجد')}</code>\n\nأرسل @channel أو off. أو /cancel.",reply_markup=back_admin_kb())

def start_ban_by_id(chat_id,uid):
    set_pending(uid,{"type":"admin_ban_user"})
    bot.send_message(chat_id,"🚫 أرسل id المستخدم للحظر. أو /cancel.",reply_markup=back_admin_kb())

def start_unban_by_id(chat_id,uid):
    set_pending(uid,{"type":"admin_unban_user"})
    bot.send_message(chat_id,"✅ أرسل id المستخدم لرفع الحظر. أو /cancel.",reply_markup=back_admin_kb())

def start_user_info(chat_id,uid):
    set_pending(uid,{"type":"admin_user_info"})
    bot.send_message(chat_id,"🪪 أرسل id المستخدم. أو /cancel.",reply_markup=back_admin_kb())

def start_create_gift_link(chat_id,uid):
    set_pending(uid,{"type":"gift_points"})
    bot.send_message(chat_id,"🎁 <b>رابط هدية نقاط</b>\n\n🔢 الخطوة 1/3: أرسل عدد النقاط. أو /cancel.",reply_markup=back_admin_kb())

def start_grant_vip(chat_id,uid):
    set_pending(uid,{"type":"grant_vip_id"})
    bot.send_message(chat_id,"💎 <b>منح VIP</b>\n\nأرسل id المستخدم. أو /cancel.",reply_markup=back_admin_kb())

def show_edit_vip_menu(chat_id, message_id=None):
    kb=types.InlineKeyboardMarkup(row_width=1)
    kb.add(types.InlineKeyboardButton("✏️ نص صفحة VIP الرئيسية",callback_data="adm_edit_vip_text"))
    kb.add(types.InlineKeyboardButton("🪙 نص الباقة الفضية",    callback_data="adm_edit_silver_text"))
    kb.add(types.InlineKeyboardButton("🎫 نص الباقة الذهبية",  callback_data="adm_edit_gold_text"))
    kb.add(types.InlineKeyboardButton("💎 نص الباقة الألماسية",callback_data="adm_edit_diamond_text"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع",callback_data="adm_panel"))
    _show(chat_id,message_id,"✏️ <b>تعديل نصوص VIP والباقات:</b>",kb)


@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="change_token", content_types=["text"])
def receive_change_token(message):
    if msg_seen(message): return
    uid = message.from_user.id; text = (message.text or "").strip()
    if ":" not in text or not text.split(":")[0].isdigit():
        bot.send_message(uid, "❌ توكن غير صالح. يجب أن يكون بالشكل: 123456:ABC... أو /cancel.", reply_markup=back_admin_kb()); return

    pending = get_pending(uid) or {}
    project_id = pending.get("project_id")
    pop_pending(uid)

    # إذا كان التوكن لمشروع مستخدم — نبحث عنه في ملف الكود ونستبدله
    if project_id:
        proj = db_fetchone("SELECT main_file FROM projects WHERE id=?", (project_id,))
        if proj:
            mf_row = db_fetchone(
                "SELECT content FROM project_files WHERE project_id=? AND filename=?",
                (project_id, proj["main_file"]))
            if mf_row:
                old_code = bytes(mf_row["content"]).decode("utf-8", errors="replace")
                # البحث عن أي متغير يشبه التوكن وتبديله
                new_code = re.sub(
                    r"(BOT_TOKEN\s*=\s*['\"])([0-9]+:[A-Za-z0-9_\-]+)(['\"])",
                    lambda m2: m2.group(1) + text + m2.group(3),
                    old_code)
                if new_code == old_code:
                    # لم يُعثر على المتغير — نضيف في أول سطر
                    new_code = f"BOT_TOKEN = '{text}'\n" + old_code
                new_data = new_code.encode("utf-8")
                db_execute(
                    "UPDATE project_files SET content=?, size_bytes=?, updated_at=CURRENT_TIMESTAMP "
                    "WHERE project_id=? AND filename=?",
                    (sqlite3.Binary(new_data), len(new_data), project_id, proj["main_file"]))
                bot.send_message(uid,
                    f"✅ <b>تم تغيير التوكن في الكود!</b>\n\n"
                    f"📄 البوت: <code>#{project_id}</code>\n"
                    f"🔑 التوكن الجديد: <code>{he(text)}</code>\n\n"
                    "▶️ أعد تشغيل البوت لتطبيق التغيير.",
                    reply_markup=back_admin_kb())
                return

    # التوكن للبوت الرئيسي — نعدّل الملف الحالي مباشرةً
    bot_file = os.path.abspath(__file__)
    try:
        with open(bot_file, "r", encoding="utf-8") as f:
            src = f.read()
        new_src = re.sub(
            r"(BOT_TOKEN\s*=\s*['\"])([0-9]+:[A-Za-z0-9_\-]+)(['\"])",
            lambda m2: m2.group(1) + text + m2.group(3),
            src)
        if new_src == src:
            bot.send_message(uid,
                "⚠️ لم يُعثر على <code>BOT_TOKEN</code> في الملف.\n"
                f"التوكن الجديد محفوظ يدوياً:\n<code>{he(text)}</code>",
                reply_markup=back_admin_kb())
            return
        with open(bot_file, "w", encoding="utf-8") as f:
            f.write(new_src)
        bot.send_message(uid,
            f"✅ <b>تم تغيير توكن البوت الرئيسي!</b>\n\n"
            f"🔑 التوكن الجديد: <code>{he(text)}</code>\n\n"
            "⚠️ أعد تشغيل البوت لتطبيق التغيير.",
            reply_markup=back_admin_kb())
    except Exception as e:
        bot.send_message(uid, f"❌ فشل تعديل الملف: <code>{he(str(e))}</code>", reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="add_pts_amount", content_types=["text"])
def receive_add_pts_amount(message):
    if msg_seen(message): return
    uid = message.from_user.id; p = get_pending(uid) or {}; text = (message.text or "").strip()
    if not text.isdigit() or int(text) <= 0:
        bot.send_message(uid, "❌ أرسل رقماً موجباً. أو /cancel.", reply_markup=back_admin_kb()); return
    target_id = p.get("target_id"); amount = int(text); back_pg = p.get("back_page", 0)
    db_execute("UPDATE users SET points=COALESCE(points,0)+? WHERE id=?", (amount, target_id))
    new_pts = (db_fetchone("SELECT COALESCE(points,0) AS pts FROM users WHERE id=?", (target_id,)) or {}).get("pts", 0)
    pop_pending(uid)
    bot.send_message(uid,
        f"✅ تم إضافة <b>{amount}</b> نقطة للمستخدم <code>{target_id}</code>\n"
        f"رصيده الآن: <b>{new_pts}</b>",
        reply_markup=back_admin_kb())
    try: bot.send_message(target_id, f"🎁 تم إضافة <b>{amount}</b> نقطة لرصيدك من قِبل الإدارة.\nرصيدك الآن: <b>{new_pts}</b>")
    except: pass


@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="search_user_id", content_types=["text"])
def receive_search_user_id(message):
    if msg_seen(message): return
    uid = message.from_user.id; text = (message.text or "").strip().lstrip("@")
    if not text.lstrip("-").isdigit():
        bot.send_message(uid, "❌ أرسل ID رقمي صحيح. أو /cancel.", reply_markup=back_admin_kb()); return
    target = int(text)
    row = db_fetchone("SELECT id FROM users WHERE id=?", (target,))
    pop_pending(uid)
    if not row:
        bot.send_message(uid, f"❌ لا يوجد مستخدم بـ ID: <code>{target}</code>", reply_markup=back_admin_kb()); return
    show_admin_user_profile(uid, None, target, 0)


@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="deduct_pts_id", content_types=["text"])
def receive_deduct_pts_id(message):
    if msg_seen(message): return
    uid = message.from_user.id; text = (message.text or "").strip()
    if not text.lstrip("-").isdigit():
        bot.send_message(uid, "❌ أرسل ID رقمي صحيح. أو /cancel.", reply_markup=back_admin_kb()); return
    target_id = int(text)
    row = db_fetchone("SELECT COALESCE(points,0) AS pts FROM users WHERE id=?", (target_id,))
    if not row:
        bot.send_message(uid, "❌ المستخدم غير موجود.", reply_markup=back_admin_kb()); pop_pending(uid); return
    set_pending(uid, {"type": "deduct_pts_amount", "target_id": target_id, "current_pts": row.get("pts", 0)})
    bot.send_message(uid,
        f"➖ <b>خصم نقاط</b>\n\nالمستخدم: <code>{target_id}</code>\n"
        f"نقاطه الحالية: <b>{row.get('pts',0)}</b>\n\n"
        "أرسل عدد النقاط المراد خصمها. أو /cancel.",
        reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="deduct_pts_amount", content_types=["text"])
def receive_deduct_pts_amount(message):
    if msg_seen(message): return
    uid = message.from_user.id; p = get_pending(uid) or {}; text = (message.text or "").strip()
    if not text.isdigit() or int(text) <= 0:
        bot.send_message(uid, "❌ أرسل رقماً موجباً. أو /cancel.", reply_markup=back_admin_kb()); return
    target_id = p.get("target_id"); amount = int(text)
    cur_pts = p.get("current_pts", 0)
    new_pts = max(0, cur_pts - amount)
    db_execute("UPDATE users SET points=? WHERE id=?", (new_pts, target_id))
    pop_pending(uid)
    bot.send_message(uid,
        f"✅ تم خصم <b>{amount}</b> نقطة من <code>{target_id}</code>\n"
        f"قبل: <b>{cur_pts}</b> | بعد: <b>{new_pts}</b>",
        reply_markup=back_admin_kb())
    try: bot.send_message(target_id, f"⚠️ تم خصم <b>{amount}</b> نقطة من رصيدك من قِبل الإدارة.\nرصيدك الحالي: <b>{new_pts}</b>")
    except: pass

# ── معالج رسائل الذكاء الاصطناعي (دردشة) ──
@bot.message_handler(
    func=lambda m: (get_pending(m.from_user.id) or {}).get("type") == "ai_chat",
    content_types=["text"])
def receive_ai_chat(message):
    if msg_seen(message): return
    uid = message.from_user.id; text = (message.text or "").strip()
    if not text: return
    remaining = get_ai_chat_remaining(uid)
    if remaining <= 0:
        kb = types.InlineKeyboardMarkup()
        kb.add(types.InlineKeyboardButton("💎 ترقية VIP",  callback_data="vip_page"))
        kb.add(types.InlineKeyboardButton("🔙 رجوع",       callback_data="back_main"))
        pop_pending(uid)
        bot.send_message(uid,
            "⏰ <b>انتهت تجربتك المجانية لهذا اليوم!</b>\n\n"
            "💎 قم بترقية VIP لمتابعة الدردشة\n"
            "🔁 أو حاول غداً", reply_markup=kb)
        return
    p = get_pending(uid) or {}
    history = p.get("history", [])
    history.append({"role": "user", "parts": [{"text": text}]})
    bot.send_chat_action(uid, "typing")
    reply = call_gemini(history, _AI_SYSTEM_CHAT)
    if not reply:
        bot.send_message(uid, "❌ حدث خطأ في الاتصال بالذكاء الاصطناعي. حاول مرة أخرى.")
        return
    history.append({"role": "model", "parts": [{"text": reply}]})
    _use_ai_chat(uid)
    remaining_after = get_ai_chat_remaining(uid)
    set_pending(uid, {"type": "ai_chat", "history": history[-20:]})
    kb = types.InlineKeyboardMarkup()
    kb.add(types.InlineKeyboardButton("❌ إنهاء الدردشة", callback_data="ai_chat_end"))
    suffix = ""
    if remaining_after <= 0:
        suffix = "\n\n⏰ <i>انتهت رسائلك المجانية لهذا اليوم. عد غداً أو قم بترقية VIP 💎</i>"
        pop_pending(uid)
        kb = types.InlineKeyboardMarkup()
        kb.add(types.InlineKeyboardButton("💎 ترقية VIP",  callback_data="vip_page"))
        kb.add(types.InlineKeyboardButton("🔙 رجوع",       callback_data="back_main"))
    elif remaining_after <= 2:
        suffix = f"\n\n📊 <i>تبقى لك {remaining_after} رسائل اليوم</i>"
    bot.send_message(uid, reply + suffix, reply_markup=kb)


# ── معالج رسائل الذكاء الاصطناعي (تعديل البوت) ──
@bot.message_handler(
    func=lambda m: (get_pending(m.from_user.id) or {}).get("type") == "ai_edit",
    content_types=["text"])
def receive_ai_edit(message):
    if msg_seen(message): return
    uid = message.from_user.id; text = (message.text or "").strip()
    if not text: return
    p = get_pending(uid) or {}
    project_id = p.get("project_id")

    remaining = get_ai_edit_remaining(uid)
    if remaining <= 0:
        kb = types.InlineKeyboardMarkup()
        kb.add(types.InlineKeyboardButton("💎 ترقية VIP", callback_data="vip_page"))
        if project_id:
            kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data=f"proj_view_{project_id}"))
        pop_pending(uid)
        bot.send_message(uid,
            "⏰ <b>انتهت تجربتك المجانية لهذا اليوم!</b>\n🔁 حاول غداً أو قم بترقية VIP 💎",
            reply_markup=kb); return

    # جلب الكود الكامل للبوت من قاعدة البيانات
    current_code = ""
    main_filename = ""
    if project_id:
        proj = db_fetchone("SELECT main_file FROM projects WHERE id=?", (project_id,))
        if proj:
            main_filename = proj["main_file"]
            mf_row = db_fetchone(
                "SELECT content FROM project_files WHERE project_id=? AND filename=?",
                (project_id, main_filename))
            if mf_row:
                current_code = bytes(mf_row["content"]).decode("utf-8", errors="replace")

    if not current_code:
        bot.send_message(uid, "❌ لم يتم العثور على كود البوت. تأكد من رفع الملف الرئيسي.")
        pop_pending(uid); return

    # أرسل الكود كاملاً مع الطلب إلى DeepSeek
    prompt_user = (
        f"طلب التعديل: {text}\n\n"
        f"--- الكود الكامل للبوت ---\n{current_code}"
    )
    history = [{"role": "user", "parts": [{"text": prompt_user}]}]

    bot.send_chat_action(uid, "typing")
    wait_msg = bot.send_message(uid, "⏳ جاري تعديل الكود بالذكاء الاصطناعي...")
    reply = call_gemini(history, _AI_SYSTEM_EDIT)

    try: bot.delete_message(uid, wait_msg.message_id)
    except: pass

    if not reply:
        bot.send_message(uid, "❌ حدث خطأ في الاتصال. حاول مرة أخرى."); return

    # رفض الطلبات غير البرمجية
    if reply.strip().startswith("NO_CODE:"):
        kb = types.InlineKeyboardMarkup()
        if project_id:
            kb.add(types.InlineKeyboardButton("🔙 رجوع للبوت", callback_data=f"proj_view_{project_id}"))
        bot.send_message(uid,
            f"⚠️ {reply.replace('NO_CODE:', '').strip()}",
            reply_markup=kb)
        return  # لا تستهلك رصيد التعديل

    # استخراج الكود من داخل ``` ... ```
    import re as _re
    new_code = ""
    # محاولة 1: ```python\n...\n```
    code_match = _re.search(r"```python\s*\n([\s\S]+?)\n```", reply)
    if code_match:
        new_code = code_match.group(1).strip()
    else:
        # محاولة 2: أي كتلة كود ```...```
        code_match = _re.search(r"```(?:\w+)?\s*\n?([\s\S]+?)\n?```", reply)
        if code_match:
            new_code = code_match.group(1).strip()
        else:
            # محاولة 3: إذا كان الرد كله كود Python (يبدأ بـ import أو #)
            stripped = reply.strip()
            if stripped.startswith(("import ", "from ", "#!", "#!/", "# ", "BOT_TOKEN")):
                new_code = stripped

    if not new_code:
        kb = types.InlineKeyboardMarkup()
        if project_id:
            kb.add(types.InlineKeyboardButton("🔙 رجوع للبوت", callback_data=f"proj_view_{project_id}"))
        bot.send_message(uid,
            "⚠️ لم يتمكن الذكاء الاصطناعي من إنتاج الكود المعدّل.\n"
            "💡 حاول صياغة طلبك بشكل أكثر تفصيلاً، مثل:\n"
            "«أضف رسالة ترحيب في بداية أمر /start»",
            reply_markup=kb); return

    # تحقق بسيط من صحة الكود
    try:
        import ast as _ast
        _ast.parse(new_code)
    except SyntaxError as se:
        kb = types.InlineKeyboardMarkup()
        if project_id:
            kb.add(types.InlineKeyboardButton("🔙 رجوع للبوت", callback_data=f"proj_view_{project_id}"))
        bot.send_message(uid,
            f"❌ الكود الناتج يحتوي على خطأ نحوي (سطر {se.lineno}).\n"
            "حاول صياغة طلبك بشكل مختلف.",
            reply_markup=kb); return

    # حفظ الكود المعدّل في قاعدة البيانات
    new_data = new_code.encode("utf-8")
    db_execute(
        "UPDATE project_files SET content=?, size_bytes=?, updated_at=CURRENT_TIMESTAMP "
        "WHERE project_id=? AND filename=?",
        (sqlite3.Binary(new_data), len(new_data), project_id, main_filename))

    # توقف البوت إن كان يعمل حتى يُعاد تشغيله بالكود الجديد
    if project_id in manager.processes:
        try: manager.stop_project(project_id)
        except: pass

    _use_ai_edit(uid)
    pop_pending(uid)

    remaining_after = get_ai_edit_remaining(uid)
    suffix = (f"\n📊 <i>تبقى لك {remaining_after} استخدام اليوم</i>"
              if remaining_after > 0 else
              "\n⏰ <i>انتهت استخداماتك المجانية لهذا اليوم</i>")

    kb = types.InlineKeyboardMarkup()
    if project_id:
        kb.add(types.InlineKeyboardButton("▶️ تشغيل البوت", callback_data=f"proj_start_{project_id}"))
        kb.add(types.InlineKeyboardButton("🔙 رجوع للبوت", callback_data=f"proj_view_{project_id}"))
    kb.add(types.InlineKeyboardButton("🏠 القائمة الرئيسية", callback_data="back_main"))

    bot.send_message(uid,
        f"✅ <b>تم تعديل الكود بنجاح وحفظه!</b>\n\n"
        f"⚠️ <b>يرجى إعادة تشغيل البوت حتى تظهر التعديلات.</b>\n"
        f"اضغط على ▶️ تشغيل البوت أدناه."
        f"{suffix}",
        reply_markup=kb)


@bot.message_handler(func=lambda m: is_owner(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="add_sub_admin", content_types=["text"])
def receive_add_sub_admin(message):
    if msg_seen(message): return
    uid = message.from_user.id; text = (message.text or "").strip()
    if not text.lstrip("-").isdigit():
        bot.send_message(uid, "❌ أرسل ID رقمي صحيح. أو /cancel.", reply_markup=back_admin_kb()); return
    target = int(text)
    if target == ADMIN_ID:
        bot.send_message(uid, "⚠️ هذا هو المالك بالفعل.", reply_markup=back_admin_kb()); return
    # تأكد أن المستخدم مسجل
    row = db_fetchone("SELECT id, first_name FROM users WHERE id=?", (target,))
    if not row:
        db_execute("INSERT OR IGNORE INTO users(id, approved) VALUES(?,1)", (target,))
    ok = add_sub_admin(target, uid)
    name = (row or {}).get("first_name") or f"ID:{target}"
    pop_pending(uid)
    if ok:
        bot.send_message(uid, f"✅ تم رفع <b>{he(name)}</b> (<code>{target}</code>) أدمناً فرعياً.", reply_markup=back_admin_kb())
        try: bot.send_message(target, "🎉 تم ترقيتك إلى أدمن فرعي في البوت!")
        except: pass
    else:
        bot.send_message(uid, f"⚠️ {he(name)} (<code>{target}</code>) أدمن فرعي بالفعل.", reply_markup=back_admin_kb())


@bot.message_handler(func=lambda m: is_owner(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="set_ai_key", content_types=["text"])
def receive_set_ai_key(message):
    if msg_seen(message): return
    uid = message.from_user.id; text = (message.text or "").strip()
    if len(text) < 10:
        bot.send_message(uid, "❌ مفتاح غير صالح (قصير جداً). أو /cancel.", reply_markup=back_admin_kb()); return
    set_setting("gemini_api_key", text); pop_pending(uid)
    masked = f"...{text[-8:]}"
    bot.send_message(uid,
        f"✅ <b>تم حفظ مفتاح Gemini AI!</b>\n\n"
        f"🔑 المفتاح: <code>{masked}</code>\n\n"
        "الذكاء الاصطناعي (Gemini) يعمل الآن مجاناً 🚀",
        reply_markup=back_admin_kb())


@bot.message_handler(func=lambda m: is_owner(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="set_xo_chances", content_types=["text"])
def receive_set_xo_chances(message):
    if msg_seen(message): return
    uid = message.from_user.id; text = (message.text or "").strip()
    if not text.isdigit() or not (1 <= int(text) <= 10):
        bot.send_message(uid, "❌ أرسل رقماً بين 1 و 10. أو /cancel.", reply_markup=back_admin_kb()); return
    n = int(text)
    set_xo_chances(n); pop_pending(uid)
    bot.send_message(uid,
        f"✅ <b>تم تحديث فرص لعبة X~O!</b>\n\n"
        f"🎮 الفرص الجديدة: <b>{n} فرصة/يوم</b>\n\n"
        "سيُطبَّق على جميع المستخدمين فوراً.",
        reply_markup=back_admin_kb())


# ── معالجات رسائل المتجر (أدمن) ──
@bot.message_handler(
    func=lambda m: is_admin(m.from_user.id)
    and (get_pending(m.from_user.id) or {}).get("type") == "store_add_product",
    content_types=["text"])
def receive_store_add_product_text(message):
    if msg_seen(message): return
    uid  = message.from_user.id
    text = (message.text or "").strip()
    p    = get_pending(uid) or {}
    step = p.get("step", "name")
    if step == "name":
        if not text: bot.send_message(uid, "❌ الاسم فارغ. أعد الإرسال.", reply_markup=back_admin_kb()); return
        p2 = dict(p); p2["name"] = text; p2["step"] = "desc"
        set_pending(uid, p2)
        bot.send_message(uid, "✏️ الخطوة 2/4 — أرسل <b>وصف المنتج</b>. أو /cancel.", reply_markup=back_admin_kb())
    elif step == "desc":
        p2 = dict(p); p2["description"] = text; p2["step"] = "price"
        set_pending(uid, p2)
        bot.send_message(uid, "💰 الخطوة 3/4 — أرسل <b>السعر بالنقاط</b> (0 للمجاني). أو /cancel.", reply_markup=back_admin_kb())
    elif step == "price":
        if not text.isdigit():
            bot.send_message(uid, "❌ أرسل رقماً صحيحاً (0 فأكثر). أو /cancel.", reply_markup=back_admin_kb()); return
        p2 = dict(p); p2["price_points"] = int(text); p2["step"] = "cat"
        set_pending(uid, p2)
        cats = get_store_categories()
        kb_c = types.InlineKeyboardMarkup(row_width=2)
        for cat in cats:
            kb_c.add(types.InlineKeyboardButton(
                f"{cat['emoji']} {cat['name']}",
                callback_data=f"adm_store_pickcat_{cat['id']}"))
        bot.send_message(uid, "📁 الخطوة 4/4 — اختر <b>التصنيف</b>:", reply_markup=kb_c)
    elif step == "file":
        if text.strip() in ("-", "لا", "skip"):
            db_execute(
                "INSERT INTO store_products(name,description,category_id,price_points) VALUES(?,?,?,?)",
                (p.get("name","منتج"), p.get("description",""), p.get("category_id"), p.get("price_points", 0)))
            pop_pending(uid)
            bot.send_message(uid, "✅ تم إنشاء المنتج بدون ملف.", reply_markup=back_admin_kb())

@bot.message_handler(
    func=lambda m: is_admin(m.from_user.id)
    and (get_pending(m.from_user.id) or {}).get("type") == "store_add_product",
    content_types=["document"])
def receive_store_add_product_file(message):
    if msg_seen(message): return
    uid = message.from_user.id
    p   = get_pending(uid) or {}
    if p.get("step") != "file": return
    doc = message.document
    if doc.file_size > 5 * 1024 * 1024:
        bot.send_message(uid, "❌ الملف أكبر من 5 MB.", reply_markup=back_admin_kb()); return
    file_info = bot.get_file(doc.file_id)
    file_data = bot.download_file(file_info.file_path)
    db_execute(
        "INSERT INTO store_products(name,description,category_id,price_points,file_data,file_name) VALUES(?,?,?,?,?,?)",
        (p.get("name","منتج"), p.get("description",""), p.get("category_id"), p.get("price_points", 0),
         file_data, doc.file_name or "bot.py"))
    pop_pending(uid)
    bot.send_message(uid, f"✅ <b>تم إنشاء المنتج بنجاح!</b>\n📦 {he(p.get('name',''))}\n📎 الملف: {he(doc.file_name or 'bot.py')}", reply_markup=back_admin_kb())

@bot.message_handler(
    func=lambda m: is_admin(m.from_user.id)
    and (get_pending(m.from_user.id) or {}).get("type") == "store_set_instructions",
    content_types=["text"])
def receive_store_set_instructions(message):
    if msg_seen(message): return
    uid  = message.from_user.id; text = (message.text or "").strip()
    if not text: bot.send_message(uid, "❌ النص فارغ.", reply_markup=back_admin_kb()); return
    set_store_instructions(text); pop_pending(uid)
    bot.send_message(uid, "✅ تم تحديث تعليمات المتجر.", reply_markup=back_admin_kb())

@bot.message_handler(
    func=lambda m: is_admin(m.from_user.id)
    and (get_pending(m.from_user.id) or {}).get("type") == "store_add_cat",
    content_types=["text"])
def receive_store_add_cat(message):
    if msg_seen(message): return
    uid  = message.from_user.id; text = (message.text or "").strip()
    if not text: bot.send_message(uid, "❌ النص فارغ.", reply_markup=back_admin_kb()); return
    parts  = text.rsplit(" ", 1)
    emoji  = parts[-1] if len(parts) > 1 and any(ord(c) > 1000 for c in parts[-1]) else "📦"
    name   = parts[0].strip() if len(parts) > 1 and emoji != "📦" else text
    cnt    = (db_fetchone("SELECT COUNT(*) AS c FROM store_categories") or {}).get("c", 0)
    db_execute("INSERT INTO store_categories(name,emoji,sort_order) VALUES(?,?,?)", (name, emoji, cnt))
    pop_pending(uid)
    bot.send_message(uid, f"✅ تم إضافة التصنيف: {emoji} {he(name)}", reply_markup=back_admin_kb())

@bot.message_handler(
    func=lambda m: is_admin(m.from_user.id)
    and (get_pending(m.from_user.id) or {}).get("type") == "store_edit_name",
    content_types=["text"])
def receive_store_edit_name(message):
    if msg_seen(message): return
    uid  = message.from_user.id; text = (message.text or "").strip()
    p    = get_pending(uid) or {}; pid = p.get("product_id")
    if not text or not pid: bot.send_message(uid, "❌ خطأ.", reply_markup=back_admin_kb()); return
    db_execute("UPDATE store_products SET name=? WHERE id=?", (text, pid)); pop_pending(uid)
    bot.send_message(uid, f"✅ تم تحديث الاسم إلى: {he(text)}", reply_markup=back_admin_kb())

@bot.message_handler(
    func=lambda m: is_admin(m.from_user.id)
    and (get_pending(m.from_user.id) or {}).get("type") == "store_edit_desc",
    content_types=["text"])
def receive_store_edit_desc(message):
    if msg_seen(message): return
    uid  = message.from_user.id; text = (message.text or "").strip()
    p    = get_pending(uid) or {}; pid = p.get("product_id")
    if not pid: bot.send_message(uid, "❌ خطأ.", reply_markup=back_admin_kb()); return
    db_execute("UPDATE store_products SET description=? WHERE id=?", (text, pid)); pop_pending(uid)
    bot.send_message(uid, "✅ تم تحديث الوصف.", reply_markup=back_admin_kb())

@bot.message_handler(
    func=lambda m: is_admin(m.from_user.id)
    and (get_pending(m.from_user.id) or {}).get("type") == "store_edit_price",
    content_types=["text"])
def receive_store_edit_price(message):
    if msg_seen(message): return
    uid  = message.from_user.id; text = (message.text or "").strip()
    p    = get_pending(uid) or {}; pid = p.get("product_id")
    if not text.isdigit() or not pid:
        bot.send_message(uid, "❌ أرسل رقماً صحيحاً.", reply_markup=back_admin_kb()); return
    db_execute("UPDATE store_products SET price_points=? WHERE id=?", (int(text), pid)); pop_pending(uid)
    bot.send_message(uid, f"✅ تم تحديث السعر إلى: {_fmt_pts(int(text))}", reply_markup=back_admin_kb())

@bot.message_handler(
    func=lambda m: is_admin(m.from_user.id)
    and (get_pending(m.from_user.id) or {}).get("type") == "store_upload_file",
    content_types=["document"])
def receive_store_upload_file(message):
    if msg_seen(message): return
    uid = message.from_user.id; p = get_pending(uid) or {}; pid = p.get("product_id")
    if not pid: return
    doc = message.document
    if doc.file_size > 5 * 1024 * 1024:
        bot.send_message(uid, "❌ الملف أكبر من 5 MB.", reply_markup=back_admin_kb()); return
    file_info = bot.get_file(doc.file_id)
    file_data = bot.download_file(file_info.file_path)
    db_execute("UPDATE store_products SET file_data=?, file_name=? WHERE id=?",
               (file_data, doc.file_name or "bot.py", pid))
    pop_pending(uid)
    bot.send_message(uid, f"✅ تم تحديث الملف: {he(doc.file_name or 'bot.py')}", reply_markup=back_admin_kb())


@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="edit_help_text", content_types=["text"])
def receive_edit_help_text(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text: bot.send_message(uid,"❌ فارغ. أو /cancel.",reply_markup=back_admin_kb()); return
    set_setting("help_text",text); pop_pending(uid)
    bot.send_message(uid,"✅ تم تحديث نص المساعدة. سيظهر كاقتباس للمستخدمين.",reply_markup=back_admin_kb())


@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and (get_pending(m.from_user.id) or {}).get("type")=="edit_instructions_text", content_types=["text"])
def receive_edit_instructions_text(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text: bot.send_message(uid,"❌ فارغ. أو /cancel.",reply_markup=back_admin_kb()); return
    set_setting("instructions_text", text); pop_pending(uid)
    bot.send_message(uid,"✅ تم تحديث نص التعليمات.",reply_markup=back_admin_kb())


# ─── رسالة خاصة للأدمن ───
@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and (get_pending(m.from_user.id) or {}).get("type")=="admin_private_msg_id", content_types=["text"])
def receive_admin_private_msg_id(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text.lstrip("-").isdigit():
        bot.send_message(uid,"❌ أرسل ID رقمي صحيح. أو /cancel.",reply_markup=back_admin_kb()); return
    target=int(text)
    row=db_fetchone("SELECT id,first_name FROM users WHERE id=?",(target,))
    if not row:
        bot.send_message(uid,"❌ المستخدم غير موجود.",reply_markup=back_admin_kb()); pop_pending(uid); return
    set_pending(uid,{"type":"admin_private_msg_text","target_id":target,"target_name":(row.get("first_name") or str(target))})
    bot.send_message(uid,
        f"✉️ <b>رسالة إلى:</b> {he(row.get('first_name') or '')} (<code>{target}</code>)\n\nأرسل نص الرسالة. أو /cancel.",
        reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and (get_pending(m.from_user.id) or {}).get("type")=="admin_private_msg_text", content_types=["text"])
def receive_admin_private_msg_text(message):
    if msg_seen(message): return
    uid=message.from_user.id; p=get_pending(uid) or {}
    text=(message.text or "").strip()
    if not text: bot.send_message(uid,"❌ الرسالة فارغة. أو /cancel.",reply_markup=back_admin_kb()); return
    target=p.get("target_id"); t_name=p.get("target_name","")
    pop_pending(uid)
    try:
        bot.send_message(target,f"📩 <b>رسالة من الإدارة:</b>\n\n{he(text)}")
        bot.send_message(uid,f"✅ تم الإرسال إلى {he(t_name)} (<code>{target}</code>).",reply_markup=back_admin_kb())
    except Exception as ex:
        bot.send_message(uid,f"❌ فشل الإرسال: <code>{he(str(ex))}</code>",reply_markup=back_admin_kb())


# ─── رفع منتج مستخدم (نص) ───
@bot.message_handler(
    func=lambda m: (get_pending(m.from_user.id) or {}).get("type") == "user_upload_product",
    content_types=["text"])
def receive_user_upload_product_text(message):
    if msg_seen(message): return
    uid  = message.from_user.id
    text = (message.text or "").strip()
    p    = get_pending(uid) or {}
    step = p.get("step", "name")
    if step == "name":
        if not text: bot.send_message(uid,"❌ الاسم فارغ.",reply_markup=back_main_kb()); return
        p2=dict(p); p2["name"]=text; p2["step"]="desc"
        set_pending(uid,p2)
        bot.send_message(uid,"✏️ الخطوة 2/4 — أرسل <b>وصف المنتج</b>. أو /cancel.",reply_markup=back_main_kb())
    elif step == "desc":
        p2=dict(p); p2["description"]=text; p2["step"]="price"
        set_pending(uid,p2)
        bot.send_message(uid,"💰 الخطوة 3/4 — أرسل <b>السعر بالنقاط</b> (0=مجاني، يجب أن يكون أقل من 15). أو /cancel.",reply_markup=back_main_kb())
    elif step == "price":
        if not text.isdigit() or int(text) < 0 or int(text) >= 15:
            bot.send_message(uid,"❌ السعر يجب أن يكون رقماً بين 0 و 14. أو /cancel.",reply_markup=back_main_kb()); return
        cats=get_store_categories()
        kb_c=types.InlineKeyboardMarkup(row_width=2)
        for cat in cats:
            kb_c.add(types.InlineKeyboardButton(f"{cat['emoji']} {cat['name']}",callback_data=f"user_store_pickcat_{cat['id']}"))
        p2=dict(p); p2["price_points"]=int(text); p2["step"]="cat"
        set_pending(uid,p2)
        bot.send_message(uid,"📁 الخطوة 4/4 — اختر <b>التصنيف</b>:",reply_markup=kb_c)
    elif step == "file":
        if text.strip() in ("-","لا","skip","تخطي"):
            db_execute(
                "INSERT INTO store_products(name,description,category_id,price_points,seller_id) VALUES(?,?,?,?,?)",
                (p.get("name","منتج"),p.get("description",""),p.get("category_id"),p.get("price_points",0),uid))
            pop_pending(uid)
            bot.send_message(uid,"✅ تم رفع منتجك بدون ملف! سيظهر في المتجر.",reply_markup=back_main_kb())


@bot.message_handler(
    func=lambda m: (get_pending(m.from_user.id) or {}).get("type") == "user_upload_product",
    content_types=["document"])
def receive_user_upload_product_file(message):
    if msg_seen(message): return
    uid = message.from_user.id; p = get_pending(uid) or {}
    if p.get("step") != "file": return
    doc = message.document
    if doc.file_size > 5*1024*1024:
        bot.send_message(uid,"❌ الملف أكبر من 5 MB.",reply_markup=back_main_kb()); return
    file_info=bot.get_file(doc.file_id)
    file_data=bot.download_file(file_info.file_path)
    db_execute(
        "INSERT INTO store_products(name,description,category_id,price_points,file_data,file_name,seller_id) VALUES(?,?,?,?,?,?,?)",
        (p.get("name","منتج"),p.get("description",""),p.get("category_id"),p.get("price_points",0),
         file_data,doc.file_name or "bot.py",uid))
    pop_pending(uid)
    bot.send_message(uid,f"✅ <b>تم رفع منتجك!</b>\n📦 {he(p.get('name',''))}\n📎 الملف: {he(doc.file_name or 'bot.py')}\n\nسيظهر في المتجر للجميع.",reply_markup=back_main_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="set_daily_gift_min", content_types=["text"])
def receive_daily_gift_min(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text.isdigit() or int(text)<=0:
        bot.send_message(uid,"❌ رقم موجب. أو /cancel.",reply_markup=back_admin_kb()); return
    set_pending(uid,{"type":"set_daily_gift_max","min_val":int(text)})
    bot.send_message(uid,f"✅ الحد الأدنى: <b>{text}</b>\n\nالخطوة 2/2: أرسل الحد الأقصى. أو /cancel.",reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="set_daily_gift_max", content_types=["text"])
def receive_daily_gift_max(message):
    if msg_seen(message): return
    uid=message.from_user.id; p=get_pending(uid) or {}; text=(message.text or "").strip()
    mn=p.get("min_val",1)
    if not text.isdigit() or int(text)<=mn:
        bot.send_message(uid,f"❌ يجب أن يكون أكبر من {mn}. أو /cancel.",reply_markup=back_admin_kb()); return
    set_setting("daily_gift_min",str(mn)); set_setting("daily_gift_max",str(int(text))); pop_pending(uid)
    bot.send_message(uid,f"✅ نطاق الهدية اليومية: من <b>{mn}</b> إلى <b>{text}</b>.",reply_markup=back_admin_kb())


@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="set_upload_price", content_types=["text"])
def receive_set_upload_price(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text.isdigit(): bot.send_message(uid,"❌ رقم صحيح ≥ 0. أو /cancel.",reply_markup=back_admin_kb()); return
    set_setting("upload_price",int(text)); pop_pending(uid)
    bot.send_message(uid,f"✅ سعر الرفع: <b>{text}</b> نقطة.",reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="set_max_file_size", content_types=["text"])
def receive_set_max_file_size(message):
    if msg_seen(message): return
    uid = message.from_user.id; text = (message.text or "").strip()
    if not text.isdigit() or not (1 <= int(text) <= 200):
        bot.send_message(uid,"❌ أدخل رقماً بين 1 و200. أو /cancel.",reply_markup=back_admin_kb()); return
    set_max_file_size_mb(int(text)); pop_pending(uid)
    bot.send_message(uid,f"✅ حجم ملف البوت الأقصى الآن: <b>{text} MB</b>.",reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="set_free_storage", content_types=["text"])
def receive_set_free_storage(message):
    if msg_seen(message): return
    uid = message.from_user.id; text = (message.text or "").strip()
    if not text.isdigit() or int(text) < 10:
        bot.send_message(uid,"❌ أدخل رقماً ≥ 10 (كيلوبايت). أو /cancel.",reply_markup=back_admin_kb()); return
    set_free_storage_kb(int(text)); pop_pending(uid)
    bot.send_message(uid,f"✅ مساحة الخطة المجانية الآن: <b>{text} KB</b>.",reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="set_transfer_fee", content_types=["text"])
def receive_set_transfer_fee(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text.isdigit(): bot.send_message(uid,"❌ رقم صحيح ≥ 0. أو /cancel.",reply_markup=back_admin_kb()); return
    set_setting("transfer_fee",int(text)); pop_pending(uid)
    bot.send_message(uid,f"✅ العمولة: <b>{text}</b> نقطة.",reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="set_project_runtime", content_types=["text"])
def receive_set_project_runtime(message):
    if msg_seen(message): return
    uid = message.from_user.id; text = (message.text or "").strip()
    pending = get_pending(uid) or {}
    project_id = pending.get("project_id")
    if not project_id:
        pop_pending(uid); bot.send_message(uid,"❌ انتهت الجلسة."); return
    if not text.isdigit() or int(text) <= 0:
        bot.send_message(uid,"❌ أرسل عدداً صحيحاً موجباً من النقاط. أو /cancel.",reply_markup=back_main_kb()); return
    pts_to_send = int(text)
    proj = db_fetchone("SELECT name,approved,expires_at FROM projects WHERE id=?", (project_id,))
    if not proj:
        pop_pending(uid); bot.send_message(uid,"❌ البوت غير موجود."); return
    user_row = db_fetchone("SELECT COALESCE(points,0) AS p FROM users WHERE id=?", (uid,)) or {}
    bal = user_row.get("p", 0)
    if bal < pts_to_send:
        bot.send_message(uid,
            f"❌ <b>نقاطك غير كافية</b>\n\nرصيدك: <b>{bal}</b> نقطة\nمطلوب: <b>{pts_to_send}</b> نقطة",
            reply_markup=back_main_kb()); return
    # خصم النقاط وتحديد المدة
    db_execute("UPDATE users SET points=points-? WHERE id=? AND COALESCE(points,0)>=?", (pts_to_send, uid, pts_to_send))
    hours = pts_to_send * HOURS_PER_POINT
    set_project_expiry(project_id, hours)
    # تشغيل البوت إذا كان معتمداً
    if proj["approved"]:
        ok, msg2 = manager.start_project(project_id)
    pop_pending(uid)
    kb_back = types.InlineKeyboardMarkup()
    kb_back.add(types.InlineKeyboardButton("🤖 عرض البوت", callback_data=f"proj_view_{project_id}"))
    kb_back.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="proj_list"))
    bot.send_message(uid,
        f"✅ <b>تم تحديد مدة التشغيل</b>\n\n"
        f"🤖 <b>{he(proj['name'])}</b>\n"
        f"💎 نقاط مُرسَلة: <b>{pts_to_send}</b>\n"
        f"⏱ مدة التشغيل: <b>{hours:.1f} ساعة</b>\n"
        f"💰 رصيدك الآن: <b>{bal - pts_to_send}</b> نقطة",
        reply_markup=kb_back)

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="set_force_channel", content_types=["text"])
def receive_set_force_channel(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if text.lower() in ("off","none","تعطيل","ايقاف"):
        set_setting("force_channel",""); pop_pending(uid)
        bot.send_message(uid,"✅ تم تعطيل الاشتراك الإجباري.",reply_markup=back_admin_kb()); return
    ch=normalize_channel(text)
    if not ch or len(ch)<3: bot.send_message(uid,"❌ صيغة غير صالحة. مثال: @channel. أو /cancel.",reply_markup=back_admin_kb()); return
    set_setting("force_channel",ch); pop_pending(uid)
    bot.send_message(uid,f"✅ قناة الاشتراك: <b>{he(ch)}</b>",reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="set_backup_interval", content_types=["text"])
def receive_set_backup_interval(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip().lower(); secs=None
    try:
        if text.endswith("m"):   secs=int(text[:-1])*60
        elif text.endswith("h"): secs=int(text[:-1])*3600
        elif text.endswith("d"): secs=int(text[:-1])*86400
        elif text.isdigit():     secs=int(text)
    except: secs=None
    if secs is None or secs<60:
        bot.send_message(uid,"❌ صيغة غير صالحة (5m / 2h / 1d). أو /cancel.",reply_markup=back_admin_kb()); return
    set_backup_interval_seconds(secs); pop_pending(uid)
    if secs<3600: d=f"{secs//60} دقيقة"
    elif secs<86400: d=f"{secs//3600} ساعة"
    else: d=f"{secs//86400} يوم"
    bot.send_message(uid,f"✅ فترة النسخ التلقائي: <b>{d}</b>",reply_markup=backup_settings_markup())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="admin_ban_user", content_types=["text"])
def receive_admin_ban_user(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text.lstrip("-").isdigit(): bot.send_message(uid,"❌ id رقمي. أو /cancel.",reply_markup=back_admin_kb()); return
    target=int(text)
    if target==uid: bot.send_message(uid,"❌ لا تحظر نفسك.",reply_markup=back_admin_kb()); return
    db_execute("INSERT INTO users(id,banned) VALUES(?,1) ON CONFLICT(id) DO UPDATE SET banned=1",(target,))
    for p in db_fetchall("SELECT id FROM projects WHERE user_id=?",(target,)): manager.stop_project(p["id"])
    pop_pending(uid); bot.send_message(uid,f"🚫 تم حظر <code>{target}</code>.",reply_markup=back_admin_kb())
    try: bot.send_message(target,"🚫 تم حظرك.")
    except: pass

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="admin_unban_user", content_types=["text"])
def receive_admin_unban_user(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text.lstrip("-").isdigit(): bot.send_message(uid,"❌ id رقمي. أو /cancel.",reply_markup=back_admin_kb()); return
    db_execute("UPDATE users SET banned=0 WHERE id=?",(int(text),))
    pop_pending(uid); bot.send_message(uid,f"✅ رُفع الحظر عن <code>{text}</code>.",reply_markup=back_admin_kb())
    try: bot.send_message(int(text),"🎉 رُفع الحظر. أرسل /start.")
    except: pass

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="admin_user_info", content_types=["text"])
def receive_admin_user_info(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip().lstrip("@")
    if not text.lstrip("-").isdigit(): bot.send_message(uid,"❌ id رقمي. أو /cancel.",reply_markup=back_admin_kb()); return
    target=int(text)
    row=db_fetchone("SELECT id,first_name,username,approved,banned,COALESCE(points,0) AS points,"
                    "created_at,referred_by,is_vip,vip_package,vip_expires_at FROM users WHERE id=?",(target,))
    if not row: pop_pending(uid); bot.send_message(uid,f"❌ لا يوجد مستخدم: <code>{target}</code>",reply_markup=back_admin_kb()); return
    proj_total=db_fetchone("SELECT COUNT(*) AS c FROM projects WHERE user_id=?",(target,))["c"]
    proj_appr =db_fetchone("SELECT COUNT(*) AS c FROM projects WHERE user_id=? AND approved=1",(target,))["c"]
    rc=0; plines=[]
    for p in db_fetchall("SELECT id,name,approved FROM projects WHERE user_id=? ORDER BY id",(target,)):
        r=manager.is_running(p["id"]); rc+=r
        st="🟢 يعمل" if r else ("🟡 معتمد" if p["approved"] else "🔴 بانتظار")
        plines.append(f"   ▫️ <code>#{p['id']}</code> — <b>{he(p['name'])}</b> — {st}")
    refs=db_fetchone("SELECT COUNT(*) AS c FROM users WHERE referred_by=?",(target,))["c"]
    fname=(row.get("first_name") or "").strip() or "—"
    uname=(row.get("username") or "").strip()
    uname_disp=f"@{he(uname)}" if uname else "—"
    stat=" | ".join((["🚫 محظور"] if row.get("banned") else [])+(["✅ مفعّل"] if row.get("approved") else ["⏳ بانتظار"]))
    ref_disp=f"<code>{row['referred_by']}</code>" if row.get("referred_by") else "لا يوجد"
    pkg=row.get("vip_package",""); vip_label="💎 VIP"
    if pkg: vip_label=f"VIP {VIP_PACKAGES.get(pkg,{}).get('label','💎')}"
    plan=vip_label if row.get("is_vip") else "🆓 مجاني"
    vip_exp=""
    if row.get("is_vip") and row.get("vip_expires_at"):
        vip_exp=f"\n💎 <b>VIP ينتهي:</b> <code>{row['vip_expires_at']}</code>"

    used=get_user_storage_used(target); limit=get_user_storage_limit(target)

    info = (
        "🗂️ <b>معلومات المستخدم</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"👤 <b>الاسم:</b> {he(fname)}\n"
        f"🔖 <b>اليوزر:</b> {uname_disp}\n"
        f"🆔 <b>الايدي:</b> <code>{target}</code>\n"
        f"📅 <b>تاريخ الدخول:</b> <code>{row.get('created_at','—')}</code>\n"
        f"⚙️ <b>الحالة:</b> {stat}\n"
        f"🔰 <b>النظام:</b> {plan}{vip_exp}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"💎 <b>النقاط:</b> <b>{row.get('points',0)}</b>\n"
        f"💾 <b>المساحة:</b> <b>{fmt_storage(used)}</b> / <b>{fmt_storage(limit)}</b>\n"
        f"🤖 <b>البوتات الكلي:</b> <b>{proj_total}</b>\n"
        f"✅ <b>المعتمدة:</b> <b>{proj_appr}</b>\n"
        f"🔋 <b>النشطة الآن:</b> <b>{rc}</b>\n"
        f"🪫 <b>المتوقفة:</b> <b>{max(proj_total-rc,0)}</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🔗 <b>الإحالات:</b> <b>{refs}</b>\n"
        f"👥 <b>دخل عبر إحالة:</b> {ref_disp}\n"
        "━━━━━━━━━━━━━━━━━━"
    )
    if plines: info+="\n📋 <b>بوتاته:</b>\n"+"\n".join(plines)
    else:      info+="\n📋 <b>بوتاته:</b> لا يوجد"
    pop_pending(uid)

    is_banned = bool(row.get("banned"))
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("🤖 بوتاته",            callback_data=f"adm_uinfo_bots_{target}"),
        types.InlineKeyboardButton("📦 منتجاته في المتجر", callback_data=f"adm_uinfo_products_{target}"),
    )
    kb.add(
        types.InlineKeyboardButton("➖ خصم نقاط",          callback_data=f"adm_uinfo_deduct_{target}"),
        types.InlineKeyboardButton("🔄 تحويلاته",          callback_data=f"adm_uinfo_transfers_{target}"),
    )
    kb.add(
        types.InlineKeyboardButton("✅ فك الحظر" if is_banned else "🚫 حظر",
                                   callback_data=f"adm_uinfo_unban_{target}" if is_banned else f"adm_uinfo_ban_{target}"),
    )
    kb.add(types.InlineKeyboardButton("🔙 رجوع للوحة الأدمن", callback_data="adm_panel"))
    bot.send_message(uid, info, reply_markup=kb)


@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="gift_points", content_types=["text"])
def receive_gift_points(message):
    if msg_seen(message): return
    uid=message.from_user.id; text=(message.text or "").strip()
    if not text.isdigit() or int(text)<=0: bot.send_message(uid,"❌ عدد موجب. أو /cancel.",reply_markup=back_admin_kb()); return
    set_pending(uid,{"type":"gift_uses","points":int(text)})
    bot.send_message(uid,f"✅ النقاط: <b>{text}</b>\n\n🔢 الخطوة 2/3: عدد المستخدمين الأقصى.",reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="gift_uses", content_types=["text"])
def receive_gift_uses(message):
    if msg_seen(message): return
    uid=message.from_user.id; p=get_pending(uid) or {}; text=(message.text or "").strip()
    if not text.isdigit() or int(text)<=0: bot.send_message(uid,"❌ عدد موجب. أو /cancel.",reply_markup=back_admin_kb()); return
    set_pending(uid,{"type":"gift_days","points":p.get("points",0),"max_uses":int(text)})
    bot.send_message(uid,f"✅ الحد: <b>{text}</b>\n\n⏳ الخطوة 3/3: مدة الصلاحية بالأيام (0=دائم).",reply_markup=back_admin_kb())

@bot.message_handler(func=lambda m: is_admin(m.from_user.id) and get_pending(m.from_user.id) is not None and get_pending(m.from_user.id).get("type")=="gift_days", content_types=["text"])
def receive_gift_days(message):
    if msg_seen(message): return
    uid=message.from_user.id; p=get_pending(uid) or {}; text=(message.text or "").strip()
    if not text.isdigit(): bot.send_message(uid,"❌ أيام صحيحة ≥ 0. أو /cancel.",reply_markup=back_admin_kb()); return
    days=int(text); exp=None
    if days>0: exp=(datetime.utcnow()+timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    token=_new_gift_token()
    while db_fetchone("SELECT 1 AS x FROM gift_links WHERE token=?",(token,)): token=_new_gift_token()
    db_execute("INSERT INTO gift_links(token,points,max_uses,created_by,expires_at) VALUES(?,?,?,?,?)",(token,p.get("points",0),p.get("max_uses",0),uid,exp))
    pop_pending(uid)
    bun=get_bot_username()
    link=f"https://t.me/{bun}?start=gift_{token}" if bun else f"start=gift_{token}"
    exp_l=(f"⏳ ينتهي: <b>{he(exp)}</b> UTC\n" if exp else "⏳ دائم\n")
    bot.send_message(uid,
        f"✅ <b>رابط الهدية</b>\n\n🎁 النقاط: <b>{p.get('points',0)}</b>\n"
        f"👥 الحد: <b>{p.get('max_uses',0)}</b>\n{exp_l}\n🔗 <code>{link}</code>",
        reply_markup=back_admin_kb())


# ─── أوامر سلاش ───
@bot.message_handler(commands=["add"])
def cmd_add(message):
    if not is_admin(message.from_user.id): return
    parts=message.text.split()
    if len(parts)!=2: bot.send_message(message.chat.id,"الاستخدام: /add <user_id>"); return
    try: target=int(parts[1])
    except: bot.send_message(message.chat.id,"❌ معرّف غير صالح"); return
    db_execute("INSERT INTO users(id,approved) VALUES(?,1) ON CONFLICT(id) DO UPDATE SET approved=1,banned=0",(target,))
    bot.send_message(message.chat.id,f"✅ تم تفعيل {target}")
    try: bot.send_message(target,"🎉 تم تفعيل حسابك. أرسل /start.")
    except: pass

@bot.message_handler(commands=["ban"])
def cmd_ban(message):
    if not is_admin(message.from_user.id): return
    parts=message.text.split()
    if len(parts)!=2: bot.send_message(message.chat.id,"الاستخدام: /ban <user_id>"); return
    target=int(parts[1])
    db_execute("UPDATE users SET banned=1 WHERE id=?",(target,))
    for p in db_fetchall("SELECT id FROM projects WHERE user_id=?",(target,)): manager.stop_project(p["id"])
    bot.send_message(message.chat.id,f"🚫 تم حظر {target}")

@bot.message_handler(commands=["unban"])
def cmd_unban(message):
    if not is_admin(message.from_user.id): return
    parts=message.text.split()
    if len(parts)!=2: return
    db_execute("UPDATE users SET banned=0 WHERE id=?",(int(parts[1]),))
    bot.send_message(message.chat.id,f"✅ رفع الحظر عن {parts[1]}")

@bot.message_handler(commands=["limit"])
def cmd_limit(message):
    if not is_admin(message.from_user.id): return
    parts=message.text.split()
    if len(parts)!=3: bot.send_message(message.chat.id,"الاستخدام: /limit <user_id> <max_bots>"); return
    db_execute("UPDATE users SET max_bots=? WHERE id=?",(int(parts[2]),int(parts[1])))
    bot.send_message(message.chat.id,f"✅ الحد {parts[2]} للمستخدم {parts[1]}")

@bot.message_handler(commands=["vip"])
def cmd_vip(message):
    if not is_admin(message.from_user.id): return
    parts=message.text.split()
    if len(parts)!=3: bot.send_message(message.chat.id,"الاستخدام: /vip <user_id> <silver|gold|diamond>"); return
    target=int(parts[1]); package=parts[2].lower()
    if package not in VIP_PACKAGES:
        bot.send_message(message.chat.id,"❌ الباقة: silver أو gold أو diamond"); return
    set_user_vip(target, package)
    pkg=VIP_PACKAGES[package]
    bot.send_message(message.chat.id,f"✅ تم منح VIP {pkg['label']} لـ {target} ({pkg['days']} يوم، {pkg['storage']//1024}KB)")
    try: bot.send_message(target,f"🎉 تمت ترقيتك إلى VIP {pkg['label']}! {pkg['days']} يوم | {pkg['storage']//1024}KB")
    except: pass

@bot.message_handler(commands=["backup"])
def cmd_backup(message):
    if not is_admin(message.from_user.id): return
    bot.send_message(message.chat.id,"⏳ <b>جارِ إنشاء النسخة الاحتياطية…</b>")
    trigger_backup_async("manual")

@bot.message_handler(commands=["sendfile"])
def cmd_sendfile(message):
    if not is_admin(message.from_user.id): return
    _send_bot_file_to_admin()

@bot.message_handler(commands=["setdest"])
def cmd_setdest(message):
    if not is_admin(message.from_user.id): return
    parts=message.text.split()
    if len(parts)!=2 or parts[1] not in ("main","side"):
        bot.send_message(message.chat.id,"الاستخدام:\n/setdest main\n/setdest side"); return
    set_backup_bot_mode(parts[1])
    label="البوت الأساسي" if parts[1]=="main" else "بوت جانبي"
    bot.send_message(message.chat.id,f"✅ وجهة النسخ الاحتياطي: <b>{label}</b>")


@bot.message_handler(func=lambda m: not (m.text or "").startswith("/"), content_types=["text"])
def fallback(message):
    if msg_seen(message): return
    if get_pending(message.from_user.id): return
    show_main_menu(message.chat.id, message.from_user.id)


# ============================================================
# إرسال ملف البوت للأدمن (عند الطلب فقط)
# ============================================================
def _send_bot_file_to_admin() -> None:
    try:
        bot_file = os.path.abspath(__file__)
        if not os.path.exists(bot_file):
            bot.send_message(ADMIN_ID,"❌ لم أجد ملف البوت."); return
        with open(bot_file,"rb") as f: data=f.read()
        fname=os.path.basename(bot_file)
        buf=io.BytesIO(data); buf.name=fname
        bot.send_document(ADMIN_ID, buf,
            caption=f"📄 <b>ملف البوت</b>\n\n📌 الإصدار: V8\n📦 الحجم: {_fmt(len(data))}",
            visible_file_name=fname)
        log.info("Bot file sent to admin.")
    except Exception as e:
        log.exception("Failed to send bot file")
        try: bot.send_message(ADMIN_ID,f"❌ فشل إرسال الملف: {e}")
        except: pass


# ============================================================
# 9) نقطة التشغيل
# ============================================================
def graceful_shutdown(signum, frame):
    log.warning("Signal %s — shutting down", signum)
    _auto_backup_stop.set(); _expiry_stop.set()
    try: manager.shutdown()
    finally: sys.exit(0)


def run_polling():
    try: bot.remove_webhook()
    except: pass
    while True:
        try:
            log.info("Starting Telegram polling…")
            bot.infinity_polling(
                timeout=30, long_polling_timeout=30, skip_pending=True,
                allowed_updates=["message","callback_query"], logger_level=logging.WARNING)
        except Exception:
            log.exception("Polling crashed; restarting in 5s"); time.sleep(5)


def auto_restore_from_backup() -> bool:
    if os.path.exists(DB_PATH): return False
    if not os.path.isdir(BACKUP_DIR): return False
    zips=sorted([f for f in os.listdir(BACKUP_DIR) if f.startswith("backup_") and f.endswith(".zip")],reverse=True)
    if not zips: return False
    latest=os.path.join(BACKUP_DIR,zips[0])
    log.info("Auto-restore from %s",latest)
    work_dir=os.path.dirname(os.path.abspath(DB_PATH)) or "."
    try:
        with zipfile.ZipFile(latest,"r") as zf:
            for member in zf.infolist():
                name=member.filename
                if name=="backup_summary.txt": continue
                dest=os.path.join(work_dir,name)
                os.makedirs(os.path.dirname(dest),exist_ok=True)
                with zf.open(member) as src, open(dest,"wb") as dst: dst.write(src.read())
        log.info("Auto-restore done"); return True
    except: log.exception("Auto-restore failed"); return False


# ============================================================
# المتجر 🛒
# ============================================================
_STORE_PER_PAGE = 8

def get_store_instructions() -> str:
    d = ("🛒 مرحباً بك في متجر البوتات!\n\n"
         "هنا تجد أفضل البوتات والأدوات البرمجية.\n"
         "🔹 اشترِ بنقاطك واحصل على ملف البوت مباشرةً.\n"
         "🔹 تحتاج نقاط؟ اجمعها من الهدية اليومية والإحالات.")
    return get_setting("store_instructions", d) or d

def set_store_instructions(t: str): set_setting("store_instructions", t)

def get_store_show_stats() -> bool:
    return (get_setting("store_show_stats", "1") or "1") == "1"

def set_store_show_stats(v: bool): set_setting("store_show_stats", "1" if v else "0")

def _time_ago(dt_str) -> str:
    try:
        dt = datetime.strptime(str(dt_str).split(".")[0], "%Y-%m-%d %H:%M:%S")
        s = (datetime.utcnow() - dt).total_seconds()
        if s < 60: return "الآن"
        if s < 3600: return f"منذ {int(s//60)} دقيقة"
        if s < 86400: return f"منذ {int(s//3600)} ساعة"
        d = int(s // 86400)
        if d < 7: return f"منذ {d} يوم"
        return f"منذ {int(d//7)} أسبوع"
    except: return "منذ وقت"

def _fmt_pts(n: int) -> str:
    return f"{n} نقطة" if n > 0 else "مجاني 🆓"

def get_store_categories() -> list:
    return db_fetchall("SELECT id,name,emoji FROM store_categories ORDER BY sort_order,id")

def has_purchased(uid: int, pid: int) -> bool:
    return bool(db_fetchone("SELECT 1 FROM store_purchases WHERE user_id=? AND product_id=?", (uid, pid)))

def buy_product(uid: int, product_id: int) -> tuple:
    prod = db_fetchone("SELECT * FROM store_products WHERE id=? AND is_active=1", (product_id,))
    if not prod: return False, "❌ المنتج غير موجود."
    if has_purchased(uid, product_id): return False, "⚠️ اشتريت هذا المنتج مسبقاً."
    if prod.get("seller_id") == uid: return False, "❌ لا يمكنك شراء منتجك الخاص."
    price = prod["price_points"]
    if price > 0:
        row = db_fetchone("SELECT COALESCE(points,0) AS pts FROM users WHERE id=?", (uid,))
        if not row or row["pts"] < price:
            return False, f"❌ رصيدك غير كافٍ. تحتاج {price} نقطة."
        with _db_lock:
            db_execute("UPDATE users SET points=points-? WHERE id=?", (price, uid))
            seller_id = prod.get("seller_id")
            if seller_id and seller_id != uid:
                db_execute("UPDATE users SET points=COALESCE(points,0)+? WHERE id=?", (price, seller_id))
                try:
                    bot.send_message(seller_id,
                        f"🎉 <b>تم بيع منتجك!</b>\n\n"
                        f"📦 المنتج: <b>{he(prod['name'])}</b>\n"
                        f"💎 ربحت: <b>{price}</b> نقطة")
                except: pass
    db_execute("INSERT OR IGNORE INTO store_purchases(user_id,product_id) VALUES(?,?)", (uid, product_id))
    db_execute("UPDATE store_products SET downloads_count=downloads_count+1 WHERE id=?", (product_id,))
    return True, "✅ تم الشراء بنجاح! اضغط «📥 تحميل» للحصول على الملف."

def get_product_avg_rating(product_id: int) -> float:
    row = db_fetchone("SELECT AVG(rating) AS avg FROM store_ratings WHERE product_id=?", (product_id,))
    return round(float(row["avg"] or 0), 1) if row else 0.0

def get_product_rating_count(product_id: int) -> int:
    row = db_fetchone("SELECT COUNT(*) AS c FROM store_ratings WHERE product_id=?", (product_id,))
    return (row or {}).get("c", 0)

def _star_bar(avg: float) -> str:
    full = int(avg); half = 1 if (avg - full) >= 0.5 else 0; empty = 5 - full - half
    return "⭐" * full + ("✨" if half else "") + "☆" * empty

def _init_store_categories():
    if db_fetchone("SELECT 1 FROM store_categories LIMIT 1"): return
    for i, (name, emoji) in enumerate([
        ("بوتات متاجر","🛍"),("بوتات عامة","🤖"),("ألعاب","🎮"),
        ("أدوات","🔧"),("دردشة","💬"),("تعليمية","📚"),("أخبار","📰"),
    ]):
        db_execute("INSERT OR IGNORE INTO store_categories(name,emoji,sort_order) VALUES(?,?,?)", (name, emoji, i))

# ── صفحة المتجر الرئيسية ──
def show_store(chat_id, uid, message_id=None):
    total  = (db_fetchone("SELECT COUNT(*) AS c FROM store_products WHERE is_active=1") or {}).get("c", 0)
    my_c   = (db_fetchone("SELECT COUNT(*) AS c FROM store_purchases WHERE user_id=?", (uid,)) or {}).get("c", 0)
    mine_c = (db_fetchone("SELECT COUNT(*) AS c FROM store_products WHERE seller_id=? AND is_active=1", (uid,)) or {}).get("c", 0)
    txt   = f"🛒 <b>المتجر</b>\n\n{he(get_store_instructions())}"
    if get_store_show_stats():
        txt += f"\n\n📦 المنتجات: <b>{total}</b>  |  📥 مشترياتي: <b>{my_c}</b>"
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("🗂 التصنيفات",            callback_data="store_cats"),
        types.InlineKeyboardButton("📦 جميع المنتجات",        callback_data="store_all"),
    )
    kb.add(
        types.InlineKeyboardButton(f"📥 تحميلاتي ({my_c})",   callback_data="store_my"),
        types.InlineKeyboardButton(f"📂 منتجاتي ({mine_c})",  callback_data="store_my_listings"),
    )
    kb.add(
        types.InlineKeyboardButton("⬆️ رفع منتج",             callback_data="store_upload_product"),
    )
    kb.add(types.InlineKeyboardButton("التعليمات📜", callback_data="instructions"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع",     callback_data="back_main"))
    _show(chat_id, message_id, txt, kb)

# ── جميع المنتجات ──
def show_store_all(chat_id, uid, message_id, page=1):
    prods = db_fetchall("SELECT * FROM store_products WHERE is_active=1 ORDER BY id DESC")
    total = len(prods); pages = max(1, (total + _STORE_PER_PAGE - 1) // _STORE_PER_PAGE)
    page  = max(1, min(page, pages))
    chunk = prods[(page-1)*_STORE_PER_PAGE : page*_STORE_PER_PAGE]
    txt   = f"📦 <b>جميع المنتجات</b>\nالصفحة {page} من {pages}\n"
    if not chunk: txt += "\nلا يوجد منتجات حالياً."
    kb = types.InlineKeyboardMarkup(row_width=1)
    for p in chunk:
        tag = "✅ " if has_purchased(uid, p["id"]) else ""
        kb.add(types.InlineKeyboardButton(
            f"{tag}{p['name']} — {_fmt_pts(p['price_points'])}",
            callback_data=f"store_prod_{p['id']}"))
    nav = []
    if page > 1:   nav.append(types.InlineKeyboardButton("⬅️ السابق", callback_data=f"store_all_{page-1}"))
    if page < pages: nav.append(types.InlineKeyboardButton("التالي ➡️", callback_data=f"store_all_{page+1}"))
    if nav: kb.add(*nav)
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="store"))
    _show(chat_id, message_id, txt, kb)

# ── تحميلاتي ──
def show_store_my(chat_id, uid, message_id, page=1):
    rows = db_fetchall(
        "SELECT sp.id AS product_id, sp.name, sp.created_at AS prod_ca, sp.file_data "
        "FROM store_purchases pu JOIN store_products sp ON sp.id=pu.product_id "
        "WHERE pu.user_id=? ORDER BY pu.purchased_at DESC", (uid,))
    total = len(rows); pages = max(1, (total + _STORE_PER_PAGE - 1) // _STORE_PER_PAGE)
    page  = max(1, min(page, pages))
    chunk = rows[(page-1)*_STORE_PER_PAGE : page*_STORE_PER_PAGE]
    txt   = f"📥 <b>تحميلاتي ({total} منتج)</b>\nالصفحة {page} من {pages}\n"
    if not chunk: txt += "\nلم تشترِ أي منتج بعد."
    kb = types.InlineKeyboardMarkup(row_width=1)
    for r in chunk:
        age = _time_ago(r["prod_ca"])
        kb.add(types.InlineKeyboardButton(
            f"📥 {r['name']} — {age}",
            callback_data=f"store_prod_{r['product_id']}"))
    nav = []
    if page > 1:   nav.append(types.InlineKeyboardButton("⬅️ السابق", callback_data=f"store_my_{page-1}"))
    if page < pages: nav.append(types.InlineKeyboardButton("التالي ➡️", callback_data=f"store_my_{page+1}"))
    if nav: kb.add(*nav)
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="store"))
    _show(chat_id, message_id, txt, kb)

# ── التصنيفات ──
def show_store_cats(chat_id, uid, message_id):
    cats = get_store_categories()
    kb   = types.InlineKeyboardMarkup(row_width=2)
    btns = []
    for cat in cats:
        cnt = (db_fetchone("SELECT COUNT(*) AS c FROM store_products WHERE category_id=? AND is_active=1", (cat["id"],)) or {}).get("c", 0)
        btns.append(types.InlineKeyboardButton(
            f"{cat['emoji']} {cat['name']} ({cnt})",
            callback_data=f"store_cat_{cat['id']}"))
    kb.add(*btns)
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="store"))
    _show(chat_id, message_id, "🗂 <b>التصنيفات</b>\n\nاختر تصنيفاً:", kb)

# ── منتجات تصنيف ──
def show_store_cat(chat_id, uid, message_id, cat_id, page=1):
    cat   = db_fetchone("SELECT * FROM store_categories WHERE id=?", (cat_id,))
    if not cat:
        _show(chat_id, message_id, "❌ تصنيف غير موجود.", types.InlineKeyboardMarkup()); return
    prods = db_fetchall("SELECT * FROM store_products WHERE category_id=? AND is_active=1 ORDER BY id DESC", (cat_id,))
    total = len(prods); pages = max(1, (total + _STORE_PER_PAGE - 1) // _STORE_PER_PAGE)
    page  = max(1, min(page, pages))
    chunk = prods[(page-1)*_STORE_PER_PAGE : page*_STORE_PER_PAGE]
    txt   = f"{cat['emoji']} <b>{he(cat['name'])}</b>\nالصفحة {page} من {pages} | {total} منتج\n"
    if not chunk: txt += "\nلا يوجد منتجات في هذا التصنيف."
    kb = types.InlineKeyboardMarkup(row_width=1)
    for p in chunk:
        tag = "✅ " if has_purchased(uid, p["id"]) else ""
        kb.add(types.InlineKeyboardButton(
            f"{tag}{p['name']} — {_fmt_pts(p['price_points'])}",
            callback_data=f"store_prod_{p['id']}"))
    nav = []
    if page > 1:   nav.append(types.InlineKeyboardButton("⬅️ السابق", callback_data=f"store_cat_{cat_id}_{page-1}"))
    if page < pages: nav.append(types.InlineKeyboardButton("التالي ➡️", callback_data=f"store_cat_{cat_id}_{page+1}"))
    if nav: kb.add(*nav)
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="store_cats"))
    _show(chat_id, message_id, txt, kb)

# ── تفاصيل منتج ──
def show_store_product(chat_id, uid, message_id, product_id):
    prod = db_fetchone("SELECT * FROM store_products WHERE id=?", (product_id,))
    if not prod:
        _show(chat_id, message_id, "❌ المنتج غير موجود.", types.InlineKeyboardMarkup()); return
    cat     = db_fetchone("SELECT * FROM store_categories WHERE id=?", (prod["category_id"],))
    cat_lbl = f"{cat['emoji']} {cat['name']}" if cat else "غير مصنّف"
    purchased = has_purchased(uid, product_id)
    # معلومات البائع
    seller_id = prod.get("seller_id")
    if seller_id:
        seller_row = db_fetchone("SELECT first_name, username FROM users WHERE id=?", (seller_id,))
        if seller_row:
            s_name = (seller_row.get("first_name") or "").strip()
            s_user = seller_row.get("username") or ""
            owner_lbl = he(s_name) + (f" (@{he(s_user)})" if s_user else "")
        else:
            owner_lbl = f"مستخدم"
    else:
        owner_lbl = "الإدارة 👑"
    # التقييم
    avg_r  = get_product_avg_rating(product_id)
    cnt_r  = get_product_rating_count(product_id)
    rating_lbl = f"{_star_bar(avg_r)} ({avg_r}/5 من {cnt_r} تقييم)" if cnt_r > 0 else "لا يوجد تقييمات بعد"
    txt = (
        f"📦 <b>{he(prod['name'])}</b>\n\n"
        f"📁 التصنيف: {he(cat_lbl)}\n"
        f"👤 البائع: {owner_lbl}\n"
        f"💰 السعر: <b>{_fmt_pts(prod['price_points'])}</b>\n"
        f"⬇️ التحميلات: <b>{prod['downloads_count']}</b>\n"
        f"⭐ التقييم: {rating_lbl}\n"
        f"📅 النشر: {_time_ago(prod['created_at'])}\n\n"
        f"📝 <b>الوصف:</b>\n{he(prod['description'] or 'لا يوجد وصف.')}"
    )
    kb = types.InlineKeyboardMarkup(row_width=1)
    if purchased:
        if prod["file_data"]:
            kb.add(types.InlineKeyboardButton("📥 تحميل الملف", callback_data=f"store_dl_{product_id}"))
        kb.add(types.InlineKeyboardButton("✅ مشترك بالفعل — اضغط تحميل", callback_data="store_noop"))
        # أزرار التقييم للمشترين
        my_rating = (db_fetchone("SELECT rating FROM store_ratings WHERE product_id=? AND user_id=?", (product_id, uid)) or {}).get("rating", 0)
        rate_row = []
        for s in range(1, 6):
            mark = "✅" if s == my_rating else ""
            rate_row.append(types.InlineKeyboardButton(f"{'⭐'*s}{mark}", callback_data=f"store_rate_{product_id}_{s}"))
        kb.add(*rate_row[:3])
        kb.add(*rate_row[3:])
    else:
        if prod.get("seller_id") != uid:
            kb.add(types.InlineKeyboardButton(
                f"🛒 شراء — {_fmt_pts(prod['price_points'])}",
                callback_data=f"store_buy_{product_id}"))
        else:
            kb.add(types.InlineKeyboardButton("🏪 هذا منتجك", callback_data="store_noop"))
    # زر حذف للبائع/الأدمن
    if seller_id == uid or is_admin(uid):
        kb.add(types.InlineKeyboardButton("🗑 حذف المنتج", callback_data=f"store_del_mine_{product_id}"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="store_all"))
    _show(chat_id, message_id, txt, kb)


# ── منتجاتي (التي أبيعها) ──
def show_store_my_listings(chat_id, uid, message_id, page=1):
    rows = db_fetchall(
        "SELECT id, name, price_points, downloads_count, created_at, is_active "
        "FROM store_products WHERE seller_id=? ORDER BY id DESC", (uid,))
    total = len(rows); pages = max(1, (total + _STORE_PER_PAGE - 1) // _STORE_PER_PAGE)
    page  = max(1, min(page, pages))
    chunk = rows[(page-1)*_STORE_PER_PAGE : page*_STORE_PER_PAGE]
    txt   = f"📂 <b>منتجاتي المعروضة للبيع ({total})</b>\nالصفحة {page}/{pages}\n"
    if not chunk: txt += "\nلم ترفع أي منتج بعد."
    kb = types.InlineKeyboardMarkup(row_width=1)
    for r in chunk:
        st = "🟢" if r["is_active"] else "🔴"
        kb.add(types.InlineKeyboardButton(
            f"{st} {r['name']} — {_fmt_pts(r['price_points'])} | ⬇️{r['downloads_count']}",
            callback_data=f"store_prod_{r['id']}"))
    nav = []
    if page > 1:   nav.append(types.InlineKeyboardButton("⬅️ السابق", callback_data=f"store_my_listings_{page-1}"))
    if page < pages: nav.append(types.InlineKeyboardButton("التالي ➡️", callback_data=f"store_my_listings_{page+1}"))
    if nav: kb.add(*nav)
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="store"))
    _show(chat_id, message_id, txt, kb)

# ── إدارة المتجر (أدمن) ──
def show_store_admin(chat_id, uid, message_id):
    total_a = (db_fetchone("SELECT COUNT(*) AS c FROM store_products WHERE is_active=1") or {}).get("c", 0)
    total_all = (db_fetchone("SELECT COUNT(*) AS c FROM store_products") or {}).get("c", 0)
    cats_n  = (db_fetchone("SELECT COUNT(*) AS c FROM store_categories") or {}).get("c", 0)
    stats_v = get_store_show_stats()
    txt = (f"🛒 <b>إدارة المتجر</b>\n\n"
           f"📦 المنتجات: <b>{total_a}/{total_all}</b> (نشط/الكل)\n"
           f"🗂 التصنيفات: <b>{cats_n}</b>\n"
           f"📊 الإحصائيات: {'مرئية 👁' if stats_v else 'مخفية 🙈'}")
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("➕ إضافة منتج",     callback_data="adm_store_add"),
        types.InlineKeyboardButton("📋 قائمة المنتجات", callback_data="adm_store_list"),
    )
    kb.add(
        types.InlineKeyboardButton("🗂 التصنيفات",            callback_data="adm_store_cats"),
        types.InlineKeyboardButton("📊 إخفاء/إظهار إحصائيات", callback_data="adm_store_togstats"),
    )
    kb.add(types.InlineKeyboardButton("✏️ تعديل التعليمات", callback_data="adm_store_instr"))
    kb.add(types.InlineKeyboardButton(
        f"📁 حجم ملف البوت الأقصى للمستخدمين: {get_max_file_size_mb()} MB",
        callback_data="adm_set_max_file_size"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_panel"))
    _show(chat_id, message_id, txt, kb)

def show_store_admin_list(chat_id, uid, message_id, page=1):
    prods = db_fetchall(
        "SELECT p.*, c.name AS cat_name FROM store_products p "
        "LEFT JOIN store_categories c ON c.id=p.category_id ORDER BY p.id DESC")
    total = len(prods); pages = max(1, (total + _STORE_PER_PAGE - 1) // _STORE_PER_PAGE)
    page  = max(1, min(page, pages))
    chunk = prods[(page-1)*_STORE_PER_PAGE : page*_STORE_PER_PAGE]
    txt   = f"📋 <b>المنتجات</b> ({total}) — صفحة {page}/{pages}\n"
    if not chunk: txt += "\nلا يوجد منتجات."
    kb = types.InlineKeyboardMarkup(row_width=1)
    for p in chunk:
        s = "🟢" if p["is_active"] else "🔴"
        kb.add(types.InlineKeyboardButton(
            f"{s} {p['name']} ({_fmt_pts(p['price_points'])})",
            callback_data=f"adm_store_prod_{p['id']}"))
    nav = []
    if page > 1:   nav.append(types.InlineKeyboardButton("⬅️", callback_data=f"adm_store_list_{page-1}"))
    if page < pages: nav.append(types.InlineKeyboardButton("➡️", callback_data=f"adm_store_list_{page+1}"))
    if nav: kb.add(*nav)
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_store"))
    _show(chat_id, message_id, txt, kb)

def show_store_admin_product(chat_id, uid, message_id, product_id):
    prod = db_fetchone(
        "SELECT p.*, c.name AS cat_name FROM store_products p "
        "LEFT JOIN store_categories c ON c.id=p.category_id WHERE p.id=?", (product_id,))
    if not prod:
        _show(chat_id, message_id, "❌ منتج غير موجود.", types.InlineKeyboardMarkup()); return
    status = "🟢 نشط" if prod["is_active"] else "🔴 معطّل"
    dl_c   = prod["downloads_count"]
    txt = (f"📦 <b>{he(prod['name'])}</b>\n"
           f"🗂 {he(prod.get('cat_name') or 'غير مصنّف')}\n"
           f"💰 {_fmt_pts(prod['price_points'])}  |  ⬇️ {dl_c} تحميل\n"
           f"الحالة: {status}\n📅 {_time_ago(prod['created_at'])}\n\n"
           f"📝 {he(prod['description'] or 'لا وصف')}")
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("✏️ الاسم",    callback_data=f"adm_store_en_{product_id}"),
        types.InlineKeyboardButton("✏️ الوصف",    callback_data=f"adm_store_ed_{product_id}"),
    )
    kb.add(
        types.InlineKeyboardButton("💰 السعر",    callback_data=f"adm_store_ep_{product_id}"),
        types.InlineKeyboardButton("📁 التصنيف",  callback_data=f"adm_store_ec_{product_id}"),
    )
    kb.add(
        types.InlineKeyboardButton("📎 ملف جديد", callback_data=f"adm_store_ef_{product_id}"),
        types.InlineKeyboardButton("🔴 تعطيل" if prod["is_active"] else "🟢 تفعيل",
                                   callback_data=f"adm_store_tog_{product_id}"),
    )
    kb.add(types.InlineKeyboardButton("🗑 حذف نهائي", callback_data=f"adm_store_del_{product_id}"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_store_list"))
    _show(chat_id, message_id, txt, kb)

def show_store_admin_cats(chat_id, uid, message_id):
    cats = get_store_categories()
    kb   = types.InlineKeyboardMarkup(row_width=1)
    for cat in cats:
        cnt = (db_fetchone("SELECT COUNT(*) AS c FROM store_products WHERE category_id=?", (cat["id"],)) or {}).get("c", 0)
        kb.add(types.InlineKeyboardButton(
            f"🗑 {cat['emoji']} {cat['name']} ({cnt} منتج)",
            callback_data=f"adm_store_delcat_{cat['id']}"))
    kb.add(types.InlineKeyboardButton("➕ إضافة تصنيف", callback_data="adm_store_addcat"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data="adm_store"))
    _show(chat_id, message_id, "🗂 <b>إدارة التصنيفات</b>\n\nاضغط تصنيفاً لحذفه:", kb)

def _store_cat_pick_markup(product_id, back_cb="adm_store_list"):
    cats = get_store_categories()
    kb   = types.InlineKeyboardMarkup(row_width=2)
    for cat in cats:
        kb.add(types.InlineKeyboardButton(
            f"{cat['emoji']} {cat['name']}",
            callback_data=f"adm_store_setcat_{product_id}_{cat['id']}"))
    kb.add(types.InlineKeyboardButton("🔙 رجوع", callback_data=back_cb))
    return kb


# ============================================================
# Railway Keep-Alive HTTP Server
# ============================================================
def _start_health_server():
    from http.server import BaseHTTPRequestHandler, HTTPServer
    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"OK")
        def log_message(self, *args): pass
    def _serve():
        try:
            srv = HTTPServer(("0.0.0.0", KEEP_ALIVE_PORT), _Handler)
            log.info("Health-check server on port %s", KEEP_ALIVE_PORT)
            srv.serve_forever()
        except Exception as e:
            log.warning("Health server failed: %s", e)
    t = threading.Thread(target=_serve, daemon=True)
    t.start()


def main():
    _start_health_server()
    restored=auto_restore_from_backup()
    log.info("Initialising database…")
    db_init(); db_create_schema(); db_ensure_columns()
    _init_store_categories()

    if restored:
        try:
            bot.send_message(ADMIN_ID,
                "♻️ <b>تمت الاستعادة التلقائية!</b>\n✅ المستخدمون والبوتات محفوظة.")
        except: pass

    _running_before=[r["id"] for r in db_fetchall("SELECT id FROM projects WHERE is_running=1 AND approved=1")]
    db_execute("UPDATE projects SET is_running=0")

    manager.start_watchdog()
    try: manager.restore_running(_running_before)
    except: log.exception("restore_running failed")

    start_auto_backup_scheduler()
    start_expiry_checker()

    try:
        signal.signal(signal.SIGTERM, graceful_shutdown)
        signal.signal(signal.SIGINT,  graceful_shutdown)
    except: pass

    log.info("Hosting bot V6 is up ✅ Admin=%s", ADMIN_ID)
    run_polling()


if __name__ == "__main__":
    main()
