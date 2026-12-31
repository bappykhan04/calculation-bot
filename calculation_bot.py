import os
import asyncio
import re
import ssl
import logging
import queue
import threading
import time

logging.basicConfig(level=logging.INFO)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
from contextlib import contextmanager
from urllib.parse import urlparse, unquote

import pg8000.dbapi
from decimal import Decimal, InvalidOperation

from telegram import Update, ReplyKeyboardMarkup, KeyboardButton
from telegram.ext import (
    Application,
    CommandHandler,
    MessageHandler,
    ContextTypes,
    filters,
)

# =========================================================
# CONFIGURATION
# =========================================================

TOKEN = os.getenv("BOT_TOKEN")
ADMIN_ID = 9293414741
DATABASE_URL = os.getenv("DATABASE_URL")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET")
HOSTNAME = os.getenv("RENDER_EXTERNAL_HOSTNAME")
PORT = int(os.getenv("PORT", "10000"))

if not TOKEN:
    raise RuntimeError("BOT_TOKEN environment variable missing!")

if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL environment variable missing!")

if not WEBHOOK_SECRET:
    raise RuntimeError("WEBHOOK_SECRET environment variable missing!")

if not HOSTNAME:
    raise RuntimeError("RENDER_EXTERNAL_HOSTNAME environment variable missing!")

# =========================================================
# KEYBOARDS
# =========================================================

MAIN_KEYBOARD = ReplyKeyboardMarkup(
    [
        [KeyboardButton("🏠 START"), KeyboardButton("🔄 RESET")],
        [KeyboardButton("📊 TOTAL REPORT")],
    ],
    resize_keyboard=True,
)

ADMIN_KEYBOARD = ReplyKeyboardMarkup(
    [
        [KeyboardButton("👥 ALL USERS")],
        [KeyboardButton("📩 ALL SUBMISSIONS")],
        [KeyboardButton("🏷 SOURCE DETAILS")],
        [KeyboardButton("🌍 COUNTRY DETAILS")],
        [KeyboardButton("📊 USER WISE REPORT")],
        [KeyboardButton("⬅️ BACK TO MENU")],
    ],
    resize_keyboard=True,
)

PAGE_KEYBOARD = ReplyKeyboardMarkup(
    [
        [KeyboardButton("⬅️ PREVIOUS PAGE"), KeyboardButton("NEXT PAGE ➡️")],
        [KeyboardButton("⬅️ ADMIN MENU")],
    ],
    resize_keyboard=True,
)

# =========================================================
# DATABASE - NEON POSTGRESQL
# =========================================================

class PgCursor:
    def __init__(self, cursor, lastrowid=None):
        self._cursor = cursor
        self.lastrowid = lastrowid

    def fetchone(self):
        return self._cursor.fetchone()

    def fetchall(self):
        return self._cursor.fetchall()


class PgConnection:
    def __init__(self, raw_connection):
        self.raw = raw_connection

    def execute(self, sql, params=()):
        statement = sql.replace("?", "%s")
        is_withdrawal_insert = (
            statement.lstrip().upper().startswith("INSERT INTO WITHDRAWALS")
            and "RETURNING" not in statement.upper()
        )

        query_started = time.perf_counter()
        query_label = " ".join(statement.strip().split())[:100]
        try:
            cursor = self.raw.cursor()
            if is_withdrawal_insert:
                statement = statement.rstrip().rstrip(";") + " RETURNING id"

            cursor.execute(statement, params)
        finally:
            logging.info(
                "PERF SQL_DONE duration_ms=%.1f query=%s",
                (time.perf_counter() - query_started) * 1000,
                query_label,
            )

        lastrowid = None
        if is_withdrawal_insert:
            row = cursor.fetchone()
            lastrowid = row[0] if row else None

        return PgCursor(cursor, lastrowid)

    def commit(self):
        self.raw.commit()

    def rollback(self):
        self.raw.rollback()

    def close(self):
        self.raw.close()


# Reuse a small number of PostgreSQL connections instead of opening a new
# TLS/database connection for every Telegram command. This reduces overhead.
_DB_POOL = queue.LifoQueue(maxsize=5)
_DB_POOL_LOCK = threading.Lock()
_DB_POOL_CREATED = 0
_DB_POOL_MAX = 5

def _new_db_connection():
    parsed = urlparse(DATABASE_URL)
    if parsed.scheme not in ("postgres", "postgresql"):
        raise RuntimeError("DATABASE_URL must be a PostgreSQL connection URL")
    return pg8000.dbapi.connect(
        user=unquote(parsed.username or ""),
        password=unquote(parsed.password or ""),
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=(parsed.path or "/").lstrip("/"),
        ssl_context=ssl.create_default_context(),
        timeout=12,
    )

@contextmanager
def get_db():
    global _DB_POOL_CREATED
    pool_started = time.perf_counter()
    raw = None
    pooled = False
    created_new = False
    try:
        raw = _DB_POOL.get_nowait()
        pooled = True
    except queue.Empty:
        with _DB_POOL_LOCK:
            if _DB_POOL_CREATED < _DB_POOL_MAX:
                _DB_POOL_CREATED += 1
                create_new = True
            else:
                create_new = False
        if create_new:
            connect_started = time.perf_counter()
            try:
                raw = _new_db_connection()
                created_new = True
                logging.info(
                    "PERF DB_CONNECT duration_ms=%.1f",
                    (time.perf_counter() - connect_started) * 1000,
                )
            except Exception:
                with _DB_POOL_LOCK:
                    _DB_POOL_CREATED = max(0, _DB_POOL_CREATED - 1)
                logging.exception("Database connection creation failed")
                raise
        else:
            wait_started = time.perf_counter()
            raw = _DB_POOL.get(timeout=12)
            pooled = True
            logging.info(
                "PERF DB_POOL_WAIT duration_ms=%.1f",
                (time.perf_counter() - wait_started) * 1000,
            )

    logging.info(
        "PERF DB_ACQUIRE duration_ms=%.1f pooled=%s new=%s pool_created=%s pool_available=%s",
        (time.perf_counter() - pool_started) * 1000,
        pooled,
        created_new,
        _DB_POOL_CREATED,
        _DB_POOL.qsize(),
    )

    conn = PgConnection(raw)
    reusable = True
    try:
        yield conn
        commit_started = time.perf_counter()
        conn.commit()
        logging.info(
            "PERF DB_COMMIT duration_ms=%.1f",
            (time.perf_counter() - commit_started) * 1000,
        )
    except Exception:
        reusable = False
        try:
            conn.rollback()
        except Exception:
            pass
        try:
            raw.close()
        except Exception:
            pass
        with _DB_POOL_LOCK:
            _DB_POOL_CREATED = max(0, _DB_POOL_CREATED - 1)
        raise
    finally:
        if reusable:
            try:
                _DB_POOL.put_nowait(raw)
            except queue.Full:
                try:
                    raw.close()
                except Exception:
                    pass
                with _DB_POOL_LOCK:
                    _DB_POOL_CREATED = max(0, _DB_POOL_CREATED - 1)


def init_db():
    with get_db() as conn:
        cur = conn.raw.cursor()

        cur.execute("""
            CREATE TABLE IF NOT EXISTS old_calculations (
                id BIGINT PRIMARY KEY,
                user_id BIGINT NOT NULL,
                name TEXT NOT NULL,
                lists BIGINT NOT NULL DEFAULT 0,
                total BIGINT NOT NULL DEFAULT 0
            )
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS withdrawals (
                id BIGINT PRIMARY KEY,
                user_id BIGINT NOT NULL,
                source TEXT NOT NULL,
                amount TEXT NOT NULL,
                total_accounts BIGINT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS countries (
                id BIGINT PRIMARY KEY,
                withdrawal_id BIGINT NOT NULL,
                country TEXT NOT NULL,
                code TEXT NOT NULL,
                accounts BIGINT NOT NULL
            )
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS submissions (
                id BIGINT PRIMARY KEY,
                user_id BIGINT NOT NULL,
                first_name TEXT,
                username TEXT,
                submission_type TEXT NOT NULL,
                raw_text TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS bot_settings (
                setting_key TEXT PRIMARY KEY,
                setting_value TEXT NOT NULL
            )
        """)

        cur.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS old_calculations_user_name
            ON old_calculations(user_id, name)
        """)

        # Indexes keep per-user reports and admin history queries responsive.
        cur.execute("CREATE INDEX IF NOT EXISTS idx_old_calculations_user ON old_calculations(user_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_withdrawals_user ON withdrawals(user_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_countries_withdrawal ON countries(withdrawal_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_submissions_user_id ON submissions(user_id, id DESC)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_submissions_id_desc ON submissions(id DESC)")

        # Attach sequences to existing imported tables and preserve current IDs.
        for table in (
            "old_calculations",
            "withdrawals",
            "countries",
            "submissions",
        ):
            sequence = f"{table}_id_seq"

            cur.execute(f"CREATE SEQUENCE IF NOT EXISTS {sequence}")

            cur.execute(f"""
                ALTER TABLE {table}
                ALTER COLUMN id SET DEFAULT nextval('{sequence}')
            """)

            cur.execute(f"""
                ALTER SEQUENCE {sequence}
                OWNED BY {table}.id
            """)

            cur.execute(f"""
                SELECT setval(
                    '{sequence}',
                    COALESCE((SELECT MAX(id) FROM {table}), 0) + 1,
                    false
                )
            """)

        reset_requested = os.getenv("RESET_DATA_ONCE", "").strip().lower() in {
            "1", "true", "yes", "on"
        }
        if reset_requested:
            cur.execute("""
                SELECT setting_value FROM bot_settings
                WHERE setting_key = 'fresh_start_reset_v1'
            """)
            if not cur.fetchone():
                cur.execute("""
                    TRUNCATE TABLE countries, withdrawals,
                        old_calculations, submissions RESTART IDENTITY
                """)
                cur.execute("""
                    INSERT INTO bot_settings (setting_key, setting_value)
                    VALUES ('fresh_start_reset_v1', 'done')
                    ON CONFLICT (setting_key)
                    DO UPDATE SET setting_value = EXCLUDED.setting_value
                """)
                logging.warning("One-time fresh-start data reset completed.")


# =========================================================
# OLD CALCULATION PARSER
# =========================================================

def parse_lists(text):
    results = []
    pattern = (
        r"(?P<name>[^\n:]+?)\s*:\s*"
        r"(?:(?!تعداد|সংখ্যা|عدد).)*"
        r"(?:تعداد|সংখ্যা|عدد)\s*[:：]?\s*"
        r"(?P<count>[0-9]+)"
    )

    for match in re.finditer(pattern, text, re.DOTALL):
        results.append((
            match.group("name").strip(),
            int(match.group("count")),
        ))

    return results


def save_old_list_and_submission(user, items, raw_text):
    # Combine repeated names before one multi-row UPSERT. This preserves the
    # original behavior: each occurrence counts as one list and totals add up.
    aggregated = {}
    for name, count in items:
        previous_lists, previous_total = aggregated.get(name, (0, 0))
        aggregated[name] = (previous_lists + 1, previous_total + count)

    with get_db() as conn:
        if aggregated:
            rows = [(user.id, name, lists, total)
                    for name, (lists, total) in aggregated.items()]
            values_sql = ", ".join(["(?, ?, ?, ?)"] * len(rows))
            params = tuple(value for row in rows for value in row)
            sql = """
                INSERT INTO old_calculations (user_id, name, lists, total)
                VALUES __VALUES_SQL__
                ON CONFLICT(user_id, name)
                DO UPDATE SET
                    lists = old_calculations.lists + EXCLUDED.lists,
                    total = old_calculations.total + EXCLUDED.total
            """.replace("__VALUES_SQL__", values_sql)
            conn.execute(sql, params)

        conn.execute("""
            INSERT INTO submissions
                (user_id, first_name, username, submission_type, raw_text)
            VALUES (?, ?, ?, ?, ?)
        """, (user.id, user.first_name or "Unknown", user.username,
              "OLD CALCULATION", raw_text))


# WITHDRAWAL PARSER
# Supports Telegram forwarded text and captions.
# =========================================================

def parse_withdrawal(text):
    source_match = re.search(
        r"Source\s*[:：]\s*`?\s*([A-Za-z0-9_-]+)",
        text,
        re.IGNORECASE,
    )

    amount_match = re.search(
        r"\$\s*`?\s*([0-9]+(?:\.[0-9]+)?)",
        text,
    )

    country_header = re.search(
        r"Country\s+details",
        text,
        re.IGNORECASE,
    )

    if not source_match or not amount_match or not country_header:
        return None

    country_text = text[country_header.end():]
    country_text = re.split(
        r"TOTAL\s+ACCOUNTS|REQUEST\s+TIME",
        country_text,
        maxsplit=1,
        flags=re.IGNORECASE,
    )[0]

    countries = []
    country_pattern = (
        r"\+(\d{1,4})\s+"
        r"([^:\n]+?)\s*[:：]\s*`?\s*([0-9,]+)"
    )

    for match in re.finditer(country_pattern, country_text):
        countries.append({
            "code": "+" + match.group(1),
            "country": match.group(2).strip(),
            "accounts": int(match.group(3).replace(",", "")),
        })

    if not countries:
        return None

    account_match = re.search(
        r"TOTAL\s+ACCOUNTS\s*[:：]\s*`?\s*([0-9,]+)",
        text,
        re.IGNORECASE,
    )

    try:
        source = source_match.group(1).upper()
        amount = Decimal(amount_match.group(1))

        if account_match:
            total_accounts = int(account_match.group(1).replace(",", ""))
        else:
            total_accounts = sum(item["accounts"] for item in countries)

        if not amount.is_finite() or amount < 0 or total_accounts < 0:
            return None

        return {
            "source": source,
            "amount": amount,
            "total_accounts": total_accounts,
            "countries": countries,
        }

    except (ValueError, InvalidOperation):
        return None


def save_withdrawal_and_submission(user, item, raw_text):
    with get_db() as conn:
        cursor = conn.execute("""
            INSERT INTO withdrawals (user_id, source, amount, total_accounts)
            VALUES (?, ?, ?, ?)
        """, (user.id, item["source"], str(item["amount"]), item["total_accounts"]))
        withdrawal_id = cursor.lastrowid

        countries = item["countries"]
        if countries:
            values_sql = ", ".join(["(?, ?, ?, ?)"] * len(countries))
            params = tuple(
                value
                for country in countries
                for value in (
                    withdrawal_id, country["country"],
                    country["code"], country["accounts"]
                )
            )
            sql = """
                INSERT INTO countries (withdrawal_id, country, code, accounts)
                VALUES __VALUES_SQL__
            """.replace("__VALUES_SQL__", values_sql)
            conn.execute(sql, params)

        conn.execute("""
            INSERT INTO submissions
                (user_id, first_name, username, submission_type, raw_text)
            VALUES (?, ?, ?, ?, ?)
        """, (user.id, user.first_name or "Unknown", user.username,
              "WITHDRAWAL", raw_text))


def get_total_report_data(user_id):
    with get_db() as conn:
        old_rows = conn.execute("""
            SELECT name, lists, total FROM old_calculations
            WHERE user_id = ? ORDER BY name
        """, (user_id,)).fetchall()
        source_rows = conn.execute("""
            SELECT source, COUNT(*), COALESCE(SUM(total_accounts), 0),
                   COALESCE(SUM(CAST(amount AS NUMERIC)), 0)
            FROM withdrawals WHERE user_id = ?
            GROUP BY source ORDER BY source
        """, (user_id,)).fetchall()
        country_rows = conn.execute("""
            SELECT c.country, c.code, SUM(c.accounts)
            FROM countries c JOIN withdrawals w ON w.id = c.withdrawal_id
            WHERE w.user_id = ?
            GROUP BY c.country, c.code ORDER BY c.country
        """, (user_id,)).fetchall()

    # Grouped source totals equal the overall withdrawal totals, so no
    # separate summary query is needed.
    withdrawal_summary = (
        sum(row[1] for row in source_rows),
        sum(row[2] for row in source_rows),
        sum((row[3] for row in source_rows), Decimal("0")),
    )
    return old_rows, withdrawal_summary, source_rows, country_rows


def get_source_report_data(user_id):
    with get_db() as conn:
        return conn.execute("""
            SELECT source, COUNT(*), COALESCE(SUM(total_accounts), 0),
                   COALESCE(SUM(CAST(amount AS NUMERIC)), 0)
            FROM withdrawals WHERE user_id = ?
            GROUP BY source ORDER BY source
        """, (user_id,)).fetchall()


def get_country_report_data(user_id):
    with get_db() as conn:
        return conn.execute("""
            SELECT c.country, c.code, SUM(c.accounts),
                   COUNT(DISTINCT c.withdrawal_id)
            FROM countries c JOIN withdrawals w ON w.id = c.withdrawal_id
            WHERE w.user_id = ?
            GROUP BY c.country, c.code ORDER BY c.country
        """, (user_id,)).fetchall()


def reset_user_data(user_id):
    with get_db() as conn:
        # One data-modifying CTE replaces four separate DELETE round trips.
        conn.execute("""
            WITH target_withdrawals AS MATERIALIZED (
                SELECT id FROM withdrawals WHERE user_id = ?
            ),
            deleted_countries AS (
                DELETE FROM countries
                WHERE withdrawal_id IN (SELECT id FROM target_withdrawals)
                RETURNING id
            ),
            deleted_old_calculations AS (
                DELETE FROM old_calculations WHERE user_id = ?
                RETURNING id
            ),
            deleted_withdrawals AS (
                DELETE FROM withdrawals WHERE user_id = ?
                RETURNING id
            ),
            deleted_submissions AS (
                DELETE FROM submissions WHERE user_id = ?
                RETURNING id
            )
            SELECT
                (SELECT COUNT(*) FROM deleted_countries),
                (SELECT COUNT(*) FROM deleted_old_calculations),
                (SELECT COUNT(*) FROM deleted_withdrawals),
                (SELECT COUNT(*) FROM deleted_submissions)
        """, (user_id, user_id, user_id, user_id))


def get_admin_users_data():
    with get_db() as conn:
        return conn.execute("""
            SELECT user_id, MAX(first_name), MAX(username), COUNT(*)
            FROM submissions GROUP BY user_id ORDER BY user_id
        """).fetchall()


def get_submission_page_data(offset):
    with get_db() as conn:
        rows = conn.execute("""
            SELECT id, user_id, first_name, username,
                   submission_type, raw_text, created_at
            FROM submissions ORDER BY id DESC LIMIT 5 OFFSET ?
        """, (offset,)).fetchall()
        total_count = conn.execute(
            "SELECT COUNT(*) FROM submissions"
        ).fetchone()[0]
    return rows, total_count


def get_admin_sources_data():
    with get_db() as conn:
        return conn.execute("""
            SELECT source, COUNT(*), SUM(total_accounts),
                   SUM(CAST(amount AS NUMERIC))
            FROM withdrawals GROUP BY source ORDER BY source
        """).fetchall()


def get_admin_countries_data():
    with get_db() as conn:
        return conn.execute("""
            SELECT c.country, c.code, SUM(c.accounts)
            FROM countries c JOIN withdrawals w ON w.id = c.withdrawal_id
            GROUP BY c.country, c.code ORDER BY c.country
        """).fetchall()


def get_user_report_data(target_id):
    with get_db() as conn:
        old_total = conn.execute("""
            SELECT COUNT(*), COALESCE(SUM(total), 0)
            FROM old_calculations WHERE user_id = ?
        """, (target_id,)).fetchone()
        withdrawal = conn.execute("""
            SELECT COUNT(*), COALESCE(SUM(total_accounts), 0),
                   COALESCE(SUM(CAST(amount AS NUMERIC)), 0)
            FROM withdrawals WHERE user_id = ?
        """, (target_id,)).fetchone()
        profile = conn.execute("""
            SELECT first_name, username FROM submissions
            WHERE user_id = ? ORDER BY id DESC LIMIT 1
        """, (target_id,)).fetchone()
    return old_total, withdrawal, profile


async def run_db(function, *args):
    operation = getattr(function, "__name__", "database_operation")
    started = time.perf_counter()
    logging.info("PERF DB_START operation=%s", operation)
    try:
        result = await asyncio.to_thread(function, *args)
        return result
    finally:
        elapsed_ms = (time.perf_counter() - started) * 1000
        logging.info("PERF DB_DONE operation=%s duration_ms=%.1f", operation, elapsed_ms)


async def reply_timed(message, text, **kwargs):
    started = time.perf_counter()
    await message.reply_text(text, **kwargs)
    elapsed_ms = (time.perf_counter() - started) * 1000
    logging.info("PERF TELEGRAM_REPLY duration_ms=%.1f", elapsed_ms)


# USER COMMANDS
# =========================================================

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(
        "🧮 SMART CALCULATION BOT\n\n"
        "📩 Send or Forward Your Lists\n\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "📊 /total - Complete Report\n"
        "🏷 /source - Source Wise Report\n"
        "🌍 /country - Country Wise Report\n"
        "🔄 /reset - Reset Your Calculations\n\n"
        "OLD CALCULATION:\n"
        "Name + সংখ্যা\n\n"
        "WITHDRAWAL CALCULATION:\n"
        "Source + Amount + Country\n\n"
        "💾 Permanent Database Enabled",
        reply_markup=MAIN_KEYBOARD,
    )


async def total(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    old_rows, withdrawal_summary, source_rows, country_rows = await run_db(
        get_total_report_data, uid
    )

    if not old_rows and not withdrawal_summary[0]:
        await update.effective_message.reply_text(
            "❌ কোনো হিসাব পাওয়া যায়নি।", reply_markup=MAIN_KEYBOARD
        )
        return

    report = "🧮 SMART CALCULATION REPORT\n\n"
    if old_rows:
        old_lists = sum(row[1] for row in old_rows)
        old_total = sum(row[2] for row in old_rows)
        report += "📋 OLD CALCULATION\n\n"
        for name, lists, amount in old_rows:
            report += f"👤 {name}\n📋 Lists: {lists}\n✅ Total: {amount}\n\n"
        report += f"Old Total Lists: {old_lists}\nOld Grand Total: {old_total}\n\n"

    total_lists, total_accounts, total_amount = withdrawal_summary
    if total_lists:
        report += "━━━━━━━━━━━━━━━━━━\n💰 WITHDRAWAL CALCULATION\n\n"
        report += (
            f"📋 Total Lists: {total_lists}\n"
            f"👥 Total Accounts: {total_accounts}\n"
            f"💰 Total Amount: {Decimal(total_amount):.2f} USDT\n\n"
        )
        report += "🏷 SOURCE DETAILS\n"
        for source_name, lists, accounts, amount in source_rows:
            report += (
                f"• {source_name}: {lists} Lists, {accounts} Accounts, "
                f"{Decimal(amount):.2f} USDT\n"
            )
        report += "\n🌍 COUNTRY DETAILS\n"
        for name, code, accounts in country_rows:
            report += f"• {name} ({code}): {accounts} Accounts\n"

    for start_index in range(0, len(report), 3900):
        await update.effective_message.reply_text(
            report[start_index:start_index + 3900], reply_markup=MAIN_KEYBOARD
        )


async def source(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    rows = await run_db(get_source_report_data, uid)

    if not rows:
        await update.effective_message.reply_text("❌ কোনো Source পাওয়া যায়নি।")
        return

    report = "🏷 SOURCE WISE REPORT\n\n"
    for name, lists, accounts, amount in rows:
        report += (
            f"🔹 Source: {name}\n"
            f"📋 Lists: {lists}\n"
            f"👥 Accounts: {accounts}\n"
            f"💰 Amount: {Decimal(amount):.2f} USDT\n\n"
        )
    await update.effective_message.reply_text(report[:3900])


async def country(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    rows = await run_db(get_country_report_data, uid)

    if not rows:
        await update.effective_message.reply_text("❌ কোনো Country পাওয়া যায়নি।")
        return

    report = "🌍 COUNTRY WISE REPORT\n\n"
    for name, code, accounts, lists in rows:
        report += (
            f"🌎 Country: {name}\n"
            f"📞 Code: {code}\n"
            f"📋 Lists: {lists}\n"
            f"👥 Accounts: {accounts}\n\n"
        )
    await update.effective_message.reply_text(report[:3900])


async def reset(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    await run_db(reset_user_data, uid)
    await update.effective_message.reply_text(
        "🔄 ALL YOUR CALCULATIONS RESET\n\n"
        "✅ Old Calculation Cleared\n"
        "✅ Withdrawal Calculation Cleared\n"
        "✅ Your Submission History Cleared",
        reply_markup=MAIN_KEYBOARD,
    )


async def admin(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        await update.effective_message.reply_text("⛔ Admin Access Denied.")
        return

    await update.effective_message.reply_text(
        "🔐 ADMIN PANEL\n\nSelect an option:",
        reply_markup=ADMIN_KEYBOARD,
    )


async def admin_users(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return
    rows = await run_db(get_admin_users_data)
    if not rows:
        await update.effective_message.reply_text("এখনো কোনো submission পাওয়া যায়নি।")
        return
    report = f"👥 ALL USERS: {len(rows)}\n\n"
    for uid, name, username, count in rows:
        report += (
            f"👤 {name or 'Unknown'}\n"
            f"🆔 ID: {uid}\n"
            f"Username: @{username if username else 'None'}\n"
            f"Submissions: {count}\n\n"
        )
    for index in range(0, len(report), 3900):
        await update.effective_message.reply_text(
            report[index:index + 3900], reply_markup=ADMIN_KEYBOARD
        )


async def admin_submissions(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return

    context.user_data["admin_page"] = 0
    await show_submission_page(update, context)


async def show_submission_page(update, context):
    page = context.user_data.get("admin_page", 0)
    offset = page * 5
    rows, total_count = await run_db(get_submission_page_data, offset)

    if not rows:
        await update.effective_message.reply_text(
            "এই পৃষ্ঠায় আর কোনো submission নেই।", reply_markup=PAGE_KEYBOARD
        )
        return

    report = f"📩 ALL SUBMISSIONS\nPage: {page + 1}\nTotal Records: {total_count}\n\n"
    for sid, uid, name, username, kind, raw, created in rows:
        report += (
            "━━━━━━━━━━━━━━━━━━\n"
            f"Record: #{sid}\n"
            f"User: {name or 'Unknown'}\n"
            f"User ID: {uid}\n"
            f"Username: @{username if username else 'None'}\n"
            f"Type: {kind}\n"
            f"Date: {created}\n\n"
            f"SUBMITTED LIST:\n{raw[:500]}\n\n"
        )
    await update.effective_message.reply_text(report[:3900], reply_markup=PAGE_KEYBOARD)


async def admin_sources(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return
    rows = await run_db(get_admin_sources_data)
    if not rows:
        await update.effective_message.reply_text("কোনো Source data নেই।")
        return
    report = "🏷 ALL SOURCE DETAILS\n\n"
    for name, lists, accounts, amount in rows:
        report += (
            f"Source: {name}\nLists: {lists}\nAccounts: {accounts}\n"
            f"Amount: {Decimal(amount or 0):.2f} USDT\n\n"
        )
    await update.effective_message.reply_text(report[:3900])


async def admin_countries(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return
    rows = await run_db(get_admin_countries_data)
    if not rows:
        await update.effective_message.reply_text("কোনো Country data নেই।")
        return
    report = "🌍 ALL COUNTRY DETAILS\n\n"
    for name, code, accounts in rows:
        report += f"Country: {name}\nCode: {code}\nAccounts: {accounts}\n\n"
    await update.effective_message.reply_text(report[:3900])


async def admin_user_report(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return

    context.user_data["waiting_user_id"] = True
    await update.effective_message.reply_text(
        "যে User-এর রিপোর্ট দেখতে চাও তার Telegram Numeric ID পাঠাও।",
        reply_markup=ADMIN_KEYBOARD,
    )


async def show_user_report(update, target_id):
    old_total, withdrawal, profile = await run_db(get_user_report_data, target_id)
    report = (
        "👤 USER WISE REPORT\n\n"
        f"User ID: {target_id}\n"
        f"Name: {profile[0] if profile else 'Unknown'}\n"
        f"Username: @{profile[1] if profile and profile[1] else 'None'}\n\n"
        f"Old Calculation Records: {old_total[0]}\n"
        f"Old Grand Total: {old_total[1]}\n\n"
        f"Withdrawal Lists: {withdrawal[0]}\n"
        f"Withdrawal Accounts: {withdrawal[1]}\n"
        f"Withdrawal Amount: {Decimal(withdrawal[2]):.2f} USDT"
    )
    await update.effective_message.reply_text(report, reply_markup=ADMIN_KEYBOARD)


async def receive_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user

    if not message or not user:
        return

    text = message.text or message.caption or ""
    command = text.strip()

    # Main menu buttons
    if command == "🏠 START":
        await start(update, context)
        return

    if command == "🔄 RESET":
        await reset(update, context)
        return

    if command == "📊 TOTAL REPORT":
        await total(update, context)
        return

    # Admin menu buttons
    if command == "⬅️ BACK TO MENU":
        if is_admin(user.id):
            await start(update, context)
            await admin(update, context)
        else:
            await start(update, context)
        return

    if command == "👥 ALL USERS":
        await admin_users(update, context)
        return

    if command == "📩 ALL SUBMISSIONS":
        await admin_submissions(update, context)
        return

    if command == "🏷 SOURCE DETAILS":
        await admin_sources(update, context)
        return

    if command == "🌍 COUNTRY DETAILS":
        await admin_countries(update, context)
        return

    if command == "📊 USER WISE REPORT":
        await admin_user_report(update, context)
        return

    if command == "⬅️ ADMIN MENU":
        await admin(update, context)
        return

    if command == "NEXT PAGE ➡️":
        if is_admin(user.id):
            context.user_data["admin_page"] = (
                context.user_data.get("admin_page", 0) + 1
            )
            await show_submission_page(update, context)
        return

    if command == "⬅️ PREVIOUS PAGE":
        if is_admin(user.id):
            context.user_data["admin_page"] = max(
                0, context.user_data.get("admin_page", 0) - 1
            )
            await show_submission_page(update, context)
        return

    # Admin asks for a user's numeric ID
    if context.user_data.get("waiting_user_id"):
        if not is_admin(user.id):
            return

        if not command.isdigit():
            await message.reply_text("সঠিক Numeric ID পাঠাও।")
            return

        context.user_data["waiting_user_id"] = False
        await show_user_report(update, int(command))
        return

    # Ignore empty messages and unrelated media
    if not text:
        await message.reply_text("❌ Text পাওয়া যায়নি।")
        return

    # Withdrawal list
    if re.search(r"Source\s*[:：]", text, re.IGNORECASE):
        parse_started = time.perf_counter()
        item = parse_withdrawal(text)
        logging.info(
            "PERF PARSE_DONE type=withdrawal duration_ms=%.1f",
            (time.perf_counter() - parse_started) * 1000,
        )

        if not item:
            await message.reply_text(
                "❌ Withdrawal List বুঝতে পারিনি!\n"
                "Source, Amount এবং Country details পরীক্ষা করো।"
            )
            return

        try:
            await run_db(save_withdrawal_and_submission, user, item, text)

            await reply_timed(
                message,
                "✅ WITHDRAWAL LIST ADDED\n\n"
                f"🏷 Source: {item['source']}\n"
                f"👥 Total Accounts: {item['total_accounts']}\n"
                f"💰 Amount: {item['amount']:.2f} USDT\n"
                f"🌍 Countries: {len(item['countries'])}\n\n"
                "📊 Report: /total",
                reply_markup=MAIN_KEYBOARD,
            )
        except Exception:
            logging.exception("Failed to save withdrawal submission")
            await message.reply_text("❌ Database Error! Save করা যায়নি।")

        return

    # Old calculation list
    parse_started = time.perf_counter()
    items = parse_lists(text)
    logging.info(
        "PERF PARSE_DONE type=old_calculation duration_ms=%.1f",
        (time.perf_counter() - parse_started) * 1000,
    )

    if not items:
        await message.reply_text(
            "❌ List বুঝতে পারিনি। সঠিক List আবার পাঠাও।"
        )
        return

    try:
        await run_db(save_old_list_and_submission, user, items, text)

        await reply_timed(
            message,
            f"✅ {len(items)} টি List যোগ হয়েছে।\n"
            "📊 হিসাব দেখতে /total দাও।",
            reply_markup=MAIN_KEYBOARD,
        )
    except Exception:
        logging.exception("Failed to save old calculation submission")
        await message.reply_text("❌ Database Error!")


# =========================================================
# MAIN - RENDER WEBHOOK
# =========================================================

def main():
    init_db()

    app = Application.builder().token(TOKEN).concurrent_updates(16).build()

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("total", total))
    app.add_handler(CommandHandler("source", source))
    app.add_handler(CommandHandler("country", country))
    app.add_handler(CommandHandler("reset", reset))
    app.add_handler(CommandHandler("admin", admin))

    app.add_handler(
        MessageHandler(
            (filters.TEXT | filters.CAPTION) & ~filters.COMMAND,
            receive_message,
        )
    )

    print("Smart Calculation Bot is starting with Render webhook...")

    app.run_webhook(
        listen="0.0.0.0",
        port=PORT,
        url_path="telegram",
        webhook_url=f"https://{HOSTNAME}/telegram",
        secret_token=WEBHOOK_SECRET,
    )


if __name__ == "__main__":
    main()
