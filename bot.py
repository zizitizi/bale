import os, re, json, sqlite3, asyncio, logging
from collections import defaultdict
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from pathlib import Path

import aiohttp
import pandas as pd
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment
from openpyxl.utils import get_column_letter

BASE = Path(__file__).resolve().parent
DB_PATH = os.getenv('DB_PATH', str(BASE / 'data' / 'bot.db'))
TOKEN = os.getenv('BALE_BOT_TOKEN', '').strip()
ADMIN_IDS = {int(x.strip()) for x in os.getenv('ADMIN_IDS', '').split(',') if x.strip().isdigit()}
TZ = ZoneInfo(os.getenv('TIMEZONE', 'Asia/Tehran'))
API = 'https://tapi.bale.ai/bot'
PAGE_SIZE = 8

# تنظیمات هم‌زمانی و مدیریت سشن‌ها از طریق Environment قابل تغییر هستند.
WORKER_COUNT = max(1, int(os.getenv('WORKER_COUNT', '20')))
QUEUE_MAX_SIZE = max(WORKER_COUNT, int(os.getenv('QUEUE_MAX_SIZE', '500')))
SESSION_IDLE_TIMEOUT = max(60, int(os.getenv('SESSION_IDLE_TIMEOUT', '180')))
SESSION_CLEANUP_INTERVAL = max(10, int(os.getenv('SESSION_CLEANUP_INTERVAL', '30')))
SQLITE_BUSY_TIMEOUT_MS = max(1000, int(os.getenv('SQLITE_BUSY_TIMEOUT_MS', '10000')))

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')



def norm_code(value):
    if value is None or value == '':
        return ''
    try:
        number = float(value)
        if number.is_integer():
            return str(int(number))
    except (TypeError, ValueError):
        pass
    return str(value).strip()


def load_data():
    salons_df = pd.read_excel(BASE / 'saloons.ods', engine='odf').fillna('')
    stations_df = pd.read_excel(BASE / 'stations.ods', engine='odf').fillna('')
    cats_df = pd.read_excel(BASE / 'stop_cat.ods', engine='odf', header=None).fillna('')
    stops_df = pd.read_excel(BASE / 'stop.ods', engine='odf', sheet_name='Sheet2').fillna('')

    for df in (salons_df, stations_df, cats_df, stops_df):
        df.columns = [str(x).strip() for x in df.columns]

    salons = [
        {'code': norm_code(r['کد سالن']), 'name': str(r['نام سالن']).strip()}
        for _, r in salons_df.iterrows() if norm_code(r['کد سالن'])
    ]

    stations = []
    for _, r in stations_df.iterrows():
        code = norm_code(r['کد محل'])
        # کد سالن محل در فایل جدید، کد کامل سالن (1 تا 12) است؛ رقم اول نیست.
        salon_code = norm_code(r['کد سالن محل'])
        if code and salon_code:
            stations.append({
                'code': code, 'salon_code': salon_code,
                'station_code': salon_code, 'name': str(r['نام محل']).strip()
            })

    if cats_df.shape[1] < 2:
        raise ValueError('فایل stop_cat.ods باید دو ستون نام دسته‌بندی و کد دسته‌بندی داشته باشد.')
    categories = []
    # این فایل header ندارد؛ ردیف اول «بدون مشکل / 1» نیز یک دسته واقعی است.
    for _, r in cats_df.iterrows():
        name = str(r.iloc[0]).strip()
        code = norm_code(r.iloc[1])
        if name and code:
            categories.append({'code': code, 'name': name})

    required = {'کد', 'کد دسته بندی', 'علت توقف'}
    if not required.issubset(set(stops_df.columns)):
        raise ValueError(f'Sheet2 فایل stop.ods باید ستون‌های {required} را داشته باشد.')
    stops = []
    for _, r in stops_df.iterrows():
        code = norm_code(r['کد'])
        category_code = norm_code(r['کد دسته بندی'])
        name = str(r['علت توقف']).strip()
        if code and category_code and name:
            stops.append({'code': code, 'category_code': category_code, 'name': name})

    return salons, stations, categories, stops


SALONS, STATIONS, CATEGORIES, STOPS = load_data()


def db():
    # هر عملیات اتصال مستقل دارد؛ WAL خواندن هم‌زمان را بهتر می‌کند.
    c = sqlite3.connect(DB_PATH, timeout=SQLITE_BUSY_TIMEOUT_MS / 1000)
    c.row_factory = sqlite3.Row
    c.execute(f'PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS}')
    return c


def init_db():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    with db() as c:
        c.execute('PRAGMA journal_mode=WAL')
        c.execute('PRAGMA synchronous=NORMAL')
        c.execute('''CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY, full_name TEXT, phone TEXT,
            authorized INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL)''')
        c.execute('''CREATE TABLE IF NOT EXISTS reports (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL, full_name TEXT NOT NULL, phone TEXT NOT NULL,
            salon_code TEXT NOT NULL, salon_name TEXT NOT NULL,
            station_code TEXT NOT NULL, station_source_code TEXT NOT NULL, station_name TEXT NOT NULL,
            category_code TEXT NOT NULL DEFAULT '', category_name TEXT NOT NULL DEFAULT '',
            stop_code TEXT NOT NULL, stop_name TEXT NOT NULL, order_id TEXT, created_at TEXT NOT NULL)''')
        c.execute('''CREATE TABLE IF NOT EXISTS states (
            user_id INTEGER PRIMARY KEY, state TEXT, payload TEXT, updated_at TEXT)''')
        c.execute('''CREATE TABLE IF NOT EXISTS update_inbox (
            update_id INTEGER PRIMARY KEY,
            payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            created_at TEXT NOT NULL,
            processed_at TEXT)''')
        c.execute('''CREATE TABLE IF NOT EXISTS bot_meta (
            key TEXT PRIMARY KEY, value TEXT NOT NULL)''')

        # مهاجرت امن دیتابیس نسخه‌های قبلی
        report_columns = {row['name'] for row in c.execute('PRAGMA table_info(reports)').fetchall()}
        if 'category_code' not in report_columns:
            c.execute("ALTER TABLE reports ADD COLUMN category_code TEXT NOT NULL DEFAULT ''")
        if 'category_name' not in report_columns:
            c.execute("ALTER TABLE reports ADD COLUMN category_name TEXT NOT NULL DEFAULT ''")

        state_columns = {row['name'] for row in c.execute('PRAGMA table_info(states)').fetchall()}
        if 'updated_at' not in state_columns:
            c.execute('ALTER TABLE states ADD COLUMN updated_at TEXT')
            # سشن‌های قدیمی از زمان مهاجرت ۳ دقیقه فرصت خواهند داشت.
            now = datetime.now(TZ).isoformat(timespec='seconds')
            c.execute('UPDATE states SET updated_at=? WHERE updated_at IS NULL', (now,))

        c.execute("UPDATE update_inbox SET status='pending' WHERE status='processing'")
        c.execute('CREATE INDEX IF NOT EXISTS idx_states_updated_at ON states(updated_at)')
        c.execute('CREATE INDEX IF NOT EXISTS idx_inbox_status ON update_inbox(status, update_id)')


def get_state(uid):
    with db() as c:
        r = c.execute('SELECT state,payload,updated_at FROM states WHERE user_id=?', (uid,)).fetchone()
        if not r:
            return None, {}
        updated_at = r['updated_at']
        if updated_at:
            try:
                last_activity = datetime.fromisoformat(updated_at)
                if (datetime.now(TZ) - last_activity).total_seconds() >= SESSION_IDLE_TIMEOUT:
                    c.execute('DELETE FROM states WHERE user_id=?', (uid,))
                    return None, {}
            except ValueError:
                c.execute('DELETE FROM states WHERE user_id=?', (uid,))
                return None, {}
    return r['state'], json.loads(r['payload'] or '{}')


def set_state(uid, state, payload=None):
    now = datetime.now(TZ).isoformat(timespec='seconds')
    with db() as c:
        c.execute('''INSERT INTO states(user_id,state,payload,updated_at) VALUES(?,?,?,?)
                     ON CONFLICT(user_id) DO UPDATE SET state=excluded.state,
                     payload=excluded.payload, updated_at=excluded.updated_at''',
                  (uid, state, json.dumps(payload or {}, ensure_ascii=False), now))


def touch_state(uid):
    now = datetime.now(TZ).isoformat(timespec='seconds')
    with db() as c:
        c.execute('UPDATE states SET updated_at=? WHERE user_id=?', (now, uid))


def clear_state(uid):
    with db() as c:
        c.execute('DELETE FROM states WHERE user_id=?', (uid,))


def cleanup_expired_states():
    cutoff = (datetime.now(TZ) - timedelta(seconds=SESSION_IDLE_TIMEOUT)).isoformat(timespec='seconds')
    with db() as c:
        cur = c.execute('DELETE FROM states WHERE updated_at IS NULL OR updated_at < ?', (cutoff,))
        return cur.rowcount


def get_saved_offset():
    with db() as c:
        row = c.execute("SELECT value FROM bot_meta WHERE key='poll_offset'").fetchone()
    return int(row['value']) if row else 0


def save_incoming_update(update):
    # ثبت پایدار Update پیش از جلو بردن offset.
    update_id = int(update['update_id'])
    now = datetime.now(TZ).isoformat(timespec='seconds')
    with db() as c:
        cur = c.execute('''INSERT OR IGNORE INTO update_inbox(update_id,payload,status,created_at)
                           VALUES(?,?,'pending',?)''',
                        (update_id, json.dumps(update, ensure_ascii=False), now))
        return cur.rowcount == 1


def save_poll_offset(offset):
    with db() as c:
        c.execute('''INSERT INTO bot_meta(key,value) VALUES('poll_offset',?)
                     ON CONFLICT(key) DO UPDATE SET value=excluded.value''', (str(offset),))


def pending_update_ids():
    with db() as c:
        rows = c.execute("SELECT update_id FROM update_inbox WHERE status='pending' ORDER BY update_id").fetchall()
    return [int(row['update_id']) for row in rows]


def claim_incoming_update(update_id):
    """یک Update را به‌صورت اتمیک برای یک Worker رزرو و payload آن را برمی‌گرداند."""
    with db() as c:
        cur = c.execute(
            "UPDATE update_inbox SET status='processing' WHERE update_id=? AND status='pending'",
            (update_id,)
        )
        if cur.rowcount != 1:
            return None
        row = c.execute('SELECT payload FROM update_inbox WHERE update_id=?', (update_id,)).fetchone()
    return json.loads(row['payload']) if row else None


def finish_incoming_update(update_id, failed=False):
    status = 'failed' if failed else 'done'
    now = datetime.now(TZ).isoformat(timespec='seconds')
    with db() as c:
        c.execute('UPDATE update_inbox SET status=?, processed_at=? WHERE update_id=?',
                  (status, now, update_id))


def release_incoming_update(update_id):
    # در خاموشی عادی، Update پردازش‌نشده برای اجرای بعدی باقی می‌ماند.
    with db() as c:
        c.execute("UPDATE update_inbox SET status='pending' WHERE update_id=? AND status='processing'",
                  (update_id,))


def is_authorized(uid):
    if uid in ADMIN_IDS: return True
    with db() as c:
        r = c.execute('SELECT authorized FROM users WHERE user_id=?', (uid,)).fetchone()
    return bool(r and r['authorized'])


class Bale:
    def __init__(self, token): self.token, self.session, self.offset = token, None, 0
    async def start(self): self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=70))
    async def close(self):
        if self.session: await self.session.close()
    async def call(self, method, data=None, files=None):
        url = f'{API}{self.token}/{method}'
        if files:
            async with self.session.post(url, data=data) as r: result = await r.json()
        elif data is not None:
            async with self.session.post(url, json=data) as r: result = await r.json()
        else:
            async with self.session.get(url) as r: result = await r.json()
        if not result.get('ok'):
            raise RuntimeError(f'{method}: {result}')
        return result.get('result')
    async def send(self, chat_id, text, markup=None):
        p = {'chat_id': chat_id, 'text': text}
        if markup: p['reply_markup'] = markup
        return await self.call('sendMessage', p)

    async def edit(self, chat_id, message_id, text, markup=None):
        p = {'chat_id': chat_id, 'message_id': message_id, 'text': text}
        if markup:
            p['reply_markup'] = markup
        return await self.call('editMessageText', p)

    async def doc(self, chat_id, path, caption):
        form = aiohttp.FormData()
        form.add_field('chat_id', str(chat_id))
        form.add_field('caption', caption)
        with open(path, 'rb') as f:
            form.add_field('document', f, filename=Path(path).name,
                           content_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
            async with self.session.post(f'{API}{self.token}/sendDocument', data=form) as r:
                result = await r.json()
        if not result.get('ok'): raise RuntimeError(f'sendDocument: {result}')
        return result.get('result')


def inline(items, prefix, page=0):
    start = page * PAGE_SIZE
    chunk = items[start:start + PAGE_SIZE]
    rows = [[{'text': x['name'][:60], 'callback_data': f'{prefix}:{x["code"]}'}] for x in chunk]
    nav = []
    if page > 0: nav.append({'text': '⬅️ قبلی', 'callback_data': f'page:{prefix}:{page-1}'})
    if start + PAGE_SIZE < len(items): nav.append({'text': 'بعدی ➡️', 'callback_data': f'page:{prefix}:{page+1}'})
    if nav: rows.append(nav)
    rows.append([{'text': '❌ انصراف', 'callback_data': 'cancel'}])
    return {'inline_keyboard': rows}



def create_excel(path):
    with db() as c:
        rows = c.execute('SELECT * FROM reports ORDER BY id').fetchall()
    wb = Workbook()
    ws = wb.active
    ws.title = 'گزارش توقف'
    headers = [
        'ردیف', 'شناسه کاربر', 'نام و نام خانوادگی', 'شماره تلفن',
        'کد سالن', 'نام سالن', 'کد ایستگاه', 'کد سالن محل در فایل مبنا',
        'نام ایستگاه', 'کد دسته‌بندی', 'دسته‌بندی',
        'کد توقف', 'علت توقف', 'Order ID', 'تاریخ و ساعت ثبت'
    ]
    ws.append(headers)
    for i, r in enumerate(rows, 1):
        ws.append([
            i, r['user_id'], r['full_name'], r['phone'],
            r['salon_code'], r['salon_name'], r['station_code'],
            r['station_source_code'], r['station_name'],
            r['category_code'], r['category_name'],
            r['stop_code'], r['stop_name'], r['order_id'] or '', r['created_at']
        ])
    ws.freeze_panes = 'A2'
    ws.auto_filter.ref = ws.dimensions
    for cell in ws[1]:
        cell.font = Font(bold=True, color='FFFFFF')
        cell.fill = PatternFill('solid', fgColor='1F4E78')
        cell.alignment = Alignment(horizontal='center', vertical='center')
    for col in ws.columns:
        letter = get_column_letter(col[0].column)
        width = min(max(max(len(str(x.value or '')) for x in col) + 3, 12), 42)
        ws.column_dimensions[letter].width = width
    for row in ws.iter_rows(min_row=2):
        for cell in row:
            cell.alignment = Alignment(horizontal='right')
    wb.save(path)
    return len(rows)


async def begin(bot, chat_id, uid):
    if not is_authorized(uid):
        with db() as c:
            c.execute('INSERT INTO users(user_id,authorized,created_at) VALUES(?,0,?) ON CONFLICT(user_id) DO NOTHING',
                      (uid, datetime.now(TZ).isoformat(timespec='seconds')))
        await bot.send(chat_id, f'⛔ دسترسی شما هنوز فعال نشده است.\nشناسه کاربری شما: `{uid}`\nاین شناسه را برای مدیر ربات بفرستید تا دسترسی شما را فعال کند.')
        return
    with db() as c: user = c.execute('SELECT full_name,phone FROM users WHERE user_id=?', (uid,)).fetchone()
    if user and user['full_name'] and user['phone']:
        set_state(uid, 'salon', {})
        await show_salons(bot, chat_id)
    else:
        set_state(uid, 'name', {})
        await bot.send(chat_id, 'سلام! برای ثبت گزارش، لطفاً نام و نام خانوادگی خود را وارد کنید.')

async def show_salons(bot, chat_id):
    await bot.send(chat_id, '🏭 ابتدا سالن موردنظر را انتخاب کنید:', inline(SALONS, 'salon'))


def save_report(uid, payload, order_id=None):
    with db() as c:
        user = c.execute(
            'SELECT full_name, phone FROM users WHERE user_id=?', (uid,)
        ).fetchone()
        if not user or not user['full_name'] or not user['phone']:
            return None
        now = datetime.now(TZ).isoformat(sep=' ', timespec='seconds')
        c.execute('''
            INSERT INTO reports(
                user_id, full_name, phone, salon_code, salon_name,
                station_code, station_source_code, station_name,
                category_code, category_name, stop_code, stop_name, order_id, created_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ''', (
            uid, user['full_name'], user['phone'],
            payload['salon_code'], payload['salon_name'],
            payload['station_code'], payload['station_source_code'], payload['station_name'],
            payload['category_code'], payload['category_name'],
            payload['stop_code'], payload['stop_name'], order_id, now
        ))
    return user, now


async def handle_message(bot, msg):
    chat_id = msg['chat']['id']; sender = msg.get('from', {}); uid = sender.get('id')
    if uid is None: return
    text = (msg.get('text') or '').strip()
    if text.startswith('/start'):
        await begin(bot, chat_id, uid); return
    if text == '/id':
        await bot.send(chat_id, f'شناسه کاربری شما: `{uid}`'); return
    if text.startswith('/adduser') and uid in ADMIN_IDS:
        parts = text.split()
        if len(parts) != 2 or not parts[1].isdigit():
            await bot.send(chat_id, 'روش استفاده: /adduser شناسه_کاربر'); return
        target = int(parts[1])
        with db() as c:
            c.execute('INSERT INTO users(user_id,authorized,created_at) VALUES(?,1,?) ON CONFLICT(user_id) DO UPDATE SET authorized=1',
                      (target, datetime.now(TZ).isoformat(timespec='seconds')))
        await bot.send(chat_id, f'✅ دسترسی کاربر {target} فعال شد.'); return
    if text.startswith('/deluser') and uid in ADMIN_IDS:
        parts = text.split()
        if len(parts) == 2 and parts[1].isdigit():
            with db() as c: c.execute('UPDATE users SET authorized=0 WHERE user_id=?', (int(parts[1]),))
            await bot.send(chat_id, 'دسترسی کاربر غیرفعال شد.')
        else: await bot.send(chat_id, 'روش استفاده: /deluser شناسه_کاربر')
        return
    if text == '/export' and uid in ADMIN_IDS:
        path = BASE / 'reports_export.xlsx'; count = await asyncio.to_thread(create_excel, path)
        await bot.doc(chat_id, path, f'📊 خروجی گزارش‌ها | تعداد رکورد: {count}')
        return
    if text == '/cancel':
        clear_state(uid); await bot.send(chat_id, 'عملیات لغو شد. برای شروع دوباره /start را بزنید.'); return
    if not is_authorized(uid):
        await bot.send(chat_id, 'شما مجاز به استفاده از این ربات نیستید.'); return
    state, payload = get_state(uid)
    if state is None:
        await bot.send(chat_id, '⏳ نشست شما فعال نیست یا به‌دلیل عدم فعالیت منقضی شده است. برای شروع دوباره /start را بزنید.')
        return
    touch_state(uid)
    if state == 'name':
        if len(text) < 3:
            await bot.send(chat_id, 'نام و نام خانوادگی معتبر وارد کنید.'); return
        with db() as c:
            c.execute('INSERT INTO users(user_id,full_name,authorized,created_at) VALUES(?,?,1,?) ON CONFLICT(user_id) DO UPDATE SET full_name=excluded.full_name',
                      (uid, text, datetime.now(TZ).isoformat(timespec='seconds')))
        set_state(uid, 'phone', {})
        await bot.send(chat_id, 'حالا شماره تلفن خود را با دکمه زیر ارسال کنید.',
                        {'keyboard': [[{'text':'📱 ارسال شماره تلفن', 'request_contact': True}]], 'resize_keyboard': True, 'one_time_keyboard': True})
        return
    if state == 'phone':
        contact = msg.get('contact')
        if not contact or (contact.get('user_id') is not None and int(contact['user_id']) != int(uid)):
            await bot.send(chat_id, 'لطفاً شماره خودتان را با دکمه «ارسال شماره تلفن» به اشتراک بگذارید.'); return
        phone = contact.get('phone_number', '').strip()
        if not phone:
            await bot.send(chat_id, 'شماره تلفن دریافت نشد؛ دوباره تلاش کنید.'); return
        with db() as c: c.execute('UPDATE users SET phone=? WHERE user_id=?', (phone, uid))
        set_state(uid, 'salon', {})
        await show_salons(bot, chat_id); return


    if state == 'order_id':
        order_id = text.strip()

        if not order_id:
            await bot.send(chat_id, 'لطفاً یک Order ID معتبر وارد کنید.')
            return

        if len(order_id) > 100:
            await bot.send(chat_id, 'Order ID نباید بیشتر از ۱۰۰ کاراکتر باشد.')
            return

        result = save_report(uid, payload, order_id)

        if not result:
            await bot.send(chat_id, 'اطلاعات هویتی کامل نیست. /start')
            clear_state(uid)
            return

        user, now = result
        clear_state(uid)

        await bot.send(
            chat_id,
            f'✅ گزارش با موفقیت ثبت شد.'
            f'\n\nنام: {user["full_name"]}'
            f'\nسالن: {payload["salon_name"]}'
            f'\nایستگاه: {payload["station_name"]}'
            f'\nدسته‌بندی: {payload["category_name"]}'
            f'\nعیب: {payload["stop_name"]}'
            f'\nOrder ID: {order_id}'
            f'\nتاریخ ثبت: {now}'
            f'\n\nبرای ثبت گزارش جدید /start را بزنید.'
        )
        return







async def handle_callback(bot, cq):
    data = cq.get('data', '')
    msg = cq.get('message', {})
    chat_id = msg.get('chat', {}).get('id')
    message_id = msg.get('message_id')
    uid = cq.get('from', {}).get('id')
    if not chat_id or uid is None:
        return

    try:
        await bot.call('answerCallbackQuery', {'callback_query_id': cq['id']})
    except Exception:
        pass

    if data == 'cancel':
        clear_state(uid)
        await bot.send(chat_id, 'عملیات لغو شد. برای شروع دوباره /start را بزنید.')
        return
    if not is_authorized(uid):
        await bot.send(chat_id, 'دسترسی شما فعال نیست.')
        return

    state, payload = get_state(uid)
    if state is None:
        await bot.send(chat_id, '⏳ نشست شما فعال نیست یا به‌دلیل عدم فعالیت منقضی شده است. برای شروع دوباره /start را بزنید.')
        return
    touch_state(uid)

    if data.startswith('page:'):
        try:
            _, kind, page_text = data.split(':', 2)
            page = max(0, int(page_text))
        except (ValueError, TypeError):
            return

        if kind == 'salon':
            items, prompt = SALONS, '🏭 سالن را انتخاب کنید:'
        elif kind == 'station':
            items = [x for x in STATIONS if x['salon_code'] == payload.get('salon_code')]
            prompt = '🚉 ایستگاه را انتخاب کنید:'
        elif kind == 'category':
            items, prompt = CATEGORIES, '🗂 دسته‌بندی عیب را انتخاب کنید:'
        elif kind == 'stop':
            items = [x for x in STOPS if x['category_code'] == payload.get('category_code')]
            prompt = '⚠️ عیب موردنظر را انتخاب کنید:'
        else:
            return

        # Edit the existing keyboard message instead of sending a new message.
        try:
            if not message_id:
                raise RuntimeError('message_id در callback موجود نیست')
            await bot.edit(chat_id, message_id, prompt, inline(items, kind, page))
        except Exception:
            logging.exception('Could not edit pagination message; sending a replacement')
            await bot.send(chat_id, prompt, inline(items, kind, page))
        return

    if data == 'orderid:yes' and state == 'order_id_choice':
        set_state(uid, 'order_id', payload)
        await bot.send(chat_id, '📝 لطفاً Order ID را وارد کنید:')
        return

    if data == 'orderid:no' and state == 'order_id_choice':
        result = save_report(uid, payload, None)
        if not result:
            await bot.send(chat_id, 'اطلاعات هویتی کامل نیست. /start')
            clear_state(uid)
            return
        user, now = result
        clear_state(uid)
        await bot.send(
            chat_id,
            '✅ گزارش با موفقیت ثبت شد.'
            f'\n\nنام: {user["full_name"]}'
            f'\nسالن: {payload["salon_name"]}'
            f'\nایستگاه: {payload["station_name"]}'
            f'\nدسته‌بندی: {payload["category_name"]}'
            f'\nعیب: {payload["stop_name"]}'
            '\nOrder ID: ثبت نشده'
            f'\nتاریخ ثبت: {now}'
            '\n\nبرای ثبت گزارش جدید /start را بزنید.'
        )
        return

    if data.startswith('salon:') and state == 'salon':
        code = data.split(':', 1)[1]
        item = next((x for x in SALONS if x['code'] == code), None)
        if not item:
            return
        payload.update(salon_code=item['code'], salon_name=item['name'])
        set_state(uid, 'station', payload)
        items = [x for x in STATIONS if x['salon_code'] == code]
        if not items:
            await bot.send(chat_id, 'برای این سالن در فایل stations هیچ ایستگاهی پیدا نشد.')
            return
        await bot.send(chat_id, f'✅ سالن: {item["name"]}\nحالا ایستگاه را انتخاب کنید:', inline(items, 'station'))
        return

    if data.startswith('station:') and state == 'station':
        code = data.split(':', 1)[1]
        item = next((x for x in STATIONS
                     if x['code'] == code and x['salon_code'] == payload.get('salon_code')), None)
        if not item:
            return
        payload.update(
            station_code=item['code'],
            station_source_code=item['station_code'],
            station_name=item['name']
        )
        set_state(uid, 'category', payload)
        await bot.send(
            chat_id,
            f'✅ ایستگاه: {item["name"]}\nحالا دسته‌بندی عیب را انتخاب کنید:',
            inline(CATEGORIES, 'category')
        )
        return

    if data.startswith('category:') and state == 'category':
        code = data.split(':', 1)[1]
        item = next((x for x in CATEGORIES if x['code'] == code), None)
        if not item:
            return
        matching_stops = [x for x in STOPS if x['category_code'] == code]
        if not matching_stops:
            await bot.send(chat_id, 'برای این دسته‌بندی عیبی در فایل stop.ods پیدا نشد.')
            return
        payload.update(category_code=item['code'], category_name=item['name'])
        set_state(uid, 'stop', payload)
        await bot.send(
            chat_id,
            f'✅ دسته‌بندی: {item["name"]}\nحالا عیب موردنظر را انتخاب کنید:',
            inline(matching_stops, 'stop')
        )
        return

    if data.startswith('stop:') and state == 'stop':
        code = data.split(':', 1)[1]
        item = next((x for x in STOPS
                     if x['code'] == code and x['category_code'] == payload.get('category_code')), None)
        if not item:
            return
        payload.update(stop_code=item['code'], stop_name=item['name'])
        set_state(uid, 'order_id_choice', payload)
        keyboard = {
            'inline_keyboard': [[
                {'text': '✅ بله، وارد می‌کنم', 'callback_data': 'orderid:yes'},
                {'text': '⏭ بدون Order ID', 'callback_data': 'orderid:no'}
            ]]
        }
        await bot.send(chat_id, '📋 آیا مایل هستید Order ID را وارد کنید؟', keyboard)
        return


async def process_update(bot, update):
    if 'message' in update:
        await handle_message(bot, update['message'])
    elif 'callback_query' in update:
        await handle_callback(bot, update['callback_query'])


async def update_worker(worker_id, bot, queue, user_locks, scheduled_ids):
    while True:
        update_id = await queue.get()
        cancelled = False
        failed = False
        claimed = False
        try:
            update = await asyncio.to_thread(claim_incoming_update, update_id)
            claimed = update is not None
            if update:
                # پیام‌ها و callbackهای یک کاربر پشت سر هم اجرا می‌شوند؛
                # اما کاربران مختلف می‌توانند هم‌زمان پردازش شوند.
                uid = None
                if 'message' in update:
                    uid = update['message'].get('from', {}).get('id')
                elif 'callback_query' in update:
                    uid = update['callback_query'].get('from', {}).get('id')

                if uid is None:
                    await process_update(bot, update)
                else:
                    async with user_locks[uid]:
                        await process_update(bot, update)
        except asyncio.CancelledError:
            cancelled = True
            raise
        except Exception:
            failed = True
            logging.exception('Update %s failed in worker %s', update_id, worker_id)
        finally:
            try:
                if claimed and cancelled:
                    await asyncio.to_thread(release_incoming_update, update_id)
                elif claimed:
                    await asyncio.to_thread(finish_incoming_update, update_id, failed)
            except Exception:
                logging.exception('Could not update inbox status for update %s', update_id)
            scheduled_ids.discard(update_id)
            queue.task_done()


async def session_cleanup_loop():
    while True:
        try:
            removed = await asyncio.to_thread(cleanup_expired_states)
            if removed:
                logging.info('Expired sessions cleaned: %s', removed)
        except Exception:
            logging.exception('Session cleanup failed')
        await asyncio.sleep(SESSION_CLEANUP_INTERVAL)


async def main():
    if not TOKEN:
        raise SystemExit('خطا: مقدار BALE_BOT_TOKEN در فایل .env تنظیم نشده است.')

    init_db()
    bot = Bale(TOKEN)
    bot.offset = get_saved_offset()
    await bot.start()

    queue = asyncio.Queue(maxsize=QUEUE_MAX_SIZE)
    # قفل‌های کاربری در همین پردازش نگهداری می‌شوند؛ تعداد کاربران پروژه محدود است.
    user_locks = defaultdict(asyncio.Lock)
    scheduled_ids = set()
    workers = []
    cleanup_task = None

    try:
        me = await bot.call('getMe')
        logging.info('Bot connected: %s', me)
        logging.info('Worker count=%s | queue max size=%s | session idle timeout=%ss',
                     WORKER_COUNT, QUEUE_MAX_SIZE, SESSION_IDLE_TIMEOUT)

        workers = [
            asyncio.create_task(update_worker(i + 1, bot, queue, user_locks, scheduled_ids), name=f'worker-{i + 1}')
            for i in range(WORKER_COUNT)
        ]
        cleanup_task = asyncio.create_task(session_cleanup_loop(), name='session-cleanup')

        # بازیابی درخواست‌هایی که پیش از خاموشی ثبت شده ولی پردازش نشده‌اند.
        recovered_ids = await asyncio.to_thread(pending_update_ids)
        if recovered_ids:
            logging.info('Recovering %s pending updates from SQLite inbox', len(recovered_ids))
            for update_id in recovered_ids:
                if update_id not in scheduled_ids:
                    scheduled_ids.add(update_id)
                    await queue.put(update_id)

        while True:
            try:
                updates = await bot.call(
                    'getUpdates',
                    {'offset': bot.offset, 'timeout': 50, 'limit': 100}
                ) or []

                if not updates:
                    continue

                max_update_id = bot.offset - 1
                # ابتدا همه Updateها در دیتابیس پایدار می‌شوند.
                for update in updates:
                    update_id = int(update['update_id'])
                    max_update_id = max(max_update_id, update_id)
                    await asyncio.to_thread(save_incoming_update, update)

                # فقط بعد از ذخیره پایدار کل batch، offset جلو می‌رود.
                next_offset = max_update_id + 1
                await asyncio.to_thread(save_poll_offset, next_offset)
                bot.offset = next_offset

                # تمام موارد pending (از جمله موارد باقی‌مانده از خطای قبلی) وارد صف می‌شوند.
                pending_ids = await asyncio.to_thread(pending_update_ids)
                for update_id in pending_ids:
                    if update_id not in scheduled_ids:
                        scheduled_ids.add(update_id)
                        await queue.put(update_id)

            except asyncio.CancelledError:
                raise
            except Exception:
                logging.exception('Polling failed; retrying in 4 seconds')
                await asyncio.sleep(4)
    finally:
        if cleanup_task:
            cleanup_task.cancel()
        for task in workers:
            task.cancel()
        pending_tasks = workers + ([cleanup_task] if cleanup_task else [])
        if pending_tasks:
            await asyncio.gather(*pending_tasks, return_exceptions=True)
        await bot.close()

if __name__ == '__main__':
    try: asyncio.run(main())
    except KeyboardInterrupt: print('Bot stopped.')