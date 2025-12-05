import json
import os
import random
import time
import threading
import psutil
import logging
import sqlite3
import traceback
from datetime import datetime, timedelta
from functools import wraps

import pytz
from apscheduler.executors.pool import ThreadPoolExecutor
from apscheduler.jobstores.sqlalchemy import SQLAlchemyJobStore
from apscheduler.schedulers.background import BackgroundScheduler
import html
import telebot
from loguru import logger
from telebot import types
from telebot.types import InlineKeyboardMarkup, InlineKeyboardButton

from src.parsing_avito import parse_avito as avito_main
from src.parsing_cian import parse as parse_cian
from src.parsing_yandex import parse as parse_yandex
from src.redis_consumer import RedisConsumer

with open("current_pid.txt", "w", encoding="utf-8") as f:
    f.write(str(os.getpid()))

# --- Настройка логирования ---
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(levelname)s - %(message)s')

# --- Конфигурация бота ---
# API_TOKEN = '7315297691:AAFhjgTh9LrSwIsQZS6I2Kwu7pBZNk7KIXc'
API_TOKEN = '7891910550:AAEnlY4V9JTCjzah4aOUYmZWX8QWzj79Y48'
bot = telebot.TeleBot(API_TOKEN)

jobstores = {
    'default': SQLAlchemyJobStore(url='sqlite:///jobs.sqlite')
}
scheduler = BackgroundScheduler(
    jobstores=jobstores,
    executors={
        'default': ThreadPoolExecutor(500)
    }
)
scheduler.start()
LOCK = threading.Lock()

# --- Инициализация БД ---
conn = sqlite3.connect('bot.db', check_same_thread=False)
cursor = conn.cursor()

cursor.execute('''
CREATE TABLE IF NOT EXISTS invite_codes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    code TEXT UNIQUE,
    period INTEGER,
    created_time TEXT
)
''')

cursor.execute('''
CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY,
    is_owner INTEGER DEFAULT 0,
    invite_code TEXT,
    reg_date    TEXT    NOT NULL
                        DEFAULT [2025-05-23T23:04:44.296633]
)
''')

cursor.execute('''
CREATE TABLE IF NOT EXISTS searches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER,
    name TEXT,
    url_avito  TEXT,
    url_cian   TEXT,
    url_yandex TEXT,
    price_min INTEGER,
    price_max INTEGER,
    modified_at TEXT,
    UNIQUE(user_id, name),
    FOREIGN KEY(user_id) REFERENCES users(id)
)
''')
conn.commit()

# --- Константы и состояния ---
OWNER_IDS = [
    794423235,
    6476257720,
    401082878
]  # ID владельца
user_state = {}  # {user_id: {'step': str, 'temp': dict, 'last_msg': id}}


# --- Функции работы с БД ---

def send_restart_notification():
    """Улучшенная версия с логированием и обработкой блокировок"""
    try:

        cursor.execute("SELECT id FROM users")
        users = cursor.fetchall()

        success = 0
        failed = 0

        for user in users:
            chat_id = user[0]
            try:
                bot.send_message(
                    chat_id,
                    "♻️ Бот был обновлен!\n"
                    ""
                    "Новые функции уже доступны, ничего перезагружать не нужно ☺️",
                    parse_mode='HTML'
                )
                success += 1
            except telebot.apihelper.ApiTelegramException as e:
                if e.result.status_code == 403:
                    logger.warning(f"Пользователь {chat_id} заблокировал бота")
                else:
                    logger.error(f"Ошибка API для {chat_id}: {e}")
                failed += 1
            except Exception as e:
                logger.error(f"Неизвестная ошибка для {chat_id}: {e}")
                failed += 1

        logger.info(f"Уведомления отправлены: Успешно - {success}, Не удалось - {failed}")

    except sqlite3.Error as e:
        logger.error(f"SQL ошибка: {e}")


def format_num(num: int):
    return "{:,}".format(num).replace(",", " ")


def get_user_code_period(uid):
    cursor.execute(
        "SELECT invite_codes.code, invite_codes.period FROM users join invite_codes on users.invite_code = invite_codes.code WHERE users.id = ?",
        (uid,))
    return cursor.fetchone()  # (code, period)


def add_user_code(uid, code):
    cursor.execute(f"UPDATE users SET invite_code = ? WHERE id = ?", (code, uid))
    conn.commit()


def validate_invite(code):
    if code is None:
        return False
    cursor.execute("""
        SELECT 1 FROM invite_codes 
        WHERE code = ? 
        AND datetime(created_time) > datetime('now', '-30 days')
    """, (code,))
    return cursor.fetchone() is not None


def add_user(user_id, is_owner=False):
    now = datetime.now().isoformat()
    cursor.execute("INSERT OR IGNORE INTO users (id, is_owner, reg_date) VALUES (?, ?, ?)", (user_id, int(is_owner), now))
    conn.commit()


def is_owner(user_id):
    cursor.execute("SELECT is_owner FROM users WHERE id = ?", (user_id,))
    r = cursor.fetchone()
    return bool(r and r[0])


def create_search(user_id, name, url_avito, url_cian, url_yandex, pmin, pmax):
    now = datetime.now().isoformat()
    cursor.execute(
        "INSERT INTO searches (user_id, name, url_avito, url_cian, url_yandex, price_min, price_max, modified_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (user_id, name, url_avito, url_cian, url_yandex, pmin, pmax, now)
    )
    conn.commit()


def update_search(search_id, field, value):
    now = datetime.now().isoformat()
    if field:
        cursor.execute(f"UPDATE searches SET {field} = ?, modified_at = ? WHERE id = ?", (value, now, search_id))
    else:
        cursor.execute(f"UPDATE searches SET modified_at = ? WHERE id = ?", (now, search_id))
    conn.commit()


def delete_search(search_id):
    cursor.execute("DELETE FROM searches WHERE id = ?", (search_id,))
    conn.commit()


def get_user_searches(user_id):
    cursor.execute("SELECT id, name FROM searches WHERE user_id = ? ORDER BY modified_at DESC", (user_id,))
    return cursor.fetchall()


def get_user_active_search(user_id):
    cursor.execute("SELECT name FROM searches WHERE user_id = ? ORDER BY modified_at DESC LIMIT 1", (user_id,))
    job = scheduler.get_job(f'job_{user_id}')
    res = cursor.fetchone()
    if not job or not res:
        return None
    return res[0]


def get_search(user_id, sid):
    cursor.execute(
        "SELECT id, name, url_avito, url_cian, url_yandex, price_min, price_max FROM searches WHERE user_id = ? AND id = ?",
        (user_id, sid)
    )
    return cursor.fetchone()


def get_latest_search(user_id):
    cursor.execute(
        "SELECT id, url_avito, url_cian, url_yandex, price_min, price_max, name FROM searches WHERE user_id = ? ORDER BY modified_at DESC LIMIT 1",
        (user_id,))
    return cursor.fetchone()


def get_all_invite_codes():
    cursor.execute("SELECT code, created_time FROM invite_codes")
    return cursor.fetchall()


def get_user_active_key(uid):
    cursor.execute(
        "SELECT invite_codes.code, invite_codes.created_time "
        "FROM users join invite_codes on users.invite_code = invite_codes.code WHERE users.id = ? AND datetime(invite_codes.created_time) > datetime('now', '-30 days')",
        (uid,))
    res = cursor.fetchone()  # (invite_code, created_time)
    if not res:
        return None
    return res


def get_all_users():
    cursor.execute("SELECT id FROM users")
    return cursor.fetchall()


def get_user_reg_date(uid):
    cursor.execute(
        "SELECT reg_date FROM users WHERE users.id = ?",
        (uid,))
    date = cursor.fetchone()[0]
    return datetime.strptime(date, "%Y-%m-%dT%H:%M:%S.%f").strftime("%d.%m.%Y | %H:%M:%S")


def prepare_for_json(data):
    if isinstance(data, set):
        return list(data)
    elif isinstance(data, dict):
        return {k: prepare_for_json(v) for k, v in data.items()}
    elif isinstance(data, (list, tuple)):
        return [prepare_for_json(item) for item in data]
    return data


def restore_sets(data):
    if isinstance(data, dict):
        return {k: restore_sets(v) for k, v in data.items()}
    elif isinstance(data, list):
        # Проверяем, не был ли этот список множеством (можно добавить метку)
        return set(data) if data and isinstance(data[0], str) else [restore_sets(item) for item in data]
    return data


# Save state
def save_states(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        states_file = f'states/user_states.json'
        res = func(*args, **kwargs)
        states_dir = os.path.dirname(states_file)  # 'states'
        if not os.path.exists(states_dir):
            os.makedirs(states_dir, exist_ok=True)

        # При каждом вызове обработчика сохраняем текущий user_state в json
        try:
            serializable_state = prepare_for_json(user_state)
            with open(states_file, 'w', encoding='utf-8') as f:
                json.dump(serializable_state, f, indent=2, ensure_ascii=False)
        except Exception as e:
            logger.error(f"Не получилось сохранить user_state: {e}")
        return res
    return wrapper


def add_invite_code(code, period):
    now = datetime.now().isoformat()
    cursor.execute("INSERT OR IGNORE INTO invite_codes (code, period, created_time) VALUES (?, ?, ?)",
                   (code, period, now))
    conn.commit()


@save_states
def delete_invite_code(code):
    cursor.execute("SELECT id FROM users WHERE invite_code = ?", (code,))
    users = [row[0] for row in cursor.fetchall()]
    cursor.execute("DELETE FROM invite_codes WHERE code = ?", (code,))
    cursor.execute(f"UPDATE users SET invite_code = NULL WHERE invite_code = ? AND is_owner != 1", (code,))
    conn.commit()
    for uid in users:
        if is_owner(uid): continue
        job_id = f"job_{uid}"
        try:
            scheduler.remove_job(job_id)
        except:
            pass
        user_state[uid] = {'step': 'invite', 'temp': {}, 'last_msg': None}
        bot.send_message(uid, 'Твой код больше не работает, отправь /start')


# --- Утилита удаления последнего сообщения ---

def delete_last(user_id):
    st = user_state.get(user_id)
    if st and st.get('last_msg'):
        try:
            bot.delete_message(user_id, st['last_msg'])
        except:
            pass


# --- Планировщик парсинга ---
@save_states
def schedule_job(user_id):
    job_id = f"job_{user_id}"
    rec = get_latest_search(user_id)
    code_period = get_user_code_period(user_id)
    user_state[user_id]['cnt'] = 0
    if not is_owner(user_id) and not code_period:
        try:
            scheduler.remove_job(job_id)
        except:
            pass
        return
    elif is_owner(user_id):
        code, period = "", 60
    else:
        code, period = code_period

    if not is_owner(user_id) and not validate_invite(code):
        user_state[user_id] = {'step': 'invite', 'temp': {}, 'last_msg': None}
        bot.send_message(user_id, 'Твой код больше не работает, отправь /start')
    if not rec:
        try:
            scheduler.remove_job(job_id)
        except:
            pass
        return

    id_search, base_url, _, _, pmin, pmax, name = rec
    url = f"{base_url}&priceMin={pmin}&priceMax={pmax}"

    try:
        scheduler.remove_job(job_id)
    except:
        pass
    period = period * random.randint(3, 6)
    logger.info(f"Period = {period}")
    scheduler.add_job(run_parsing, 'interval', seconds=period,
                      args=(id_search, user_id, url), id=job_id,
                      replace_existing=True, next_run_time=datetime.now(),
                      max_instances=2)


def run_parsing(id_search, user_id, url):
    job_id = f"job_{user_id}"
    rec = get_latest_search(user_id)
    code_period = get_user_code_period(user_id)
    if not is_owner(user_id) and not code_period:
        try:
            scheduler.remove_job(job_id)
        except:
            pass
        return
    elif is_owner(user_id):
        code, period = "", 1
    else:
        code, period = code_period

    if not is_owner(user_id) and not validate_invite(code):
        user_state[user_id] = {'step': 'invite', 'temp': {}, 'last_msg': None}
        bot.send_message(user_id, 'Твой код больше не работает, отправь /start')
    if not rec:
        logger.warning(f"No one link for {user_id}")
        try:
            scheduler.remove_job(job_id)
        except:
            pass
        return

    id_search, base_url_avito, base_url_cian, base_url_yandex, pmin, pmax, name = rec
    url_avito = f"{base_url_avito}&priceMin={pmin}&priceMax={pmax}"
    if base_url_cian:
        url_cian = f"{base_url_cian}&minprice={pmin}&maxprice={pmax}&sort=creation_date_desc"
    else:
        url_cian = None
    if base_url_yandex:
        url_yandex = f"{base_url_yandex}&priceMin={pmin}&priceMax={pmax}&sort=DATE_DESC"
    else:
        url_yandex = None
    try:
        visited = set()
        avito_main(id_search=id_search, base_url=url_avito, period_seconds=60 * 15, uid=user_id)
        if url_cian:
            parse_cian(uid=user_id, base_url=url_cian)
        if url_yandex:
            parse_yandex(uid=user_id, base_url=url_yandex)
        # for offer in avito_main(id_search=id_search, base_url=url, period_seconds=60 * 15, uid=user_id):
        #     logger.info(f"Sending: {json.dumps(offer, indent=2, ensure_ascii=False)}")
        #     # Чтоб не повторялись проверяем
        #     dt = offer.get("publish_date") or offer.get("validFrom")
        #     if 'url' in user_state[user_id]:
        #         logger.info(f"{user_id} url state - {user_state[user_id]['url']}")
        #     else:
        #         logger.info(f"No url state for {user_id}")
        #     if 'url' in offer:
        #         visited.add(offer.get('url'))
        #     if offer.get('url', '') in user_state[user_id].get('url', set()):
        #         continue
        #     if 'url' not in user_state[user_id]:
        #         user_state[user_id]['url'] = set()
        #     if 'url' in offer:
        #         user_state[user_id]['url'].add(offer.get('url'))
        #
        #     parts = []
        #
        #     name = offer.get("name", "")
        #     if name:
        #         parts.append(f"🔖 <b>Название:</b> {html.escape(name)}\n\n")
        #
        #     # Цена
        #     price = offer.get("price")
        #     currency = offer.get("priceCurrency", "")
        #     if price:
        #         parts.append(f"💰 <b>Цена:</b> {format_num(int(html.escape(price)))} {html.escape(currency)}\n")
        #
        #     # Дата публикации
        #     publish_date = offer.get("publish_date") or offer.get("validFrom")
        #     if publish_date:
        #         parts.append(f"🕓 <b>Время публикации:</b> {html.escape(publish_date)}\n")
        #
        #     # Адрес
        #     address = offer.get("address")
        #     if address:
        #         parts.append(f"📍 <b>Адрес:</b> {html.escape(address)}\n")
        #
        #     # Автор
        #     author = offer.get("author")
        #     if author:
        #         parts.append(f"👤 <b>Продавец:</b> {html.escape(author)}\n")
        #
        #     # Рейтинг автора
        #     author_rate = offer.get("author_rate")
        #     if author_rate:
        #         parts.append(f"🏆 <b>Рейтинг продавца:</b> {html.escape(author_rate)}\n")
        #
        #     # Просмотры
        #     views = offer.get("views")
        #     if views:
        #         parts.append(f"👀 <b>Просмотры:</b> {html.escape(views)}\n")
        #
        #     # Описание
        #     description = offer.get("description")
        #     if description:
        #         parts.append(f"📝 <b>Описание:</b>\n{html.escape(description)}\n")
        #
        #     # Картинка
        #     image_url = offer.get("image")
        #     offer_url = offer.get("url")
        #
        #     # Кнопки
        #     markup = InlineKeyboardMarkup()
        #     if offer_url:
        #         # markup.add(InlineKeyboardButton("🔗 Посмотреть объявление", url=offer_url))
        #         parts.append(f"\n🔗 <b>Посмотреть объявление:</b>\n{offer_url}")
        #
        #     # Собираем текст сообщения
        #     message_text = "\n".join(parts)
        #
        #     if image_url:
        #         bot.send_photo(
        #             user_id,
        #             photo=image_url,
        #             caption=message_text,
        #             parse_mode="HTML",
        #             reply_markup=markup
        #         )
        #     else:
        #         bot.send_message(
        #             user_id,
        #             text=message_text,
        #             parse_mode="HTML",
        #             reply_markup=markup
        #         )
        # user_state[user_id]['cnt'] = user_state[user_id].get('cnt', 0) + 1
        # if 'url' in user_state[user_id] and user_state[user_id]['cnt'] > 24 * 59:
        #     user_state[user_id]['cnt'] = 0
        #     user_state[user_id]['url'] = user_state[user_id]['url'] & visited
    except Exception as e:
        logging.error(f"{e}\n{traceback.format_exc()}")
        bot.send_message(user_id, f"🚨 Ошибка парсинга: {e}")


# --- Меню и хендлеры ---

@bot.message_handler(commands=['start'])
@save_states
def cmd_start(m):
    uid = m.chat.id
    delete_last(uid)
    owner_flag = uid in OWNER_IDS or is_owner(uid)
    add_user(uid, owner_flag)
    user_state[uid] = {'step': 'invite' if not owner_flag else 'owner_menu', 'temp': {}, 'last_msg': None}
    if owner_flag:
        send_owner_menu(uid)
    elif get_user_active_key(uid):
        send_user_menu(uid)
    else:
        msg = bot.send_message(uid, '🔑 Введите код приглашения\n\n<i>Если кода нет, пишите в @avito_kind_bot</i>',
                               parse_mode='HTML')
        user_state[uid]['last_msg'] = msg.message_id


@save_states
def send_owner_menu(uid):
    delete_last(uid)
    kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
    kb.add(types.KeyboardButton('🔎 Меню Поиска'))
    kb.add(types.KeyboardButton('⚙️ Управление кодами доступа'))
    kb.add(types.KeyboardButton('📊 Статистика приложения'))
    owner_instruction = """
    \n♦️ По кнопке <u><b>Меню Поиска</b></u> вы можете попасть в меню, где можно создавать и управлять своими поисками
    \n♦️ По кнопке <u><b>Управление кодами доступа</b></u> вы попадаете в управление кодами, которые используются для приглашения пользователей в бота
    \n♦️ По кнопке <u><b>Статистика приложения</b></u> вы увидете статистику по работе бота
    """
    msg = bot.send_message(uid, f'👑 Главное меню владельца\n{owner_instruction}', reply_markup=kb, parse_mode="HTML", )
    user_state[uid].update({'step': 'owner_menu', 'last_msg': msg.message_id})


@save_states
def send_user_menu(uid):
    delete_last(uid)
    kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
    kb.add('🆕 Создать поиск', '📋 Мои поиски')
    kb.add('📱 Аккаунт', 'ℹ️ Поддержка')

    owner_text = ""
    if is_owner(uid):
        kb.add('👑 Меню Владельца')
        owner_text = "\n♦️ По кнопке <u><b>Меню Владельца</b></u> ты можешь перейти в меню владельца, где есть возможность управлять кодами доступа"
    menu_instraction = f"""
🏠 Главное меню: навигация по функциям

🔍 <b>Мои поиски</b>
Просматривай и управляй всеми ранее созданными поисками. Здесь можно быстро редактировать или запускать нужные сценарии.

➕ <b>Создать поиск</b>
Создай новый сценарий поиска с нужными параметрами. После сохранения он будет доступен в разделе Мои поиски.

👤 <b>Аккаунт</b>
Открой информацию о подключённых аккаунтах и активном ключе доступа. Здесь можно контролировать авторизацию и подключение к сервису.

🛠 <b>Поддержка</b>
Обратись в службу поддержки по любым вопросам — от настройки до технических неполадок.

🔐 <b>Меню владельца</b>
Доступ к расширенным возможностям управления, включая настройку и выдачу кодов доступа другим пользователям.

⸻

⚠️ <b>Важно:</b>
Рассылка объявлений осуществляется по последнему изменённому поиску — как при создании, так и при редактировании. Убедись, что нужный поиск актуален перед запуском рассылки.
"""
    msg = bot.send_message(uid, f'{menu_instraction}', reply_markup=kb, parse_mode="HTML", )
    user_state[uid].update({'step': 'user_menu', 'last_msg': msg.message_id})


# Обработка текстовых ответов
@bot.message_handler(func=lambda m: True)
@save_states
def handle_text(m):
    uid = m.chat.id
    text = m.text.strip()
    st = user_state.get(uid)
    if not st:
        bot.send_message(uid, "🔄 Рестартни меня с помощью команды /start")
        return
    step = st['step']

    # 1. Ввод кода приглашения
    if step == 'invite':
        if validate_invite(text):
            add_user_code(uid, text)
            send_user_menu(uid)
        else:
            delete_last(uid)
            msg = bot.send_message(uid, '❌ Неверный код, попробуйте снова:')
            user_state[uid]['last_msg'] = msg.message_id
        return

    # 2. Меню пользователя
    if step == 'user_menu':
        if text == '🆕 Создать поиск':
            delete_last(uid)
            if len(get_user_searches(uid)) > 15:
                msg = bot.send_message(uid, 'Жаль... Вы достигли лимита количества созданных поисков - 15 ☹️')
                time.sleep(4)
                bot.delete_message(uid, msg.id)
                send_user_menu(uid)
                return
            kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
            kb.add(types.KeyboardButton('🏠 МЕНЮ'))
            link_instruction = """
<b>Пришлите ссылку категории с сайта avito.ru</b>

Чтобы ее создать, в браузере на любом устройстве заходите на Авито, настраивайте свои фильтры и копируйте из адресной строки ссылку
После этого просто отправить ее мне и следуй дальнейшим моим запросам ✅

🚨 <b>ВАЖНО!</b> При настройке фильтров Авито цена должна быть целым чилом больше или равна 0
Если поиск осуществляется без ограничений по цене, выставите в фильтрах Авито любую максимально большую цену, например, 9999999999 и минимальную - 0
Если этого не сделать, то я вас не пойму ☹️
"""
            msg = bot.send_message(uid, f'{link_instruction}\n🔗 Жду вашу ссылку для поиска:', reply_markup=kb,
                                   parse_mode="HTML")
            user_state[uid].update({'step': 'cs_url_avito', 'last_msg': msg.message_id, 'temp': {}})
        elif text == '📋 Мои поиски':
            delete_last(uid)
            lst = get_user_searches(uid)
            if not lst:
                kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
                kb.add(types.KeyboardButton('🏠 МЕНЮ'))
                msg = bot.send_message(uid, '😶 Поисков нет', reply_markup=kb)
                user_state[uid]['last_msg'] = msg.message_id
                time.sleep(2.5)
                delete_last(uid)
                send_user_menu(uid)
            else:
                kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
                for _id, name in lst: kb.add(name)
                kb.add('◀️ Назад')
                msg = bot.send_message(uid, '📢 Выберите поиск (Название):', reply_markup=kb)
                user_state[uid].update({'step': 'list_search', 'last_msg': msg.message_id})
        elif text == '👑 Меню Владельца' and is_owner(uid):
            send_owner_menu(uid)
        elif text == '📱 Аккаунт':
            delete_last(uid)
            kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
            kb.add('◀️ Назад', '🔑 Получить ключ доступа')
            active_key = get_user_active_key(uid)
            if active_key:
                text_key = f"""
🔑 <b>Ваш код доступа:</b>
{active_key[0]}
⏳ <b>Действителен до:</b>
{(datetime.strptime(active_key[-1], "%Y-%m-%dT%H:%M:%S.%f") + timedelta(days=30)).strftime("%d.%m.%Y | %H:%M:%S")}
"""
            else:
                text_key = f"""
У вас нет активных кодов доступа 🙁
"""
            search = get_user_active_search(uid)
            if search:
                search_text = f"""
🚀 <b>Запущенный поиск:</b> {search}                
"""
            else:
                search_text = """
❌ У вас нет запущенных поисков
"""
            text = f"""
📱 Ваш Аккаунт

👤 <b>ID:</b> {uid}
📆 <b>Дата Регистрации:</b> {get_user_reg_date(uid)} 
{search_text}
{text_key}
"""
            msg = bot.send_message(uid, text, reply_markup=kb, parse_mode='HTML')
            user_state[uid].update({'step': 'account', 'last_msg': msg.message_id})
        elif text == 'ℹ️ Поддержка':
            help_text = """
По любым вопросам пишите нашему боту ☺️

📌 @avito_kind_bot
"""
            bot.send_message(uid, help_text)
            time.sleep(4.5)
            send_user_menu(uid)
        else:
            msg = bot.send_message(uid, f'Я тебя не понимаю 😭')
            time.sleep(2.5)
            bot.delete_message(uid, msg.message_id)
        return

    # 2.1. Управление Аккаунтом
    if step == 'account':
        if text == '◀️ Назад':
            delete_last(uid)
            send_user_menu(uid)
        elif text == '🔑 Получить ключ доступа':
            text = """
Для покупки ключа доступа пишите в нашего бота
📌 @avito_kind_bot
"""
            bot.send_message(uid, text)
            time.sleep(4.5)
            send_user_menu(uid)
        else:
            msg = bot.send_message(uid, f'Я тебя не понимаю 😭')
            time.sleep(2.5)
            bot.delete_message(uid, msg.message_id)

    # 3. Цикл создания поиска
    if st['step'].startswith('cs_'):
        temp = st['temp']
        if step == 'cs_url_avito':
            delete_last(uid)
            if text == "🏠 МЕНЮ":
                send_user_menu(uid)
                return
            temp['url_avito'] = text
            delete_last(uid)
            kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
            kb.add(types.KeyboardButton('⏩ Пропустить'))
            link_instruction = """
<b>Пришлите ссылку категории с сайта www.cian.ru</b>

Чтобы ее создать, в браузере на любом устройстве заходите на Циан, настраивайте свои фильтры и копируйте из адресной строки ссылку
После этого просто отправить ее мне и следуй дальнейшим моим запросам ✅

🚨 <b>ВАЖНО!</b> При настройке фильтров Циан цена должна быть целым чилом больше или равна 0
Если поиск осуществляется без ограничений по цене, выставите в фильтрах Авито любую максимально большую цену, например, 9999999999 и минимальную - 0
Если этого не сделать, то я вас не пойму ☹️
"""
            msg = bot.send_message(uid, f'{link_instruction}\n🔗 Жду вашу ссылку для поиска:', reply_markup=kb,
                                   parse_mode="HTML")
            user_state[uid].update({'step': 'cs_url_cian', 'last_msg': msg.message_id})
        if step == 'cs_url_cian':
            delete_last(uid)
            if text != "⏩ Пропустить":
                temp['url_cian'] = text
                delete_last(uid)
            kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
            kb.add(types.KeyboardButton('⏩ Пропустить'))
            link_instruction = """
<b>Пришлите ссылку категории с сайта realty.yandex.ru</b>

Чтобы ее создать, в браузере на любом устройстве заходите на Яндекс Недвижимость, настраивайте свои фильтры и копируйте из адресной строки ссылку
После этого просто отправить ее мне и следуй дальнейшим моим запросам ✅

🚨 <b>ВАЖНО!</b> При настройке фильтров Яндекс Недвижимости цена должна быть целым чилом больше или равна 0
Если поиск осуществляется без ограничений по цене, выставите в фильтрах Авито любую максимально большую цену, например, 9999999999 и минимальную - 0
Если этого не сделать, то я вас не пойму ☹️
"""
            msg = bot.send_message(uid, f'{link_instruction}\n🔗 Жду вашу ссылку для поиска:', reply_markup=kb,
                                   parse_mode="HTML")
            user_state[uid].update({'step': 'cs_url_yandex', 'last_msg': msg.message_id})
        if step == 'cs_url_yandex':
            delete_last(uid)
            if text != "⏩ Пропустить":
                temp['url_yandex'] = text
                delete_last(uid)
            msg = bot.send_message(uid, '🔻 Введите минимальную цену:')
            st.update({'step': 'cs_pmin', 'last_msg': msg.message_id})
        elif step == 'cs_pmin':
            if not text.isdigit() or int(text) < 0:
                msg = bot.send_message(uid, '🚨 Введите целое число!')
                time.sleep(2.5)
                bot.delete_message(uid, msg.message_id)
                return
            temp['pmin'] = int(text)
            delete_last(uid)
            msg = bot.send_message(uid, '🔺 Введите максимальную цену:')
            st.update({'step': 'cs_pmax', 'last_msg': msg.message_id})
        elif step == 'cs_pmax':
            if not text.isdigit() or int(text) < 0:
                msg = bot.send_message(uid, '🚨 Введите целое число!')
                time.sleep(2.5)
                bot.delete_message(uid, msg.message_id)
                return
            temp['pmax'] = int(text)
            delete_last(uid)
            msg = bot.send_message(uid, '🔖 Введите название поиска:')
            st.update({'step': 'cs_name', 'last_msg': msg.message_id})
        elif step == 'cs_name':
            name = text
            create_search(uid, name, temp['url_avito'], temp.get('url_cian'), temp.get('url_yandex'), temp['pmin'], temp['pmax'])
            schedule_job(uid)
            delete_last(uid)
            msg = bot.send_message(uid, f'✅ Поиск создан и запущен',
                                   parse_mode="HTML")
            schedule_job(uid)
            time.sleep(5.5)
            bot.delete_message(uid, msg.message_id)
            send_user_menu(uid)

        return

    # 4. Просмотр списка поисков
    if step == 'list_search':
        if text == '◀️ Назад': send_user_menu(uid); return
        # определяем id
        recs = get_user_searches(uid)
        sid = None
        for _id, name in recs:
            if text == str(_id) or text == name:
                sid = _id
        if sid is None:
            return
        st['temp']['sid'] = sid
        delete_last(uid)
        kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
        kb.add('🔖 Изменить название', '💰 Изменить стоимость', '🔗 Изменить ссылку')
        if scheduler.get_job(f'job_{uid}') and sid == get_latest_search(uid)[0]:
            kb.add('⛔️ Остановить поиск')
        else:
            if sid != get_latest_search(uid)[0] or not scheduler.get_job(f'job_{uid}'):
                kb.add('🚀 Запустить поиск')
        kb.add('❌ Удалить', '◀️ Назад')
        search_info = get_search(uid, sid)  # id, name, url_avito, url_cian, url_yandex, price_min, price_max
        search_info_text = f"""
<b>#️⃣ ID:</b> {search_info[0]}
<b>🔖 Название:</b> {search_info[1]}

<b>🔻 Минимальная цена:</b> {format_num(search_info[5])}
<b>🔺 Максимальная цена:</b> {format_num(search_info[6])}
<b>🔗 Ссылка Avito:</b>\n{search_info[2]}
<b>🔗 Ссылка Cian:</b>\n{search_info[3] or "Нет"}
<b>🔗 Ссылка Yandex:</b>\n{search_info[4] or "Нет"}
"""
        msg = bot.send_message(uid, f'{search_info_text}\n\n<u><b>Что делать с поиском {text}?</b></u>',
                               reply_markup=kb, parse_mode='HTML')
        st.update({'step': 'edit_search', 'last_msg': msg.message_id})
        return

    # 5. Редактирование поиска
    if step == 'edit_search':
        sid = st['temp']['sid']
        if text == '◀️ Назад':
            delete_last(uid); return send_user_menu(uid)
        elif text == '⛔️ Остановить поиск':
            delete_last(uid)
            scheduler.remove_job(f'job_{uid}')
            msg = bot.send_message(uid, '⛔️ Поиск остановлен!')

            time.sleep(4)
            bot.delete_message(uid, msg.message_id)
            send_user_menu(uid)
        elif text == '🚀 Запустить поиск':
            delete_last(uid)
            last_search = get_latest_search(uid)[-1]
            update_search(sid, None, text)
            if scheduler.get_job(f'job_{uid}'):
                scheduler.remove_job(f'job_{uid}')
                schedule_job(uid)
                msg = bot.send_message(
                    uid,
                    f'🚀 Поиск запущен!\n\n<i>Предыдуший поиск [{last_search}] остановлен</i>',
                    parse_mode='HTML'
                )
            else:
                schedule_job(uid)
                msg = bot.send_message(uid, '🚀 Поиск запущен!')

            time.sleep(4.5)
            bot.delete_message(uid, msg.message_id)
            send_user_menu(uid)
        elif text == '🔖 Изменить название':
            delete_last(uid)
            msg = bot.send_message(uid, '🔖 Введите новое название:')
            st.update({'step': 'es_name', 'last_msg': msg.message_id})
        elif text == '💰 Изменить стоимость':
            delete_last(uid)
            msg = bot.send_message(uid, '🔻 Введите новую минимальную цену:')
            st.update({'step': 'es_pmin', 'last_msg': msg.message_id})
        elif text == '🔗 Изменить ссылку':
            delete_last(uid)
            msg = bot.send_message(uid, '🔗 Введите новую ссылку на поиск:')
            st.update({'step': 'es_url', 'last_msg': msg.message_id})
        elif text == '❌ Удалить':
            delete_search(sid)
            delete_last(uid)
            msg = bot.send_message(uid, f'❌ Поиск удален\n\n❗️ <i>Запущен последний измененный поиск</i>',
                                   parse_mode="HTML")
            schedule_job(uid)
            time.sleep(4.5)
            bot.delete_message(uid, msg.message_id)
            send_user_menu(uid)
            st.update({'step': 'user_menu', 'last_msg': msg.message_id})
        else:
            msg = bot.send_message(uid, f'Я тебя не понимаю 😭')
            time.sleep(2.8)
            bot.delete_message(uid, msg.message_id)

        return

    # 6. Обработка подшагов редактирования
    if step.startswith('es_'):
        sid = st['temp']['sid']
        if step == 'es_name':
            update_search(sid, 'name', text)
            msg = bot.send_message(uid, f'✅ Имя изменено\n\n❗️ <i>Запущен этот поиск</i>', parse_mode="HTML")
            time.sleep(4.5)
            bot.delete_message(uid, msg.message_id)
        elif step == 'es_pmin':
            update_search(sid, 'price_min', int(text))
            msg = bot.send_message(uid, '🔺 Введите новую максимальную цену:')
            st.update({'step': 'es_pmax', 'last_msg': msg.message_id})
        elif step == 'es_pmax':
            update_search(sid, 'price_max', int(text))
            msg = bot.send_message(uid, f'✅ Цена изменена\n\n❗️ <i>Запущен этот поиск</i>', parse_mode="HTML")
            time.sleep(4.5)
            bot.delete_message(uid, msg.message_id)
        elif step == 'es_url':
            update_search(sid, 'url_avito', text)
            msg = bot.send_message(uid, f'✅ Ссылка изменена\n\n❗️ <i>Запущен этот поиск</i>', parse_mode="HTML")
            time.sleep(4.5)
            bot.delete_message(uid, msg.message_id)
        if step != 'es_pmin':
            # после любого изменения
            schedule_job(uid)
            delete_last(uid)
            send_user_menu(uid)
        return

    # 7. Меню владельца
    if step == 'owner_menu':
        if text == '🔎 Меню Поиска':
            send_user_menu(uid)
        elif text == '⚙️ Управление кодами доступа':
            delete_last(uid)
            kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
            kb.add('🆕 Создать код доступа', '❌ Удалить код', '◀️ Назад')
            msg = bot.send_message(uid, '⚙️ Управление кодами:', reply_markup=kb)
            st.update({'step': 'owner_codes', 'last_msg': msg.message_id})
        elif text == '📊 Статистика приложения':
            count_jobs = len(scheduler.get_jobs())
            count_users = len(get_all_users())
            cpu = psutil.cpu_percent(interval=1)
            mem = psutil.virtual_memory()
            disk = psutil.disk_usage('/')

            # Формируем сообщение
            status = (
                "<b>Статус сервера:</b>\n"
                f"🖥️ CPU: {cpu}%\n"
                f"💾 Память: {mem.percent}%\n"
                f"  └ Использовано: {mem.used // (1024 ** 2)} MB\n"
                f"  └ Свободно: {mem.free // (1024 ** 2)} MB\n"
                f"💽 Диск (/): {disk.percent}%\n"
                f"  └ Свободно: {disk.free // (1024 ** 3)} GB"
            )
            stat_text = f"""
<b>Количество пользователей (активные / все):</b>
{count_jobs} / {count_users}
{status}
"""
            kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
            kb.add('◀️ Назад')
            msg = bot.send_message(uid, f'📊 <b><u>Статистика:</u></b>\n{stat_text}', reply_markup=kb, parse_mode='HTML')
            st.update({'step': 'statistics', 'last_msg': msg.message_id})
        return

    if step == 'owner_codes':
        if text == '◀️ Назад':
            delete_last(uid)
            return send_owner_menu(uid)
        if text == '🆕 Создать код доступа':
            delete_last(uid)
            msg = bot.send_message(uid, 'Введите новый код доступа:')
            st.update({'step': 'oc_create_code', 'last_msg': msg.message_id})
        elif text == '❌ Удалить код':
            codes = get_all_invite_codes()
            kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
            for c, t in codes: kb.add(f"{c} - {t[:10]}")
            kb.add('◀️ Назад')
            delete_last(uid)
            msg = bot.send_message(uid, 'Выберите код для удаления:', reply_markup=kb)
            st.update({'step': 'oc_delete', 'last_msg': msg.message_id})
        return

    if step == 'statistics':
        if text == '◀️ Назад':
            delete_last(uid)
            return send_owner_menu(uid)

    if step.startswith('oc_create'):
        if text == '◀️ Назад':
            delete_last(uid)
            return send_owner_menu(uid)
        elif step == 'oc_create_code':
            delete_last(uid)
            kb = types.ReplyKeyboardMarkup(resize_keyboard=True)
            kb.add('1 мин')
            kb.add('0.5 сек')
            st['temp']['code'] = text
            msg = bot.send_message(uid, '⏳ Выберите период:', reply_markup=kb)
            st.update({'step': 'oc_create_period', 'last_msg': msg.message_id})
            return
        elif step == 'oc_create_period' and text in ('1 мин', '0.5 сек'):
            delete_last(uid)
            if text == '1 мин':
                period = 60
            else:
                period = 1
        else:
            msg = bot.send_message(uid, f'Я тебя не понимаю 😭')
            time.sleep(2.5)
            bot.delete_message(uid, msg.message_id)
            return
        add_invite_code(st['temp']['code'], period)
        delete_last(uid)
        send_owner_menu(uid)
        return

    if step == 'oc_delete':
        if text == '◀️ Назад': delete_last(uid); return send_owner_menu(uid)
        delete_invite_code(text[:-13])
        delete_last(uid)
        send_owner_menu(uid)
        return


def run_consumer(redis_consumer: RedisConsumer):
    logger.info("Consumer started")
    while True:
        try:
            redis_consumer.handle_messages()
        except Exception as e:
            logger.error(e)


if __name__ == '__main__':
    redis_consumer = RedisConsumer(user_state, bot)
    try:
        states_file = f'states/user_states.json'
        if os.path.exists(states_file):
            with open(states_file, 'r', encoding='utf-8') as file:
                try:
                    logger.info("Load user states")
                    user_state = json.load(file)
                    user_state = {int(user_id): state for user_id, state in user_state.items()}
                    user_state = restore_sets(user_state)
                except json.JSONDecodeError:
                    user_state = {}
        else:
            logger.info("No one user states")
            os.makedirs(os.path.dirname(states_file), exist_ok=True)
            user_state = {}
        send_restart_notification()

        # Запуск потребителя Redis в фоне
        thr = threading.Thread(target=run_consumer, args=(redis_consumer,), daemon=True)
        thr.start()
        bot.infinity_polling()
    except Exception as e:
        logger.error(e)
        raise
    finally:
        redis_consumer.stop()
