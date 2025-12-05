import html
import json
import time
import traceback

import redis
from loguru import logger
from telebot import TeleBot
from telebot.types import InlineKeyboardMarkup
import threading


def format_num(num: int):
    return "{:,}".format(num).replace(",", " ")


class RedisConsumer:
    def __init__(self, user_state: dict, bot: TeleBot) -> None:
        self._conn = redis.Redis(host="localhost", port=6379, db=0)
        self._pubsub = self._conn.pubsub()
        self._pubsub.subscribe('posts')
        self.user_state = user_state
        self.bot = bot
        self.stop_event = threading.Event()
        self.visited = {}

    def handle_messages(self) -> None:
        """Основной цикл обработки сообщений из Redis"""
        logger.info("Starting Redis consumer loop")
        while not self.stop_event.is_set():
            try:
                message = self._pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if not message:
                    continue

                offer = json.loads(message['data'])
                self.process_offer(offer)

            except redis.ConnectionError as e:
                logger.error(f"Redis connection error: {e}. Reconnecting...")
                time.sleep(5)
                self.reconnect_redis()
            except Exception as e:
                logger.error(f"Error in Redis consumer: {e}\n{traceback.format_exc()}")
                self.bot.send_message(401082878, f"🚨 Ошибка в обработчике Redis: {e}")

    def process_offer(self, offer: dict):
        """Обрабатывает одно предложение из Redis"""
        user_id = offer['uid']

        # Инициализация структур данных для пользователя
        if user_id not in self.visited:
            self.visited[user_id] = set()
        if user_id not in self.user_state:
            self.user_state[user_id] = {'url': set(), 'cnt': 0}

        state = self.user_state[user_id]

        # Логирование состояния
        if 'url' in state:
            logger.info(f"{user_id} url state - {state['url']}")
        else:
            logger.info(f"No url state for {user_id}")
            state['url'] = set()

        # Проверка на дубликаты
        if 'url' in offer:
            url = offer['url']
            if url in state['url']:
                logger.info(f"Skipping duplicate offer: {url}")
                return

            self.visited[user_id].add(url)
            state['url'].add(url)

        # Формирование сообщения (остается как в вашем оригинальном коде)
        parts = []

        name = offer.get("name", "")
        if name:
            parts.append(f"🔖 <b>Название:</b> {html.escape(name)}\n\n")

        # Цена
        price = offer.get("price")
        currency = offer.get("priceCurrency", "")
        if price:
            try:
                parts.append(
                    f"💰 <b>Цена:</b> {format_num(int(html.escape(price)))} {html.escape(currency)}\n"
                )
            except:
                parts.append(
                    f"💰 <b>Цена:</b> {html.escape(price)}\n"
                )

        # Дата публикации
        publish_date = offer.get("publish_date") or offer.get("validFrom")
        if publish_date:
            parts.append(f"🕓 <b>Время публикации:</b> {html.escape(publish_date)}\n")

        # Адрес
        address = offer.get("address")
        if address:
            parts.append(f"📍 <b>Адрес:</b> {html.escape(address)}\n")

        # Автор
        author = offer.get("author")
        if author:
            parts.append(f"👤 <b>Продавец:</b> {html.escape(author)}\n")

        # Рейтинг автора
        author_rate = offer.get("author_rate")
        if author_rate:
            parts.append(f"🏆 <b>Рейтинг продавца:</b> {html.escape(author_rate)}\n")

        # Просмотры
        views = offer.get("views")
        if views:
            parts.append(f"👀 <b>Просмотры:</b> {html.escape(views)}\n")

        # Описание
        description = offer.get("description")
        if description:
            parts.append(f"📝 <b>Описание:</b>\n{html.escape(description[:500])}...\n")

        # Картинка
        image_url = offer.get("image")
        offer_url = offer.get("url")

        # Кнопки
        markup = InlineKeyboardMarkup()
        if offer_url:
            parts.append(f"\n🔗 <b>Посмотреть объявление:</b>\n{offer_url}")

        # Собираем текст сообщения
        message_text = "\n".join(parts)

        # Отправка сообщения
        try:
            if image_url:
                self.bot.send_photo(
                    user_id,
                    photo=image_url,
                    caption=message_text,
                    parse_mode="HTML",
                    reply_markup=markup
                )
            else:
                self.bot.send_message(
                    user_id,
                    text=message_text,
                    parse_mode="HTML",
                    reply_markup=markup
                )
        except Exception as e:
            logger.error(f"Error sending message to {user_id}: {e}")

        # Обновление счетчика и периодическая очистка
        state['cnt'] = state.get('cnt', 0) + 1
        if state['cnt'] > 24 * 59:  # Каждые ~24 часа
            state['cnt'] = 0
            state['url'] = self.visited[user_id].copy()

        if state['cnt'] % 60 == 0:  # Каждые 60 сообщений
            self.visited[user_id] = set()

    def reconnect_redis(self):
        """Переподключается к Redis"""
        try:
            self._pubsub.close()
            self._conn = redis.Redis(host="localhost", port=6379, db=0)
            self._pubsub = self._conn.pubsub()
            self._pubsub.subscribe('posts')
            logger.info("Redis reconnected successfully")
        except Exception as e:
            logger.error(f"Redis reconnection failed: {e}")

    def stop(self):
        """Останавливает цикл обработки"""
        self.stop_event.set()
        self._pubsub.close()
        logger.info("Redis consumer stopped")
