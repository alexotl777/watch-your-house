import asyncio
import html
import json
import random
import re
import traceback
from datetime import datetime, timedelta

import aiohttp
import redis
import requests
import telebot
from bs4 import BeautifulSoup
from loguru import logger
from telebot.types import InlineKeyboardMarkup

PROXY_LIST = [
    "http://PUUUKU:TeC9Ek9byH6Y@fproxy.site:15846",
    # add more proxies here
]

# List of User-Agents for rotation
iMPS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/114.0.5735.198 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv/89.0) Gecko/20100101 Firefox/89.0",
    # add more if needed
]
BASE_HEADERS = {
    "Accept-Language": "ru-RU,ru;q=0.9",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8"
}

redis_conn = redis.Redis(host="localhost", port=6379, db=0)


semaphore = asyncio.Semaphore(5)


def details(soup):
    """Извлекает детали объявления из HTML-структуры Яндекс.Недвижимости"""
    offer = {}

    # Основная информация
    title = soup.select_one('span[class*=OffersSerpItemTitle__title]')
    offer['name'] = title.get_text(strip=True) if title else None

    # Описание
    description = soup.select_one('.OffersSerpItem__description')
    offer['description'] = description.get_text(strip=True) if description else None

    # Адрес и метро
    address = soup.select_one('a[class*=OfferSnippetLocation]')
    metro = soup.select_one('.MetroStation__title')
    metro_time = soup.select_one('.MetroWithTime__distance span')

    address_parts = []
    if address:
        address_parts.append(address.get_text(strip=True))
    if metro and metro_time:
        address_parts.append(f"Метро {metro.get_text(strip=True)} - {metro_time.get_text(strip=True)}")

    offer['address'] = '\n'.join(address_parts) if address_parts else None

    # Цена
    price = soup.select_one('.Price span')
    if price:
        offer['price'] = price.get_text(strip=True)
        currency = soup.select_one('.OffersSerpItem__priceLabel')
        if currency:
            offer['price'] += ' ' + currency.get_text(strip=True)

    # Ссылка на объявление
    link = soup.select_one('.OffersSerpItem__link[href]')
    offer['url'] = "https://realty.yandex.ru" + link['href'] if link else None

    # Продавец
    seller = soup.select_one('.OffersSerpItem__author')
    offer['author'] = seller.get_text(strip=True) if seller else None

    # Рейтинг продавца
    rating = soup.select_one('.OffersSerpItem__rating')
    offer['author_rate'] = rating.get_text(strip=True) if rating else None

    # Просмотры
    views = soup.select_one('.OffersSerpItem__views')
    if views:
        views_text = views.get_text(strip=True)
        offer['views'] = re.search(r'\d+', views_text).group() if views_text else None

    # Дата публикации
    date = soup.select_one('.OffersSerpItem__publish-date')
    offer['date'] = parse_raw_date(date.get_text(strip=True)) if date else None

    # Изображения
    image = soup.select_one('img[class*=Gallery]')
    offer['image'] = "https:" + image['src'] if image and 'src' in image.attrs else None

    # Дополнительная информация (бейджи)
    badges = soup.select('.OffersSerpItem__badge')
    offer['badges'] = [badge.get_text(strip=True) for badge in badges] if badges else []

    return offer


def parse_raw_date(date_text):
    """Парсит сырой текст даты в datetime объект"""
    # Пример реализации (нужно адаптировать под ваш формат дат)
    if 'сегодня' in date_text.lower():
        return datetime.now()
    elif 'вчера' in date_text.lower():
        return datetime.now() - timedelta(days=1)
    else:
        try:
            return datetime.strptime(date_text, '%d.%m.%Y')
        except ValueError:
            return None

async def fetch_offer_details(
        session: aiohttp.ClientSession,
        url: str,
        semaphore: asyncio.Semaphore,
        uid: int
) -> list[dict]:
    """Fetch additional details for a single offer asynchronously."""
    offer = {}
    async with semaphore:
        for attempt in range(5):
            proxy = random.choice(PROXY_LIST)
            headers = {**BASE_HEADERS, 'User-Agent': random.choice(iMPS)}
            try:
                async with session.get(url, proxy=proxy, headers=headers, timeout=10) as resp:
                    print(f"Current url - {url}")
                    print(resp.status)
                    if resp.status == 200:
                        text = await resp.text()
                        with open("obj.html", 'w', encoding='utf-8') as f:
                            f.write(text)
                        soup = BeautifulSoup(text, 'html.parser')
                        # cards = soup.find_all(lambda tag: tag.has_attr('class') and tag == 'li' and 'OffersSerpItem' in tag['class'])
                        cards = soup.select('li[class*="OffersSerpItem"]')
                        logger.info(f"Found {len(cards)} cards YANDEX")
                        res = []
                        for card in cards:
                            offer = details(card)
                            offer['uid'] = uid
                            try:
                                redis_conn.publish('posts', json.dumps(offer))
                            except Exception as e:
                                logger.warning(f"Redis error: {e}")
                            res.append(offer)
                            logger.info(f"Got offer: {offer}")
                        return res
                    if resp.status in (403, 429):
                        res = requests.get(
                            'https://changeip.mobileproxy.space/?proxy_key=94081156febbd337fef2e55d284b6af8'
                        )
                        logger.info(f"Change IP: {res.status_code} for {url}, new IP {res.json()}")
                        await asyncio.sleep(2 ** attempt + 5)
                        continue
            except Exception as e:
                logger.info(traceback.format_exc())
                await asyncio.sleep(2 ** attempt)
        return offer

async def enrich_batch(base_url, uid):
    async with aiohttp.ClientSession() as session:
        tasks = [fetch_offer_details(
            session,
            base_url,
            semaphore,
            uid
        )]
        return await asyncio.gather(*tasks)

def parse(
        uid: int,
        # base_url = "https://realty.yandex.ru/moskva/snyat/kvartira/1,2-komnatnie/?priceMax=70000&sort=DATE_DESC",
        base_url="https://realty.yandex.ru/moskva/snyat/kvartira/1,2-komnatnie/?priceMax=55000&mapPolygon=55.73559%2C37.41841%3B55.74503%2C37.45069%3B55.81981%2C37.50927%3B55.85211%2C37.56426%3B55.83664%2C37.69816%3B55.81847%2C37.72924%3B55.76391%2C37.75076%3B55.70792%2C37.74598%3B55.64645%2C37.70653%3B55.62887%2C37.66827%3B55.63292%2C37.581%3B55.6478%2C37.52003%3B55.68159%2C37.46503%3B55.73829%2C37.43275&areaMin=32&hasFurniture=YES&hasRefrigerator=YES&hasWashingMachine=YES&metroTransport=ON_FOOT&renovation=EURO&renovation=DESIGNER_RENOVATION&renovation=NON_GRANDMOTHER&timeToMetro=15&sort=DATE_DESC"
):
    loop = asyncio.get_event_loop()
    if not loop:
        logger.debug("No loop create new")
        loop = asyncio.new_event_loop()

    enriched = loop.run_until_complete(
        enrich_batch(base_url, uid)
    )[0]
    return enriched


if __name__ == '__main__':
    API_TOKEN = '7891910550:AAEnlY4V9JTCjzah4aOUYmZWX8QWzj79Y48'
    bot = telebot.TeleBot(API_TOKEN)
    user_id = 401082878
    enriched = parse(uid=user_id)
    print(enriched)

    for offer in enriched:

        parts = []

        name = offer.get("name", "")
        if name:
            parts.append(f"🔖 <b>Название:</b> {html.escape(name)}\n\n")

        # Цена
        price = offer.get("price")
        currency = offer.get("priceCurrency", "")
        if price:
            parts.append(f"💰 <b>Цена:</b> {html.escape(price)}\n")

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
            parts.append(f"📝 <b>Описание:</b>\n{html.escape(description)[:333]}...\n")

        # Картинка
        image_url = offer.get("image")
        offer_url = offer.get("url")

        # Кнопки
        markup = InlineKeyboardMarkup()
        if offer_url:
            # markup.add(InlineKeyboardButton("🔗 Посмотреть объявление", url=offer_url))
            parts.append(f"\n🔗 <b>Посмотреть объявление:</b>\n{offer_url}")

        # Собираем текст сообщения
        message_text = "\n".join(parts)

        if image_url:
            try:
                bot.send_photo(
                    user_id,
                    photo=image_url,
                    caption=message_text,
                    parse_mode="HTML",
                    reply_markup=markup
                )
            except:
                bot.send_message(
                    user_id,
                    text=message_text,
                    parse_mode="HTML",
                    reply_markup=markup
                )
        else:
            bot.send_message(
                user_id,
                text=message_text,
                parse_mode="HTML",
                reply_markup=markup
            )
