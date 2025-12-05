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


def parse_raw_date(date_text: str) -> datetime:
    """
    Parse Russian date strings from Avito, e.g.:
      - 'сегодня в 13:08'
      - 'вчера в 15:53'
      - '20 апреля в 13:08'
    """
    text = date_text.strip('· \n\t ')
    today = datetime.now()
    # сегодня
    if 'сегодня' in text:
        t = re.search(r'в (\d{1,2}:\d{2})', text).group(1)
        return datetime.combine(today.date(), datetime.strptime(t, "%H:%M").time())
    # вчера
    if 'вчера' in text:
        t = re.search(r'в (\d{1,2}:\d{2})', text).group(1)
        return datetime.combine((today - timedelta(days=1)).date(), datetime.strptime(t, "%H:%M").time())
    # exact date
    # map russian month to number
    months = {
        'января': 1, 'февраля': 2, 'марта': 3, 'апреля': 4,
        'мая': 5, 'июня': 6, 'июля': 7, 'августа': 8,
        'сентября': 9, 'октября': 10, 'ноября': 11, 'декабря': 12
    }
    parts = text.split()
    if len(parts) >= 4:
        day = int(parts[0])
        month = months.get(parts[1].lower(), today.month)
        t = parts[3]
        dt = datetime(today.year, month, day, *map(int, t.split(':')))
        return dt
    return today

semaphore = asyncio.Semaphore(5)

def details(soup):
    offer = {}
    # seller name
    title = soup.select_one('span[data-mark="OfferTitle"]')
    name = title.get_text(strip=True) if title else None
    # parse description
    desc_small = soup.select('div[data-name="ContentRow"]')[1]
    desc_big = soup.select_one('div[data-name="Description"]')
    description = f"{desc_small.get_text(strip=True)}\n{desc_big.get_text(strip=True)}" if desc_small and desc_big else None
    # parse address
    special_addr = soup.select_one('div[data-name="SpecialGeo"]')
    # Извлекаем название станции (первый div внутри ссылки)
    station_name = special_addr.a.text.strip()
    # Извлекаем время до метро (последний div в контейнере)
    walking_time = special_addr.find_all('div', recursive=False)[-1].text.strip()
    addr = soup.select('a[data-name="GeoLabel"]')
    address = ', '.join([part.get_text(strip=True) for part in addr]) if addr else None
    if special_addr and address:
        address += '\n' + f"Метро {station_name} - {walking_time}"
    # price
    price = soup.select_one('span[data-mark="MainPrice"]')
    price = price.get_text(strip=True)
    additional_info = soup.select_one('div[data-name="LinkArea"]')
    # url
    url = additional_info.find_all('a')[0].get('href')
    # seller name
    seller = soup.select_one('div[data-name="BrandingLevelWrapper"]').find_all('span')[1:3]
    author = ', '.join([part.get_text(strip=True) for part in seller]) if seller else None
    # views
    views = soup.select_one('span[data-marker="item-view/total-views"]')
    views_text = views.get_text(strip=True) if views else None
    if views_text:
        views_text = re.search(r"(\d+)", views_text).group(1)
    # date
    date_text = soup.select_one('span[data-marker="item-view/item-date"]')
    date_text = date_text.get_text(strip=True) if date_text else None
    # image
    images = soup.select_one('div[data-name="Gallery"]')
    img = images.select_one('img').get('src')

    if date_text:
        date = parse_raw_date(date_text)
        # if date < datetime.now() - timedelta(seconds=9000):
        #     logger.info(
        #         f"{date}, {datetime.now()}, {9000}, last: {datetime.now() - timedelta(seconds=9000)}")
        #     return None
    else:
        date = offer.get('publish_date')

    # seller rating
    rating_el = soup.select_one('div.seller-info-rating')
    rating = rating_el.text.strip() if rating_el else None

    offer.update({
        'name': name,
        'price': price,
        'description': description,
        'address': address,
        'author': author,
        'views': views_text,
        'author_rate': rating,
        'date': date,
        'image': img,
        'url': url
    })
    return offer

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
                        cards = soup.select('article[data-name="CardComponent"]')
                        logger.info(f"Found {len(cards)} cards ЦИАН")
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
        # base_url = "https://www.cian.ru/cat.php?deal_type=rent&engine_version=2&offer_type=flat&region=1&room1=1&room2=1&sort=creation_date_desc&type=4",
        base_url="https://www.cian.ru/cat.php?currency=2&deal_type=rent&engine_version=2&foot_min=16&maxprice=52000&minarea=32&offer_type=flat&only_foot=2&region=1&repair%5B0%5D=2&repair%5B1%5D=3&repair%5B2%5D=4&rfgr=1&room1=1&room2=1&sort=creation_date_desc&totime=-2&type=4&wm=1"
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
            bot.send_photo(
                user_id,
                photo=image_url,
                caption=message_text,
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