import asyncio
import os
import traceback

import aiohttp
import requests
from datetime import datetime, timedelta
import json
import random
import time
import re
from bs4 import BeautifulSoup
from loguru import logger
import redis


# Proxy list (HTTP proxies)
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

def get_proxy():
    """Select a random proxy."""
    return {"http": random.choice(PROXY_LIST), "https": random.choice(PROXY_LIST)}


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


def fetch_page(url: str, max_retries: int = 5, backoff: float = 2.0) -> str:
    """Fetch HTML page content using rotating proxies and retries on failures."""
    for attempt in range(max_retries):
        proxy = get_proxy()
        try:
            headers = {**BASE_HEADERS, 'User-Agent': random.choice(iMPS)}
            resp = requests.get(url, headers=headers, proxies=proxy, timeout=15)
            with open("res.html", 'w', encoding='utf-8') as f:
                f.write(resp.text)
            if resp.status_code == 200:
                return resp.text
            # detect block
            if resp.status_code in (403, 429):
                res = requests.get('https://changeip.mobileproxy.space/?proxy_key=94081156febbd337fef2e55d284b6af8')
                logger.info(f"Change IP: {res.status_code} for {url}, new IP {res.json()}")
                time.sleep(backoff * (attempt + 1))
                continue
        except requests.RequestException:
            time.sleep(backoff * (attempt + 1))
    raise Exception(f"Failed to fetch page {url} after {max_retries} attempts")


def parse_listings(html: str) -> list:
    """Parse listing cards from Avito search page."""
    soup = BeautifulSoup(html, 'html.parser')
    offers = []
    # Try ld+json first
    for script in soup.find_all('script', type='application/ld+json'):
        try:
            data = json.loads(script.string)
            if '@graph' in data:
                for item in data['@graph']:
                    if item.get('@type') == 'Product':
                        agg = item.get('offers', {})
                        if isinstance(agg, dict) and agg.get('@type') == 'AggregateOffer':
                            for o in agg.get('offers', []):
                                offers.append(o)
                if offers:
                    logger.info(f"Offers from json - {len(offers)}")
                    return offers
        except Exception as e:
            logger.warning(f"Exc in searching json {e}")
            continue
    # Fallback to HTML parsing
    cards = soup.select('div[data-marker="item"]')
    logger.info(f"Search HTML, total cards - {len(cards)}")
    # Fallback to HTML parsing
    for card in cards:
        # URL and name
        a = card.select_one('a[itemprop=url]')
        name_el = card.select_one('[data-marker="item-title"]')
        name = name_el.get_text(strip=True) if name_el else None
        # Price and currency
        price_meta = card.find('meta', {'itemprop': 'price'})
        currency_meta = card.find('meta', {'itemprop': 'priceCurrency'})
        price = price_meta.get('content') if price_meta else None
        priceCurrency = currency_meta.get('content') if currency_meta else None
        # Date
        date_meta = card.find('meta', {'itemprop': 'datePosted'})
        if date_meta and date_meta.get('content'):
            date = parse_raw_date(date_meta['content'])
        else:
            date_div = card.find(lambda tag: tag.has_attr('data-marker') and 'item-date' in tag['data-marker'])
            date = parse_raw_date(date_div.get_text(strip=True)) if date_div else datetime.now()
        # Image
        img_el = card.select_one('img[itemprop="image"]')
        img = img_el.get('src') if img_el else None
        if not a or not price:
            continue
        url = a['href'].split('?')[0]
        offers.append({
            'url': url if url.startswith('http') else f'https://www.avito.ru{url}',
            'name': name,
            'price': price,
            'priceCurrency': priceCurrency,
            'publish_date': datetime.strftime(date, "%d.%m.%Y | %H:%M:%S"),
            'image': img
        })
    print(offers)
    return offers


async def fetch_offer_details(
        session: aiohttp.ClientSession,
        offer: dict,
        semaphore: asyncio.Semaphore,
        period_seconds: int,
        uid: int
) -> dict | None:
    """Fetch additional details for a single offer asynchronously."""
    url = offer['url']
    async with semaphore:
        for attempt in range(5):
            proxy = random.choice(PROXY_LIST)
            try:
                headers = {**BASE_HEADERS, 'User-Agent': random.choice(iMPS)}
                async with session.get(url, proxy=proxy, headers=headers, timeout=25) as resp:
                    print(f"Current url - {url}")
                    print("Status:", resp.status)
                    if resp.status == 200:
                        text = await resp.text()
                        with open("obj.html", 'w', encoding='utf-8') as f:
                            f.write(text)
                        soup = BeautifulSoup(text, 'html.parser')
                        # parse description
                        desc_meta = soup.find('meta', {'name': 'description'})
                        description = desc_meta['content'] if desc_meta else None
                        # parse address
                        # addr = soup.select_one('span[itemprop=address]')
                        addr = soup.select_one('div[itemprop=address] span.style-item-address__string-wt61A')
                        address = addr.get_text(strip=True) if addr else None
                        # seller name
                        seller = soup.select_one('div[data-marker="seller-info/name"]')
                        author = seller.get_text(strip=True) if seller else None
                        # views
                        views = soup.select_one('span[data-marker="item-view/total-views"]')
                        views_text = views.get_text(strip=True) if views else None
                        views_text = re.search(r"(\d+)", views_text).group(1)
                        # date
                        date_text = soup.select_one('span[data-marker="item-view/item-date"]')
                        date_text = date_text.get_text(strip=True) if date_text else None

                        if date_text:
                            date = parse_raw_date(date_text)
                            if date < datetime.now() - timedelta(seconds=period_seconds):
                                logger.info(f"{date}, {datetime.now()}, {period_seconds}, last: {datetime.now() - timedelta(seconds=period_seconds)}")
                                return None
                        else:
                            date = offer.get('publish_date')

                        # seller rating
                        rating_el = soup.select_one('div.seller-info-rating')
                        rating = rating_el.text.strip() if rating_el else None

                        offer.update({
                            'description': description,
                            'address': address,
                            'author': author,
                            'views': views_text,
                            'author_rate': rating,
                            'publish_date': datetime.strftime(date, "%d.%m.%Y | %H:%M:%S")
                        })
                        offer['uid'] = uid
                        logger.debug(f"Good offer: {offer}")
                        await redis_conn.publish('posts', json.dumps(offer))
                        return offer
                    if resp.status in (403, 429):
                        res = requests.get(
                            'https://changeip.mobileproxy.space/?proxy_key=94081156febbd337fef2e55d284b6af8'
                        )
                        try:
                            logger.info(f"Change IP: {res.status_code} for {url}, new IP {res.json()}")
                        except:
                            logger.info(f"Change IP: {res.status_code} for {url}")
                        await asyncio.sleep(2 ** attempt + 5)
                        continue
            except Exception:
                logger.error(traceback.format_exc())
                await asyncio.sleep(2 ** attempt)
        logger.warning(f"Finally. Не смог загрузить детали - {url}")
        return offer


def parse_avito(id_search, base_url: str, period_seconds: int = 900, uid: int = 0, max_pages: int = 1):
    """
    Generator fetching offers from Avito using requests and aiohttp.
    Yields enriched offer dicts until offers older than period_seconds.
    """
    tmp_file = f'tmp/{id_search}/data.json'
    if os.path.exists(tmp_file):
        with open(tmp_file, 'r', encoding='utf-8') as file:
            try:
                # Загружаем данные из JSON и преобразуем в set
                data = json.load(file)
                seen = set(data)
            except json.JSONDecodeError:
                seen = set()
    else:
        os.makedirs(os.path.dirname(tmp_file), exist_ok=True)
        seen = set()
    try:
        loop = asyncio.get_event_loop()
    except RuntimeError:
        logger.debug("No loop create new")
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
    semaphore = asyncio.Semaphore(10)  # max concurrent detail requests

    cnt = 0
    for page in range(1, max_pages + 1):
        url = f"{base_url}&p={page}&s=104"
        html = fetch_page(url)
        listings = parse_listings(html)
        # filter new and within period
        fresh = [o for o in listings if o['url'] not in seen]
        if not fresh:
            break
        seen.update(o['url'] for o in fresh)
        # async fetch details
        async def enrich_batch(batch):
            async with aiohttp.ClientSession() as session:
                tasks = [fetch_offer_details(session, o, semaphore, period_seconds, uid) for o in batch]
                return await asyncio.gather(*tasks)

        enriched = loop.run_until_complete(enrich_batch(fresh))

        for offer in enriched:
            if offer:
                cnt += 1
                # yield offer
        # throttle
        time.sleep(random.uniform(1, 3))
    logger.info(f"Найдено предложений ALL: {cnt} - {url}")
    with open(tmp_file, 'w', encoding="utf-8") as file:
        json.dump(list(seen), file)


if __name__ == '__main__':
    # Example usage
    BASE = (
        'https://www.avito.ru/all/lichnye_veschi'
        '?f=ASgBAgECAUTyig6kgpQBAUXGmgwYeyJmcm9tIjoyMDAwLCJ0byI6MTAwMDB9'
        '&q=%D0%BA%D1%80%D0%BE%D1%81%D1%81%D0%BE%D0%B2%D0%BA%D0%B8+adidas'
    )
    print(BASE)
    for ad in parse_avito(id_search=0, base_url=BASE, period_seconds=120*60):
        print(ad)
