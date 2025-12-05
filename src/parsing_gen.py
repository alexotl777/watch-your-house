import os
import shutil
import traceback
import zipfile

import requests
from seleniumwire import webdriver
from selenium.webdriver.chrome.webdriver import WebDriver
from webdriver_manager.chrome import ChromeDriverManager
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.common.action_chains import ActionChains
from selenium.common.exceptions import TimeoutException, WebDriverException
from datetime import datetime, timedelta
import locale
import re
import json
import time
import random
from loguru import logger

import signal

from queue import Queue, Empty
import tempfile
import logging

# Отключаем логи Selenium Wire и mitmproxy
logging.getLogger('seleniumwire').setLevel(logging.WARNING)
logging.getLogger('mitmproxy').setLevel(logging.CRITICAL)
logging.getLogger('urllib3').setLevel(logging.CRITICAL)

# ----------------------------------------
# Настройка пула драйверов
# ----------------------------------------
PROXY_LIST = [
    # "WCNCCE:w8JOq9JPMa@45.15.237.105:3000",
    # "WCNCCE:w8JOq9JPMa@194.33.38.122:3000",
    # "195.133.63.179:8888",
    # "WCNCCE:w8JOq9JPMa@92.119.193.78:3000",
    # "WCNCCE:w8JOq9JPMa@185.166.162.116:3000",
    # "WCNCCE:w8JOq9JPMa@92.119.193.78:3000",
    # "WCNCCE:w8JOq9JPMa@185.166.162.116:3000",

    "PUUUKU:TeC9Ek9byH6Y@fproxy.site:15846"
]

class DriverPool:
    def __init__(self, size=2, id_prefix="pool", max_uses=50):
        self._pool = Queue(maxsize=size)
        self._id_prefix = id_prefix
        self._max_uses = max_uses
        self._drivers = {}  # driver -> {'tmpdir': str, 'uses': int}

        for i in range(size):
            driver, tmpdir = self._create_driver()
            self._drivers[driver] = {'tmpdir': tmpdir, 'uses': 0}
            self._pool.put(driver)

    def _create_driver(self):
        # Уникальный профиль
        tmpdir = tempfile.mkdtemp(prefix=f"{self._id_prefix}_")

        chrome_options = webdriver.ChromeOptions()
        # chrome_options.add_argument("--headless=new")
        chrome_options.add_argument("--disable-blink-features=AutomationControlled")
        chrome_options.add_argument("--no-sandbox")
        chrome_options.add_argument("--disable-dev-shm-usage")
        chrome_options.add_argument("--disable-gpu")
        chrome_options.add_argument("--disable-features=VizDisplayCompositor")
        chrome_options.add_argument("--disable-background-networking")
        chrome_options.add_argument("--disable-extensions")
        chrome_options.add_argument("--disable-sync")
        chrome_options.add_argument("--metrics-recording-only")
        chrome_options.add_argument("--mute-audio")
        chrome_options.add_argument("--no-first-run")
        chrome_options.add_argument("--disable-default-apps")
        chrome_options.add_argument("--disable-popup-blocking")
        chrome_options.add_argument("--disable-translate")
        chrome_options.add_argument("--disable-infobars")
        chrome_options.add_argument("--disable-web-security")
        chrome_options.add_argument("--ignore-certificate-errors")
        chrome_options.add_argument("--ignore-ssl-errors")
        chrome_options.add_argument(f"--user-data-dir={tmpdir}")
        chrome_options.add_argument(
            "user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/114.0.5735.198 Safari/537.36")
        chrome_options.add_experimental_option("excludeSwitches", ["enable-automation"])

        # Отключение загрузки изображений
        prefs = {
            "profile.managed_default_content_settings.images": 2,
            "disk-cache-size": 4096,
            "intl.accept_languages": "ru-RU,ru",
            "profile.default_content_setting_values.notifications": 2,
        }
        chrome_options.add_experimental_option("prefs", prefs)

        # Прокси настройки
        proxy_options = {
            'proxy': {
                'http': 'http://PUUUKU:TeC9Ek9byH6Y@fproxy.site:15846',
                'https': 'http://PUUUKU:TeC9Ek9byH6Y@fproxy.site:15846',
                'no_proxy': 'localhost,127.0.0.1'
            },
            "enable_har": False,
            "mitm_http2": False,
            "suppress_connection_errors": True
        }

        service = Service(ChromeDriverManager().install())
        driver = webdriver.Chrome(
            service=service,
            options=chrome_options,
            seleniumwire_options=proxy_options
        )

        return driver, tmpdir

    def acquire(self, timeout=15):
        try:
            return self._pool.get(timeout=timeout)
        except Empty:
            logger.warning("Нет свободных драйверов в пуле")

    def clear_cache(self, driver):
        """
        Очищает кэш браузера и куки через DevTools Protocol.
        """
        try:
            driver.execute_cdp_cmd('Network.enable', {})
            driver.execute_cdp_cmd('Network.clearBrowserCache', {})
            driver.execute_cdp_cmd('Network.clearBrowserCookies', {})
        except Exception as e:
            try:
                driver.delete_all_cookies()
            except:
                logger.error(f"Не удалось очистить кэш: {e}")

    def release(self, driver):
        info = self._drivers.get(driver)
        # Если драйвер неизвестен, просто закрываем
        if not info:
            try:
                driver.quit()
            except Exception:
                logger.error(f"Ошибка закрытия драйвера вне пула: {traceback.format_exc()}")
            return

        # Очищаем кэш перед возвратом в пул
        self.clear_cache(driver)

        # Инкрементируем счётчик использования
        info['uses'] += 1
        if info['uses'] >= self._max_uses:
            # Слишком много использований: пересоздаём
            old_tmpdir = info['tmpdir']
            try:
                driver.quit()
            except Exception:
                logger.error(f"Ошибка при завершении устаревшего драйвера: {traceback.format_exc()}")
            try:
                shutil.rmtree(old_tmpdir, ignore_errors=True)
            except Exception:
                logger.error(f"Не удалось удалить папку профиля {old_tmpdir}")

            new_driver, new_tmpdir = self._create_driver()
            self._drivers.pop(driver, None)
            self._drivers[new_driver] = {'tmpdir': new_tmpdir, 'uses': 0}
            self._pool.put(new_driver)
        else:
            # Возвращаем прежний драйвер в пул
            self._pool.put(driver)

    def shutdown_all(self):
        # Закрываем все драйверы и удаляем профили
        for driver, info in list(self._drivers.items()):
            try:
                driver.quit()
            except Exception:
                logger.error(f"Ошибка при завершении драйвера: {traceback.format_exc()}")
            try:
                shutil.rmtree(info['tmpdir'], ignore_errors=True)
            except Exception:
                logger.error(f"Не удалось удалить папку профиля {info['tmpdir']}")
        self._drivers.clear()


    def get_valid_driver(self, driver, target_url, max_attempts=None):
        """
        Если на странице обнаруживается текст "Доступ ограничен",
        пробуется следующий прокси.
        :param target_url: URL для проверки
        :param max_attempts: максимальное число попыток (по умолчанию равно количеству драйверов)
        :return: success, где success=False, если все попытки неудачны
        """
        if max_attempts is None:
            max_attempts = len(self._drivers)

        attempts = 0
        while attempts < max_attempts:
            res = requests.get('https://changeip.mobileproxy.space/?proxy_key=94081156febbd337fef2e55d284b6af8')
            logger.info(f"Change IP: {res.status_code} for {target_url}")
            time.sleep(random.randint(15, 27))
            try:
                driver.get(target_url)
                # Ждём, если нужно, или добавляем явное ожидание
                time.sleep(3.5)
                title = driver.title
                if "Доступ ограничен" in title:
                    logger.info(f"Драйвер {driver.session_id} заблокирован на {target_url}, retry...")
                    attempts += 1
                    continue
                # Если блокировки нет — ok
                return True
            except Exception as e:
                logger.error(f"Ошибка при загрузке {target_url} на драйвере {driver.session_id}: {e}")
                # При ошибке тоже пересоздаём этот драйвер как ненадёжный
                # self._destroy_and_replace(driver)
                attempts += 1
                continue

        logger.warning(f"Не удалось найти не заблокированный прокси за {attempts} попыток")
        return False


# Инициализация
DRIVER_POOL = DriverPool(size=2, id_prefix="avito", max_uses=7)


# ----------------------------------------
# При завершении приложения
# ----------------------------------------

def shutdown():
    DRIVER_POOL.shutdown_all()


def _graceful_exit(*_):
    shutdown()
    exit(0)


signal.signal(signal.SIGINT, _graceful_exit)
signal.signal(signal.SIGTERM, _graceful_exit)


def setup_driver():
    chrome_options = webdriver.ChromeOptions()
    chrome_options.add_argument("--disable-blink-features=AutomationControlled")
    chrome_options.add_argument("--headless")

    chrome_options.add_argument('--ignore-certificate-errors')
    chrome_options.add_argument('--allow-insecure-localhost')
    chrome_options.add_argument('--disable-web-security')
    chrome_options.add_argument('--ignore-ssl-errors')
    chrome_options.add_argument('--no-sandbox')
    chrome_options.add_argument('--disable-dev-shm-usage')
    # chrome_options.add_argument("--disable-gpu")
    # chrome_options.add_argument("--disable-software-rasterizer")
    # chrome_options.add_argument("--disable-gpu-compositing")
    #
    chrome_options.add_argument("--disable-features=MediaStream,WebRTC")

    chrome_options.add_experimental_option("excludeSwitches", ["enable-automation"])
    chrome_options.add_argument(
        "user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/90.0.4430.212 Safari/537.36")

    service = Service(ChromeDriverManager().install())
    return webdriver.Chrome(service=service, options=chrome_options)


def human_interaction(driver):
    try:
        window_size = driver.get_window_size()
        max_x = window_size["width"] - 10
        max_y = window_size["height"] - 10

        actions = ActionChains(driver)
        start_x = random.randint(10, max_x)
        start_y = random.randint(10, max_y)
        actions.move_by_offset(start_x, start_y).perform()

        for _ in range(2):
            dx = random.randint(-100, 100)
            dy = random.randint(-100, 100)
            new_x = max(10, min(start_x + dx, max_x))
            new_y = max(10, min(start_y + dy, max_y))
            actions.move_to_location(new_x, new_y).pause(1.3).perform()

        driver.execute_script(f"window.scrollBy(0, {random.randint(300, 700)})")
        time.sleep(random.uniform(6.05, 10.3))
    except Exception:
        pass


def check_access_denied(driver):
    return "Доступ ограничен" in driver.title


def parse_raw_date(date_text):
    """
        Парсит дату из элемента и преобразует в datetime
        Формат даты на Avito: '20 апреля в 13:08' или 'сегодня в 13:08' или 'вчера в 13:08'
        """
    try:
        try:
            date_text = date_text.strip('· \n\t')
        except:
            logger.error("DateElementText with ERROR:", date_text)
            raise

        # Обработка разных форматов даты
        today = datetime.now()

        if 'сегодня' in date_text:
            time_part = re.search(r'в (\d{1,2}:\d{2})', date_text).group(1)
            return datetime.strptime(f"{today.day} {today.month} {today.year} {time_part}",
                                     "%d %m %Y %H:%M")

        elif 'вчера' in date_text:
            time_part = re.search(r'в (\d{1,2}:\d{2})', date_text).group(1)
            yesterday = today - timedelta(days=1)
            return datetime.strptime(f"{yesterday.day} {yesterday.month} {yesterday.year} {time_part}",
                                     "%d %m %Y %H:%M")

        else:

            try:
                date_obj = datetime.strptime(date_text, "%d %B в %H:%M")
                # Устанавливаем текущий год (Avito не показывает год)
                return date_obj.replace(year=today.year)
            except ValueError as e:
                # logger.error(f"Не удалось распарсить дату с русской локалью, пробуем без: {e}")
                # Попытка распарсить дату без локали, используя словарь месяцев
                months = {
                    'января': 1, 'февраля': 2, 'марта': 3, 'апреля': 4, 'мая': 5, 'июня': 6,
                    'июля': 7, 'августа': 8, 'сентября': 9, 'октября': 10, 'ноября': 11, 'декабря': 12
                }
                try:
                    date_parts = date_text.split()
                    day = int(date_parts[0])
                    month_name = date_parts[1]
                    month = months[month_name]  # Преобразуем название месяца в номер
                    time_str = date_parts[3]  # "в 15:53" -> "15:53"
                    hour, minute = map(int, time_str.split(':'))
                    return datetime(today.year, month, day, hour, minute)

                except Exception as e:
                    logger.error(f"Ошибка при парсинге даты (даже с fallback): {e}")
                    return None  # Или raise

    except Exception as e:
        logger.error(f"Общая ошибка при парсинге даты: {str(e)}\n{traceback.format_exc()}")
        return None


def parse_product_date(driver, url):
    """
    Парсит дату из элемента и преобразует в datetime
    Формат даты на Avito: '20 апреля в 13:08' или 'сегодня в 13:08' или 'вчера в 13:08'
    """
    if "Доступ ограничен" in driver.title:
        logger.warning("Доступ ограничен: проблема с IP - товар")
        ok = DRIVER_POOL.get_valid_driver(driver, url)
        if not ok:
            raise Exception("Нет доступа")
    try:
        WebDriverWait(driver, 5).until(
            EC.presence_of_element_located((By.XPATH, '//div[contains(text(), "ERR_TUNNEL_CONNECTION_FAILED")]'))
        )
        logger.debug("Обнаружена ошибка подключения! Пробуем сменить IP...")
        ok = DRIVER_POOL.get_valid_driver(driver, url)
        if not ok:
            raise TimeoutError("Нет доступа")
    except TimeoutError:
        raise
    except Exception:
        pass
    try:
        # Получаем элемент с датой
        date_element = WebDriverWait(driver, 38).until(
            EC.presence_of_element_located((By.XPATH, '//span[@data-marker="item-view/item-date"]'))
        )
        try:
            date_text = date_element.text.strip('· \n\t')
        except:
            logger.error("DateElement with ERROR:", date_element)
            raise

        # Обработка разных форматов даты
        today = datetime.now()

        if 'сегодня' in date_text:
            time_part = re.search(r'в (\d{1,2}:\d{2})', date_text).group(1)
            return datetime.strptime(f"{today.day} {today.month} {today.year} {time_part}",
                                     "%d %m %Y %H:%M")

        elif 'вчера' in date_text:
            time_part = re.search(r'в (\d{1,2}:\d{2})', date_text).group(1)
            yesterday = today - timedelta(days=1)
            return datetime.strptime(f"{yesterday.day} {yesterday.month} {yesterday.year} {time_part}",
                                     "%d %m %Y %H:%M")

        else:

            try:
                date_obj = datetime.strptime(date_text, "%d %B в %H:%M")
                # Устанавливаем текущий год (Avito не показывает год)
                return date_obj.replace(year=today.year)
            except ValueError as e:
                logger.error(f"Не удалось распарсить дату с русской локалью, пробуем без: {e}")
                # Попытка распарсить дату без локали, используя словарь месяцев
                months = {
                    'января': 1, 'февраля': 2, 'марта': 3, 'апреля': 4, 'мая': 5, 'июня': 6,
                    'июля': 7, 'августа': 8, 'сентября': 9, 'октября': 10, 'ноября': 11, 'декабря': 12
                }
                try:
                    date_parts = date_text.split()
                    day = int(date_parts[0])
                    month_name = date_parts[1]
                    month = months[month_name]  # Преобразуем название месяца в номер
                    time_str = date_parts[3]  # "в 15:53" -> "15:53"
                    hour, minute = map(int, time_str.split(':'))
                    return datetime(today.year, month, day, hour, minute)

                except Exception as e:
                    logger.error(f"Ошибка при парсинге даты (даже с fallback): {e}")
                    return None  # Или raise

    except Exception as e:
        logger.error(f"Общая ошибка при парсинге даты: {str(e)}\n{traceback.format_exc()}")
        return None


def parse_product(driver, url):
    if "Доступ ограничен" in driver.title:
        logger.warning("Доступ ограничен: проблема с IP - товар")
        ok = DRIVER_POOL.get_valid_driver(driver, url)
        if not ok:
            raise Exception("Нет доступа")
    try:
        WebDriverWait(driver, 5).until(
            EC.presence_of_element_located((By.XPATH, '//div[contains(text(), "ERR_TUNNEL_CONNECTION_FAILED")]'))
        )
        logger.debug("Обнаружена ошибка подключения! Пробуем сменить IP...")
        ok = DRIVER_POOL.get_valid_driver(driver, url)
        if not ok:
            raise TimeoutError("Нет доступа")
    except TimeoutError:
        raise
    except Exception:
        pass
    try:
        human_interaction(driver)
        address = None
        author = None
        author_rate = None
        views = None
        phone = None
        # Получаем элемент с датой
        try:
            address_element = WebDriverWait(driver, 15).until(
                EC.presence_of_element_located((By.XPATH, '//span[@class="style-item-address__string-wt61A"]'))
            )
            address = address_element.text
        except:
            pass

        try:
            # Ожидаем загрузки страницы и находим мета-тег description
            description = WebDriverWait(driver, 10).until(
                lambda d: d.find_element(By.XPATH, '//meta[@name="description"]').get_attribute('content')
            )
            # Очищаем текст от HTML-сущностей типа &nbsp;
            from html import unescape
            description = unescape(description)
        except Exception as e:
            description = None

        try:
            author_element = WebDriverWait(driver, 5).until(
                EC.presence_of_element_located((By.XPATH, '//div[@data-marker="seller-info/name"]'))
            )
            author = author_element.text
            elements_with_text = author_element.find_elements(By.XPATH, ".//*[text()[normalize-space()]]")
            if elements_with_text:
                author = elements_with_text[0].text.strip()
            else:
                author = author_element.get_attribute("textContent").strip()
        except:
            pass

        try:
            author_rate_element = WebDriverWait(driver, 5).until(
                EC.presence_of_element_located((By.XPATH, '//div[starts-with(@class, "style-seller-info-rating")]'))
            )
            author_rate_element = author_rate_element.find_element(By.XPATH, './/span[1]')
            author_rate = author_rate_element.text
        except:
            pass

        try:
            views_element = WebDriverWait(driver, 5).until(
                EC.presence_of_element_located((By.XPATH, '//span[@data-marker="item-view/total-views"]'))
            )
            views = views_element.text
        except:
            pass

        try:
            views_element = WebDriverWait(driver, 5).until(
                EC.presence_of_element_located((By.XPATH, '//span[@data-marker="item-view/total-views"]'))
            )
            views = views_element.text
        except:
            pass

        return {
            "address": address,
            "author": author,
            "author_rate": author_rate,
            "description": description,
            "views": views,
            "phone": phone
        }
    except Exception as e:
        logger.error(f"Общая ошибка при парсинге полей объявления: {e}")
        return None


def parse_page(driver, tmp, url, period=600):
    """
    Парсинг страницы предложений Avito.
    Сначала пытаемся получить данные из ld+json. Если не нашли за 15 сек, делаем fallback: парсим HTML-блоки.
    Возвращает список offers и флаг stop по дате.
    """
    if "Доступ ограничен" in driver.title:
        logger.warning("Доступ ограничен: проблема с IP - страница")
        ok = DRIVER_POOL.get_valid_driver(driver, url)
        if not ok:
            raise Exception("Нет доступа")
    try:
        WebDriverWait(driver, 5).until(
            EC.presence_of_element_located((By.XPATH, '//div[contains(text(), "ERR_TUNNEL_CONNECTION_FAILED")]'))
        )
        logger.debug("Обнаружена ошибка подключения! Пробуем сменить IP...")
        ok = DRIVER_POOL.get_valid_driver(driver, url)
        if not ok:
            raise TimeoutError("Нет доступа")
    except TimeoutError:
        raise
    except Exception:
        pass
    offers = []
    # Парсим даты вида "20 апреля в 13:08"
    # Попытка установки локали
    try:
        locale.setlocale(locale.LC_TIME, 'ru_RU.UTF-8')
    except locale.Error:
        try:
            locale.setlocale(locale.LC_TIME, 'Russian_Russia.1251')  # Для Windows
        except locale.Error:
            logger.error("Не удалось установить русскую локаль. Попробуйте установить вручную.")
    time.sleep(5)
    try:
        driver.execute_script("window.scrollTo(0, document.body.scrollHeight);")
        human_interaction(driver)
    except Exception:
        pass
    try:
        time.sleep(0.1)
        # Ждем скриптов ld+json
        WebDriverWait(driver, 45).until(
            EC.presence_of_element_located((By.XPATH, '//script[@type="application/ld+json"]'))
        )

        # Если нашли - парсим JSON
        scripts = driver.find_elements(By.XPATH, '//script[@type="application/ld+json"]')
        for script in scripts:
            try:
                data = json.loads(script.get_attribute('innerHTML'))
                if '@graph' in data:
                    for item in data['@graph']:
                        if isinstance(item, dict) and item.get('@type') == 'Product':
                            agg = item.get('offers', {})
                            if isinstance(agg, dict) and agg.get('@type') == 'AggregateOffer':
                                offers.extend(agg.get('offers', []))
            except json.JSONDecodeError:
                continue
        if not offers:
            raise TimeoutException("No json offers")
        source = 'json'
        logger.info(f"Current source: {source}")
    except Exception as ex:
        # Fallback: парсим HTML-блоки
        source = 'html'
        logger.info(f"Current source: {source}, page title {driver.title}, according {traceback.format_exc()}")
        try:
            try:
                WebDriverWait(driver, 15).until(
                    EC.presence_of_element_located((By.XPATH, '//div[@data-marker="item"]'))
                )
            except:
                pass
            cards = driver.find_elements(By.CSS_SELECTOR, 'div[class^="iva-item-content"]')
            logger.info(f"HTML - total cards {len(cards)}")
            for card in cards:
                offer = {'@type': 'Offer'}
                # price
                try:
                    offer['price'] = card.find_element(By.XPATH, ".//meta[@itemprop='price']").get_attribute(
                        'content')
                except:
                    offer['price'] = None
                # currency
                try:
                    offer['priceCurrency'] = card.find_element(
                        By.XPATH,
                        ".//meta[@itemprop='priceCurrency']"
                    ).get_attribute('content')
                except:
                    offer['priceCurrency'] = None
                # probably date
                try:
                    probably_date_el = card.find_element(By.XPATH, '//div[@data-marker="item-date/wrapper"]')
                    elements_with_text = probably_date_el.find_elements(By.XPATH, ".//*[text()[normalize-space()]]")
                    if elements_with_text:
                        offer['probably_date'] = parse_raw_date(elements_with_text[0].text.strip())
                    else:
                        offer['probably_date'] = parse_raw_date(probably_date_el.get_attribute("textContent").strip())
                except:
                    offer['probably_date'] = None
                # url
                try:
                    url = card.find_element(By.CSS_SELECTOR, 'a[itemprop="url"]').get_attribute('href')
                    index = url.find('context=')
                    # Если подстрока найдена, удаляем её и всё, что после
                    if index != -1:
                        url = url[:index]
                        if url[-1] == '?':
                            url = url[:-1]
                    offer['url'] = url
                except:
                    offer['url'] = None
                # availability
                try:
                    offer['availability'] = card.find_element(
                        By.XPATH,
                        ".//meta[@itemprop='availability']"
                    ).get_attribute('content')
                except:
                    offer['availability'] = None
                # validFrom
                try:
                    vf = card.find_element(By.XPATH, ".//time[@itemprop='validFrom']").get_attribute('datetime')
                    offer['validFrom'] = vf.split('T')[0]
                except:
                    offer['validFrom'] = None
                # name
                try:
                    offer['name'] = card.find_element(By.XPATH, ".//p[@itemprop='name']/a").text.strip()
                except:
                    try:
                        offer['name'] = card.find_element(By.XPATH, ".//h2[@itemprop='name']/a").text.strip()
                    except:
                        offer['name'] = None
                # image: берём первый img
                try:
                    img_el = card.find_element(By.TAG_NAME, 'img')
                    offer['image'] = img_el.get_attribute('src') or img_el.get_attribute('href')
                except Exception as e1:
                    try:
                        img_el = card.find_element(By.TAG_NAME, 'img')
                        offer['image'] = img_el.get_attribute('href')
                    except Exception as e2:
                        logger.error(f"Img: {card}\n{(str(e1), str(e2))}\n{traceback.format_exc()}")
                        offer['image'] = None

                # Добавляем, только если есть URL и цена
                if offer.get('url') and offer.get('price'):
                    logger.info(offer)
                    offers.append(offer)
        except Exception as e:
            logger.error(f"ERROR: parse offers page: {e}")
    # Далее общий обход списка offers и дообогащение
    stop_ind = 0
    for o in offers:
        if 'url' not in o or o['url'] in tmp:
            continue
        time.sleep(1.5)
        try:
            driver.set_page_load_timeout(45)  # Даём странице 30 секунд на загрузку
            try:
                driver.get(o['url'])
            except TimeoutException:
                # Если страница не загрузилась за 40 сек — останавливаем загрузку JS-ом
                driver.execute_script("window.stop();")
                logger.debug("Принудительно остановили загрузку, но данные уже есть")
            human_interaction(driver)
            try:
                driver.execute_script("window.scrollTo(0, document.body.scrollHeight);")
                human_interaction(driver)
            except Exception:
                pass
            date = parse_product_date(driver, o['url']) or o.get('probably_date')
            if date:
                o['publish_date'] = datetime.strftime(date, "%d.%m.%Y | %H:%M:%S")
                if date < datetime.now() - timedelta(seconds=period):
                    print(date, datetime.now(), period, "last:", datetime.now() - timedelta(seconds=period), stop_ind)
                    return
            elif o['validFrom'] and datetime.strptime(o['validFrom'], '%Y-%m-%d') != datetime.now().date():
                print(o['validFrom'], "|", datetime.now(), period, stop_ind)
                return
            items = parse_product(driver, o['url'])
            if items:
                for k, v in items.items():
                    o[k] = v
            stop_ind += 1
            # if stop_ind == 5:
            #     break
            tmp.add(o['url'])
            logger.info(f"{stop_ind}, '-', {o}")
        except Exception as e:
            logger.error(f"ERROR: Parse date, items: {e}\n{traceback.format_exc()}")
        yield o
        time.sleep(random.uniform(0.05, 0.3))


def main(
        id_search=1,
        base_url="https://www.avito.ru/all/lichnye_veschi?f=ASgBAgECAUTyig6kgpQBAUXGmgwYeyJmcm9tIjoyMDAwLCJ0byI6MTAwMDB9&q=%D0%BA%D1%80%D0%BE%D1%81%D1%81%D0%BE%D0%B2%D0%BA%D0%B8+adidas",
        period=600
):
    tmp_file = f'tmp/{id_search}/data.json'
    if os.path.exists(tmp_file):
        with open(tmp_file, 'r', encoding='utf-8') as file:
            try:
                # Загружаем данные из JSON и преобразуем в set
                data = json.load(file)
                tmp = set(data)
            except json.JSONDecodeError:
                tmp = set()
    else:
        os.makedirs(os.path.dirname(tmp_file), exist_ok=True)
        tmp = set()
    driver = DRIVER_POOL.acquire()
    if not driver:
        return
    res = []
    start_len = 0
    try:
        for i in range(1, 21):
            if i == 2 and (not res or len(res) - start_len < 50 or res[-1]['validFrom'] is None and res[-1][
                'publish_date'] is None):
                break
            driver.get(
                f"{base_url}&p={i}&s=104"
            )

            # Ожидание и взаимодействие
            time.sleep(random.uniform(2.15, 7.6))
            human_interaction(driver)

            start_len = len(res)
            # Основной парсинг
            for offer in parse_page(driver, tmp, f"{base_url}&p={i}&s=104", period):
                res.append(offer)
                yield offer

            # Вывод результатов
            logger.info(f"Найдено предложений: {len(res) - start_len} - {base_url}&p={i}&s=104")

    except Exception as e:
        logger.error(f"Ошибка: {str(e)}\n{traceback.format_exc()}")
    finally:
        DRIVER_POOL.release(driver)
    logger.info(f"Найдено предложений ALL: {len(res)}")
    with open(tmp_file, 'w', encoding="utf-8") as file:
        json.dump(list(tmp), file)
    return


if __name__ == "__main__":
    main()
