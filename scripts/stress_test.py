import asyncio
import random
import time
from threading import Thread

from src.parsing_avito import parse_avito

# Список различных URL для парсинга
AVITO_URLS = [
    "https://www.avito.ru/all/lichnye_veschi?f=ASgBAgECAUTyig6kgpQBAUXGmgwYeyJmcm9tIjoyMDAwLCJ0byI6MTAwMDB9&q=кроссовки+adidas",
    "https://www.avito.ru/all/lichnye_veschi?f=ASgBAgECAUTyig6kgpQBAUXGmgwYeyJmcm9tIjoyMDAwLCJ0byI6MTAwMDB9&q=кроссовки+nike",
    "https://www.avito.ru/all/lichnye_veschi?f=ASgBAgECAUTyig6kgpQBAUXGmgwYeyJmcm9tIjoyMDAwLCJ0byI6MTAwMDB9&q=кроссовки+puma",
    "https://www.avito.ru/moskva?cd=1&f=ASgCAgECAUXGmgwVeyJmcm9tIjowLCJ0byI6OTAwMDB9&q=%D0%BD%D0%BE%D1%83%D1%82%D0%B1%D1%83%D0%BA+huawei",
    "https://www.avito.ru/moskva/telefony/mobilnye_telefony/apple/iphone_15_pro-ASgBAgICA0SywA2Sn~0RtMANzqs5sMENiPw3?cd=1&f=ASgBAQICA0SywA2Sn~0RtMANzqs5sMENiPw3AUDm4A0k9sFc~MFc",
    "https://www.avito.ru/all/avtomobili/bmw/x5-ASgBAgICAkTgtg3klyjitg22tCg?cd=1",
    "https://m.avito.ru/moskva/avtomobili/mercedes-benz/cls-klass-ASgBAgICAkTgtg3omCjitg3soSg?context=H4sIAAAAAAAA_wFfAKD_YToyOntzOjg6ImZyb21QYWdlIjtzOjc6InN1Z2dlc3QiO3M6NToieF9zZ3QiO3M6NDA6IjAwZWY4ODdmZWRiZDEzZmNhN2EwYWM2MTdkZmNhZTEzMTA4ZTMxZjkiO30fGbEEXwAAAA&radius=0&presentationType=serp",
    "https://www.avito.ru/moskva/vakansii/tag/marketolog?cd=1&f=ASgCAgECAUXGmgwWeyJmcm9tIjoxMjAwMDAsInRvIjowfQ&priceMax=999999&priceMin=20000",
    "https://www.avito.ru/moskva/tovary_dlya_detey_i_igrushki/detskie_kolyaski/progulochnye_kolyaski-ASgBAgICAkT~AZgJwuANsodc?cd=1&f=ASgBAQECAkT~AZgJwuANsodcAUDE4A1kzodc3odc3IdcxIdc0IdcxodcAUXGmgwVeyJmcm9tIjowLCJ0byI6MjAwMDB9&q=%D0%BA%D0%BE%D0%BB%D1%8F%D1%81%D0%BA%D0%B0+3+%D0%B2+1",
    "https://www.avito.ru/moskva/telefony/mobilnye_telefony/samsung/galaxy_s24_ultra-ASgBAgICA0SywA2wrPYRtMANnK85sMENiPw3?cd=1",
    "https://www.avito.ru/moskva/bytovaya_tehnika?cd=1&f=ASgBAgECAkRglk_MB6JPAUXGmgwUeyJmcm9tIjoxMDAwLCJ0byI6MH0&localPriority=0&q=%D1%87%D0%B0%D0%B9%D0%BD%D0%B8%D0%BA+%D1%8D%D0%BB%D0%B5%D0%BA%D1%82%D1%80%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B8%D0%B9",
    "https://www.avito.ru/moskva/chasy_i_ukrasheniya?cd=1&f=ASgBAgECAkTQAYYGhNgR_paHAwFFxpoMGXsiZnJvbSI6MTAwMDAsInRvIjozMDAwMH0&localPriority=0&q=apple+watch",
    "https://www.avito.ru/moskva/chasy_i_ukrasheniya?cd=1&f=ASgBAgECAkTQAYYGhNgR_paHAwFFxpoMGHsiZnJvbSI6NTAwMCwidG8iOjIwMDAwfQ&q=samsung+watch"
]


def run_parser(url, parser_id):
    """Запускает парсер с заданным URL и ID"""
    try:
        print(f"Запуск парсера {parser_id} с URL: {url}")
        parse_avito(id_search=parser_id, base_url=url, period_seconds=20 * 60, uid=401082878)
    except Exception as e:
        print(f"Ошибка в парсере {parser_id}: {str(e)}")


def main():
    parser_count = 20
    while True:
        threads = []

        # Запускаем 20 парсеров с разными URL
        for i in range(parser_count):
            url = AVITO_URLS[i % len(AVITO_URLS)]  # Циклически выбираем URL из списка
            t = Thread(target=run_parser, args=(url, i))
            threads.append(t)
            t.start()
            time.sleep(random.uniform(1, 10))  # Небольшая задержка между запусками

        # Ждем завершения всех потоков
        for t in threads:
            t.join()

        # Случайная задержка между 2 и 4 минутами
        delay = random.uniform(2 * 60, 4 * 60)
        print(f"Все парсеры завершили работу. Следующий запуск через {delay / 60:.1f} минут.")
        time.sleep(delay)


if __name__ == '__main__':
    main()