import logging
import aiohttp
import asyncio
import time
from datetime import datetime
import psycopg2
from psycopg2.extras import execute_values
import sys
from rich import print
import time
from bs4 import BeautifulSoup
from dataclasses import dataclass, asdict, astuple
import pandas as pd
from typing import NamedTuple
from data import test_data
import yadisk
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.base import MIMEBase
from email import encoders
import requests
from data import test_data
from seleniumbase import SB
import random
import undetected_chromedriver as UC
import os
from random import randint
import yadisk
from config import ya_disk_save_folder, ya_disk_token



async_semaphore = asyncio.Semaphore(2)
main_semaphore = asyncio.Semaphore(4)

headers = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36',
}

@dataclass
class product:
    product_code: str
    product_name: str
    product_price: str
    product_stock: str
    product_url: str


# COOKIES = {
#     '__ddg1_': 'gC4MbqwkTLg0BHLQZsHr',
#     '__ddgid_': 'Lr5me5NzcaPEekSG',
#     '_ym_uid': '1718186968246121286',
#     '_ym_d': '1734259821',
#     '__ddg2_': 's1RjAZtn96BTEvUw',
#     '__ddg9_': '109.237.15.252',
#     '__ddgmark_': '3wYOQPRtBOif3F4V',
#     '__ddg5_': 'YpCO0v3SCQkCKRLC',
#     'sid_customer_fe3af': 'f3srcv8equ6fpvjralrn2qbf1c',
#     '_ym_visorc': 'w',
#     '_ym_isad': '1',
#     '__ddg8_': 'JZP4qKVXlZOJ4pm4',
#     '__ddg10_': '1740114689',
# }



COOKIES = {}

NECESSARY_CATEGORY_URLS = [
        "https://micro-line.ru/komputery-elektronika/",
        "https://micro-line.ru/ofisnaya-tehnika/", 
        "https://micro-line.ru/tv-foto-audio-video/",
        #"https://micro-line.ru/bytovaya-tehnika/",
        ]

NECESSARY_CATEGORY_FROM_BYTOVAYA_TEHNIKA = ['https://micro-line.ru/pylesosy/']


HOST = "localhost"
USERNAME = "postgres"
PASSWORD = "141312"
DB_NAME = "postgres"
PORT = 5432


TABLENAME = 'microline' #название таблицы в базе данных

TIMEOUT = 30 #время ожидания 

PRODUCT_QTY = 0 #общее количество собранного товара

def get_year_mon():
    return datetime.now().strftime("%d.%m")
        
date = get_year_mon() 
FILENAME = f"{date}-micro_line.csv"

#настройка логгирования
file_handler = logging.FileHandler(filename='log.log', encoding='utf-8')
stdout_handler = logging.StreamHandler(stream=sys.stdout)
handlers = [file_handler, stdout_handler]

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] {%(filename)s:%(lineno)d} %(levelname)s - %(message)s', handlers=handlers,
    
    )

logger = logging.getLogger('micro-line')

def get_current_time():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


async def main(urls):
    async with aiohttp.ClientSession() as session:
        tasks = [asyncio.create_task(GetRespone(session, url)) for url in urls]
        await asyncio.gather(*tasks)

async def GetRespone(session:aiohttp.ClientSession, url:str) -> aiohttp.ClientResponse:
    logger.info(f"Выполняю парсинг страницы {url}")
    tryouts = 0
    max_tryouts = 10
    while True:
        async with main_semaphore:
            try:
               
                async with session.get(url, headers=headers, cookies=COOKIES, timeout=TIMEOUT) as response:
                    if response.status == 200:
                       await parse_page(response, url)
                       break
                    else:
                       tryouts += 1
                       logger.info(f'Повторное подключение номер [{tryouts}] из [{max_tryouts}] для страницы [{url}]')
                       await asyncio.sleep(2)
                       if tryouts >= max_tryouts:
                           logger.info(f"Количество переподключений превышено [{max_tryouts}] - пропускаем ссылку")
                           break 
            except asyncio.TimeoutError:
                logger.info(f'Ошибка времени ожидания для ссылки [{url}]')
                tryouts += 1
                logger.info(f'Повторное подключение номер [{tryouts}] из [{max_tryouts}] для страницы [{url}] через [{tryouts}] сек.')
                await asyncio.sleep(2)
                if tryouts >= max_tryouts:
                    logger.info(f"Количество переподключений превышено [{max_tryouts}] для страницы [{url}]- ожидаем переподключение:")
                    break
            except (aiohttp.ClientConnectionError, aiohttp.ClientConnectorDNSError):
                logger.info(f"Разрыв соединения, переподключение")
                tryouts += 1
                logger.info(f'Повторное подключение номер [{tryouts}] из [{max_tryouts}] для страницы [{url}] через 2 секунды')
                await asyncio.sleep(2)
                if tryouts >= max_tryouts:
                    logger.info(f"Количество переподключений превышено [{max_tryouts}] для страницы [{url}]- ожидаем переподключение:")
                    flag = input("Нажмите Y если соедиенение восстановлено:")
                    if flag.lower() == 'y':
                        continue
                    else:
                        break

async def parse_page(response:aiohttp.ClientResponse, url:str):
    html = await response.text()
    soup = BeautifulSoup(html, "lxml")
    try:
        products = soup.find('div', {'class':'ty-mainbox-body'}).find_all('div', {'class':'ty-column4'})
    except:
        logger.info(f"Ошибка чтения старницы [{url}]")
        return
    res = []
    for prod in products:
        product_code = ''
        product_name = ''
        product_price = ''
        product_stock = 'в наличии' if '?features_hash=403-Y' in url else 'под заказ'
        product_url = ''
        product_title_block = prod.find('a', {'class':'product-title'})
        if product_title_block != None:
            product_name = product_title_block['title']
            product_url = product_title_block['href']
        product_sku_block = prod.find('div', {'class':'sm-grid-list__sku'})
        if product_sku_block != None:
            product_code_block = product_sku_block.find('span')
            if product_code_block != None:
                product_code = product_code_block.text
        product_price_block = prod.find('span', {'class':'ty-price'})
        if product_price_block != None:
            for letter in product_price_block.text:
                if letter.isdigit():
                    product_price += letter
        curent_product = product(
            product_code=product_code,
            product_name=product_name,
            product_price=product_price,
            product_stock=product_stock,
            product_url=product_url
        )
        res.append(astuple(curent_product))
    if len(res) == 0:
        logger.info(f"Со страницы {url} не собраны данные")
    await write_to_db(tablename=TABLENAME, input_data=res)


def get_subcategory_urls(urls:list): #получение url подкатегорий
    result = []
    for url in urls:
        logger.info(f'Собираю ссылки из категории {url}')
        attempt = 0
        while True:
            try:
                response = requests.get(url, headers=headers, cookies=COOKIES, timeout=TIMEOUT)
            except Exception as ex:
                logger(f"Ошибка [{ex}] времени ожидания, переподключение номер")
                continue
            print(response.status_code)
            if response.status_code == 200:
                break 
            else:
                time.sleep(2)
                attempt += 1
                logger.info(f"Попытка подключения номар [{attempt}]")
        html = response.text
        soup = BeautifulSoup(html, 'lxml')
        sub_cards = soup.find('div', class_='subcategories').find_all('li', class_='subcategories__section')
        for card in sub_cards:
            items = card.find('ul', class_='subcategories__sub').find_all('li', class_='subcategories__item')
            for item in items:
                href = item.find('a').get('href')
                result.append(href)
        logger.info(f"Из категории [{url}] собрано [{len(result)}] ссылок")
    logger.info(f'Всего собрано [{len(result)}] ссылок подкатегорий' )
    return result

async def generate_urls(urls):
    async with aiohttp.ClientSession(headers=headers, cookies=COOKIES) as session:
        tasks = [asyncio.create_task(generate_urls_with_pagination_and_stock(session, url)) for url in urls]
        await asyncio.gather(*tasks)

async def generate_urls_with_pagination_and_stock(session:aiohttp.ClientSession, url:str):
    in_stock = '?features_hash=403-Y'
    pars_url = url + in_stock
    #logger.info(f"Определение пагинации для страницы [в наличии] {pars_url}")
    async with async_semaphore:
        tryout = 0
        max_tryouts = 4
        while True:
            try:
                
                async with session.get(pars_url, headers=headers, cookies=COOKIES, timeout=TIMEOUT) as response:
                    html = await response.text()
                    soup = BeautifulSoup(html, 'lxml')
                    pagin = soup.find('div', {'class' : 'ty-pagination__bottom'})
                    if pagin == None:
                        logger.info(f'Пагинации на странице [в наличии] [{pars_url}] нет - одна страница')
                        RESULT.append(pars_url)
                        break
                    else:
                        last_page = int(pagin.find_all('a', {'data-ca-target-id':'pagination_contents,sm_category_multi_description'})[-1]['data-ca-page'])
                        logger.info(f"Количество страниц для парсинга со страницы [в наличии] [{pars_url}] [{last_page}]")
                        for page in range(1, last_page+1):
                            res_url = url + f'page-{page}/' + in_stock
                            RESULT.append(res_url)
                        break
            except asyncio.TimeoutError:
                tryout +=1
                logger.info(f'Ошибка времени ожидания для ссылки [{pars_url}] - делаю попытку переподключения №[{tryout}] ожидаем [{tryout}] секунд')
                await asyncio.sleep(tryout)
                if tryout >= max_tryouts:
                    logger.info(f"Превышено количество попыток [{tryout}] - пропускаю ссылку [{pars_url}]")
                    break

    in_stock = '?features_hash=404-Y'
    pars_url = url + in_stock
    #logger.info(f"Определение пагинации для страницы [под заказ] {pars_url}")
    async with async_semaphore:
        try:
            async with session.get(pars_url, headers=headers, cookies=COOKIES, timeout=TIMEOUT) as response:
                html = await response.text()
                soup = BeautifulSoup(html, 'lxml')
                pagin = soup.find('div', {'class' : 'ty-pagination__bottom'})
                if pagin == None:
                    logger.info(f'Пагинации на странице [под заказ] [{pars_url}] нет - одна страница')
                    RESULT.append(pars_url)
                else:
                    last_page = int(pagin.find_all('a', {'data-ca-target-id':'pagination_contents,sm_category_multi_description'})[-1]['data-ca-page'])
                    logger.info(f"Количество страниц для парсинга со страницы [под заказ] [{pars_url}] {last_page}")
                    for page in range(1, last_page+1):
                        res_url = url + f'page-{page}/' + in_stock
                        RESULT.append(res_url)
        except asyncio.TimeoutError:
            logger.info(f'Ошибка времени ожидания для ссылки [{pars_url}]')

"в наличии"
"https://micro-line.ru/smartfony-mobilnye-telefony/page-2/?features_hash=403-Y"


"под заказ"
"https://micro-line.ru/smartfony-mobilnye-telefony/page-2/?features_hash=404-Y"

def clear_db_table(tablename:str):
    connection = psycopg2.connect(
                host=HOST,
                user=USERNAME,
                password=PASSWORD,
                database=DB_NAME,
        )
    connection.autocommit = True
    with connection.cursor() as cursor:
        logger.info(f"Очистка таблицы {tablename} базы данных")
        try:
            cursor.execute(f"DELETE FROM {tablename}")
        except Exception as ex:
            logger.info(f"Ошибка работы с базой данных: {ex}" )
        else:
            logger.info(f"Таблица {tablename} базы данных очищена")

def export_from_db_to_csv(tablename:str):
    connection = psycopg2.connect(
                host=HOST,
                user=USERNAME,
                password=PASSWORD,
                database=DB_NAME,
        )
    connection.autocommit = True
    with connection.cursor() as cursor:
        cursor.execute(f"SELECT product_code, product_name, product_price, product_stock, product_url FROM {tablename}")
        data = cursor.fetchall()
        df = pd.DataFrame(data, columns=['Product_code', 'Product_name', 'Product_price', 'Product_stock', 'Product_url'])
        df.to_csv(FILENAME, sep=";", encoding='cp1251', index=False, index_label=None, header=True, errors='replace')
        logger.info(f"Выгрузка из таблицы [{tablename}] завершена")

async def write_to_db(tablename:str, input_data:list):
    try:
        connection = psycopg2.connect(
                host=HOST,
                user=USERNAME,
                password=PASSWORD,
                database=DB_NAME,
        )
        connection.autocommit = True

        with connection.cursor() as cursor:
            cursor.execute(
                f"""CREATE TABLE IF NOT EXISTS {tablename}(
                id SERIAL PRIMARY KEY NOT NULL,
                product_code VARCHAR,
                product_name VARCHAR,
                product_price VARCHAR,
                product_stock VARCHAR, 
                product_url VARCHAR
                );"""
            )
        
        with connection.cursor() as cursor:
            logger.info(f"Запись в базу данных в количестве: {len(input_data)}")
            global PRODUCT_QTY
            PRODUCT_QTY += len(input_data)
            execute_values(cursor, f"INSERT INTO {tablename} (product_code, product_name, product_price, product_stock, product_url) VALUES %s", input_data)

    except Exception as ex:
        logger.info(f"Ошибка работы с базой данных: {ex}" )

def clear_log_file():
    logger.info("Файл log.log очищен")
    with open('log.log', 'w'):
        pass

def SendDataToMail(filename:str):

    sender_mail_address = "parsinghub@yandex.ru"
    sender_mail_password =  "doasmbloypbobogo"
    recipient_mail_address = ["k.ufimcev@yandex.ru", "parser@komtek.net.ru"]

    message = MIMEMultipart()
    message["From"] = sender_mail_address
    message["To"] = ', '.join(recipient_mail_address)
    message["Subject"] = filename
    
    csv_file = open(filename, "rb")
    
    csv_file_attachment = MIMEBase('application', 'octet-stream')
    csv_file_attachment.set_payload(csv_file.read())
    encoders.encode_base64(csv_file_attachment)
    csv_file_attachment.add_header('Content-Disposition', f'attachment; filename={filename}')
    message.attach(csv_file_attachment)
        
    try:
        smtp_server = smtplib.SMTP_SSL('smtp.yandex.com')
        smtp_server.ehlo(sender_mail_address)
        smtp_server.login(sender_mail_address, sender_mail_password)
        smtp_server.auth_plain()
        smtp_server.sendmail(sender_mail_address, recipient_mail_address, message.as_string())
        logger.info(f"Файл [{filename}] отправлен на почту [{recipient_mail_address}] с почты [{sender_mail_address}] ")
    except:
        logger.info("Имя почты отправителя или пароль неверные")
    else:
        smtp_server.quit()
        csv_file.close()

def SaveDataToYandexDisk(filename:str):
    disk = yadisk.YaDisk(token=ya_disk_token)
    disk.upload(filename, f"{ya_disk_save_folder}/{filename}")
    logger.info(f"Файл [{filename}] отправлен на яндекс диск")

# def get_cookies() -> dict:
#     logger.info(f"Начато получение кукис")
#     urls = ["https://micro-line.ru/monitor-philips-243v7qdsb-00-01.html",
#             "https://micro-line.ru/noutbuk-acer-extensa-15-ex215-54-510n-nx.egjer.006-core-i5-1135g7-8gb-ssd512gb-15.6-fhd-dos-esh-black.html",
#             "https://micro-line.ru/noutbuk-apple-macbook-pro-16-2021-mk183ru-a-space-grey-16.2-liquid-retina-xdr-3456x2234-m1-pro-chip-with-10-core-cpu-and-16-core-gpu-16gb-512gb.html"]
    

#     result_cookies = {}
#     with SB(headless=False, block_images=True, uc=True) as driver:

#         driver.get(urls[random.randint(1, len(urls)-1)])
#         time.sleep(7)
     
#         cookies = driver.get_cookies()
#         print(cookies)
#         for cookie in cookies:
#             result_cookies[cookie['name']] = cookie['value']
#         return result_cookies


def get_cookies() -> dict:
    logger.info(f"Начато получение кукис")
    urls = ["https://micro-line.ru/monitor-philips-243v7qdsb-00-01.html",
            "https://micro-line.ru/noutbuk-acer-extensa-15-ex215-54-510n-nx.egjer.006-core-i5-1135g7-8gb-ssd512gb-15.6-fhd-dos-esh-black.html",
            "https://micro-line.ru/noutbuk-apple-macbook-pro-16-2021-mk183ru-a-space-grey-16.2-liquid-retina-xdr-3456x2234-m1-pro-chip-with-10-core-cpu-and-16-core-gpu-16gb-512gb.html"]

    result_cookies = {}
    driver = UC.Chrome(headless=False, no_sandbox=True, use_subprocess=True)

    driver.get(urls[random.randint(1, len(urls)-1)])
    time.sleep(7)
    
    cookies = driver.get_cookies()
    print(cookies)
    for cookie in cookies:
        result_cookies[cookie['name']] = cookie['value']
    
    driver.close()
    driver.quit()
    return result_cookies

if __name__ == "__main__":
    start_time = time.perf_counter()

    
    #очистка лог файла
    clear_log_file()
    
    
    #сбор ссылок со страниц
    logger.info(f"Начало парсинга на дату {get_current_time()}")
    
    COOKIES = get_cookies()
    logger.info(f"Кукис получены: {COOKIES}")
    
    subcategory_urls = get_subcategory_urls(NECESSARY_CATEGORY_URLS)
    subcategory_urls.extend(NECESSARY_CATEGORY_FROM_BYTOVAYA_TEHNIKA) #добавляем категорию пылесосы
    logger.info(f"Собраны категории для парсинга в количестве [{len(subcategory_urls)}]")
    

    #формирование ссылок для парсинга с пагинацией и стоком
    RESULT = []
    asyncio.run(generate_urls(subcategory_urls)) #здесь наоплняется список RESULT
    logger.info(f"Собрано количество ссылок для парсинга: [{len(RESULT)}]")
    
    clear_db_table(TABLENAME)
   
    #RESULT = test_data
    
    asyncio.run(main(RESULT)) #запуск основной корутины парсинга 

    export_from_db_to_csv(TABLENAME) #выгрузка из БД

    time.sleep(2) #ожидание сохранения файла
    
    #отправка файла на почту
    filesize = os.path.getsize(FILENAME)/1048576

    logger.info(f"Размер файла: {filesize} Мб")
    if filesize < 6:
        logger.info(f"Собрано мнеее 6 Мб - не отправляем файл")
    else:
        SendDataToMail(filename=FILENAME)
        #SaveDataToYandexDisk(filename=FILENAME)
    
    end_time = time.perf_counter()
    duration = round((float(end_time - start_time) / 60), 1)
    logger.info(f'Общее количество собранного товара: [{PRODUCT_QTY:,}]')
    logger.info(f'Время выполнения парсинга microline: {duration} минут!')
