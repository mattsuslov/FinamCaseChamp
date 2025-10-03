from pydantic import BaseModel
from typing import List, Optional, Dict, Any
from datetime import datetime
import json
import logging
from kafka import KafkaProducer
import requests
import feedparser
from bs4 import BeautifulSoup
import time
import re
from urllib.parse import urljoin

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Pydantic модели
class Provider(BaseModel):
    displayName: str
    url: str

class UrlInfo(BaseModel):
    url: str
    site: str
    region: str
    lang: str

class Metadata(BaseModel):
    editorsPick: bool

class PremiumFinance(BaseModel):
    isPremiumNews: bool
    isPremiumFreeNews: bool

class Finance(BaseModel):
    premiumFinance: PremiumFinance

class NewsContent(BaseModel):
    id: str
    contentType: str
    title: str
    description: Optional[str] = ""
    summary: str
    pubDate: str
    displayTime: str
    isHosted: bool
    bypassModal: bool
    previewUrl: Optional[str] = None
    thumbnail: Optional[str] = None
    provider: Provider
    canonicalUrl: UrlInfo
    clickThroughUrl: UrlInfo
    metadata: Metadata
    finance: Finance
    storyline: Optional[Any] = None

class NewsItem(BaseModel):
    id: str
    content: NewsContent

class YahooFinanceLatestNewsCollector:
    def __init__(self, kafka_bootstrap_servers: str = 'localhost:9092', 
                 kafka_topic: str = 'yahoo_latest_news'):
        self.kafka_topic = kafka_topic
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap_servers,
            value_serializer=lambda x: json.dumps(x, default=str, ensure_ascii=False).encode('utf-8'),
            key_serializer=lambda x: x.encode('utf-8') if x else None,
            acks='all',
            retries=3
        )
        self.logger = logging.getLogger(self.__class__.__name__)
        self.sent_urls = set()  # Для дедупликации
        
        # URLs для парсинга
        self.rss_feeds = [
            'https://feeds.finance.yahoo.com/rss/2.0/headline',
            'https://feeds.finance.yahoo.com/rss/2.0/category-stocks',
            'https://feeds.finance.yahoo.com/rss/2.0/category-earnings'
        ]
        self.web_urls = [
            'https://finance.yahoo.com/news/',
            'https://finance.yahoo.com/topic/stock-market-news'
        ]
        
        # HTTP сессия
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
        })

    def get_latest_news_from_rss(self) -> List[dict]:
        """Получает последние новости из RSS фидов Yahoo Finance"""
        all_news = []
        
        self.logger.info(f"🔍 Fetching news from {len(self.rss_feeds)} RSS feeds")
        
        for rss_url in self.rss_feeds:
            try:
                self.logger.info(f"📡 Parsing RSS feed: {rss_url}")
                
                # Парсим RSS
                feed = feedparser.parse(rss_url)
                
                if feed.bozo:
                    self.logger.warning(f"⚠️ RSS feed has issues: {rss_url}")
                
                feed_news_count = len(feed.entries)
                self.logger.info(f"📰 Found {feed_news_count} news items in RSS feed")
                
                for entry in feed.entries:
                    try:
                        # Извлекаем данные из RSS
                        news_item = self._extract_news_from_rss_entry(entry, rss_url)
                        if news_item:
                            all_news.append(news_item)
                            
                    except Exception as e:
                        self.logger.error(f"❌ Error processing RSS entry: {e}")
                        
            except Exception as e:
                self.logger.error(f"❌ Error fetching RSS feed {rss_url}: {e}")
        
        self.logger.info(f"✅ Total news items from RSS: {len(all_news)}")
        return all_news

    def get_latest_news_from_web(self, limit: int = 50) -> List[dict]:
        """Получает последние новости со веб-страниц Yahoo Finance"""
        all_news = []
        
        self.logger.info(f"🌐 Scraping news from {len(self.web_urls)} web pages")
        
        for web_url in self.web_urls:
            try:
                self.logger.info(f"🕷️ Scraping web page: {web_url}")
                
                response = self.session.get(web_url, timeout=30)
                response.raise_for_status()
                
                soup = BeautifulSoup(response.content, 'html.parser')
                
                # Ищем новостные ссылки
                news_links = self._extract_news_links_from_page(soup, web_url)
                page_news_count = len(news_links)
                
                self.logger.info(f"🔗 Found {page_news_count} news links on page")
                
                # Ограничиваем количество для каждой страницы
                for news_url in news_links[:limit//len(self.web_urls)]:
                    try:
                        news_item = self._scrape_individual_news_page(news_url)
                        if news_item:
                            all_news.append(news_item)
                            
                    except Exception as e:
                        self.logger.error(f"❌ Error scraping news page {news_url}: {e}")
                        
                time.sleep(1)  # Пауза между страницами
                
            except Exception as e:
                self.logger.error(f"❌ Error scraping web page {web_url}: {e}")
        
        self.logger.info(f"✅ Total news items from web scraping: {len(all_news)}")
        return all_news

    def _extract_news_from_rss_entry(self, entry, rss_source: str) -> Optional[dict]:
        """Извлекает новость из RSS entry"""
        try:
            # Генерируем ID
            news_id = entry.get('id', entry.get('link', f"rss_{int(time.time())}"))
            
            # Извлекаем время публикации
            pub_time = entry.get('published_parsed')
            if pub_time:
                pub_date = datetime(*pub_time[:6]).isoformat() + 'Z'
            else:
                pub_date = datetime.now().isoformat() + 'Z'
            
            # Формируем новость
            news_item = {
                'id': news_id,
                'title': entry.get('title', ''),
                'summary': entry.get('summary', ''),
                'link': entry.get('link', ''),
                'published': pub_date,
                'source': 'Yahoo Finance RSS',
                'rss_feed': rss_source,
                'collection_method': 'rss',
                'collection_timestamp': datetime.now().isoformat(),
                'tags': [tag.term for tag in entry.get('tags', [])],
                'author': entry.get('author', ''),
                'guid': entry.get('guid', '')
            }
            
            return news_item
            
        except Exception as e:
            self.logger.error(f"Error extracting RSS entry: {e}")
            return None

    def _extract_news_links_from_page(self, soup: BeautifulSoup, base_url: str) -> List[str]:
        """Извлекает ссылки на новости со страницы"""
        news_links = []
        
        # Различные селекторы для ссылок на новости
        selectors = [
            'a[href*="/news/"]',
            'a[data-test-locator="headline"]',
            'h3 a[href*="finance.yahoo.com/news"]',
            '.js-content-viewer a[href]',
            '[data-module="stream"] a[href]'
        ]
        
        for selector in selectors:
            links = soup.select(selector)
            for link in links:
                href = link.get('href')
                if href:
                    # Преобразуем относительные ссылки в абсолютные
                    full_url = urljoin(base_url, href)
                    
                    # Фильтруем только новостные ссылки
                    if '/news/' in full_url and 'finance.yahoo.com' in full_url:
                        if full_url not in news_links:
                            news_links.append(full_url)
        
        return list(set(news_links))  # Удаляем дубликаты

    def _scrape_individual_news_page(self, news_url: str) -> Optional[dict]:
        """Скрейпит отдельную страницу новости"""
        try:
            self.logger.debug(f"🔍 Scraping individual news: {news_url[:50]}...")
            
            response = self.session.get(news_url, timeout=20)
            response.raise_for_status()
            
            soup = BeautifulSoup(response.content, 'html.parser')
            
            # Извлекаем заголовок
            title_selectors = [
                'h1[data-module="ArticleHeader"]',
                'h1.caas-title-wrapper',
                'h1.canvas-headline',
                'h1'
            ]
            title = self._extract_text_by_selectors(soup, title_selectors)
            
            # Извлекаем содержание
            content_selectors = [
                '.caas-body',
                '[data-module="ArticleBody"]',
                '.article-body',
                '.canvas-body'
            ]
            content = self._extract_text_by_selectors(soup, content_selectors)
            
            # Извлекаем время публикации
            time_selectors = [
                'time[datetime]',
                '.caas-attr-time-style',
                '[data-module="ArticleHeader"] time'
            ]
            pub_time = self._extract_datetime_by_selectors(soup, time_selectors)
            
            # Извлекаем автора/источник
            author_selectors = [
                '.caas-attr-meta',
                '.article-author',
                '[data-module="ArticleHeader"] .author'
            ]
            author = self._extract_text_by_selectors(soup, author_selectors)
            
            news_item = {
                'id': news_url.split('/')[-1].split('.')[0],
                'title': title,
                'summary': content[:500] + '...' if len(content) > 500 else content,
                'content': content,
                'link': news_url,
                'published': pub_time,
                'source': 'Yahoo Finance Web',
                'author': author,
                'collection_method': 'web_scraping',
                'collection_timestamp': datetime.now().isoformat()
            }
            
            return news_item
            
        except Exception as e:
            self.logger.error(f"Error scraping news page {news_url}: {e}")
            return None

    def _extract_text_by_selectors(self, soup: BeautifulSoup, selectors: List[str]) -> str:
        """Извлекает текст по списку CSS селекторов"""
        for selector in selectors:
            element = soup.select_one(selector)
            if element:
                return element.get_text().strip()
        return ""

    def _extract_datetime_by_selectors(self, soup: BeautifulSoup, selectors: List[str]) -> str:
        """Извлекает дату/время по списку CSS селекторов"""
        for selector in selectors:
            element = soup.select_one(selector)
            if element:
                datetime_attr = element.get('datetime')
                if datetime_attr:
                    return datetime_attr
                text = element.get_text().strip()
                if text:
                    return text
        return datetime.now().isoformat() + 'Z'

    def validate_and_normalize_news(self, raw_news: List[dict]) -> List[dict]:
        """Валидирует и нормализует новости"""
        normalized_news = []
        
        self.logger.info(f"🔍 Validating {len(raw_news)} news items")
        
        for idx, news_item in enumerate(raw_news):
            try:
                # Базовая валидация
                if not news_item.get('title') or not news_item.get('link'):
                    self.logger.warning(f"⚠️ Skipping news item {idx + 1}: missing title or link")
                    continue
                
                # Нормализация данных
                normalized_item = {
                    **news_item,
                    'normalized': True,
                    'validation_timestamp': datetime.now().isoformat(),
                    'char_count': len(news_item.get('summary', '') + news_item.get('title', '')),
                    'has_content': bool(news_item.get('summary') or news_item.get('content'))
                }
                
                normalized_news.append(normalized_item)
                
            except Exception as e:
                self.logger.error(f"❌ Error validating news item {idx + 1}: {e}")
        
        self.logger.info(f"✅ Successfully validated {len(normalized_news)} news items")
        return normalized_news

    def send_to_kafka(self, news_items: List[dict]) -> int:
        """Отправляет новости в Kafka по одной"""
        sent_count = 0
        
        self.logger.info(f"📤 Starting to send {len(news_items)} news items to Kafka topic '{self.kafka_topic}'")
        
        for idx, news_item in enumerate(news_items):
            try:
                # Дедупликация по URL
                news_url = news_item.get('link', '')
                if news_url in self.sent_urls:
                    self.logger.info(f"⏭️ Skipping duplicate news {idx + 1}: {news_url}")
                    continue
                
                title = news_item.get('title', 'No title')
                self.logger.info(f"📨 Sending news {idx + 1}/{len(news_items)}: '{title[:50]}...'")
                
                # Ключ для партиционирования
                key = news_item.get('collection_method', 'unknown')
                
                # Отправляем в Kafka
                future = self.producer.send(
                    self.kafka_topic,
                    key=key,
                    value=news_item
                )
                
                # Ждем подтверждения
                record_metadata = future.get(timeout=10)
                
                self.logger.info(
                    f"✅ Successfully sent to partition {record_metadata.partition}, "
                    f"offset {record_metadata.offset}: {title[:40]}..."
                )
                
                self.sent_urls.add(news_url)
                sent_count += 1
                
            except Exception as e:
                self.logger.error(f"❌ Error sending news item {idx + 1} to Kafka: {e}")
        
        # Принудительная отправка
        self.producer.flush()
        
        self.logger.info(f"🎉 Successfully sent {sent_count} out of {len(news_items)} news items to Kafka")
        return sent_count

    def collect_latest_news(self, use_rss: bool = True, use_web: bool = True, web_limit: int = 30) -> int:
        """Основной метод сбора последних новостей"""
        self.logger.info(f"🚀 Starting latest Yahoo Finance news collection (RSS: {use_rss}, Web: {use_web})")
        
        try:
            all_news = []
            
            # Собираем из RSS фидов
            if use_rss:
                rss_news = self.get_latest_news_from_rss()
                all_news.extend(rss_news)
                self.logger.info(f"📡 Collected {len(rss_news)} items from RSS")
            
            # Собираем со веб-страниц
            if use_web:
                web_news = self.get_latest_news_from_web(web_limit)
                all_news.extend(web_news)
                self.logger.info(f"🌐 Collected {len(web_news)} items from web scraping")
            
            if not all_news:
                self.logger.warning("⚠️ No news collected from any source")
                return 0
            
            # Валидируем и нормализуем
            validated_news = self.validate_and_normalize_news(all_news)
            
            # Отправляем в Kafka
            sent_count = self.send_to_kafka(validated_news)
            
            self.logger.info(f"✨ Collection completed. Total sent: {sent_count} news items")
            return sent_count
            
        except Exception as e:
            self.logger.error(f"💥 Error in news collection pipeline: {e}")
            return 0

    def run_continuous_collection(self, interval: int = 300, use_rss: bool = True, use_web: bool = True):
        """Запускает непрерывный сбор последних новостей"""
        self.logger.info(f"🔄 Starting continuous Yahoo Finance news collection every {interval} seconds")
        self.logger.info(f"📡 Sources: RSS={use_rss}, Web Scraping={use_web}")
        self.logger.info(f"📤 Kafka topic: {self.kafka_topic}")
        
        cycle_count = 0
        
        while True:
            try:
                cycle_count += 1
                self.logger.info(f"🔄 Starting collection cycle #{cycle_count}")
                
                sent_count = self.collect_latest_news(use_rss=use_rss, use_web=use_web)
                
                self.logger.info(
                    f"✅ Cycle #{cycle_count} completed. "
                    f"Sent {sent_count} items. "
                    f"Unique URLs processed: {len(self.sent_urls)}. "
                    f"Sleeping for {interval} seconds..."
                )
                
                time.sleep(interval)
                
            except KeyboardInterrupt:
                self.logger.info("🛑 Stopping continuous collection...")
                break
            except Exception as e:
                self.logger.error(f"💥 Error in continuous loop cycle #{cycle_count}: {e}")
                self.logger.info("😴 Sleeping for 60 seconds before retry...")
                time.sleep(60)
        
        self.producer.close()
        self.logger.info("🏁 Yahoo Finance news collector stopped")

# Использование
if __name__ == "__main__":
    # Конфигурация
    KAFKA_SERVERS = 'localhost:9092'
    KAFKA_TOPIC = 'yahoo_latest_news'
    CHECK_INTERVAL = 300  # 5 минут
    
    # Создаем коллектор
    collector = YahooFinanceLatestNewsCollector(
        kafka_bootstrap_servers=KAFKA_SERVERS,
        kafka_topic=KAFKA_TOPIC
    )
    
    # Разовый запуск для тестирования
    collector.collect_latest_news(use_rss=True, use_web=True, web_limit=20)
    
    # Непрерывный сбор
    # collector.run_continuous_collection(
    #     interval=CHECK_INTERVAL,
    #     use_rss=True,      # Используем RSS фиды
    #     use_web=True       # Используем веб-скрейпинг
    # )