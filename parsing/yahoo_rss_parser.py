from pydantic import BaseModel
from typing import List, Optional, Dict, Any
from datetime import datetime
import json
import logging
from kafka import KafkaProducer
import requests
import xml.etree.ElementTree as ET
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
            'https://www.yahoo.com/news/rss',
        ]
        
        # HTTP сессия
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
        })

    def get_latest_news_from_rss(self) -> List[dict]:
        """Получает последние новости из RSS фидов Yahoo Finance (точный парсинг XML)"""
        all_news = []
        self.logger.info(f"🔍 Fetching news from {len(self.rss_feeds)} RSS feeds")
        for rss_url in self.rss_feeds:
            try:
                self.logger.info(f"📡 Parsing RSS feed: {rss_url}")
                resp = self.session.get(rss_url, timeout=20)
                resp.raise_for_status()
                root = ET.fromstring(resp.content)
                channel = root.find('channel')
                if channel is None:
                    self.logger.warning(f"⚠️ No <channel> found in RSS: {rss_url}")
                    continue
                items = channel.findall('item')
                self.logger.info(f"📰 Found {len(items)} news items in RSS feed")
                for item in items:
                    try:
                        title = item.findtext('title', '')
                        link = item.findtext('link', '')
                        pubDate = item.findtext('pubDate', '')
                        source = item.find('source')
                        source_url = source.attrib.get('url') if source is not None else ''
                        source_name = source.text if source is not None else ''
                        guid = item.findtext('guid', '')
                        media_content = item.find('{http://search.yahoo.com/mrss/}content')
                        media_url = media_content.attrib.get('url') if media_content is not None else ''
                        media_height = media_content.attrib.get('height') if media_content is not None else ''
                        media_width = media_content.attrib.get('width') if media_content is not None else ''
                        
                        response = self.session.get(link, timeout=20)
                        response.raise_for_status()

                        news_item = {
                            'id': guid or link,
                            'title': title,
                            'link': link,
                            'published': pubDate,
                            'source': source_name,
                            'source_url': source_url,
                            'media_url': media_url,
                            'media_height': media_height,
                            'media_width': media_width,
                            'collection_method': 'rss',
                            'collection_timestamp': datetime.now().isoformat(),
                            'html': response.text
                        }
                        all_news.append(news_item)
                    except Exception as e:
                        self.logger.error(f"❌ Error processing RSS item: {e}")
            except Exception as e:
                self.logger.error(f"❌ Error fetching RSS feed {rss_url}: {e}")
        self.logger.info(f"✅ Total news items from RSS: {len(all_news)}")
        return all_news

    def _extract_text_by_selectors(self, soup: BeautifulSoup, selectors: List[str]) -> str:
        """Извлекает текст по списку CSS селекторов"""
        for selector in selectors:
            element = soup.select_one(selector)
            if element:
                return element.get_text().strip()
        return ""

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

    def collect_latest_news(self, use_rss: bool = True, use_web: bool = True, web_limit: int = 30, use_kafka: bool = True) -> int:
        """Основной метод сбора последних новостей"""
        self.logger.info(f"🚀 Starting latest Yahoo Finance news collection (RSS: {use_rss}, Web: {use_web})")
        
        try:
            all_news = []
            
            # Собираем из RSS фидов
            if use_rss:
                rss_news = self.get_latest_news_from_rss()
                all_news.extend(rss_news)
                self.logger.info(f"📡 Collected {len(rss_news)} items from RSS")
            
            if not all_news:
                self.logger.warning("⚠️ No news collected from any source")
                return 0

            with open('latest_yahoo_news.json', 'w', encoding='utf-8') as f:
                json.dump(all_news, f, ensure_ascii=False, indent=4)
            
            # Отправляем в Kafka
            if use_kafka:
                sent_count = self.send_to_kafka(all_news)
            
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
    collector.collect_latest_news(use_rss=True, use_web=False, web_limit=20, use_kafka=False)
    
    # Непрерывный сбор
    # collector.run_continuous_collection(
    #     interval=CHECK_INTERVAL,
    #     use_rss=True,      # Используем RSS фиды
    #     use_web=True       # Используем веб-скрейпинг
    # )