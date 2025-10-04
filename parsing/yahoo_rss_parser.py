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
    def __init__(self):
        self.logger = logging.getLogger(self.__class__.__name__)
        self.rss_feeds = [
            'https://www.yahoo.com/news/rss',
        ]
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

    # Удалено всё, что связано с Kafka

    def collect_latest_news(self, use_rss: bool = True, use_web: bool = True, web_limit: int = 30) -> int:
        """Основной метод сбора последних новостей (только сохранение в JSON)"""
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
            self.logger.info(f"✨ Collection completed. Total saved: {len(all_news)} news items")
            return len(all_news)
        except Exception as e:
            self.logger.error(f"💥 Error in news collection pipeline: {e}")
            return 0

    # Удалено всё, что связано с Kafka и непрерывным сбором

# Использование
if __name__ == "__main__":
    # Создаем коллектор
    collector = YahooFinanceLatestNewsCollector()
    # Разовый запуск для тестирования
    collector.collect_latest_news(use_rss=True, use_web=False, web_limit=20)