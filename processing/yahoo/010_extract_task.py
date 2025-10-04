from pydantic import BaseModel, Field
from typing import List, Dict, Optional, Any
from datetime import datetime, timedelta
import json
import logging
import re
import requests
from bs4 import BeautifulSoup
from kafka import KafkaConsumer, KafkaProducer
import time
from urllib.parse import urlparse, urljoin
import hashlib
from collections import defaultdict
import nltk
from textblob import TextBlob
from processing.models import RawNews, EnhancedArticle, ProcessedNews

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class YahooExtractor:
    def __init__(self, 
                 kafka_bootstrap_servers: str = 'localhost:9092',
                 input_topic: str = 'yahoo_latest_news',
                 output_topic: str = 'processed_financial_news',
                 consumer_group: str = 'news_processor_group'):
        
        self.input_topic = input_topic
        self.output_topic = output_topic
        self.logger = logging.getLogger(self.__class__.__name__)
        
        # Kafka Consumer
        self.consumer = KafkaConsumer(
            input_topic,
            bootstrap_servers=kafka_bootstrap_servers,
            group_id=consumer_group,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda m: m.decode('utf-8') if m else None,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            # consumer_timeout_ms=30000  # 30 секунд таймаут
        )
        
        # Kafka Producer для обработанных данных
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap_servers,
            value_serializer=lambda x: json.dumps(x, default=str, ensure_ascii=False).encode('utf-8'),
            key_serializer=lambda x: x.encode('utf-8') if x else None,
            acks='all',
            retries=3
        )
        
        # HTTP сессия для дополнительной информации
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        })
        
        # Кеши и наборы данных
        self.processed_urls = set()
        self.company_keywords = self._load_company_keywords()
        self.financial_keywords = self._load_financial_keywords()
        self.sector_keywords = self._load_sector_keywords()

    def _extract_enhanced_content(self, raw_news: Dict[str, Any]) -> Dict[str, Any]:
        """Извлекает расширенный контент новости"""
        # Нормализуем вход (принимаем dict или уже валидированный RawNews)
        if isinstance(raw_news, RawNews):
            rn = raw_news
        else:
            # pydantic попытается распарсить типы (например, строки в datetime)
            rn = RawNews.parse_obj(raw_news or {})

        enhanced_model = EnhancedArticle(
            headline=rn.title or '',
            summary=rn.summary or '',
            content=rn.content or '',
            url=rn.link or '',
            published=rn.published,
            author=rn.author,
            source=rn.source,
            full_text=''
        )
        
        # Пытаемся получить полный текст статьи
        if enhanced_model.url:
            try:
                self.logger.debug(f"🔍 Fetching full content from: {enhanced_model.url}")
                full_content = self._scrape_full_article(enhanced_model.url)
                if full_content:
                    # Вставляем тело статьи и другие поля в модель
                    if 'body' in full_content:
                        enhanced_model.body = full_content.get('body')
                    enhanced_model.content = enhanced_model.content or full_content.get('content') or enhanced_model.body
                    enhanced_model.full_text = f"{enhanced_model.headline} {enhanced_model.body or ''} {enhanced_model.summary}"
                else:
                    enhanced_model.full_text = f"{enhanced_model.headline} {enhanced_model.summary}"
            except Exception as e:
                self.logger.warning(f"⚠️ Could not fetch full content: {e}")
                enhanced_model.full_text = f"{enhanced_model.headline} {enhanced_model.summary}"
        
        # Возвращаем сериализуемый словарь (Kafka producer ожидает JSON-сериализуемые типы)
        return enhanced_model.dict(by_alias=True, exclude_none=False)