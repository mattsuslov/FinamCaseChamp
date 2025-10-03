from pydantic import BaseModel
from typing import List, Optional, Any
from datetime import datetime
import json
import logging
from kafka import KafkaProducer
import yfinance as yf
import time
from enum import Enum

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Pydantic модели для валидации входящих данных
class ContentType(str, Enum):
    STORY = "STORY"
    VIDEO = "VIDEO"
    PHOTO = "PHOTO"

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
    contentType: ContentType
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

class YahooFinanceRawCollector:
    def __init__(self, kafka_bootstrap_servers: str = 'localhost:9092', 
                 kafka_topic: str = 'raw_financial_news'):
        self.kafka_topic = kafka_topic
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap_servers,
            value_serializer=lambda x: json.dumps(x, default=str, ensure_ascii=False).encode('utf-8'),
            key_serializer=lambda x: x.encode('utf-8') if x else None,
            acks='all',
            retries=3
        )
        self.logger = logging.getLogger(self.__class__.__name__)
        self.sent_ids = set()  # Для дедупликации

    def get_raw_news_for_tickers(self, tickers: List[str]) -> List[dict]:
        """Получает сырые новости для списка тикеров"""
        all_raw_news = []
        
        self.logger.info(f"Starting raw news collection for {len(tickers)} tickers: {tickers}")
        
        for ticker_symbol in tickers:
            try:
                self.logger.info(f"Fetching raw news for ticker: {ticker_symbol}")
                ticker = yf.Ticker(ticker_symbol)
                news_data = ticker.news
                
                if not news_data:
                    self.logger.info(f"No news found for ticker: {ticker_symbol}")
                    continue
                
                self.logger.info(f"Found {len(news_data)} raw news items for {ticker_symbol}")
                
                # Добавляем метаинформацию о тикере к сырым данным
                for item in news_data:
                    raw_news_item = {
                        **item,  # Сырые данные как есть
                        'collected_for_ticker': ticker_symbol,  # Добавляем контекст
                        'collection_timestamp': datetime.now().isoformat()
                    }
                    all_raw_news.append(raw_news_item)
                    self.logger.debug(f"Collected raw news: {item.get('title', 'No title')[:50]}...")
                    
            except Exception as e:
                self.logger.error(f"Error fetching news for ticker {ticker_symbol}: {e}")
        
        self.logger.info(f"Total raw news items collected: {len(all_raw_news)}")
        return all_raw_news

    def validate_and_convert_news(self, raw_news: List[dict]) -> List[dict]:
        """Валидирует сырые данные через Pydantic и возвращает валидированные словари"""
        validated_news = []
        
        self.logger.info(f"Starting validation of {len(raw_news)} raw news items")
        
        for idx, raw_item in enumerate(raw_news):
            try:
                self.logger.debug(f"Validating news item {idx + 1}: {raw_item.get('title', 'No title')[:30]}...")
                
                # Конвертируем в стандартный формат для валидации
                news_item = self._convert_raw_to_standard_format(raw_item)
                
                # Валидируем через Pydantic
                validated_item = NewsItem(**news_item)
                
                # Возвращаем обратно в dict со всеми исходными данными
                result_item = {
                    **raw_item,  # Исходные данные
                    'pydantic_validated': True,
                    'validation_timestamp': datetime.now().isoformat()
                }
                
                validated_news.append(result_item)
                self.logger.debug(f"Successfully validated news item: {raw_item.get('title', '')[:30]}...")
                
            except Exception as e:
                self.logger.warning(f"Validation failed for news item {idx + 1}: {e}")
                # Сохраняем даже невалидные данные с пометкой
                fallback_item = {
                    **raw_item,
                    'pydantic_validated': False,
                    'validation_error': str(e),
                    'validation_timestamp': datetime.now().isoformat()
                }
                validated_news.append(fallback_item)
        
        self.logger.info(f"Validation completed. Valid items: {sum(1 for item in validated_news if item.get('pydantic_validated', False))}")
        return validated_news

    def _convert_raw_to_standard_format(self, raw_item: dict) -> dict:
        """Конвертирует сырые данные yfinance в стандартный формат для валидации"""
        news_id = raw_item.get('uuid', f"news_{int(time.time())}")
        
        return {
            'id': news_id,
            'content': {
                'id': news_id,
                'contentType': 'STORY',
                'title': raw_item.get('title', ''),
                'description': '',
                'summary': raw_item.get('summary', ''),
                'pubDate': datetime.fromtimestamp(
                    raw_item.get('providerPublishTime', time.time())
                ).isoformat() + 'Z',
                'displayTime': datetime.fromtimestamp(
                    raw_item.get('providerPublishTime', time.time())
                ).isoformat() + 'Z',
                'isHosted': True,
                'bypassModal': False,
                'provider': {
                    'displayName': raw_item.get('publisher', 'Unknown'),
                    'url': raw_item.get('link', '')
                },
                'canonicalUrl': {
                    'url': raw_item.get('link', ''),
                    'site': 'finance',
                    'region': 'US',
                    'lang': 'en-US'
                },
                'clickThroughUrl': {
                    'url': raw_item.get('link', ''),
                    'site': 'finance',
                    'region': 'US', 
                    'lang': 'en-US'
                },
                'metadata': {
                    'editorsPick': False
                },
                'finance': {
                    'premiumFinance': {
                        'isPremiumNews': False,
                        'isPremiumFreeNews': False
                    }
                }
            }
        }

    def send_raw_to_kafka(self, raw_news: List[dict]) -> int:
        """Отправляет сырые новости в Kafka по одной штуке"""
        sent_count = 0
        
        self.logger.info(f"Starting to send {len(raw_news)} raw news items to Kafka topic '{self.kafka_topic}'")
        
        for idx, news_item in enumerate(raw_news):
            try:
                # Проверяем дедупликацию по UUID или ссылке
                item_id = news_item.get('uuid') or news_item.get('link', f"item_{idx}")
                
                if item_id in self.sent_ids:
                    self.logger.info(f"Skipping duplicate news {idx + 1}: {item_id}")
                    continue
                
                title = news_item.get('title', 'No title')
                self.logger.info(f"Sending raw news {idx + 1}/{len(raw_news)} to Kafka: '{title[:50]}...'")
                
                # Отправляем с ключом
                key = news_item.get('collected_for_ticker', 'unknown')
                
                future = self.producer.send(
                    self.kafka_topic,
                    key=key,
                    value=news_item  # Отправляем как есть!
                )
                
                # Ждем подтверждения
                record_metadata = future.get(timeout=10)
                
                self.logger.info(
                    f"✅ Successfully sent raw news to partition {record_metadata.partition}, "
                    f"offset {record_metadata.offset}: {title[:40]}..."
                )
                
                self.sent_ids.add(item_id)
                sent_count += 1
                
            except Exception as e:
                self.logger.error(f"❌ Error sending raw news item {idx + 1} to Kafka: {e}")
        
        # Flush для гарантии отправки
        self.producer.flush()
        
        self.logger.info(f"🎉 Successfully sent {sent_count} out of {len(raw_news)} raw news items to Kafka")
        return sent_count

    def collect_and_send_raw(self, tickers: List[str]) -> int:
        """Основной метод: собирает сырые данные и отправляет в Kafka"""
        self.logger.info(f"🚀 Starting raw news collection and sending for tickers: {tickers}")
        
        try:
            # Собираем сырые данные
            raw_news = self.get_raw_news_for_tickers(tickers)
            if not raw_news:
                self.logger.warning("⚠️ No raw news data collected")
                return 0
            
            # Валидируем (но не обрабатываем!)
            validated_raw_news = self.validate_and_convert_news(raw_news)
            
            # Отправляем в Kafka AS IS
            sent_count = self.send_raw_to_kafka(validated_raw_news)
            
            self.logger.info(f"✨ Pipeline completed successfully. Sent {sent_count} raw news items")
            return sent_count
            
        except Exception as e:
            self.logger.error(f"💥 Error in raw collection pipeline: {e}")
            return 0

    def run_continuous_raw_collection(self, tickers: List[str], interval: int = 300):
        """Запускает непрерывный сбор сырых новостей"""
        self.logger.info(f"🔄 Starting continuous raw news collection every {interval} seconds")
        self.logger.info(f"📡 Kafka topic: {self.kafka_topic}")
        self.logger.info(f"🎯 Tickers: {tickers}")
        
        cycle_count = 0
        
        while True:
            try:
                cycle_count += 1
                self.logger.info(f"🔄 Starting collection cycle #{cycle_count}")
                
                sent_count = self.collect_and_send_raw(tickers)
                
                self.logger.info(
                    f"✅ Cycle #{cycle_count} completed. "
                    f"Sent {sent_count} raw items. "
                    f"Sleeping for {interval} seconds..."
                )
                
                time.sleep(interval)
                
            except KeyboardInterrupt:
                self.logger.info("🛑 Stopping continuous raw collection...")
                break
            except Exception as e:
                self.logger.error(f"💥 Error in continuous loop cycle #{cycle_count}: {e}")
                self.logger.info("😴 Sleeping for 60 seconds before retry...")
                time.sleep(60)
        
        self.producer.close()
        self.logger.info("🏁 Raw news collector stopped")

# Использование
if __name__ == "__main__":
    # Конфигурация
    KAFKA_SERVERS = 'localhost:9092'
    KAFKA_TOPIC = 'raw_financial_news'  # Топик для сырых данных
    TICKERS = ['AAPL', 'MSFT', 'GOOGL', 'AMZN', 'TSLA', 'META', 'NVDA', 'JNJ', 'V', 'WMT']
    CHECK_INTERVAL = 180  # 3 минуты
    
    # Создаем коллектор сырых данных
    collector = YahooFinanceRawCollector(
        kafka_bootstrap_servers=KAFKA_SERVERS,
        kafka_topic=KAFKA_TOPIC
    )
    
    # Разовый запуск для тестирования
    # collector.collect_and_send_raw(TICKERS[:3])
    
    # Непрерывный сбор
    collector.run_continuous_raw_collection(TICKERS, CHECK_INTERVAL)