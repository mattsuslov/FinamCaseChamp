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

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Модели данных согласно RADAR техзаданию
class ProcessedNews(BaseModel):
    headline: str
    hotness: float = Field(ge=0.0, le=1.0, description="Оценка горячести от 0 до 1")
    why_now: str = Field(description="1-2 фразы почему важно сейчас")
    entities: Dict[str, List[str]] = Field(description="Компании, тикеры, сектора, страны")
    sources: List[str] = Field(description="3-5 проверяемых ссылок")
    timeline: List[str] = Field(description="Ключевые метки времени")
    draft: str = Field(description="Черновик для поста/статьи")
    dedup_group: str = Field(description="ID кластера дубликатов")
    
    # Технические поля
    original_id: str
    processed_at: str
    processing_duration: float
    confidence_score: float
    content_quality: str

class NewsProcessor:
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

    def _load_company_keywords(self) -> Dict[str, List[str]]:
        """Загружает ключевые слова компаний для извлечения сущностей"""
        return {
            'tech': ['Apple', 'Microsoft', 'Google', 'Amazon', 'Meta', 'Tesla', 'Netflix', 'Nvidia'],
            'finance': ['JPMorgan', 'Bank of America', 'Wells Fargo', 'Goldman Sachs', 'Morgan Stanley'],
            'pharma': ['Johnson & Johnson', 'Pfizer', 'Merck', 'AbbVie', 'Bristol Myers'],
            'retail': ['Walmart', 'Target', 'Costco', 'Home Depot', 'Starbucks']
        }

    def _load_financial_keywords(self) -> Dict[str, List[str]]:
        """Загружает финансовые ключевые слова для анализа"""
        return {
            'critical': ['bankruptcy', 'crash', 'collapse', 'crisis', 'emergency', 'halt', 'suspend'],
            'earnings': ['earnings', 'revenue', 'profit', 'loss', 'guidance', 'outlook', 'forecast'],
            'market': ['ipo', 'merger', 'acquisition', 'buyout', 'takeover', 'spinoff'],
            'leadership': ['ceo', 'cfo', 'chairman', 'president', 'fired', 'resigned', 'appointed'],
            'regulation': ['sec', 'fda', 'federal reserve', 'fed', 'regulation', 'investigation']
        }

    def _load_sector_keywords(self) -> Dict[str, List[str]]:
        """Загружает ключевые слова секторов"""
        return {
            'technology': ['software', 'hardware', 'ai', 'cloud', 'cybersecurity'],
            'healthcare': ['pharmaceutical', 'biotech', 'medical', 'drug', 'clinical'],
            'finance': ['banking', 'insurance', 'fintech', 'payment', 'lending'],
            'energy': ['oil', 'gas', 'renewable', 'solar', 'wind', 'nuclear'],
            'retail': ['e-commerce', 'consumer', 'shopping', 'brick-and-mortar']
        }

    def process_single_news(self, raw_news: Dict[str, Any]) -> Optional[ProcessedNews]:
        """Обрабатывает одну новость"""
        start_time = time.time()
        
        try:
            news_id = raw_news.get('id', raw_news.get('link', 'unknown'))
            title = raw_news.get('title', '')
            
            self.logger.info(f"🔄 Processing news: {title[:50]}...")
            
            # 1. Извлекаем расширенный контент
            enhanced_content = self._extract_enhanced_content(raw_news)
            
            # 2. Извлекаем сущности
            entities = self._extract_comprehensive_entities(enhanced_content)
            self.logger.debug(f"📊 Extracted entities: {entities}")
            
            # 3. Рассчитываем горячесть
            hotness = self._calculate_comprehensive_hotness(enhanced_content, entities)
            self.logger.info(f"🔥 Calculated hotness: {hotness}")
            
            # 4. Генерируем why_now
            why_now = self._generate_why_now(enhanced_content, entities)
            
            # 5. Создаем timeline
            timeline = self._create_timeline(enhanced_content, raw_news)
            
            # 6. Собираем дополнительные источники
            sources = self._collect_additional_sources(enhanced_content, entities)
            
            # 7. Создаем черновик
            draft = self._create_comprehensive_draft(enhanced_content, entities, sources)
            
            # 8. Генерируем dedup_group
            dedup_group = self._generate_dedup_group(enhanced_content)
            
            # 9. Оцениваем качество контента
            content_quality, confidence_score = self._assess_content_quality(enhanced_content)
            
            processing_duration = time.time() - start_time
            
            processed_news = ProcessedNews(
                headline=enhanced_content.get('headline', title),
                hotness=hotness,
                why_now=why_now,
                entities=entities,
                sources=sources,
                timeline=timeline,
                draft=draft,
                dedup_group=dedup_group,
                original_id=news_id,
                processed_at=datetime.now().isoformat(),
                processing_duration=processing_duration,
                confidence_score=confidence_score,
                content_quality=content_quality
            )
            
            self.logger.info(f"✅ Successfully processed news in {processing_duration:.2f}s: {title[:30]}...")
            return processed_news
            
        except Exception as e:
            self.logger.error(f"❌ Error processing news {raw_news.get('id', 'unknown')}: {e}")
            return None

    def _extract_enhanced_content(self, raw_news: Dict[str, Any]) -> Dict[str, Any]:
        """Извлекает расширенный контент новости"""
        enhanced = {
            'headline': raw_news.get('title', ''),
            'summary': raw_news.get('summary', ''),
            'content': raw_news.get('content', ''),
            'url': raw_news.get('link', ''),
            'published': raw_news.get('published', ''),
            'author': raw_news.get('author', ''),
            'source': raw_news.get('source', ''),
            'full_text': ''
        }
        
        # Пытаемся получить полный текст статьи
        if enhanced['url']:
            try:
                self.logger.debug(f"🔍 Fetching full content from: {enhanced['url']}")
                full_content = self._scrape_full_article(enhanced['url'])
                if full_content:
                    enhanced.update(full_content)
                    enhanced['full_text'] = f"{enhanced['headline']} {enhanced.get('body', '')} {enhanced['summary']}"
                else:
                    enhanced['full_text'] = f"{enhanced['headline']} {enhanced['summary']}"
            except Exception as e:
                self.logger.warning(f"⚠️ Could not fetch full content: {e}")
                enhanced['full_text'] = f"{enhanced['headline']} {enhanced['summary']}"
        
        return enhanced

    def _scrape_full_article(self, url: str) -> Optional[Dict[str, Any]]:
        """Скрейпит полное содержимое статьи"""
        try:
            response = self.session.get(url, timeout=15)
            response.raise_for_status()
            
            soup = BeautifulSoup(response.content, 'html.parser')
            
            # Удаляем ненужные элементы
            for tag in soup.find_all(['script', 'style', 'nav', 'footer', 'aside']):
                tag.decompose()
            
            # Извлекаем основное содержимое
            body_selectors = [
                '.caas-body',
                '[data-module="ArticleBody"]',
                '.article-body',
                '.story-body',
                'article',
                '.content'
            ]
            
            body_text = ""
            for selector in body_selectors:
                element = soup.select_one(selector)
                if element:
                    body_text = element.get_text().strip()
                    break
            
            # Извлекаем метаданные
            meta_data = self._extract_meta_data(soup)
            
            return {
                'body': body_text,
                'meta_keywords': meta_data.get('keywords', []),
                'meta_description': meta_data.get('description', ''),
                'images': self._extract_images(soup),
                'links': self._extract_related_links(soup, url)
            }
            
        except Exception as e:
            self.logger.error(f"Error scraping full article {url}: {e}")
            return None

    def _extract_meta_data(self, soup: BeautifulSoup) -> Dict[str, Any]:
        """Извлекает метаданные страницы"""
        meta_data = {'keywords': [], 'description': ''}
        
        # Keywords
        keywords_meta = soup.find('meta', attrs={'name': 'keywords'})
        if keywords_meta:
            meta_data['keywords'] = [k.strip() for k in keywords_meta.get('content', '').split(',')]
        
        # Description
        desc_meta = soup.find('meta', attrs={'name': 'description'})
        if desc_meta:
            meta_data['description'] = desc_meta.get('content', '')
        
        return meta_data

    def _extract_images(self, soup: BeautifulSoup) -> List[str]:
        """Извлекает ссылки на изображения"""
        images = []
        for img in soup.find_all('img', src=True):
            src = img['src']
            if src.startswith('http'):
                images.append(src)
        return images[:3]  # Максимум 3 изображения

    def _extract_related_links(self, soup: BeautifulSoup, base_url: str) -> List[str]:
        """Извлекает связанные ссылки"""
        links = []
        domain = urlparse(base_url).netloc
        
        for link in soup.find_all('a', href=True):
            href = link['href']
            if href.startswith('http') and domain in href:
                if '/news/' in href and href != base_url:
                    links.append(href)
        
        return list(set(links))[:5]  # Максимум 5 связанных ссылок

    def _extract_comprehensive_entities(self, content: Dict[str, Any]) -> Dict[str, List[str]]:
        """Извлекает все сущности из контента"""
        text = content['full_text'].lower()
        
        entities = {
            'companies': [],
            'tickers': [],
            'sectors': [],
            'countries': [],
            'people': [],
            'numbers': []
        }
        
        # Извлекаем тикеры
        ticker_patterns = [
            r'\b[A-Z]{1,5}\b(?=\s|$|,|\.)',  # Стандартные тикеры
            r'\$[A-Z]{1,5}\b',  # Тикеры с $
            r'\([A-Z]{1,5}\)',  # Тикеры в скобках
        ]
        
        for pattern in ticker_patterns:
            tickers = re.findall(pattern, content['full_text'])
            entities['tickers'].extend(tickers)
        
        # Извлекаем компании
        for category, companies in self.company_keywords.items():
            for company in companies:
                if company.lower() in text:
                    entities['companies'].append(company)
        
        # Извлекаем сектора
        for sector, keywords in self.sector_keywords.items():
            for keyword in keywords:
                if keyword.lower() in text:
                    entities['sectors'].append(sector)
        
        # Извлекаем страны
        countries = ['usa', 'china', 'japan', 'germany', 'uk', 'france', 'india', 'brazil']
        for country in countries:
            if country in text:
                entities['countries'].append(country.upper())
        
        # Извлекаем людей (упрощенно)
        people_patterns = [
            r'CEO\s+([A-Z][a-z]+\s+[A-Z][a-z]+)',
            r'President\s+([A-Z][a-z]+\s+[A-Z][a-z]+)',
            r'Chairman\s+([A-Z][a-z]+\s+[A-Z][a-z]+)'
        ]
        
        for pattern in people_patterns:
            people = re.findall(pattern, content['full_text'])
            entities['people'].extend(people)
        
        # Извлекаем важные числа
        number_patterns = [
            r'\$(\d+(?:\.\d+)?)\s*(?:billion|million|trillion)',
            r'(\d+(?:\.\d+)?%)',
            r'(\d+(?:,\d{3})*)\s*shares'
        ]
        
        for pattern in number_patterns:
            numbers = re.findall(pattern, content['full_text'])
            entities['numbers'].extend(numbers)
        
        # Очищаем дубликаты
        for key in entities:
            entities[key] = list(set(entities[key]))
        
        return entities

    def _calculate_comprehensive_hotness(self, content: Dict[str, Any], entities: Dict[str, List[str]]) -> float:
        """Рассчитывает комплексную оценку горячести"""
        text = content['full_text'].lower()
        hotness = 0.0
        
        # 1. Критические события (0.4 максимум)
        for keyword in self.financial_keywords['critical']:
            if keyword in text:
                hotness += 0.15
                self.logger.debug(f"🔥 Critical keyword '{keyword}' found: +0.15")
        
        # 2. Финансовые события (0.3 максимум)
        financial_score = 0.0
        for category, keywords in self.financial_keywords.items():
            if category != 'critical':
                for keyword in keywords:
                    if keyword in text:
                        financial_score += 0.05
                        self.logger.debug(f"💰 Financial keyword '{keyword}' found: +0.05")
        hotness += min(financial_score, 0.3)
        
        # 3. Количество упоминаний компаний (0.2 максимум)
        company_score = min(len(entities.get('companies', [])) * 0.03, 0.2)
        hotness += company_score
        self.logger.debug(f"🏢 Company mentions: {len(entities.get('companies', []))} = +{company_score}")
        
        # 4. Количество тикеров (0.15 максимум) 
        ticker_score = min(len(entities.get('tickers', [])) * 0.02, 0.15)
        hotness += ticker_score
        self.logger.debug(f"📊 Ticker mentions: {len(entities.get('tickers', []))} = +{ticker_score}")
        
        # 5. Временная свежесть (0.1 максимум)
        pub_time = content.get('published', '')
        if pub_time:
            try:
                pub_datetime = datetime.fromisoformat(pub_time.replace('Z', '+00:00'))
                hours_old = (datetime.now() - pub_datetime.replace(tzinfo=None)).total_seconds() / 3600
                freshness_score = max(0.1 - (hours_old * 0.01), 0)
                hotness += freshness_score
                self.logger.debug(f"⏰ Freshness ({hours_old:.1f}h old): +{freshness_score:.3f}")
            except:
                pass
        
        # 6. Числовые показатели (0.1 максимум)
        numbers_score = min(len(entities.get('numbers', [])) * 0.02, 0.1)
        hotness += numbers_score
        
        final_hotness = min(hotness, 1.0)
        self.logger.info(f"🔥 Final hotness calculation: {final_hotness:.3f}")
        return final_hotness

    def _generate_why_now(self, content: Dict[str, Any], entities: Dict[str, List[str]]) -> str:
        """Генерирует объяснение актуальности"""
        reasons = []
        
        # Анализируем ключевые слова для формирования причин
        text = content['full_text'].lower()
        
        # Критические события
        critical_found = []
        for keyword in self.financial_keywords['critical']:
            if keyword in text:
                critical_found.append(keyword)
        
        if critical_found:
            reasons.append(f"Критическое событие: {', '.join(critical_found)}")
        
        # Финансовые результаты
        if any(word in text for word in ['earnings', 'revenue', 'profit']):
            reasons.append("Публикация финансовых результатов")
        
        # Корпоративные изменения
        if any(word in text for word in ['merger', 'acquisition', 'ceo', 'appointed']):
            reasons.append("Корпоративные изменения")
        
        # Рыночное воздействие
        if len(entities.get('companies', [])) > 2:
            reasons.append(f"Затрагивает {len(entities['companies'])} крупных компаний")
        
        # Временная актуальность
        pub_time = content.get('published', '')
        if pub_time:
            try:
                pub_datetime = datetime.fromisoformat(pub_time.replace('Z', '+00:00'))
                hours_old = (datetime.now() - pub_datetime.replace(tzinfo=None)).total_seconds() / 3600
                if hours_old < 2:
                    reasons.append("Только что опубликовано")
                elif hours_old < 24:
                    reasons.append(f"Опубликовано {int(hours_old)} часов назад")
            except:
                pass
        
        if not reasons:
            reasons.append("Новая информация по финансовым рынкам")
        
        return ". ".join(reasons[:2]) + "."

    def _create_timeline(self, content: Dict[str, Any], raw_news: Dict[str, Any]) -> List[str]:
        """Создает временную шкалу события"""
        timeline = []
        
        # Время сбора
        collection_time = raw_news.get('collection_timestamp', '')
        if collection_time:
            timeline.append(f"{collection_time}: Новость собрана системой")
        
        # Время публикации
        pub_time = content.get('published', '')
        if pub_time:
            timeline.append(f"{pub_time}: Первая публикация")
        
        # Время обработки
        timeline.append(f"{datetime.now().isoformat()}: Обработано системой анализа")
        
        return timeline

    def _collect_additional_sources(self, content: Dict[str, Any], entities: Dict[str, List[str]]) -> List[str]:
        """Собирает дополнительные источники"""
        sources = []
        
        # Основная ссылка
        if content.get('url'):
            sources.append(content['url'])
        
        # Связанные ссылки
        related_links = content.get('links', [])
        sources.extend(related_links[:3])
        
        # Поиск дополнительных источников по тикерам (упрощенно)
        for ticker in entities.get('tickers', [])[:2]:
            try:
                search_url = f"https://finance.yahoo.com/quote/{ticker}/news"
                sources.append(search_url)
            except:
                pass
        
        return list(set(sources))[:5]  # Максимум 5 источников

    def _create_comprehensive_draft(self, content: Dict[str, Any], entities: Dict[str, List[str]], sources: List[str]) -> str:
        """Создает подробный черновик поста"""
        draft_parts = []
        
        # Заголовок
        headline = content.get('headline', 'Финансовые новости')
        draft_parts.append(f"**{headline}**\n")
        
        # Лид-абзац
        summary = content.get('summary', '')[:300]
        if summary:
            draft_parts.append(f"{summary}...\n")
        
        # Ключевые факты (3 буллета)
        facts = []
        
        # Компании
        companies = entities.get('companies', [])
        if companies:
            facts.append(f"• Затрагивает компании: {', '.join(companies[:3])}")
        
        # Тикеры
        tickers = entities.get('tickers', [])
        if tickers:
            facts.append(f"• Упоминаемые тикеры: {', '.join(tickers[:5])}")
        
        # Сектора
        sectors = entities.get('sectors', [])
        if sectors:
            facts.append(f"• Отрасли: {', '.join(sectors)}")
        
        # Числовые показатели
        numbers = entities.get('numbers', [])
        if numbers:
            facts.append(f"• Ключевые цифры: {', '.join(numbers[:3])}")
        
        if facts:
            draft_parts.append("\n".join(facts[:3]))
            draft_parts.append("")
        
        # Источники
        if sources:
            draft_parts.append("**Источники:**")
            for i, source in enumerate(sources[:3], 1):
                draft_parts.append(f"{i}. {source}")
        
        # Метаинформация
        draft_parts.append(f"\n*Обработано: {datetime.now().strftime('%Y-%m-%d %H:%M')}*")
        
        return "\n".join(draft_parts)

    def _generate_dedup_group(self, content: Dict[str, Any]) -> str:
        """Генерирует ID группы дедупликации"""
        # Используем ключевые слова из заголовка
        headline = content.get('headline', '').lower()
        
        # Удаляем стоп-слова и берем значимые слова
        stop_words = {'the', 'a', 'an', 'and', 'or', 'but', 'in', 'on', 'at', 'to', 'for', 'of', 'with', 'by', 'is', 'are', 'was', 'were'}
        words = [word.strip('.,!?()[]{}') for word in headline.split() if word.lower() not in stop_words]
        
        # Берем первые 4-5 значимых слов
        key_words = words[:5]
        dedup_key = "_".join(key_words)
        
        # Хешируем для создания короткого ID
        return hashlib.md5(dedup_key.encode()).hexdigest()[:12]

    def _assess_content_quality(self, content: Dict[str, Any]) -> tuple[str, float]:
        """Оценивает качество контента"""
        text = content.get('full_text', '')
        
        # Факторы качества
        has_body = len(content.get('body', '')) > 100
        has_summary = len(content.get('summary', '')) > 50
        has_numbers = bool(re.search(r'\d+', text))
        has_companies = len(re.findall(r'\b[A-Z][a-z]+\s+(?:Inc|Corp|Ltd)\b', text)) > 0
        
        quality_score = 0
        if has_body: quality_score += 0.3
        if has_summary: quality_score += 0.2
        if has_numbers: quality_score += 0.2
        if has_companies: quality_score += 0.2
        if len(text) > 200: quality_score += 0.1
        
        if quality_score >= 0.8:
            quality = "high"
        elif quality_score >= 0.5:
            quality = "medium"
        else:
            quality = "low"
        
        return quality, quality_score

    def process_kafka_messages(self):
        """Основной цикл обработки сообщений из Kafka"""
        self.logger.info(f"🚀 Starting news processor")
        self.logger.info(f"📥 Input topic: {self.input_topic}")
        self.logger.info(f"📤 Output topic: {self.output_topic}")
        
        processed_count = 0
        batch_size = 10
        batch = []
        
        try:
            for message in self.consumer:
                try:
                    raw_news = message.value
                    news_url = raw_news.get('link', '')
                    
                    # Проверяем дедупликацию
                    if news_url in self.processed_urls:
                        self.logger.info(f"⏭️ Skipping already processed: {news_url}")
                        continue
                    
                    self.logger.info(f"🔄 Processing message from partition {message.partition}, offset {message.offset}")
                    
                    # Обрабатываем новость
                    processed_news = self.process_single_news(raw_news)
                    
                    if processed_news:
                        batch.append(processed_news)
                        self.processed_urls.add(news_url)
                        processed_count += 1
                        
                        # Отправляем батчами
                        if len(batch) >= batch_size:
                            self._send_batch_to_kafka(batch)
                            batch = []
                        
                        self.logger.info(f"✅ Processed #{processed_count}: {processed_news.headline[:40]}...")
                    
                except Exception as e:
                    self.logger.error(f"❌ Error processing message: {e}")
                    continue
            
            # Отправляем оставшиеся в батче
            if batch:
                self._send_batch_to_kafka(batch)
                
        except KeyboardInterrupt:
            self.logger.info("🛑 Stopping news processor...")
        finally:
            self.consumer.close()
            self.producer.close()
            self.logger.info(f"🏁 News processor stopped. Total processed: {processed_count}")

    def _send_batch_to_kafka(self, batch: List[ProcessedNews]):
        """Отправляет батч обработанных новостей в Kafka"""
        self.logger.info(f"📤 Sending batch of {len(batch)} processed news to Kafka")
        
        for processed_news in batch:
            try:
                key = processed_news.dedup_group
                future = self.producer.send(
                    self.output_topic,
                    key=key,
                    value=processed_news.dict()
                )
                
                # Ждем подтверждения для критичных новостей
                if processed_news.hotness > 0.7:
                    record_metadata = future.get(timeout=10)
                    self.logger.info(f"🔥 High-priority news sent to partition {record_metadata.partition}")
                
            except Exception as e:
                self.logger.error(f"❌ Error sending processed news: {e}")
        
        self.producer.flush()
        self.logger.info(f"✅ Batch sent successfully")

# Использование
if __name__ == "__main__":
    # Конфигурация
    KAFKA_SERVERS = 'localhost:9092'
    INPUT_TOPIC = 'yahoo_latest_news'  # Откуда читаем сырые новости
    OUTPUT_TOPIC = 'processed_financial_news'  # Куда отправляем обработанные
    CONSUMER_GROUP = 'news_processor_group'
    
    # Создаем процессор
    processor = NewsProcessor(
        kafka_bootstrap_servers=KAFKA_SERVERS,
        input_topic=INPUT_TOPIC,
        output_topic=OUTPUT_TOPIC,
        consumer_group=CONSUMER_GROUP
    )
    
    # Запускаем обработку
    processor.process_kafka_messages()