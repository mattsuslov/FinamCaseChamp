<details id="__DETAIL_0__"/>
# Copilot Instructions - RADAR Financial News Processing System

## Контекст проекта

Вы работаете с системой **RADAR** - решением для выявления и оценки "горячих" новостей в финансовой сфере для кейс-чемпионата. Система предназначена для обработки информационного переизбытка финансовых рынков и автоматического выделения значимых событий.

### Бизнес-задача
- **Цель**: Автоматически находить "горячие" финансовые новости среди тысяч публикаций
- **Критерии горячести**: неожиданность, материальность для цены/волатильности, скорость распространения, широта затрагиваемых активов, достоверность источника
- **Выходной продукт**: ранжированные новости с оценками важности и готовые черновики для постов/статей

## Архитектура системы

```
Yahoo Finance → Raw News Collector → Kafka (raw_topic) → News Processor → Kafka (processed_topic) → RADAR Output
```

### Компоненты:

1. **YahooFinanceLatestNewsCollector** - сбор сырых новостей из RSS и веб-скрейпинга
2. **NewsProcessor** - обработка согласно техзаданию RADAR
3. **Kafka** - промежуточное хранение и передача данных
4. **Pydantic модели** - типизация и валидация данных

## Ключевые структуры данных

### Входные данные (Raw News):
```python
{
    "id": str,
    "title": str,
    "summary": str,
    "link": str,
    "published": str,
    "author": str,
    "source": str,
    "collection_method": "rss" | "web_scraping",
    "collection_timestamp": str
}
```

### Выходные данные (RADAR Format):
```python
{
    "headline": str,
    "hotness": float,  # ∈ [0,1] - ключевая метрика!
    "why_now": str,    # 1-2 фразы объяснения актуальности
    "entities": {
        "companies": List[str],
        "tickers": List[str], 
        "sectors": List[str],
        "countries": List[str],
        "people": List[str],
        "numbers": List[str]
    },
    "sources": List[str],     # 3-5 проверяемых ссылок
    "timeline": List[str],    # временная шкала событий
    "draft": str,            # готовый черновик поста
    "dedup_group": str       # ID для группировки дубликатов
}
```

## Алгоритм расчета hotness (критически важно!)

Формула многофакторной оценки:
- **Критические события** (0.4 макс): bankruptcy, crash, crisis, emergency
- **Финансовые события** (0.3 макс): earnings, merger, acquisition, guidance  
- **Упоминания компаний** (0.2 макс): количество × 0.03
- **Упоминания тикеров** (0.15 макс): количество × 0.02
- **Временная свежесть** (0.1 макс): 0.1 - (часы × 0.01)
- **Числовые показатели** (0.1 макс): количество × 0.02

**Итого**: min(сумма_факторов, 1.0)

## Правила написания кода

### Стиль и структура:
- Используй **подробное логирование** с эмодзи для читаемости (🔄 🚀 ✅ ❌)
- **Pydantic модели** для всех структур данных
- **Type hints** везде
- **Обработка исключений** с логированием и продолжением работы
- **Батчевая обработка** для Kafka (10-50 элементов в батче)

### Naming conventions:
- Классы: `YahooFinanceLatestNewsCollector`, `NewsProcessor`
- Методы: `extract_comprehensive_entities()`, `calculate_comprehensive_hotness()`
- Переменные: `enhanced_content`, `processed_news`, `dedup_group`
- Константы: `KAFKA_SERVERS`, `INPUT_TOPIC`, `OUTPUT_TOPIC`

### Обязательные компоненты каждого метода:
```python
def process_something(self, data):
    self.logger.info(f"🔄 Starting {operation_name}")
    try:
        # основная логика
        self.logger.debug(f"📊 Intermediate result: {result}")
        self.logger.info(f"✅ Successfully completed {operation_name}")
        return result
    except Exception as e:
        self.logger.error(f"❌ Error in {operation_name}: {e}")
        # fallback logic if possible
```

## Специфические требования

### Entity Extraction:
- **Тикеры**: регулярные выражения `r'\b[A-Z]{1,5}\b'`, `r'\$[A-Z]{1,5}'`, `r'\([A-Z]{1,5}\)'`
- **Компании**: поиск по словарям + паттерны "Inc.", "Corp.", "Ltd."
- **Числа**: суммы в $, проценты, количества акций
- **Люди**: "CEO Name Surname", "President Name Surname"

### Web Scraping selectors (Yahoo Finance):
```python
# Заголовки
headline_selectors = [
    'h1[data-module="ArticleHeader"]',
    'h1.caas-title-wrapper', 
    'h1.canvas-headline'
]

# Контент
content_selectors = [
    '.caas-body',
    '[data-module="ArticleBody"]',
    '.article-body'
]
```

### Kafka Configuration:
- **Producer**: `acks='all'`, `retries=3`
- **Consumer**: `auto_offset_reset='earliest'` для обработки всех сообщений
- **Serialization**: JSON with UTF-8 encoding
- **Partitioning**: по `dedup_group` или `collection_method`

## Метрики качества

Отслеживай эти показатели:
- **Processing duration** (секунды на новость)
- **Content quality** ("high", "medium", "low") 
- **Confidence score** (0-1)
- **Entity extraction count** (компании, тикеры, etc.)
- **Hotness distribution** (гистограмма значений)

## Типичные задачи для доработки

1. **Улучшение hotness calculation** - добавление новых факторов
2. **Расширение entity extraction** - новые типы сущностей
3. **Оптимизация web scraping** - новые селекторы, обработка ошибок
4. **Улучшение draft generation** - более структурированные посты
5. **Добавление источников** - интеграция с другими API

## Важные концепции

- **"AS IS" principle**: На этапе сбора сохраняем данные без обработки
- **Deduplication**: Группировка похожих новостей по ключевым словам заголовка
- **Timeline tracking**: Отслеживание полного жизненного цикла новости
- **Confidence scoring**: Оценка надежности извлеченной информации
- **Batch processing**: Эффективная работа с большими объемами данных

## При предложении изменений учитывай:

1. **Техзадание RADAR** - все изменения должны улучшать метрики hotness, why_now, entities
2. **Production readiness** - код должен быть устойчивым к сбоям
3. **Масштабируемость** - система должна обрабатывать тысячи новостей в день
4. **Monitoring** - добавляй метрики для отслеживания качества работы

Когда работаешь с этим кодом, помни: это не просто парсер новостей, а интеллектуальная система анализа финансовой информации для принятия торговых решений.