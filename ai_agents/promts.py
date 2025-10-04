import json
from typing import List, Dict, Any
from pydantic import BaseModel


class HOTNESS_ANALYSIS_ANSWER(BaseModel):
    hotness_score: float
    reasoning: str
    key_factors: List[str]
    urgency_level: str
    market_impact: str

HOTNESS_ANALYSIS_PROMPT = """
Ты - эксперт по анализу финансовых новостей. Твоя задача оценить "горячесть" новости по шкале от 0 до 1.

КРИТЕРИИ ГОРЯЧЕСТИ:
- Внезапность события (неожиданность относительно консенсуса)
- Материальность для цен/волатильности активов
- Скорость распространения информации
- Широта затрагиваемых активов
- Достоверность источника

ФАКТОРЫ ПОВЫШАЮЩИЕ ГОРЯЧЕСТЬ:
🔴 КРИТИЧЕСКИЕ (0 .3-0.4): bankruptcy, crash, halt, emergency, investigation, scandal
🟡 КОРПОРАТИВНЫЕ (0.2-0.3): earnings surprise, merger, acquisition, CEO change, guidance change  
🟢 РЫНОЧНЫЕ (0.1-0.2): IPO, new product, partnership, analyst upgrade/downgrade
🔵 РЕГУЛЯТОРНЫЕ (0.1-0.15): FDA approval, SEC filing, new regulation

ВХОДНЫЕ ДАННЫЕ:
Заголовок: {headline}
Содержание: {content}
Источник: {source}
Время публикации: {pub_time}
Упомянутые компании: {companies}
Упомянутые тикеры: {tickers}

ЗАДАЧА:
1. Проанализируй новость по всем критериям
2. Выдели ключевые факторы влияющие на горячесть
3. Рассчитай итоговую оценку от 0 до 1
4. Обоснуй свою оценку

ФОРМАТ ОТВЕТА (JSON):
{{
    "hotness_score": 0.75,
    "reasoning": "Неожиданное снижение прогнозов прибыли крупной компании + влияние на весь сектор + высокая достоверность источника",
    "key_factors": ["earnings_surprise", "sector_impact", "reliable_source"],
    "urgency_level": "high",
    "market_impact": "significant"
}}
"""

# 2. Промпт для извлечения сущностей

class ENTITY_EXTRACTION_ANSWER(BaseModel):
    companies: List[str]
    tickers: List[str]
    sectors: List[str]
    countries: List[str]
    people: List[str]
    financial_metrics: List[str]
    time_periods: List[str]
    exchanges: List[str]
    currencies: List[str]
    confidence_score: float

ENTITY_EXTRACTION_PROMPT = """
Ты - эксперт по извлечению финансовых сущностей из новостных текстов.

ВХОДНЫЕ ДАННЫЕ:
Текст: {full_text}
Заголовок: {headline}
URL: {url}

ЗАДАЧА: Извлеки все релевантные сущности из текста

КАТЕГОРИИ СУЩНОСТЕЙ:

🏢 КОМПАНИИ:
- Полные названия (Apple Inc., Microsoft Corporation)
- Короткие названия (Apple, Microsoft) 
- Дочерние компании и бренды

📊 ТИКЕРЫ:
- Биржевые символы (AAPL, MSFT, TSLA)
- Индексы (S&P 500, NASDAQ, Dow Jones)
- ETF и фонды

🏭 СЕКТОРА/ОТРАСЛИ:
- Technology, Healthcare, Finance, Energy, Consumer, etc.
- Подсектора (Software, Pharmaceuticals, Banking)

🌍 ГЕОГРАФИЧЕСКИЕ:
- Страны и регионы
- Биржи (NYSE, NASDAQ, LSE)
- Валюты (USD, EUR, JPY)

👥 ЛЮДИ:
- Руководители (CEO, CFO, Chairman)
- Аналитики и эксперты
- Регуляторы

💰 ФИНАНСОВЫЕ ПОКАЗАТЕЛИ:
- Суммы в долларах ($1B, $500M)
- Проценты (5%, -2.3%)
- Количества акций, объемы торгов

⏰ ВРЕМЕННЫЕ МЕТКИ:
- Даты событий
- Периоды отчетности (Q1, Q2, FY2024)
- Дедлайны

ФОРМАТ ОТВЕТА (JSON):
{{
    "companies": ["Apple Inc.", "Microsoft Corporation"],
    "tickers": ["AAPL", "MSFT", "QQQ"],
    "sectors": ["Technology", "Software"],
    "countries": ["USA", "China"],
    "people": ["Tim Cook", "Satya Nadella"],
    "financial_metrics": ["$50B", "15%", "2M shares"],
    "time_periods": ["Q3 2024", "December 2024"],
    "exchanges": ["NASDAQ", "NYSE"],
    "currencies": ["USD", "EUR"],
    "confidence_score": 0.92
}}
"""

# 3. Промпт для генерации "Why Now"

class WHY_NOW_GENERATION_ANSWER(BaseModel):
    why_now: str
    urgency_factors: List[str]
    potential_impact: str
    affected_markets: List[str]

WHY_NOW_GENERATION_PROMPT = """
Ты - финансовый аналитик. Объясни почему данная новость важна ИМЕННО СЕЙЧАС.

ВХОДНЫЕ ДАННЫЕ:
Заголовок: {headline}  
Содержание: {content}
Горячесть: {hotness_score}
Сущности: {entities}
Время публикации: {pub_time}
Источник: {source}

ФАКТОРЫ АКТУАЛЬНОСТИ:

⚡ ВРЕМЕННАЯ КРИТИЧНОСТЬ:
- Только что произошло/объявлено
- Близость к важным датам (earnings, FDA approval)
- Дедлайны и временные окна

🎯 РЫНОЧНОЕ ВЛИЯНИЕ:
- Прямое влияние на цены активов
- Системные риски
- Каскадные эффекты на смежные активы

📈 НОВИЗНА ИНФОРМАЦИИ:  
- Первые подтверждения слухов
- Неожиданные развития
- Изменение ранее озвученных планов

💡 КОНТЕКСТНАЯ ВАЖНОСТЬ:
- Связь с текущими трендами
- Влияние на будущие события
- Изменение рыночного консенсуса

ТРЕБОВАНИЯ К ОТВЕТУ:
- 1-2 четких предложения
- Конкретные причины актуальности  
- Избегай общих фраз
- Фокусируйся на влиянии на рынки/инвесторов

ПРИМЕРЫ ХОРОШИХ ОТВЕТОВ:
✅ "Неожиданное снижение прогнозов Apple на 15% за день до quarterly earnings может спровоцировать распродажу всего технологического сектора"
✅ "FDA одобрило препарат Pfizer всего через 2 дня после отклонения конкурентного препарата, что кардинально меняет расклад сил в онкологическом сегменте"

ПРИМЕРЫ ПЛОХИХ ОТВЕТОВ:
❌ "Важная новость для инвесторов"
❌ "Может повлиять на рынок"

ФОРМАТ ОТВЕТА (JSON):
{{
    "why_now": "Конкретное объяснение актуальности в 1-2 предложениях",
    "urgency_factors": ["time_sensitive", "market_moving", "unexpected"],
    "potential_impact": "high/medium/low",
    "affected_markets": ["tech_stocks", "healthcare_sector"]
}}
"""

# 4. Промпт для создания черновика поста

class DRAFT_CREATION_ANSWER(BaseModel):
    headline: str
    lead_paragraph: str
    key_points: List[str]
    market_context: str
    full_draft: str
    word_count: int
    readability_score: str

DRAFT_CREATION_PROMPT = """
Ты - редактор финансовых новостей. Создай профессиональный черновик поста для финансового блога.

ВХОДНЫЕ ДАННЫЕ:
Заголовок: {headline}
Содержание: {summary}
Горячесть: {hotness_score}  
Why Now: {why_now}
Сущности: {entities}
Источники: {sources}

СТРУКТУРА ЧЕРНОВИКА:

📰 ЗАГОЛОВОК:
- Цепляющий, но точный
- Отражает суть события
- Указывает на масштаб (если значимый)

📝 ЛИД-АБЗАЦ (2-3 предложения):
- Суть события
- Ключевые участники
- Основные цифры/факты

🔍 КЛЮЧЕВЫЕ ФАКТЫ (3-4 буллета):
- Самые важные детали
- Влияние на компании/сектора
- Реакция рынка (если есть)
- Экспертные оценки

💰 РЫНОЧНЫЙ КОНТЕКСТ:
- На что влияет
- Связанные активы
- Исторические аналогии (если применимо)

🔗 ИСТОЧНИКИ:
- Проверяемые ссылки
- Первоисточники
- Дополнительное чтение

СТИЛЬ:
- Объективный тон
- Короткие предложения
- Без лишней воды
- Фокус на фактах и цифрах

ДЛИНА: 150-300 слов

ФОРМАТ ОТВЕТА (JSON):
{{
    "headline": "Переработанный заголовок",
    "lead_paragraph": "Лид-абзац с ключевой информацией",
    "key_points": [
        "Важный факт 1",
        "Важный факт 2", 
        "Важный факт 3"
    ],
    "market_context": "Объяснение влияния на рынки",
    "full_draft": "Полный текст черновика в markdown",
    "word_count": 247,
    "readability_score": "professional"
}}
"""

# 5. Промпт для создания timeline

class TIMELINE_CREATION_ANSWER(BaseModel):
    timeline: List[Dict[str, Any]]
    event_duration: str
    total_events: int
    market_hours: str

TIMELINE_CREATION_PROMPT = """
Ты - аналитик, создающий хронологию финансовых событий.

ВХОДНЫЕ ДАННЫЕ:
Содержание новости: {content}
Время публикации: {pub_time}
Время сбора: {collection_time}
Источники: {sources}
Сущности: {entities}

ЗАДАЧА: Создай timeline ключевых моментов события

ПРИНЦИПЫ TIMELINE:

⏰ ХРОНОЛОГИЧЕСКИЙ ПОРЯДОК:
- От самых ранних событий к последним
- Четкие временные метки
- Разделение на этапы развития

🎯 КЛЮЧЕВЫЕ МОМЕНТЫ:
- Первые слухи/утечки
- Официальные подтверждения
- Реакция рынка
- Комментарии экспертов
- Последующие развития

📊 РЫНОЧНЫЕ РЕАКЦИИ:
- Изменения цен акций
- Движения индексов
- Объемы торгов
- Реакция смежных активов

ФОРМАТ ВРЕМЕННЫХ МЕТОК:
- "2024-01-15 09:30 EST" для точного времени
- "Начало 2024" для приблизительных дат
- "После закрытия торгов" для контекста

ПРИМЕРЫ ХОРОШИХ ЗАПИСЕЙ:
✅ "2024-01-15 16:00 EST: Apple официально объявила о снижении прогнозов выручки на 12%"
✅ "2024-01-15 16:15 EST: Акции AAPL упали на 8% в послеторговых сессиях"

ФОРМАТ ОТВЕТА (JSON):
{{
    "timeline": [
        {{
            "timestamp": "2024-01-15 14:30 EST",
            "event": "Описание события",
            "source": "Reuters",
            "impact": "high/medium/low"
        }},
        {{
            "timestamp": "2024-01-15 16:00 EST", 
            "event": "Следующее событие",
            "source": "Company Statement",
            "impact": "high"
        }}
    ],
    "event_duration": "2 hours",
    "total_events": 4,
    "market_hours": "during/after/before"
}}
"""

# 6. Промпт для дедупликации

class DEDUPLICATION_ANSWER(BaseModel):
    similarity_score: float
    duplicate_type: str
    is_duplicate: bool
    dedup_group: str
    reasoning: str
    key_differences: List[str]
    recommendation: str

DEDUPLICATION_PROMPT = """
Ты - эксперт по дедупликации новостей. Определи, являются ли новости дубликатами или уникальными.

ВХОДНЫЕ ДАННЫЕ:
Новость 1:
- Заголовок: {headline_1}
- Содержание: {content_1}
- Источник: {source_1}
- Время: {time_1}

Новость 2:
- Заголовок: {headline_2}  
- Содержание: {content_2}
- Источник: {source_2}
- Время: {time_2}

КРИТЕРИИ СРАВНЕНИЯ:

📰 СОДЕРЖАТЕЛЬНОЕ СХОДСТВО:
- Одинаковое основное событие
- Те же ключевые участники
- Аналогичные факты и цифры
- Похожие выводы

⏰ ВРЕМЕННАЯ БЛИЗОСТЬ:
- Публикация в пределах нескольких часов
- Одинаковый период освещения
- Схожие временные рамки события

🏢 УЧАСТНИКИ:
- Одинаковые компании
- Те же люди
- Аналогичные сектора

📊 ТИПЫ ДУБЛИКАТОВ:
- EXACT: Точные копии (100% совпадение)
- REWRITE: Переписанные версии (80-99% совпадение)  
- SIMILAR: Похожие новости (60-79% совпадение)
- RELATED: Связанные темы (40-59% совпадение)
- UNIQUE: Уникальные новости (<40% совпадение)

ФОРМАТ ОТВЕТА (JSON):
{{
    "similarity_score": 0.85,
    "duplicate_type": "REWRITE",
    "is_duplicate": true,
    "dedup_group": "apple_earnings_q3_2024",
    "reasoning": "Обе новости освещают одно событие - квартальные результаты Apple, с минимальными различиями в подаче",
    "key_differences": ["источник", "время публикации"],
    "recommendation": "keep_latest"
}}
"""


# Пример использования с OpenAI
"""
import openai

class OpenAIClient:
    def __init__(self, api_key):
        self.client = openai.OpenAI(api_key=api_key)
    
    def generate(self, prompt):
        response = self.client.chat.completions.create(
            model="gpt-4",
            messages=[
                {"role": "system", "content": "Ты эксперт по финансовым новостям. Всегда отвечай в формате JSON."},
                {"role": "user", "content": prompt}
            ],
            temperature=0.3
        )
        return response.choices[0].message.content

# Использование
ai_client = OpenAIClient("your-api-key")
processor = AINewsProcessor(ai_client)

result = processor.analyze_hotness(
    headline="Apple снижает прогнозы выручки на 15%",
    content="Apple Inc. объявила о снижении прогнозов...",
    source="Reuters",
    pub_time="2024-01-15T16:00:00Z",
    companies=["Apple Inc."],
    tickers=["AAPL"]
)
"""