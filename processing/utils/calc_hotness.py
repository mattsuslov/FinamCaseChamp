from typing import Dict, List, Any, Optional
from datetime import datetime
import logging

logger = logging.getLogger(__name__)

def calculate_comprehensive_hotness(full_text: Optional[str], published_dttm: Optional[datetime], entities: Dict[str, List[str]], financial_keywords: Dict[str, List[str]]) -> float:
    """Реализация расчёта hotness вынесена сюда.

    Параметры:
    - content: дикт с ключом 'full_text' и опционально 'published'
    - entities: результат извлечения сущностей
    - financial_keywords: словарь категорий финансовых ключевых слов (включая 'critical')
    """
    text = (full_text or '').lower()
    hotness = 0.0

    # 1. Критические события (0.4 максимум)
    for keyword in financial_keywords.get('critical', []):
        if keyword in text:
            hotness += 0.15
            logger.debug(f"🔥 Critical keyword '{keyword}' found: +0.15")

    # 2. Финансовые события (0.3 максимум)
    financial_score = 0.0
    for category, keywords in financial_keywords.items():
        if category != 'critical':
            for keyword in keywords:
                if keyword in text:
                    financial_score += 0.05
                    logger.debug(f"💰 Financial keyword '{keyword}' found: +0.05")
    hotness += min(financial_score, 0.3)

    # 3. Количество упоминаний компаний (0.2 максимум)
    company_score = min(len(entities.get('companies', [])) * 0.03, 0.2)
    hotness += company_score
    logger.debug(f"🏢 Company mentions: {len(entities.get('companies', []))} = +{company_score}")

    # 4. Количество тикеров (0.15 максимум)
    ticker_score = min(len(entities.get('tickers', [])) * 0.02, 0.15)
    hotness += ticker_score
    logger.debug(f"📊 Ticker mentions: {len(entities.get('tickers', []))} = +{ticker_score}")

    # 5. Временная свежесть (0.1 максимум)
    if published_dttm:
        try:
            # Поддерживаем ISO с Z
            hours_old = (datetime.now() - published_dttm.replace(tzinfo=None)).total_seconds() / 3600
            freshness_score = max(0.1 - (hours_old * 0.01), 0)
            hotness += freshness_score
            logger.debug(f"⏰ Freshness ({hours_old:.1f}h old): +{freshness_score:.3f}")
        except Exception:
            logger.debug("⚠️ Could not parse published time for freshness calculation")

    # 6. Числовые показатели (0.1 максимум)
    numbers_score = min(len(entities.get('numbers', [])) * 0.02, 0.1)
    hotness += numbers_score

    final_hotness = min(hotness, 1.0)
    logger.info(f"🔥 Final hotness calculation: {final_hotness:.3f}")
    return final_hotness
