from typing import Dict, List, Any, Optional
import re
import logging

logger = logging.getLogger(__name__)


def extract_comprehensive_entities(full_text: Optional[str], company_keywords: Dict[str, List[str]], sector_keywords: Dict[str, List[str]]) -> Dict[str, List[str]]:
    """Извлекает сущности из контента. Поддерживает тикеры, компании, сектора, страны, людей и числа."""
    text = (full_text or '').lower()

    entities = {
        'companies': [],
        'tickers': [],
        'sectors': [],
        'countries': [],
        'people': [],
        'numbers': []
    }

    # Тикеры
    ticker_patterns = [
        r'\b[A-Z]{1,5}\b(?=\s|$|,|\.)',
        r'\$[A-Z]{1,5}\b',
        r'\([A-Z]{1,5}\)'
    ]
    for pattern in ticker_patterns:
        found = re.findall(pattern, full_text or '')
        entities['tickers'].extend(found)

    # Компании
    for category, companies in company_keywords.items():
        for company in companies:
            if company.lower() in text:
                entities['companies'].append(company)

    # Сектора
    for sector, keywords in sector_keywords.items():
        for keyword in keywords:
            if keyword.lower() in text:
                entities['sectors'].append(sector)

    # Страны (короткий список)
    countries = ['usa', 'china', 'japan', 'germany', 'uk', 'france', 'india', 'brazil']
    for country in countries:
        if country in text:
            entities['countries'].append(country.upper())

    # Люди (упрощенно)
    people_patterns = [
        r'CEO\s+([A-Z][a-z]+\s+[A-Z][a-z]+)',
        r'President\s+([A-Z][a-z]+\s+[A-Z][a-z]+)',
        r'Chairman\s+([A-Z][a-z]+\s+[A-Z][a-z]+)'
    ]
    for pattern in people_patterns:
        found = re.findall(pattern, full_text or '')
        entities['people'].extend(found)

    # Числа
    number_patterns = [
        r'\$(\d+(?:\.\d+)?)\s*(?:billion|million|trillion)',
        r'(\d+(?:\.\d+)?%)',
        r'(\d+(?:,\d{3})*)\s*shares'
    ]
    for pattern in number_patterns:
        found = re.findall(pattern, full_text or '')
        entities['numbers'].extend(found)

    # Удаляем дубликаты
    for k in entities:
        entities[k] = list(set(entities[k]))

    logger.debug(f"📌 Extracted entities: { {k: len(v) for k,v in entities.items()} }")
    return entities
