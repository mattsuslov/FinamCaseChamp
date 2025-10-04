import json
import random
from ai_agents.gemini import AIGeminiClient
from processing.ai_processor import AINewsProcessor

if __name__ == "__main__":
    # Загрузка новостей из файла
    with open("latest_moex_news.json", "r", encoding="utf-8") as f:
        news_list = json.load(f)

    print(f"🔄 Всего новостей: {len(news_list)}")
    if not news_list:
        print("❌ Нет новостей для обработки!")
        exit(1)

    selected_news = news_list[0]
    print(f"🎯 Выбрана новость: {selected_news['title'][:80]}...")

    # Инициализация AI-клиента и процессора
    ai_client = AIGeminiClient(api_key="AIzaSyDi2aOlVDtE1KzrnQp-N8ikVUJJgG-Nwjs")
    processor = AINewsProcessor(ai_client)

    # 1. Извлечение компаний и тикеров
    entities_result = processor.extract_entities(
        full_text=selected_news.get("summary", ""),
        headline=selected_news.get("title", ""),
        url=selected_news.get("link", "")
    )
    companies = getattr(entities_result, "entities", {}).get("companies", [])
    tickers = getattr(entities_result, "entities", {}).get("tickers", [])
    print(f"🏢 Компании: {companies}")
    print(f"💹 Тикеры: {tickers}")

    # 2. Процессинг hotness
    hotness_result = processor.analyze_hotness(
        headline=selected_news.get("title", ""),
        content=selected_news.get("summary", ""),
        source=selected_news.get("source", ""),
        pub_time=selected_news.get("published", ""),
        companies=companies,
        tickers=tickers
    )
    print(f"✅ Горячесть: {getattr(hotness_result, 'hotness_score', None)}")

    # 3. Формирование черновика
    draft_result = processor.create_draft(
        headline=selected_news.get("title", ""),
        summary=selected_news.get("summary", "")[:200],
        hotness_score=getattr(hotness_result, "hotness_score", 50),
        why_now=getattr(hotness_result, "why_now", ""),
        entities=getattr(entities_result, "entities", {}),
        sources=[selected_news.get("source", "")]
    )
    print(f"📝 Черновик: {getattr(draft_result, 'draft', '')[:80]}...")

    # 4. Сохраняем все результаты в JSON
    output = {
        "selected_news": selected_news,
        "entities": entities_result.model_dump() if hasattr(entities_result, "model_dump") else {},
        "hotness": hotness_result.model_dump() if hasattr(hotness_result, "model_dump") else {},
        "draft": draft_result.model_dump() if hasattr(draft_result, "model_dump") else {}
    }
    with open("selected_news_full_result.json", "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, indent=4)
    print("💾 Все результаты сохранены в selected_news_full_result.json")
