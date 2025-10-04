import pandas as pd
from ai_agents.gemini import AIGeminiClient
from processing.ai_processor import AINewsProcessor
from pydantic import BaseModel
from datetime import datetime
import time

ai_client = AIGeminiClient(api_key="AIzaSyB2PnFGijMvMBu7woP2nttliRA9lQq4J78")

processor = AINewsProcessor(ai_client)

news_article = {
    "headline": "Apple Reports Q3 2024 Earnings",
    "content": "Apple Inc. announced its earnings for the third quarter of 2024, reporting a revenue of $81.8 billion, up 1% year-over-year. The company's net income was $19.9 billion, or $1.24 per diluted share, compared to $20.7 billion, or $1.28 per diluted share, in the same quarter last year. The results were driven by strong sales of iPhone and services, partially offset by a decline in iPad and Mac sales.",
    "source": "Reuters",
    "pub_time": "2024-07-30T21:30:00Z",
    "companies": ["Apple Inc."],
    "tickers": ["AAPL"]
}

def test_analyze_hotness():
    result: BaseModel = processor.analyze_hotness(
        headline=news_article["headline"],
        content=news_article["content"],
        source=news_article["source"],
        pub_time=news_article["pub_time"],
        companies=news_article["companies"],
        tickers=news_article["tickers"]
    )
    with open("test_output_analyze_hotness.json", "w", encoding="utf-8") as f:
        f.write(result.model_dump_json(indent=4))
    assert hasattr(result, 'hotness_score') and 0 <= result.hotness_score <= 100

def test_generate_why_now():
    result: BaseModel = processor.generate_why_now(
        headline=news_article["headline"],
        content=news_article["content"],
        hotness_score=news_article.get("hotness_score", 50),
        entities=news_article.get("entities", {}),
        pub_time=news_article["pub_time"],
        source=news_article["source"]
    )
    with open("test_output_generate_why_now.json", "w", encoding="utf-8") as f:
        f.write(result.model_dump_json(indent=4))
    # assert hasattr(result, 'why_now') and result.why_now is not None

def test_extract_entities():
    result: BaseModel = processor.extract_entities(
        full_text=news_article["content"],
        headline=news_article["headline"],
        url="https://example.com/news"
    )
    with open("test_output_extract_entities.json", "w", encoding="utf-8") as f:
        f.write(result.model_dump_json(indent=4))
    # assert hasattr(result, 'entities') and isinstance(result.entities, dict)

def test_create_draft():
    result: BaseModel = processor.create_draft(
        headline=news_article["headline"],
        summary=news_article["content"][:200],
        hotness_score=news_article.get("hotness_score", 50),
        why_now=news_article.get("why_now", ""),
        entities=news_article.get("entities", {}),
        sources=[news_article["source"]]
    )
    with open("test_output_create_draft.json", "w", encoding="utf-8") as f:
        f.write(result.model_dump_json(indent=4))
    # assert hasattr(result, 'draft') and isinstance(result.draft, str)

def test_create_timeline():
    result: BaseModel = processor.create_timeline(
        content=news_article["content"],
        pub_time=news_article["pub_time"],
        collection_time=datetime.now().isoformat(),
        sources=[news_article["source"]],
        entities=news_article.get("entities", {})
    )
    with open("test_output_create_timeline.json", "w", encoding="utf-8") as f:
        f.write(result.model_dump_json(indent=4))
    # assert hasattr(result, 'timeline') and isinstance(result.timeline, list)

def test_check_duplication():
    result: BaseModel = processor.check_duplication(
        headline_1=news_article["headline"],
        content_1=news_article["content"],
        source_1=news_article["source"],
        time_1=news_article["pub_time"],
        headline_2="Apple Reports Q3 2024 Earnings",
        content_2="Apple Inc. announced its earnings for the third quarter of 2024...",
        source_2="Reuters",
        time_2="2024-07-30T21:30:00Z"
    )
    with open("test_output_check_duplication.json", "w", encoding="utf-8") as f:
        f.write(result.model_dump_json(indent=4))
    # assert hasattr(result, 'is_duplicate')


timings = {}

start = time.perf_counter()
test_analyze_hotness()
timings['analyze_hotness'] = time.perf_counter() - start

start = time.perf_counter()
test_generate_why_now()
timings['generate_why_now'] = time.perf_counter() - start

start = time.perf_counter()
test_extract_entities()
timings['extract_entities'] = time.perf_counter() - start

start = time.perf_counter()
test_create_draft()
timings['create_draft'] = time.perf_counter() - start

start = time.perf_counter()
test_create_timeline()
timings['create_timeline'] = time.perf_counter() - start

start = time.perf_counter()
test_check_duplication()
timings['check_duplication'] = time.perf_counter() - start


# Сохраняем тайминги в CSV, не удаляя старые строки
csv_path = "test_timings.csv"
import os
from datetime import datetime as dt

row = {"run_time": dt.now().isoformat()}
row.update(timings)

if os.path.exists(csv_path):
    df = pd.read_csv(csv_path)
    df = pd.concat([df, pd.DataFrame([row])], ignore_index=True)
else:
    df = pd.DataFrame([row])
df.to_csv(csv_path, index=False)
print("Test timings (seconds):", timings)