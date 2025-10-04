python dataset/news_collection.py

mv ru_news.csv data/001_raw_news_hist.csv

python dataset/analysis.py

python dataset/enrich_content.py

python benchmark_hotness.py
