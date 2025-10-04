import os
import requests
import json
import logging
from datetime import datetime
from typing import List, Dict, Optional

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class AlphaVantageNewsCollector:
    def __init__(self, api_key: Optional[str] = None):
        self.api_key = api_key or os.getenv('ALPHA_VANTAGE_API_KEY')
        if not self.api_key:
            raise ValueError('Alpha Vantage API key not set!')
        self.base_url = 'https://www.alphavantage.co/query'
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        })

    def get_latest_news(self, tickers: List[str] = None) -> List[Dict]:
        """Получает новости через Alpha Vantage NEWS_SENTIMENT API"""
        all_news = []
        params = {
            'function': 'NEWS_SENTIMENT',
            'apikey': self.api_key
        }
        if tickers:
            params['tickers'] = ','.join(tickers)
        try:
            logger.info(f"🔍 Fetching news from Alpha Vantage API for tickers: {tickers or 'ALL'}")
            resp = self.session.get(self.base_url, params=params, timeout=20)
            resp.raise_for_status()
            data = resp.json()
            feed = data.get('feed', [])
            logger.info(f"📰 Found {len(feed)} news items in Alpha Vantage feed")
            for item in feed:
                try:
                    news_item = {
                        'id': item.get('uuid', ''),
                        'title': item.get('title', ''),
                        'summary': item.get('summary', ''),
                        'content': item.get('summary', ''),
                        'link': item.get('url', ''),
                        'published': item.get('time_published', ''),
                        'source': item.get('source', ''),
                        'tickers': item.get('ticker_sentiment', []),
                        'collection_method': 'alpha_vantage',
                        'collection_timestamp': datetime.now().isoformat(),
                    }
                    all_news.append(news_item)
                except Exception as e:
                    logger.error(f"❌ Error processing Alpha Vantage news item: {e}")
        except Exception as e:
            logger.error(f"❌ Error fetching Alpha Vantage news: {e}")
        logger.info(f"✅ Total news items from Alpha Vantage: {len(all_news)}")
        return all_news

    def save_to_json(self, news: List[Dict], filename: str = 'latest_alpha_vantage_news.json'):
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(news, f, ensure_ascii=False, indent=4)
        logger.info(f"💾 Saved {len(news)} news items to {filename}")

if __name__ == "__main__":
    # Можно указать тикеры, например: ['AAPL', 'MSFT']
    collector = AlphaVantageNewsCollector(api_key='SAKA508T07OFN66C')
    news = collector.get_latest_news()
    collector.save_to_json(news)
