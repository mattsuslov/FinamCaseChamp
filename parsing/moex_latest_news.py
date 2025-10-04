import xml.etree.ElementTree as ET
from datetime import datetime
import requests
import json
import logging
from typing import List, Dict, Optional

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class MoexLatestNewsCollector:
    def __init__(self, rss_url: str = 'https://www.moex.com/export/news.aspx?cat=100'):
        self.rss_url = rss_url
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        })

    def get_latest_news_from_rss(self) -> List[Dict]:
        """Парсит RSS Московской Биржи, поддерживает description, content:encoded, guid, pubDate"""
        all_news = []
        try:
            logger.info(f"📡 Fetching MOEX RSS: {self.rss_url}")
            resp = self.session.get(self.rss_url, timeout=20)
            resp.raise_for_status()
            root = ET.fromstring(resp.content)
            ns = {'content': 'http://purl.org/rss/1.0/modules/content/'}
            channel = root.find('channel')
            if channel is None:
                logger.warning(f"⚠️ No <channel> found in RSS: {self.rss_url}")
                return []
            items = channel.findall('item')
            logger.info(f"📰 Found {len(items)} news items in MOEX RSS feed")
            for item in items:
                try:
                    title = item.findtext('title', '')
                    link = item.findtext('link', '')
                    pubDate = item.findtext('pubDate', '')
                    description = item.findtext('description', '')
                    guid = item.findtext('guid', '')
                    content_encoded = item.find('content:encoded', ns)
                    full_content = content_encoded.text if content_encoded is not None else ''
                    news_item = {
                        'id': guid or link,
                        'title': title,
                        'summary': description,
                        'content': full_content,
                        'link': link,
                        'published': pubDate,
                        'collection_method': 'rss',
                        'collection_timestamp': datetime.now().isoformat(),
                    }
                    all_news.append(news_item)
                except Exception as e:
                    logger.error(f"❌ Error processing MOEX RSS item: {e}")
        except Exception as e:
            logger.error(f"❌ Error fetching MOEX RSS feed: {e}")
        logger.info(f"✅ Total news items from MOEX RSS: {len(all_news)}")
        return all_news

    def save_to_json(self, news: List[Dict], filename: str = 'latest_moex_news.json'):
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(news, f, ensure_ascii=False, indent=4)
        logger.info(f"💾 Saved {len(news)} news items to {filename}")

if __name__ == "__main__":
    collector = MoexLatestNewsCollector()
    news = collector.get_latest_news_from_rss()
    collector.save_to_json(news)

    collector2 = MoexLatestNewsCollector('https://www.moex.com/export/news.aspx?cat=104')
    news = collector2.get_latest_news_from_rss()
    collector2.save_to_json(news, "latest_moex_news_2.json")
    
