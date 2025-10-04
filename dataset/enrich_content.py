import requests
from bs4 import BeautifulSoup
import pandas as pd
import time
import re
from datetime import datetime
from typing import List, Dict, Optional
from urllib.parse import urlparse
import warnings
import json

warnings.filterwarnings('ignore')

class NewsContentEnricher:
    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
        })
        
        # Словарь компаний для извлечения
        self.company_patterns = {
            'Apple': ['apple', 'iphone', 'ipad', 'mac', 'ios', 'tim cook'],
            'Tesla': ['tesla', 'elon musk', 'model s', 'model 3', 'model y', 'cybertruck'],
            'Microsoft': ['microsoft', 'windows', 'azure', 'office', 'xbox', 'satya nadella'],
            'Google': ['google', 'alphabet', 'youtube', 'android', 'chrome', 'search'],
            'Amazon': ['amazon', 'aws', 'alexa', 'prime', 'bezos', 'andy jassy'],
            'Meta': ['meta', 'facebook', 'instagram', 'whatsapp', 'metaverse', 'zuckerberg'],
            'Netflix': ['netflix', 'streaming', 'reed hastings'],
            'NVIDIA': ['nvidia', 'gpu', 'ai chip', 'jensen huang'],
            'AMD': ['amd', 'ryzen', 'radeon', 'su lisa'],
            'Salesforce': ['salesforce', 'crm', 'benioff']
        }
    
    def enrich_news_dataset(self, 
                           input_csv: str, 
                           output_csv: str = 'enriched_news_dataset.csv',
                           max_news: int = 100) -> pd.DataFrame:
        """Обогащение существующего датасета новостей контентом и HTML"""
        
        print("🚀 ОБОГАЩЕНИЕ ДАТАСЕТА НОВОСТЕЙ КОНТЕНТОМ")
        
        # 1. Загрузка существующего датасета
        print(f"\n📂 Загрузка {input_csv}...")
        df = pd.read_csv(input_csv)
        print(f"   ✅ Загружено {len(df)} новостей")
        
        # 2. Фильтрация новостей с URL
        df_with_urls = df[df['url'].notna() & (df['url'] != '') & (df['url'] != '#')].copy()
        print(f"   📝 Новостей с валидными URL: {len(df_with_urls)}")
        
        # 3. Ограничиваем количество для обработки
        if len(df_with_urls) > max_news:
            df_to_process = df_with_urls.head(max_news)
            print(f"   🎯 Будем обрабатывать первые {max_news} новостей")
        else:
            df_to_process = df_with_urls
            print(f"   🎯 Обрабатываем все {len(df_to_process)} новостей с URL")
        
        # 4. Добавляем новые колонки
        df_to_process['parsed_content'] = ''
        df_to_process['raw_html'] = ''
        df_to_process['extracted_companies'] = ''
        df_to_process['extracted_tickers'] = ''
        df_to_process['content_length'] = 0
        df_to_process['parsing_status'] = 'not_processed'
        df_to_process['parsing_timestamp'] = ''
        
        # 5. Обработка каждой новости
        successful = 0
        failed = 0
        
        for idx, row in df_to_process.iterrows():
            try:
                print(f"\n📰 [{successful + failed + 1}/{len(df_to_process)}] {row['ticker']} - {row['title'][:50]}...")
                
                parsed_data = self._parse_news_content(row)
                
                if parsed_data:
                    # Заполняем новые колонки
                    df_to_process.at[idx, 'parsed_content'] = parsed_data['content']
                    df_to_process.at[idx, 'raw_html'] = parsed_data['html']
                    df_to_process.at[idx, 'extracted_companies'] = json.dumps(parsed_data['companies'])
                    df_to_process.at[idx, 'extracted_tickers'] = json.dumps(parsed_data['tickers'])
                    df_to_process.at[idx, 'content_length'] = len(parsed_data['content'])
                    df_to_process.at[idx, 'parsing_status'] = 'success'
                    df_to_process.at[idx, 'parsing_timestamp'] = datetime.now().isoformat()
                    
                    successful += 1
                    print(f"   ✅ Успешно! Контент: {len(parsed_data['content'])} символов, HTML: {len(parsed_data['html'])} символов")
                else:
                    df_to_process.at[idx, 'parsing_status'] = 'failed'
                    df_to_process.at[idx, 'parsing_timestamp'] = datetime.now().isoformat()
                    failed += 1
                    print(f"   ❌ Не удалось спарсить")
                
                # Rate limiting
                time.sleep(1.5)
                
            except Exception as e:
                df_to_process.at[idx, 'parsing_status'] = f'error: {str(e)[:100]}'
                df_to_process.at[idx, 'parsing_timestamp'] = datetime.now().isoformat()
                failed += 1
                print(f"   ❌ Ошибка: {e}")
                continue
        
        # 6. Объединяем с оригинальным датасетом
        print(f"\n🔄 Объединение с оригинальным датасетом...")
        
        # Для необработанных новостей добавляем пустые колонки
        for col in ['parsed_content', 'raw_html', 'extracted_companies', 'extracted_tickers', 'content_length', 'parsing_status', 'parsing_timestamp']:
            if col not in df.columns:
                df[col] = ''
        
        # Обновляем обработанные строки
        df.update(df_to_process)
        
        # 7. Сохранение обогащенного датасета
        print(f"\n💾 Сохранение обогащенного датасета...")
        df.to_csv(output_csv, index=False)
        print(f"   ✅ Сохранено в {output_csv}")
        
        # 8. Статистика
        print(f"\n📊 СТАТИСТИКА ОБОГАЩЕНИЯ:")
        print(f"   Всего новостей в датасете: {len(df)}")
        print(f"   Обработано: {successful + failed}")
        print(f"   ✅ Успешно спарсено: {successful}")
        print(f"   ❌ Неудачно: {failed}")
        print(f"   📊 Процент успеха: {successful/(successful + failed)*100:.1f}%" if (successful + failed) > 0 else "   📊 Процент успеха: 0%")
        
        # Статистика по контенту
        parsed_rows = df[df['parsing_status'] == 'success']
        if len(parsed_rows) > 0:
            avg_content_length = parsed_rows['content_length'].mean()
            print(f"   📝 Средняя длина контента: {avg_content_length:.0f} символов")
            print(f"   🌐 Средняя длина HTML: {parsed_rows['raw_html'].str.len().mean():.0f} символов")
        
        return df
    
    def _parse_news_content(self, news_row) -> Optional[Dict]:
        """Парсинг содержимого одной новости"""
        try:
            url = news_row['url']
            
            # Определяем источник
            domain = urlparse(url).netloc.lower()
            
            if 'yahoo' in domain:
                return self._parse_yahoo_content(url, news_row)
            elif 'finviz' in domain:
                return self._parse_finviz_content(url, news_row)
            elif 'marketwatch' in domain:
                return self._parse_marketwatch_content(url, news_row)
            else:
                return self._parse_generic_content(url, news_row)
                
        except Exception as e:
            return None
    
    def _parse_yahoo_content(self, url: str, news_row) -> Optional[Dict]:
        """Парсинг Yahoo Finance"""
        try:
            response = self.session.get(url, timeout=15)
            response.raise_for_status()
            
            html = response.text
            soup = BeautifulSoup(html, 'html.parser')
            
            # Селекторы для Yahoo Finance
            content_selectors = [
                'div[data-module="ArticleBody"]',
                'div.caas-body',
                'div.article-wrap',
                'div.content-wrap'
            ]
            
            content = ""
            for selector in content_selectors:
                content_elem = soup.select_one(selector)
                if content_elem:
                    # Удаляем скрипты и стили
                    for script in content_elem(["script", "style"]):
                        script.decompose()
                    content = content_elem.get_text(separator='\n', strip=True)
                    break
            
            if not content:
                # Fallback - все параграфы
                paragraphs = soup.find_all('p')
                content = '\n'.join([p.get_text(strip=True) for p in paragraphs if len(p.get_text(strip=True)) > 30])
            
            # Извлекаем компании и тикеры
            companies, tickers = self._extract_entities(news_row['title'] + " " + content)
            
            return {
                'content': content,
                'html': html,
                'companies': companies,
                'tickers': tickers
            }
            
        except Exception as e:
            return None
    
    def _parse_finviz_content(self, url: str, news_row) -> Optional[Dict]:
        """Парсинг Finviz - часто без полного контента"""
        try:
            # Для Finviz используем summary как основной контент
            content = news_row.get('summary', news_row.get('title', ''))
            
            # Пытаемся получить HTML, но не критично
            html = ""
            try:
                response = self.session.get(url, timeout=10)
                html = response.text
            except:
                html = f"<html><body><p>{content}</p></body></html>"
            
            companies, tickers = self._extract_entities(content)
            
            return {
                'content': content,
                'html': html,
                'companies': companies,
                'tickers': tickers
            }
            
        except Exception as e:
            return None
    
    def _parse_marketwatch_content(self, url: str, news_row) -> Optional[Dict]:
        """Парсинг MarketWatch"""
        try:
            response = self.session.get(url, timeout=15)
            response.raise_for_status()
            
            html = response.text
            soup = BeautifulSoup(html, 'html.parser')
            
            # MarketWatch селекторы
            content_selectors = [
                'div.article__body',
                'div.articleBody',
                'div.region--primary',
                'div.content'
            ]
            
            content = ""
            for selector in content_selectors:
                content_elem = soup.select_one(selector)
                if content_elem:
                    for script in content_elem(["script", "style"]):
                        script.decompose()
                    content = content_elem.get_text(separator='\n', strip=True)
                    break
            
            if not content:
                paragraphs = soup.find_all('p')
                content = '\n'.join([p.get_text(strip=True) for p in paragraphs if len(p.get_text(strip=True)) > 30])
            
            companies, tickers = self._extract_entities(news_row['title'] + " " + content)
            
            return {
                'content': content,
                'html': html,
                'companies': companies,
                'tickers': tickers
            }
            
        except Exception as e:
            return None
    
    def _parse_generic_content(self, url: str, news_row) -> Optional[Dict]:
        """Универсальный парсер"""
        try:
            response = self.session.get(url, timeout=15)
            response.raise_for_status()
            
            html = response.text
            soup = BeautifulSoup(html, 'html.parser')
            
            # Универсальные селекторы
            content_selectors = [
                'article',
                'div.content',
                'div.article-content',
                'div.post-content',
                'div.entry-content',
                'div.main-content',
                'main'
            ]
            
            content = ""
            for selector in content_selectors:
                content_elem = soup.select_one(selector)
                if content_elem:
                    for script in content_elem(["script", "style", "nav", "header", "footer"]):
                        script.decompose()
                    content = content_elem.get_text(separator='\n', strip=True)
                    if len(content) > 200:  # Достаточно контента
                        break
            
            if not content or len(content) < 100:
                # Последняя попытка - все параграфы
                paragraphs = soup.find_all('p')
                content = '\n'.join([p.get_text(strip=True) for p in paragraphs if len(p.get_text(strip=True)) > 20])
            
            companies, tickers = self._extract_entities(news_row['title'] + " " + content)
            
            return {
                'content': content,
                'html': html,
                'companies': companies,
                'tickers': tickers
            }
            
        except Exception as e:
            return None
    
    def _extract_entities(self, text: str) -> tuple:
        """Извлечение компаний и тикеров"""
        text_lower = text.lower()
        found_companies = []
        found_tickers = set()
        
        # Поиск компаний
        for company, patterns in self.company_patterns.items():
            for pattern in patterns:
                if pattern in text_lower:
                    found_companies.append(company)
                    # Добавляем соответствующий тикер
                    ticker_mapping = {
                        'Apple': 'AAPL', 'Tesla': 'TSLA', 'Microsoft': 'MSFT',
                        'Google': 'GOOGL', 'Amazon': 'AMZN', 'Meta': 'META',
                        'Netflix': 'NFLX', 'NVIDIA': 'NVDA', 'AMD': 'AMD',
                        'Salesforce': 'CRM'
                    }
                    if company in ticker_mapping:
                        found_tickers.add(ticker_mapping[company])
                    break
        
        # Поиск прямых упоминаний тикеров
        ticker_pattern = r'\b([A-Z]{3,5})\b'
        potential_tickers = re.findall(ticker_pattern, text)
        known_tickers = {'AAPL', 'TSLA', 'MSFT', 'GOOGL', 'AMZN', 'META', 'NFLX', 'NVDA', 'AMD', 'CRM'}
        
        for ticker in potential_tickers:
            if ticker in known_tickers:
                found_tickers.add(ticker)
        
        return list(set(found_companies)), list(found_tickers)
    
    def create_analyze_hotness_sample(self, enriched_csv: str, output_file: str = 'sample_for_analyze_hotness.json'):
        """Создание примера для функции analyze_hotness из обогащенного CSV"""
        
        print(f"\n🎯 Создание примера для analyze_hotness...")
        
        df = pd.read_csv(enriched_csv)
        
        # Находим новость с хорошим контентом
        good_content = df[(df['parsing_status'] == 'success') & (df['content_length'] > 200)]
        
        if len(good_content) == 0:
            print("❌ Нет новостей с качественным контентом")
            return
        
        sample_row = good_content.iloc[0]
        
        # Создаем структуру для analyze_hotness
        sample_data = {
            "headline": sample_row['title'],
            "content": sample_row['parsed_content'],
            "source": sample_row['source'],
            "pub_time": sample_row['timestamp'],
            "companies": json.loads(sample_row['extracted_companies']) if sample_row['extracted_companies'] else [],
            "tickers": json.loads(sample_row['extracted_tickers']) if sample_row['extracted_tickers'] else [sample_row['ticker']]
        }
        
        # Сохраняем пример
        with open(output_file, 'w', encoding='utf-8') as f:
            json.dump(sample_data, f, indent=4, ensure_ascii=False)
        
        print(f"   ✅ Пример сохранен в {output_file}")
        print(f"   📝 Заголовок: {sample_data['headline'][:50]}...")
        print(f"   📄 Длина контента: {len(sample_data['content'])} символов")
        print(f"   🏢 Компании: {sample_data['companies']}")
        print(f"   📈 Тикеры: {sample_data['tickers']}")


# Использование
if __name__ == "__main__":
    enricher = NewsContentEnricher()
    
    # Обогащаем существующий датасет
    enriched_df = enricher.enrich_news_dataset(
        input_csv='data/volatility_analysis.csv',  # Ваш файл с новостями
        output_csv='data/enriched_news_with_content.csv',
        max_news=50  # Ограничиваем для тестирования
    )
    
    # # Создаем пример для analyze_hotness
    # enricher.create_analyze_hotness_sample(
    #     enriched_csv='data/enriched_news_with_content.csv',
    #     output_file='data/sample_for_analyze_hotness.json'
    # )
    
    print(f"\n🎉 ОБОГАЩЕНИЕ ЗАВЕРШЕНО!")
    print(f"   📄 Обогащенный CSV: enriched_news_with_content.csv")
    print(f"   🧪 Пример для тестов: sample_for_analyze_hotness.json")