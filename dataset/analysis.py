import numpy as np
import pandas as pd
from scipy import stats
import yfinance as yf
from datetime import datetime, timedelta
import warnings

warnings.filterwarnings('ignore')

class FixedVolatilityAnalyzer:
    def get_moex_history(self, ticker, start_date, end_date):
        """Загрузка исторических цен с MOEX (дневные свечи)"""
        import requests
        import pandas as pd
        base_url = f'https://iss.moex.com/iss/history/engines/stock/markets/shares/securities/{ticker}.json'
        params = {
            'from': start_date.strftime('%Y-%m-%d'),
            'till': end_date.strftime('%Y-%m-%d'),
            'interval': 24,
            'history.columns': 'TRADEDATE,CLOSE'
        }
        try:
            r = requests.get(base_url, params=params, timeout=20)
            r.raise_for_status()
            data = r.json()
            rows = data.get('history', {}).get('data', [])
            columns = data.get('history', {}).get('columns', [])
            df = pd.DataFrame(rows, columns=columns)
            df['TRADEDATE'] = pd.to_datetime(df['TRADEDATE'])
            df = df.set_index('TRADEDATE')
            df = df.sort_index()
            return df['CLOSE']
        except Exception as e:
            print(f"   ❌ MOEX error for {ticker}: {e}")
            return pd.Series(dtype=float)
    def __init__(self):
        pass
    
    def analyze_historical_news_smart(self, 
                                    news_dataset_file: str,
                                    output_file: str = 'fixed_volatility_analysis.csv') -> pd.DataFrame:
        """Умный анализ с выбором подходящих по времени новостей"""
        
        print("🚀 ИСПРАВЛЕННЫЙ АНАЛИЗ ИМПУЛЬСА ВОЛАТИЛЬНОСТИ")
        
        # 1. Загрузка датасета
        print(f"\n📂 Загрузка {news_dataset_file}...")
        news_df = pd.read_csv(news_dataset_file)
        news_df['timestamp'] = pd.to_datetime(news_df['timestamp'])
        # Normalize timestamps to UTC-aware to avoid tz-naive / tz-aware comparison errors
        try:
            if pd.api.types.is_datetime64tz_dtype(news_df['timestamp']):
                news_df['timestamp'] = news_df['timestamp'].dt.tz_convert('UTC')
            else:
                news_df['timestamp'] = news_df['timestamp'].dt.tz_localize('UTC')
        except Exception:
            # Fallback: ensure UTC-aware where possible
            try:
                news_df['timestamp'] = news_df['timestamp'].dt.tz_localize('UTC')
            except Exception:
                pass
        print(f"   ✅ Загружено {len(news_df)} новостей")
        
        # 2. Анализ временного распределения
        print(f"\n📅 Анализ временного распределения новостей:")
        news_df['date'] = news_df['timestamp'].dt.date
        date_counts = news_df['date'].value_counts().sort_index()
        
        for date, count in date_counts.head(10).items():
            print(f"   {date}: {count} новостей")
        
        # 3. Выбираем новости, которые НЕ от 1 октября
        cutoff_date = pd.to_datetime('2025-10-01').tz_localize('UTC')
        old_news = news_df[news_df['timestamp'] < cutoff_date].copy()

        print(f"\n🔍 Фильтрация новостей:")
        print(f"   Всего новостей: {len(news_df)}")
        print(f"   Новостей до 4 октября: {len(old_news)}")
        
        if len(old_news) == 0:
            print("❌ Нет новостей подходящего возраста!")
            return pd.DataFrame()
        
        # 4. Берем выборку для анализа (самые свежие из старых)
        old_news = old_news.sort_values('timestamp', ascending=False)
        sample_news = old_news.sample(n=min(500, len(old_news)), random_state=42)  # Случайная выборка до 100
        
        print(f"   Выбрано для анализа: {len(sample_news)} новостей")
        print(f"   Временной диапазон: {sample_news['timestamp'].min()} - {sample_news['timestamp'].max()}")
        
        # 5. Анализ каждой новости
        results = []
        successful = 0
        
        for idx, news in sample_news.iterrows():
            if successful >= 50:  # Ограничиваем для первого теста
                break
                
            ticker = news['ticker']
            news_time = news['timestamp']
            # compute age in days using UTC-aware now
            days_old = (pd.Timestamp.now(tz='UTC') - pd.to_datetime(news_time)).days
            
            print(f"\n📰 {ticker} - {news_time} (возраст: {days_old} дней)")
            
            # Получаем ценовые данные
            try:
                extended_start = news_time - timedelta(days=10)
                extended_end = news_time + timedelta(days=5)
                prices = self.get_moex_history(ticker, extended_start, extended_end)
                if prices.empty or len(prices) < 10:
                    print(f"   ❌ Недостаточно данных: {len(prices)} точек (MOEX)")
                    continue
                print(f"   ✅ Загружено {len(prices)} точек (MOEX)")
                print(f"   📊 Диапазон: {prices.index.min()} - {prices.index.max()}")
                # Расчет импульса
                impulse = self._calculate_volatility_impulse(prices, news_time)
                if impulse:
                    print(f"   🎯 Импульс: {impulse['impulse_ratio']:.3f}")
                    result = {
                        **news.to_dict(),
                        **impulse,
                        'price_data_points': len(prices),
                        'data_interval': '1d',
                        'news_age_days': days_old
                    }
                    results.append(result)
                    successful += 1
                else:
                    print(f"   ❌ Не удалось рассчитать импульс")
            except Exception as e:
                print(f"   ❌ Ошибка: {e}")
                continue
        
        # 6. Сохранение результатов
        if results:
            final_df = pd.DataFrame(results)
            final_df.to_csv(output_file, index=False)
            
            print(f"\n✅ УСПЕХ!")
            print(f"   Проанализировано: {len(final_df)} новостей")
            print(f"   Средний импульс: {final_df['impulse_ratio'].mean():.3f}")
            print(f"   Файл: {output_file}")
            
            # Топ результаты
            print(f"\n🔥 ТОП-5 ПО ИМПУЛЬСУ:")
            top_impulse = final_df.nlargest(5, 'impulse_ratio')
            for _, row in top_impulse.iterrows():
                print(f"   • {row['ticker']} ({row['impulse_ratio']:.2f}): {row['title'][:50]}...")
            
            return final_df
        else:
            print("❌ Не удалось обработать ни одной новости")
            return pd.DataFrame()
    
    def _calculate_volatility_impulse(self, prices, news_timestamp, 
                                    pre_window_hours=24, post_window_hours=6):
        """Расчет импульса волатильности"""
        try:
            news_time = pd.to_datetime(news_timestamp)
            # Приводим к tz-naive для сравнения с индексом MOEX
            if hasattr(news_time, 'tz_localize') or getattr(news_time, 'tzinfo', None):
                news_time = news_time.tz_localize(None) if news_time.tzinfo else news_time
            # Адаптивные окна в зависимости от интервала данных
            time_diff = prices.index[1] - prices.index[0]
            if time_diff > timedelta(hours=12):  # Дневные данные
                pre_window_hours = 24 * 7  # 7 дней
                post_window_hours = 24 * 2  # 2 дня
                # Округляем news_time до даты
                news_date = news_time.date()
                pre_start = news_date - timedelta(days=7)
                post_end = news_date + timedelta(days=2)
                # Индекс цен — даты
                idx_dates = prices.index.date
                pre_prices = prices[(idx_dates >= pre_start) & (idx_dates < news_date)]
                post_prices = prices[(idx_dates >= news_date) & (idx_dates <= post_end)]
            else:
                pre_start = news_time - timedelta(hours=pre_window_hours)
                post_end = news_time + timedelta(hours=post_window_hours)
                pre_prices = prices[(prices.index >= pre_start) & (prices.index < news_time)]
                post_prices = prices[(prices.index >= news_time) & (prices.index <= post_end)]
            print(f"      ДО: {len(pre_prices)} точек, ПОСЛЕ: {len(post_prices)} точек")
            if len(pre_prices) < 3:
                print(f"      [DEBUG] Мало точек ДО: {len(pre_prices)} < 3")
                return None
            if len(post_prices) < 2:
                print(f"      [DEBUG] Мало точек ПОСЛЕ: {len(post_prices)} < 2")
                return None
            # Расчет доходностей и волатильностей
            pre_returns = pre_prices.pct_change().dropna()
            post_returns = post_prices.pct_change().dropna()
            print(f"      [DEBUG] pre_returns: {pre_returns.values}")
            print(f"      [DEBUG] post_returns: {post_returns.values}")
            if len(pre_returns) < 2:
                print(f"      [DEBUG] Мало доходностей ДО: {len(pre_returns)} < 2")
                return None
            if len(post_returns) < 1:
                print(f"      [DEBUG] Мало доходностей ПОСЛЕ: {len(post_returns)} < 1")
                return None
            pre_vol = pre_returns.std()
            post_vol = post_returns.std()
            print(f"      [DEBUG] pre_vol: {pre_vol}, post_vol: {post_vol}")
            if pd.isna(pre_vol) or pd.isna(post_vol):
                print(f"      [DEBUG] NaN волатильность")
                return None
            if pre_vol <= 0:
                print(f"      [DEBUG] Нулевая/отрицательная волатильность ДО: {pre_vol}")
                return None
            impulse_ratio = post_vol / pre_vol
            return {
                'impulse_ratio': impulse_ratio,
                'pre_volatility': pre_vol,
                'post_volatility': post_vol,
                'pre_periods': len(pre_returns),
                'post_periods': len(post_returns)
            }
        except Exception as e:
            print(f"      [DEBUG] Exception: {e}")
            return None


# Использование
if __name__ == "__main__":
    analyzer = FixedVolatilityAnalyzer()
    
    result = analyzer.analyze_historical_news_smart(
        news_dataset_file='data/001_raw_news_hist.csv',
        output_file='data/volatility_analysis.csv'
    )
    
    print(f"\n🎉 Анализ завершен!")