import pandas as pd
import numpy as np
import json
from typing import Dict, Any, Optional
from datetime import datetime
from scipy.stats import pearsonr, spearmanr
import matplotlib.pyplot as plt
import seaborn as sns
from pydantic import BaseModel
import warnings
from processing.ai_processor import AINewsProcessor
from ai_agents.gemini import AIGeminiClient
warnings.filterwarnings('ignore')

class NewsHotnessAnalyzer:
    def __init__(self, processor: AINewsProcessor=None):
        # Используйте ваш реальный processor вместо MockProcessor
        self.processor = processor
    
    def analyze_all_news_hotness(self, 
                                enriched_csv: str,
                                output_csv: str = 'news_with_hotness_analysis.csv',
                                max_news: int = None) -> pd.DataFrame:
        """Анализ горячести всех новостей и сравнение с импульсом волатильности"""
        
        print("🚀 АНАЛИЗ ГОРЯЧЕСТИ НОВОСТЕЙ И КОРРЕЛЯЦИЯ С ВОЛАТИЛЬНОСТЬЮ")
        
        # 1. Загрузка обогащенного датасета
        print(f"\n📂 Загрузка {enriched_csv}...")
        df = pd.read_csv(enriched_csv)
        print(f"   ✅ Загружено {len(df)} записей")
        
        # 2. Фильтрация новостей с хорошим контентом
        good_content = df[
            (df['parsing_status'] == 'success') & 
            (df['content_length'] > 100) &  # Минимум 100 символов
            (df['raw_html'].notna()) &
            (df['impulse_ratio'].notna())  # Есть данные о волатильности
        ].copy()
        
        print(f"   📊 Новостей с качественным контентом и данными о волатильности: {len(good_content)}")
        
        if len(good_content) == 0:
            print("❌ Нет новостей подходящих для анализа")
            return pd.DataFrame()
        
        # 3. Ограничиваем количество для обработки
        if max_news and len(good_content) > max_news:
            good_content = good_content.head(max_news)
            print(f"   🎯 Ограничиваем анализ до {max_news} новостей")
        
        # 4. Добавляем колонки для результатов
        good_content['model_hotness_score'] = np.nan
        good_content['model_analysis_status'] = 'not_processed'
        good_content['model_analysis_timestamp'] = ''
        
        # 5. Анализ каждой новости
        successful_analyses = 0
        failed_analyses = 0
        
        print(f"\n⚡ Анализ горячести для {len(good_content)} новостей...")

        articles = []
        
        for idx, row in good_content.iterrows():
            try:
                print(f"\n🔥 [{successful_analyses + failed_analyses + 1}/{len(good_content)}] {row['ticker']} - {row['title'][:50]}...")
                # Подготавливаем данные для analyze_hotness
                news_article = {
                    "headline": row['title'],
                    "content": row['raw_html'][:10000],
                    "source": row['source'],
                    "pub_time": row['timestamp'],
                    "companies": json.loads(row['extracted_companies']) if row['extracted_companies'] else [],
                    "tickers": json.loads(row['extracted_tickers']) if row['extracted_tickers'] else [row['ticker']]
                }
                articles.append(news_article)
            except Exception as e:
                good_content.at[idx, 'model_analysis_status'] = f'error: {str(e)[:100]}'
                good_content.at[idx, 'model_analysis_timestamp'] = datetime.now().isoformat()
                failed_analyses += 1
                print(f"   ❌ Ошибка: {e}")
                continue
                

        # Вызов analyze_hotness
        results = self.processor.multi_hotness_analysis(articles)

        for idx, result in enumerate(results):
            # Сохраняем результаты
            good_content.at[idx, 'model_hotness_score'] = result.hotness_score
            good_content.at[idx, 'model_analysis_status'] = 'success'
            good_content.at[idx, 'model_analysis_timestamp'] = datetime.now().isoformat()
            
            successful_analyses += 1
            print(f"   ✅ Горячесть модели: {result.hotness_score:.1f}, Импульс волатильности: {row['impulse_ratio']:.3f}")

        good_content.drop(columns=['parsed_content', 'raw_html'], inplace=True)
        
        # 6. Сохранение результатов
        print(f"\n💾 Сохранение результатов...")
        good_content.to_csv(output_csv, index=False)
        print(f"   ✅ Результаты сохранены в {output_csv}")
        
        # 7. Статистика анализа
        print(f"\n📊 СТАТИСТИКА АНАЛИЗА ГОРЯЧЕСТИ:")
        print(f"   Обработано: {successful_analyses + failed_analyses}")
        print(f"   ✅ Успешно: {successful_analyses}")
        print(f"   ❌ Ошибок: {failed_analyses}")
        print(f"   📊 Процент успеха: {successful_analyses/(successful_analyses + failed_analyses)*100:.1f}%")
        

        # 8. Анализ корреляции
        if successful_analyses > 5:  # Минимум данных для корреляции
            self._analyze_correlation(good_content)
        else:
            print("⚠️ Недостаточно данных для анализа корреляции")
        
        return good_content
    
    def _analyze_correlation(self, df: pd.DataFrame):
        """Анализ корреляции между горячестью модели и импульсом волатильности"""
        
        print(f"\n📈 АНАЛИЗ КОРРЕЛЯЦИИ")
        
        # Фильтруем только успешно проанализированные новости
        analyzed_df = df[
            (df['model_analysis_status'] == 'success') & 
            (df['model_hotness_score'].notna()) &
            (df['impulse_ratio'].notna())
        ].copy()
        
        if len(analyzed_df) < 5:
            print("❌ Недостаточно данных для корреляции")
            return
        
        model_hotness = analyzed_df['model_hotness_score'].values
        volatility_impulse = analyzed_df['impulse_ratio'].values
        
        n = len(analyzed_df)
        # 1. Корреляция Пирсона
        pearson_corr, pearson_p = pearsonr(model_hotness, volatility_impulse)
        # 2. Корреляция Спирмена (ранговая)
        spearman_corr, spearman_p = spearmanr(model_hotness, volatility_impulse)

        print(f"\n   📊 КОЭФФИЦИЕНТЫ КОРРЕЛЯЦИИ:")
        print(f"   🔴 Корреляция Пирсона: {pearson_corr:.4f} (p-value: {pearson_p:.4f})")
        print(f"   🔵 Корреляция Спирмена: {spearman_corr:.4f} (p-value: {spearman_p:.4f})")

        # 3. Доверительные интервалы для корреляций
        from calc_statistics import CorrelationConfidenceAnalyzer
        ci_analyzer = CorrelationConfidenceAnalyzer()
        ci_results = ci_analyzer.calculate_correlation_confidence_intervals(
            r_pearson=pearson_corr,
            r_spearman=spearman_corr,
            n=n,
            confidence_level=0.95
        )
        ci_analyzer.interpret_confidence_intervals(ci_results, n)
        ci_analyzer.create_confidence_interval_plot(ci_results, save_file='confidence_intervals.png')

        # Интерпретация
        def interpret_correlation(corr):
            if abs(corr) >= 0.7:
                return "Сильная"
            elif abs(corr) >= 0.5:
                return "Умеренная"
            elif abs(corr) >= 0.3:
                return "Слабая"
            else:
                return "Очень слабая"

        print(f"   📋 Интерпретация Пирсона: {interpret_correlation(pearson_corr)} корреляция")
        print(f"   📋 Интерпретация Спирмена: {interpret_correlation(spearman_corr)} корреляция")

        # 3. Детальная статистика
        print(f"\n   📈 ДЕТАЛЬНАЯ СТАТИСТИКА:")
        print(f"   Количество точек данных: {len(analyzed_df)}")
        print(f"   Горячесть модели - среднее: {model_hotness.mean():.2f}, std: {model_hotness.std():.2f}")
        print(f"   Импульс волатильности - среднее: {volatility_impulse.mean():.3f}, std: {volatility_impulse.std():.3f}")

        # # 4. Создание визуализации
        # self._create_correlation_plots(analyzed_df, pearson_corr, spearman_corr)
        # # 5. Анализ по тикерам
        # self._analyze_correlation_by_ticker(analyzed_df)
        # # 6. Топ совпадения и расхождения
        # self._analyze_top_matches_and_mismatches(analyzed_df)
    
    def _create_correlation_plots(self, df: pd.DataFrame, pearson_corr: float, spearman_corr: float):
        """Создание графиков корреляции"""
        
        print(f"\n   📊 Создание графиков корреляции...")
        
        fig, axes = plt.subplots(2, 2, figsize=(15, 12))
        fig.suptitle('Анализ корреляции: Горячесть модели vs Импульс волатильности', fontsize=16)
        
        # 1. Scatter plot
        axes[0, 0].scatter(df['model_hotness_score'], df['impulse_ratio'], 
                          alpha=0.6, c='blue', s=50)
        axes[0, 0].set_xlabel('Горячесть модели (0-100)')
        axes[0, 0].set_ylabel('Импульс волатильности')
        axes[0, 0].set_title(f'Scatter Plot (Pearson: {pearson_corr:.3f})')
        
        # Линия тренда
        z = np.polyfit(df['model_hotness_score'], df['impulse_ratio'], 1)
        p = np.poly1d(z)
        axes[0, 0].plot(df['model_hotness_score'], p(df['model_hotness_score']), "r--", alpha=0.8)
        
        # 2. Гистограммы
        axes[0, 1].hist(df['model_hotness_score'], alpha=0.5, bins=15, label='Горячесть модели')
        axes[0, 1].hist(df['impulse_ratio'], alpha=0.5, bins=15, label='Импульс волатильности')
        axes[0, 1].set_title('Распределения показателей')
        axes[0, 1].legend()
        
        # 3. Box plot по тикерам
        tickers = df['ticker'].value_counts().head(5).index  # Топ-5 тикеров
        ticker_data = df[df['ticker'].isin(tickers)]
        
        if len(ticker_data) > 0:
            sns.boxplot(data=ticker_data, x='ticker', y='model_hotness_score', ax=axes[1, 0])
            axes[1, 0].set_title('Горячесть модели по тикерам')
            axes[1, 0].tick_params(axis='x', rotation=45)
        
        # 4. Корреляционная матрица
        corr_data = df[['model_hotness_score', 'impulse_ratio', 'hotness_score']].corr()
        sns.heatmap(corr_data, annot=True, cmap='coolwarm', center=0, ax=axes[1, 1])
        axes[1, 1].set_title('Корреляционная матрица')
        
        plt.tight_layout()
        plt.savefig('correlation_analysis.png', dpi=300, bbox_inches='tight')
        print(f"   ✅ График сохранен как correlation_analysis.png")
    
    def _analyze_correlation_by_ticker(self, df: pd.DataFrame):
        """Анализ корреляции по отдельным тикерам"""
        
        print(f"\n   🏢 КОРРЕЛЯЦИЯ ПО ТИКЕРАМ:")
        
        ticker_correlations = []
        
        for ticker in df['ticker'].value_counts().index:
            ticker_data = df[df['ticker'] == ticker]
            
            if len(ticker_data) >= 3:  # Минимум 3 точки
                try:
                    corr, p_val = pearsonr(
                        ticker_data['model_hotness_score'], 
                        ticker_data['impulse_ratio']
                    )
                    ticker_correlations.append({
                        'ticker': ticker,
                        'correlation': corr,
                        'p_value': p_val,
                        'count': len(ticker_data)
                    })
                    print(f"      {ticker}: {corr:.3f} (n={len(ticker_data)})")
                except:
                    continue
        
        # Сортируем по корреляции
        ticker_correlations.sort(key=lambda x: abs(x['correlation']), reverse=True)
        
        if ticker_correlations:
            print(f"   🏆 Лучшая корреляция: {ticker_correlations[0]['ticker']} ({ticker_correlations[0]['correlation']:.3f})")
            print(f"   📉 Худшая корреляция: {ticker_correlations[-1]['ticker']} ({ticker_correlations[-1]['correlation']:.3f})")
    
    def _analyze_top_matches_and_mismatches(self, df: pd.DataFrame):
        """Анализ лучших совпадений и расхождений"""
        
        print(f"\n   🎯 АНАЛИЗ СОВПАДЕНИЙ И РАСХОЖДЕНИЙ:")
        
        # Нормализуем показатели для сравнения
        df_analysis = df.copy()
        df_analysis['model_hotness_norm'] = (df_analysis['model_hotness_score'] - df_analysis['model_hotness_score'].min()) / (df_analysis['model_hotness_score'].max() - df_analysis['model_hotness_score'].min())
        df_analysis['impulse_norm'] = (df_analysis['impulse_ratio'] - df_analysis['impulse_ratio'].min()) / (df_analysis['impulse_ratio'].max() - df_analysis['impulse_ratio'].min())
        
        # Разность между нормализованными значениями
        df_analysis['difference'] = abs(df_analysis['model_hotness_norm'] - df_analysis['impulse_norm'])
        
        # Топ совпадения (малая разность)
        print(f"   🎯 ТОП-3 ЛУЧШИХ СОВПАДЕНИЯ:")
        top_matches = df_analysis.nsmallest(3, 'difference')
        for i, (_, row) in enumerate(top_matches.iterrows(), 1):
            print(f"      {i}. {row['ticker']} - Модель: {row['model_hotness_score']:.1f}, Импульс: {row['impulse_ratio']:.3f}")
            print(f"         '{row['title'][:60]}...'")
        
        # Топ расхождения (большая разность)
        print(f"   ❌ ТОП-3 РАСХОЖДЕНИЯ:")
        top_mismatches = df_analysis.nlargest(3, 'difference')
        for i, (_, row) in enumerate(top_mismatches.iterrows(), 1):
            print(f"      {i}. {row['ticker']} - Модель: {row['model_hotness_score']:.1f}, Импульс: {row['impulse_ratio']:.3f}")
            print(f"         '{row['title'][:60]}...'")
    
    def save_correlation_report(self, analyzed_csv: str, report_file: str = 'correlation_report.json'):
        """Сохранение отчета о корреляции в JSON"""
        
        df = pd.read_csv(analyzed_csv)
        analyzed_df = df[
            (df['model_analysis_status'] == 'success') & 
            (df['model_hotness_score'].notna()) &
            (df['impulse_ratio'].notna())
        ]
        
        if len(analyzed_df) < 5:
            return
        
        model_hotness = analyzed_df['model_hotness_score'].values
        volatility_impulse = analyzed_df['impulse_ratio'].values
        
        pearson_corr, pearson_p = pearsonr(model_hotness, volatility_impulse)
        spearman_corr, spearman_p = spearmanr(model_hotness, volatility_impulse)
        
        report = {
            'analysis_timestamp': datetime.now().isoformat(),
            'dataset_info': {
                'total_news': len(df),
                'analyzed_news': len(analyzed_df),
                'success_rate': len(analyzed_df) / len(df) * 100
            },
            'correlation_analysis': {
                'pearson_correlation': {
                    'coefficient': float(pearson_corr),
                    'p_value': float(pearson_p),
                    'interpretation': 'Strong' if abs(pearson_corr) >= 0.7 else 'Moderate' if abs(pearson_corr) >= 0.5 else 'Weak'
                },
                'spearman_correlation': {
                    'coefficient': float(spearman_corr),
                    'p_value': float(spearman_p),
                    'interpretation': 'Strong' if abs(spearman_corr) >= 0.7 else 'Moderate' if abs(spearman_corr) >= 0.5 else 'Weak'
                }
            },
            'descriptive_stats': {
                'model_hotness': {
                    'mean': float(model_hotness.mean()),
                    'std': float(model_hotness.std()),
                    'min': float(model_hotness.min()),
                    'max': float(model_hotness.max())
                },
                'volatility_impulse': {
                    'mean': float(volatility_impulse.mean()),
                    'std': float(volatility_impulse.std()),
                    'min': float(volatility_impulse.min()),
                    'max': float(volatility_impulse.max())
                }
            }
        }
        
        with open(report_file, 'w', encoding='utf-8') as f:
            json.dump(report, f, indent=4, ensure_ascii=False)
        
        print(f"   📄 Отчет о корреляции сохранен в {report_file}")


# Использование
if __name__ == "__main__":
    ai_client = AIGeminiClient(api_key="AIzaSyDi2aOlVDtE1KzrnQp-N8ikVUJJgG-Nwjs")
    processor = AINewsProcessor(ai_client)

    analyzer = NewsHotnessAnalyzer(processor=processor)
    
    # analyzer = NewsHotnessAnalyzer()  # Используем мок для демонстрации
    
    # Анализ горячести всех новостей
    result_df = analyzer.analyze_all_news_hotness(
        enriched_csv='data/enriched_news_with_content.csv',
        output_csv='data/news_with_hotness_analysis.csv',
        max_news=30  # Ограничиваем для тестирования
    )
    
    # # Сохранение отчета
    # if len(result_df) > 0:
    #     analyzer.save_correlation_report(
    #         analyzed_csv='data/news_with_hotness_analysis.csv',
    #         report_file='data/correlation_report.json'
    #     )
    
    print(f"\n🎉 АНАЛИЗ ЗАВЕРШЕН!")
    print(f"   📊 Результаты: news_with_hotness_analysis.csv")
    print(f"   📈 График: correlation_analysis.png")
    print(f"   📄 Отчет: correlation_report.json")