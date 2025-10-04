import numpy as np
import pandas as pd
from scipy import stats
from scipy.stats import pearsonr, spearmanr
import matplotlib.pyplot as plt
from typing import Tuple
import warnings
warnings.filterwarnings('ignore')

class CorrelationConfidenceAnalyzer:
    def __init__(self):
        pass
    
    def calculate_correlation_confidence_intervals(self, 
                                                 r_pearson: float, 
                                                 r_spearman: float, 
                                                 n: int,
                                                 confidence_level: float = 0.95) -> dict:
        """
        Расчет доверительных интервалов для корреляций
        
        Args:
            r_pearson: коэффициент корреляции Пирсона
            r_spearman: коэффициент корреляции Спирмена
            n: размер выборки
            confidence_level: уровень доверия (по умолчанию 95%)
        """
        
        print(f"🔢 РАСЧЕТ ДОВЕРИТЕЛЬНЫХ ИНТЕРВАЛОВ ДЛЯ КОРРЕЛЯЦИИ")
        print(f"   📊 Размер выборки: {n}")
        print(f"   📈 Уровень доверия: {confidence_level*100:.0f}%")
        
        # Альфа для доверительного интервала
        alpha = 1 - confidence_level
        z_critical = stats.norm.ppf(1 - alpha/2)
        
        results = {}
        
        # 1. Доверительный интервал для корреляции Пирсона (преобразование Фишера)
        print(f"\n📊 КОРРЕЛЯЦИЯ ПИРСОНА:")
        print(f"   Коэффициент: {r_pearson:.4f}")
        
        if n > 3:
            # Преобразование Фишера
            z_fisher = 0.5 * np.log((1 + r_pearson) / (1 - r_pearson))
            se_z = 1 / np.sqrt(n - 3)
            
            # Доверительный интервал для z
            z_lower = z_fisher - z_critical * se_z
            z_upper = z_fisher + z_critical * se_z
            
            # Обратное преобразование к корреляции
            r_lower = (np.exp(2 * z_lower) - 1) / (np.exp(2 * z_lower) + 1)
            r_upper = (np.exp(2 * z_upper) - 1) / (np.exp(2 * z_upper) + 1)
            
            print(f"   {confidence_level*100:.0f}% ДИ: [{r_lower:.4f}, {r_upper:.4f}]")
            print(f"   Ширина интервала: {r_upper - r_lower:.4f}")
            
            results['pearson'] = {
                'correlation': r_pearson,
                'confidence_interval': (r_lower, r_upper),
                'interval_width': r_upper - r_lower,
                'method': 'Fisher z-transformation'
            }
        else:
            print(f"   ❌ Недостаточно данных для ДИ (n < 4)")
            results['pearson'] = {'error': 'Insufficient data'}
        
        # 2. Доверительный интервал для корреляции Спирмена (приближение)
        print(f"\n📊 КОРРЕЛЯЦИЯ СПИРМЕНА:")
        print(f"   Коэффициент: {r_spearman:.4f}")
        
        if n > 10:
            # Приближенная формула для Спирмена при больших выборках
            se_spearman = 1 / np.sqrt(n - 3)
            
            # Применяем преобразование Фишера и для Спирмена (приближение)
            z_spearman = 0.5 * np.log((1 + r_spearman) / (1 - r_spearman))
            z_lower_sp = z_spearman - z_critical * se_spearman
            z_upper_sp = z_spearman + z_critical * se_spearman
            
            r_lower_sp = (np.exp(2 * z_lower_sp) - 1) / (np.exp(2 * z_lower_sp) + 1)
            r_upper_sp = (np.exp(2 * z_upper_sp) - 1) / (np.exp(2 * z_upper_sp) + 1)
            
            print(f"   {confidence_level*100:.0f}% ДИ: [{r_lower_sp:.4f}, {r_upper_sp:.4f}]")
            print(f"   Ширина интервала: {r_upper_sp - r_lower_sp:.4f}")
            
            results['spearman'] = {
                'correlation': r_spearman,
                'confidence_interval': (r_lower_sp, r_upper_sp),
                'interval_width': r_upper_sp - r_lower_sp,
                'method': 'Fisher z-transformation approximation'
            }
        else:
            print(f"   ⚠️ Малая выборка для Спирмена (рекомендуется бутстреп)")
            # Для малых выборок используем более простое приближение
            se_simple = np.sqrt((1 - r_spearman**2) / (n - 2))
            r_lower_simple = r_spearman - z_critical * se_simple
            r_upper_simple = r_spearman + z_critical * se_simple
            
            # Ограничиваем [-1, 1]
            r_lower_simple = max(-1, r_lower_simple)
            r_upper_simple = min(1, r_upper_simple)
            
            print(f"   {confidence_level*100:.0f}% ДИ (приблиз.): [{r_lower_simple:.4f}, {r_upper_simple:.4f}]")
            print(f"   Ширина интервала: {r_upper_simple - r_lower_simple:.4f}")
            
            results['spearman'] = {
                'correlation': r_spearman,
                'confidence_interval': (r_lower_simple, r_upper_simple),
                'interval_width': r_upper_simple - r_lower_simple,
                'method': 'Simple approximation (small sample)'
            }
        
        return results
    
    def bootstrap_correlation_ci(self, x: np.array, y: np.array, 
                                correlation_type: str = 'pearson',
                                n_bootstrap: int = 1000,
                                confidence_level: float = 0.95) -> dict:
        """
        Бутстреп доверительный интервал для корреляции (более точный для малых выборок)
        
        Args:
            x, y: массивы данных
            correlation_type: 'pearson' или 'spearman'
            n_bootstrap: количество бутстреп итераций
            confidence_level: уровень доверия
        """
        
        print(f"\n🔄 БУТСТРЕП ДОВЕРИТЕЛЬНЫЙ ИНТЕРВАЛ ({correlation_type.upper()})")
        print(f"   🔢 Количество итераций: {n_bootstrap}")
        
        n = len(x)
        bootstrap_correlations = []
        
        # Генерируем бутстреп выборки
        for _ in range(n_bootstrap):
            # Случайная выборка с возвращением
            indices = np.random.choice(n, size=n, replace=True)
            x_boot = x[indices]
            y_boot = y[indices]
            
            # Рассчитываем корреляцию для бутстреп выборки
            if correlation_type == 'pearson':
                corr, _ = pearsonr(x_boot, y_boot)
            elif correlation_type == 'spearman':
                corr, _ = spearmanr(x_boot, y_boot)
            
            if not np.isnan(corr):
                bootstrap_correlations.append(corr)
        
        bootstrap_correlations = np.array(bootstrap_correlations)
        
        # Рассчитываем перцентили для доверительного интервала
        alpha = 1 - confidence_level
        lower_percentile = 100 * (alpha / 2)
        upper_percentile = 100 * (1 - alpha / 2)
        
        ci_lower = np.percentile(bootstrap_correlations, lower_percentile)
        ci_upper = np.percentile(bootstrap_correlations, upper_percentile)
        
        print(f"   📊 Бутстреп корреляция: {np.mean(bootstrap_correlations):.4f} ± {np.std(bootstrap_correlations):.4f}")
        print(f"   📈 {confidence_level*100:.0f}% ДИ: [{ci_lower:.4f}, {ci_upper:.4f}]")
        print(f"   📏 Ширина интервала: {ci_upper - ci_lower:.4f}")
        
        return {
            'bootstrap_mean': np.mean(bootstrap_correlations),
            'bootstrap_std': np.std(bootstrap_correlations),
            'confidence_interval': (ci_lower, ci_upper),
            'interval_width': ci_upper - ci_lower,
            'method': f'Bootstrap ({n_bootstrap} iterations)'
        }
    
    def interpret_confidence_intervals(self, results: dict, n: int):
        """Интерпретация доверительных интервалов"""
        
        print(f"\n🎯 ИНТЕРПРЕТАЦИЯ ДОВЕРИТЕЛЬНЫХ ИНТЕРВАЛОВ:")
        
        for corr_type, data in results.items():
            if 'error' in data:
                continue
                
            print(f"\n   📊 {corr_type.upper()}:")
            
            ci_lower, ci_upper = data['confidence_interval']
            correlation = data['correlation']
            width = data['interval_width']
            
            # 1. Значимость (не содержит 0)
            contains_zero = ci_lower <= 0 <= ci_upper
            print(f"      Корреляция: {correlation:.4f}")
            print(f"      95% ДИ: [{ci_lower:.4f}, {ci_upper:.4f}]")
            print(f"      Содержит 0: {'Да' if contains_zero else 'Нет'}")
            print(f"      Значимость: {'Незначимая' if contains_zero else 'Значимая'} корреляция")
            
            # 2. Точность оценки
            relative_width = width / abs(correlation) if correlation != 0 else float('inf')
            print(f"      Относительная ширина ДИ: {relative_width:.2f}")
            
            if relative_width < 0.5:
                precision = "Высокая"
            elif relative_width < 1.0:
                precision = "Средняя"
            else:
                precision = "Низкая"
            print(f"      Точность оценки: {precision}")
            
            # 3. Практическая значимость
            if abs(ci_lower) > 0.3 or abs(ci_upper) > 0.3:
                practical = "Практически значимая"
            elif abs(ci_lower) > 0.1 or abs(ci_upper) > 0.1:
                practical = "Умеренно значимая"
            else:
                practical = "Практически незначимая"
            print(f"      Практическая значимость: {practical}")
        
        # Рекомендации
        print(f"\n💡 РЕКОМЕНДАЦИИ:")
        if n < 30:
            print(f"   ⚠️ Малая выборка (n={n}). Рекомендуется:")
            print(f"      - Увеличить размер выборки")
            print(f"      - Использовать бутстреп методы")
            print(f"      - Интерпретировать результаты осторожно")
        
        if n < 10:
            print(f"   🚨 Очень малая выборка! Доверительные интервалы могут быть неточными")
    
    def create_confidence_interval_plot(self, results: dict, save_file: str = 'confidence_intervals.png'):
        """Визуализация доверительных интервалов"""
        
        print(f"\n📊 Создание графика доверительных интервалов...")
        
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 6))
        
        # Данные для графика
        correlations = []
        ci_lowers = []
        ci_uppers = []
        labels = []
        
        for corr_type, data in results.items():
            if 'error' not in data:
                correlations.append(data['correlation'])
                ci_lower, ci_upper = data['confidence_interval']
                ci_lowers.append(ci_lower)
                ci_uppers.append(ci_upper)
                labels.append(corr_type.capitalize())
        
        if not correlations:
            print("   ❌ Нет данных для графика")
            return
        
        # График 1: Доверительные интервалы
        y_pos = np.arange(len(labels))
        
        # Точечные оценки
        ax1.scatter(correlations, y_pos, color='red', s=100, zorder=3, label='Корреляция')
        
        # Доверительные интервалы
        for i in range(len(correlations)):
            ax1.plot([ci_lowers[i], ci_uppers[i]], [y_pos[i], y_pos[i]], 
                    color='blue', linewidth=3, alpha=0.7)
            ax1.plot([ci_lowers[i], ci_lowers[i]], [y_pos[i]-0.1, y_pos[i]+0.1], 
                    color='blue', linewidth=2)
            ax1.plot([ci_uppers[i], ci_uppers[i]], [y_pos[i]-0.1, y_pos[i]+0.1], 
                    color='blue', linewidth=2)
        
        ax1.axvline(x=0, color='gray', linestyle='--', alpha=0.5)
        ax1.set_yticks(y_pos)
        ax1.set_yticklabels(labels)
        ax1.set_xlabel('Коэффициент корреляции')
        ax1.set_title('95% Доверительные интервалы')
        ax1.grid(True, alpha=0.3)
        ax1.legend()
        
        # График 2: Ширина интервалов
        widths = [data['interval_width'] for data in results.values() if 'error' not in data]
        ax2.barh(y_pos, widths, color='skyblue', alpha=0.7)
        ax2.set_yticks(y_pos)
        ax2.set_yticklabels(labels)
        ax2.set_xlabel('Ширина доверительного интервала')
        ax2.set_title('Точность оценок корреляции')
        ax2.grid(True, alpha=0.3)
        
        plt.tight_layout()
        plt.savefig(save_file, dpi=300, bbox_inches='tight')
        print(f"   ✅ График сохранен как {save_file}")


# Использование с вашими данными
if __name__ == "__main__":
    analyzer = CorrelationConfidenceAnalyzer()
    
    # Ваши данные
    r_pearson = 0.4314
    r_spearman = 0.6622
    n = 18
    
    # Расчет доверительных интервалов
    results = analyzer.calculate_correlation_confidence_intervals(
        r_pearson=r_pearson,
        r_spearman=r_spearman,
        n=n,
        confidence_level=0.95
    )
    
    # Интерпретация
    analyzer.interpret_confidence_intervals(results, n)
    
    # Создание графика
    analyzer.create_confidence_interval_plot(results)
    
    print(f"\n🎯 КРАТКИЕ ВЫВОДЫ:")
    
    if 'spearman' in results:
        s_ci = results['spearman']['confidence_interval']
        print(f"   Корреляция Спирмена 0.662 с 95% ДИ [{s_ci[0]:.3f}, {s_ci[1]:.3f}]")
        if s_ci[0] > 0:
            print(f"   ✅ Спирмен: значимая положительная корреляция")
        else:
            print(f"   ❌ Спирмен: незначимая корреляция")