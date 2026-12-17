"""Grafik data COVID-19 dan arsitektur workflow Celery."""
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch
import pandas as pd

from covid_etl.config import BASE_DIR, DATA_PROC

ASSETS = BASE_DIR / 'reports' / 'assets'


def architecture():
    figure, axes = plt.subplots(figsize=(11, 7))
    axes.set_xlim(0, 12)
    axes.set_ylim(0, 7)
    axes.axis('off')
    axes.set_title('Pipeline ETL Celery, RabbitMQ, PostgreSQL, dan Flower', fontsize=13)

    def box(x, y, title, color='#e4eef9', width=2.6):
        axes.add_patch(FancyBboxPatch((x, y), width, .6, boxstyle='round,pad=0.07',
                                      facecolor=color, edgecolor='#64748b'))
        axes.text(x + width / 2, y + .3, title, ha='center', va='center', fontsize=9)

    def arrow(start, end, label='', dashed=False):
        axes.annotate('', xy=end, xytext=start, arrowprops={
            'arrowstyle': '->', 'color': '#475569', 'lw': 1.2,
            'linestyle': '--' if dashed else '-'})
        if label:
            axes.text((start[0] + end[0]) / 2, (start[1] + end[1]) / 2 + .1,
                      label, ha='center', fontsize=8)

    box(4.1, 5.95, 'Scheduler\nbatch periodik')
    box(4.1, 4.85, 'RabbitMQ topic exchange\ncovid.tasks', '#fff0c2')
    arrow((5.4, 5.95), (5.4, 5.45))
    for x, source in [(0.5, 'OWID CSV'), (4.1, 'disease.sh JSON'), (7.7, 'HTML + berita')]:
        box(x, 3.65, 'covid.extract\n' + source, '#dff2e6')
        box(x, 2.55, 'covid.transform\ncleaning, indikator, NLP', '#dff2e6')
        box(x, 1.45, 'covid.load\nPostgreSQL', '#dff2e6')
        arrow((5.4, 4.85), (x + 1.3, 4.25))
        arrow((x + 1.3, 3.65), (x + 1.3, 3.15))
        arrow((x + 1.3, 2.55), (x + 1.3, 2.05))
        arrow((x + 1.3, 1.45), (5.4, .9))
    box(4.1, .3, 'covid.finalize\njoin + load unified', '#e6e2f5')
    box(8.8, .3, 'PostgreSQL\ntabel ETL + result backend', '#e4eef9', width=2.7)
    arrow((6.7, .6), (8.8, .6))
    box(8.8, 4.85, 'Flower\nworker + task events', '#f0e8f6', width=2.7)
    arrow((6.7, 5.15), (8.8, 5.15), 'events', dashed=True)
    axes.text(.5, .1, 'Tiga chain berjalan dalam chord; callback menunggu seluruh chain selesai.', fontsize=8)
    figure.tight_layout()
    figure.savefig(ASSETS / 'arsitektur.png', dpi=180)
    plt.close(figure)


def main():
    ASSETS.mkdir(parents=True, exist_ok=True)
    indonesia = pd.read_csv(DATA_PROC / 'owid_idn_clean.csv', parse_dates=['date'])
    news = pd.read_csv(DATA_PROC / 'berita_nlp.csv')
    countries = pd.read_csv(DATA_PROC / 'worldometers_clean.csv')
    figure, axes = plt.subplots(figsize=(9, 4.2))
    axes.plot(indonesia['date'], indonesia['new_cases_7d'], label='Kasus baru (7-day avg)')
    axes.plot(indonesia['date'], indonesia['new_deaths_7d'], label='Kematian baru (7-day avg)')
    axes.set(title='Tren Harian COVID-19 Indonesia', xlabel='Tanggal', ylabel='Jiwa')
    axes.legend()
    figure.tight_layout()
    figure.savefig(ASSETS / 'tren_indonesia.png', dpi=150)
    plt.close(figure)
    figure, axes = plt.subplots(1, 2, figsize=(9, 4))
    news['topik'].value_counts().plot(kind='bar', ax=axes[0], title='Topik berita')
    news['sentimen'].value_counts().plot(kind='bar', ax=axes[1], color='orange', title='Sentimen judul')
    figure.tight_layout()
    figure.savefig(ASSETS / 'nlp_berita.png', dpi=150)
    plt.close(figure)
    countries['total_cases_num'] = pd.to_numeric(countries['total_cases_num'], errors='coerce')
    top = countries.nlargest(10, 'total_cases_num')
    figure, axes = plt.subplots(figsize=(8, 4.2))
    axes.barh(top['country'][::-1], top['total_cases_num'][::-1])
    axes.set(title='Top-10 Negara Total Kasus', xlabel='Total kasus')
    figure.tight_layout()
    figure.savefig(ASSETS / 'top10_negara.png', dpi=150)
    plt.close(figure)
    architecture()
    print(f'Grafik tersimpan di {ASSETS}')


if __name__ == '__main__':
    main()
