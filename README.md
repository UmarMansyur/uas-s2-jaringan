# Aggregator Data COVID-19 — Celery, RabbitMQ, dan Flower

Kelompok 1 membangun pipeline ETL untuk menggabungkan CSV OWID, JSON disease.sh, tabel HTML Worldometers, dan judul berita. Celery menjalankan seluruh task ETL dan benchmark. RabbitMQ meneruskan pesan, PostgreSQL menyimpan data serta result task, dan Flower menampilkan worker serta aktivitas task.

## Persiapan

Pengguna menjalankan perintah berikut dari root proyek:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e .
docker compose up -d rabbitmq postgres
```

Pengguna mengatur host, port, dan koneksi database melalui `.env` berdasarkan `.env.example`. Pipeline dan benchmark memerlukan RabbitMQ serta PostgreSQL. Pengguna dapat menetapkan `COVID_ETL_ROOT` ketika menjalankan perintah di luar folder proyek.

## Monitoring Flower

Pengguna menjalankan Flower pada terminal tersendiri:

```bash
python -m celery -A covid_etl.celery_app:app flower --address=127.0.0.1 --port=5555 --persistent=True --db=data/processed/flower_celery.db
```

Flower tersedia pada **http://localhost:5555**. Halaman **Workers** menampilkan hostname, status Online, dan jumlah task. Halaman **Tasks** menampilkan task ETL serta `covid.benchmark.country`. RabbitMQ Management tersedia pada http://localhost:15672.

## Demo satu batch ETL

Pengguna menjalankan demo berikut pada terminal lain setelah mengaktifkan virtual environment:

```bash
covid-scheduler --with-worker --mode replay --cycles 1 --wait
```

Scheduler memulai worker Celery lokal, mengirim tiga chain sumber, dan menunggu chord menyelesaikan callback gabungan. Setiap chain menjalankan `covid.extract → covid.transform → covid.load`. Callback `covid.finalize` melakukan join OWID dan disease.sh, memuat tabel gabungan, dan menyimpan `data/processed/pipeline.json`. Runner demo menghentikan worker setelah batch selesai.

Mode `replay` memakai arsip lokal pada `data/raw/`. Mode `live` mengambil ulang data dari internet. Pengguna dapat menjalankan worker dan scheduler periodik secara terpisah:

```bash
# Terminal worker
python -m celery -A covid_etl.celery_app:app worker --concurrency=1 -E --hostname=etl@%h -Q etl.control,etl.extract,etl.transform,etl.load,etl.finalize --loglevel=INFO

# Terminal scheduler
covid-scheduler --mode replay --interval 300 --cycles 12 --wait
```

Celery memakai topic exchange `covid.tasks`. Queue `etl.extract`, `etl.transform`, `etl.load`, dan `etl.finalize` menerima task sesuai tahap. Queue `etl.control` menerima task koordinasi chord. PostgreSQL menyediakan result backend yang dibutuhkan chord. Celery menyimpan kegagalan dengan state FAILURE, sedangkan `etl_runs` menyimpan detail operasional.

## Benchmark dan capture worker

Pengguna menjalankan pengukuran dengan 24 job pada setiap skenario:

```bash
covid-benchmark --mode replay --workers 1 2 4 --jobs 24 --capture-hold 30
```

Runner membuat proses worker dengan hostname serta queue yang unik. Setiap proses memakai pool `solo` dan concurrency 1. Runner mencocokkan jumlah job unik, result task, dan jumlah baris PostgreSQL. Runner menyimpan hasil ke `data/processed/benchmark.json`, kemudian mempertahankan worker Online selama 30 detik untuk capture.

Pengguna dapat memperlambat task khusus untuk demonstrasi:

```bash
covid-benchmark --mode replay --workers 4 --jobs 24 --demo-delay 2 --capture-hold 120 --output benchmark_demo.json
```

Opsi `--demo-delay` masuk ke makespan sehingga hasilnya digunakan sebagai demonstrasi. Opsi `--capture-hold` berada di luar pengukuran. Setelah jeda selesai, runner menghentikan worker dan Flower menampilkan worker tersebut sebagai Offline. Pengguna menjalankan ulang benchmark ketika memerlukan capture worker Online.

Mode replay membaca arsip historis IDN yang sama pada setiap job. Mode live mengakses API untuk negara yang dipilih runner. Task memakai `(run_id, job_id)` dan transaksi untuk mengganti hasil job secara idempotent. File result mencatat nama serta hash SHA-256 input replay. Pengukuran mencakup penyimpanan dan pengambilan result PostgreSQL, sehingga perbandingan memerlukan mode serta backend yang sama.

## Docker

Pengguna menghentikan Flower lokal jika port 5555 masih dipakai, lalu menjalankan layanan berikut:

```bash
docker compose up -d --build rabbitmq postgres worker flower
docker compose --profile benchmark run --rm benchmark
```

Pengguna memulai pengambilan data periodik secara terpisah:

```bash
docker compose up -d scheduler
```

Pengguna menambah worker pipeline dengan perintah berikut:

```bash
docker compose up -d --scale worker=3 worker
```

## Struktur kode

```text
src/covid_etl/
├── config.py              # Konfigurasi dan lokasi data
├── celery_app.py          # Aplikasi, routing, queue, result backend, event
├── tasks.py               # Task ETL dan workflow chain/chord
├── scheduler.py           # Penerbitan batch periodik
├── workers.py             # Proses worker lokal untuk demo dan benchmark
├── visualize.py           # Grafik dan diagram arsitektur
├── pipeline/
│   ├── extract.py          # Pembacaan CSV, JSON, dan HTML
│   ├── transform.py        # Cleaning, indikator, dan join
│   ├── database.py         # Penyimpanan hasil dan log
│   └── nlp.py              # Pemrosesan judul berita dan entity matching
├── benchmarks/
│   ├── runner.py           # Pengukuran dan validasi hasil
│   └── tasks.py            # Job benchmark ETL
└── reports/
    ├── content.py          # Isi proposal dan laporan
    ├── word.py             # Tata letak Word sesuai originals
    └── references.json     # 25 referensi laporan
```

`pyproject.toml` menyediakan instalasi package serta perintah `covid-scheduler`, `covid-benchmark`, dan `covid-reports`. Pengguna juga dapat menjalankan modul dengan `python -m covid_etl.scheduler` atau `python -m covid_etl.benchmarks.runner`.

## Laporan Word dan notebook

Folder `docs/` menyimpan proposal, laporan kemajuan, dan laporan akhir dalam format `.docx`. Folder `docs/originals/` menyimpan dokumen acuan. Pengguna membuat ulang Word dari hasil pengujian tersimpan:

```bash
covid-reports
```

Pengguna memperbarui field daftar isi, daftar tabel, dan daftar gambar melalui Microsoft Word setelah membuat ulang dokumen. Setiap dokumen memuat 25 referensi. Capture tersimpan pada `reports/assets/flower/` dan log worker lokal tersimpan pada `data/processed/logs/`.

Notebook `00_demo_end_to_end.ipynb`, `03_messaging_load.ipynb`, dan `04_benchmark.ipynb` memakai workflow Celery. Notebook extract serta transform tetap menyediakan pembahasan data dan NLP. Pengguna menjalankan notebook dari virtual environment proyek:

```bash
python -m notebook
```

Folder `data/archive/pre_celery_cleanup/` menyimpan hasil pengukuran sebelum perapian kode. Generator laporan membaca hasil aktif pada `data/processed/`. Pengguna mengunduh ulang arsip OWID besar dengan `python -m covid_etl.pipeline.extract` jika arsip tersebut belum tersedia.

## Validasi

Pengguna menjalankan uji integrasi pada RabbitMQ dan PostgreSQL dengan perintah berikut:

```bash
RUN_CELERY_INTEGRATION=1 python -m unittest discover -s tests -v
```

Pengujian memeriksa pemisahan arsip dua batch paralel, penghentian chain saat extract gagal, dan pencegahan duplikasi hasil ketika job yang sama dikirim dua kali. Pengujian kegagalan membuat satu task berstatus FAILURE secara sengaja.
