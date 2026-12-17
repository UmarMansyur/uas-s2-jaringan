"""Isi proposal dan laporan; renderer Word mengatur seluruh tata letak."""
from dataclasses import dataclass, field
import json
from pathlib import Path

from covid_etl.config import BASE_DIR, DATA_PROC


@dataclass
class Report:
    name: str
    kind: str
    blocks: list = field(default_factory=list)

    def heading(self, value):
        self.blocks.append(('heading', value))
    def sub(self, value):
        self.blocks.append(('sub', value))
    def p(self, value):
        self.blocks.append(('p', value))
    def table(self, headers, rows):
        self.blocks.append(('table', (headers, rows)))
    def code(self, value):
        self.blocks.append(('code', value))
    def image(self, path, caption):
        if not (BASE_DIR / path).exists():
            raise FileNotFoundError(path)
        self.blocks.append(('image', (path, caption)))


def background(report):
    report.p('Pandemi COVID-19 menghasilkan data yang tersebar pada berbagai penyedia. Dong, Du, dan Gardner menjelaskan dashboard Johns Hopkins yang menggabungkan data wabah [1]. Hasell dan rekan-rekan menyusun database pengujian antarnegara [2], sedangkan Mathieu dan rekan-rekan menyusun database vaksinasi global [3]. Perbedaan format, indikator, identitas negara, dan cakupan tanggal mendorong tim untuk membangun proses integrasi yang menyimpan asal data secara jelas.')
    report.p('Proyek ini menggabungkan CSV Our World in Data (OWID), JSON REST API disease.sh, tabel HTML Worldometers, dan judul berita dari portal berita. OWID dan disease.sh menyediakan repository yang menjelaskan struktur data [6, 7]. Tim menggunakan arsip lokal untuk mengulang pengujian karena sumber historis memiliki batas pembaruan [8].')


def literature(report):
    report.sub('Landasan implementasi dan rujukan teknis')
    report.p('McKinney menjelaskan struktur data untuk komputasi statistik Python [4]. Tim menggunakan pandas untuk membaca tabel dan menghitung rolling mean [21]. Requests mengambil respons HTTP [22], sedangkan Beautiful Soup membaca struktur HTML [23]. Pedregosa dan rekan-rekan menjelaskan scikit-learn [5]; dokumentasi feature extraction menjadi acuan pemrosesan TF-IDF untuk judul berita [25].')
    report.p('Dokumentasi RabbitMQ menjelaskan topic exchange [9], acknowledgement dan publisher confirms [10], prefetch [11], serta keandalan pengiriman pesan [12]. Celery menyediakan routing task [13], event monitoring [14], dan lifecycle task [15]. Flower menampilkan status worker serta task melalui dashboard [16, 17].')
    report.p('Scheduler memakai pengukuran waktu dan jeda pada modul time Python untuk menjadwalkan penerbitan workflow secara periodik [18]. PostgreSQL menyimpan hasil ETL, log operasional, dan result task [19]. SQLAlchemy menyediakan akses transaksi database [20]. Docker Compose mendefinisikan layanan serta dependensi lingkungan pengujian [24].')


def architecture(report):
    report.sub('Alur workflow ETL')
    report.p('Scheduler membuat batch_id dan menerbitkan tiga chain Celery untuk sumber owid, diseasesh, dan scrape. Setiap chain menjalankan task covid.extract, covid.transform, dan covid.load secara berurutan. Celery menjalankan ketiga chain melalui chord. Setelah seluruh chain berhasil, callback covid.finalize menggabungkan hasil OWID dan disease.sh pada batch yang sama, memuat tabel gabungan, dan menyimpan ringkasan.')
    report.p('Extract task menyimpan arsip sumber pada data/raw. Transform task membersihkan nilai, menyamakan identitas negara, menghitung indikator, dan mengolah judul berita. Load task memuat CSV hasil transform ke PostgreSQL. Callback menggunakan path hasil chain yang sama, sehingga callback tidak mengambil file dari batch lain. Sistem mencatat identitas worker, task ID, durasi, jumlah baris, dan status pada etl_runs.')
    report.table(['Queue', 'Binding key', 'Pekerjaan yang diterima'], [
        ['etl.extract', 'extract.#', 'Worker mengambil data sumber.'],
        ['etl.transform', 'transform.#', 'Worker mengolah data sumber.'],
        ['etl.load', 'load.#', 'Worker memuat tabel ke PostgreSQL.'],
        ['etl.finalize', 'finalize.#', 'Worker menggabungkan hasil satu batch.'],
        ['etl.control', 'control.#', 'Celery mengoordinasikan penyelesaian chord.'],
        ['benchmark.jobs', 'benchmark.#', 'Worker menerima job benchmark umum.'],
    ])
    report.p('Aplikasi memakai topic exchange covid.tasks untuk routing tahap ETL. Celery menggunakan RabbitMQ sebagai broker dan PostgreSQL sebagai result backend agar chord dapat membaca penyelesaian seluruh chain. Konfigurasi mengaktifkan late acknowledgement, task_reject_on_worker_lost, dan prefetch multiplier=1. Pengaturan tersebut mendukung redelivery ketika worker hilang, tetapi pengaturan tersebut tidak memberikan jaminan exactly-once [10–15].')
    report.sub('Monitoring worker melalui Flower')
    report.p('Pipeline dan benchmark memakai satu aplikasi, yaitu covid_etl.celery_app:app. Semua worker mengirim Celery events. Konfigurasi mengaktifkan worker_send_task_events, task_send_sent_event, dan task_track_started. Flower menampilkan hostname worker, status Online, state task, runtime, arguments, dan result. Dashboard dapat memantau task ETL serta task benchmark melalui aplikasi yang sama [14–17].')
    report.p('Celery menyimpan task yang gagal dengan state FAILURE. Sistem juga mencatat kegagalan pada etl_runs. Tim menggunakan task ID dan batch_id untuk menelusuri kegagalan. Tim belum menambahkan retry otomatis untuk seluruh jenis kesalahan, sehingga operator perlu memeriksa penyebab sebelum mengulang workflow.')


def source_structure(report):
    report.sub('Struktur kode dan tanggung jawab modul')
    report.table(['Komponen', 'Tanggung jawab modul'], [
        ['config.py', 'Modul membaca konfigurasi dan menentukan folder proyek.'],
        ['celery_app.py', 'Modul mendefinisikan broker, result backend, queue, routing, dan event.'],
        ['tasks.py', 'Modul menjalankan task ETL serta workflow chain dan chord.'],
        ['scheduler.py', 'Modul menerbitkan batch secara periodik.'],
        ['workers.py', 'Modul mengelola proses worker lokal untuk demo dan benchmark.'],
        ['pipeline/', 'Folder memuat extract.py, transform.py, database.py, dan nlp.py.'],
        ['benchmarks/', 'Folder memuat runner.py untuk eksperimen dan tasks.py untuk job ETL.'],
        ['reports/', 'Folder memuat content.py, word.py, dan references.json.'],
        ['visualize.py', 'Modul menghasilkan grafik dan diagram arsitektur.'],
    ])
    report.p('Tim menggunakan package covid_etl pada folder src. Import modul memakai nama package secara eksplisit. Instalasi proyek menyediakan perintah covid-scheduler, covid-benchmark, dan covid-reports. Pemisahan tersebut menghindari ketergantungan modul pada perubahan sys.path dan mengelompokkan kode berdasarkan tanggung jawabnya.')


def method(report):
    report.sub('Metode benchmark skalabilitas worker')
    report.p('Runner mengirim 24 job untuk setiap skenario 1, 2, dan 4 worker. Setiap worker berjalan pada proses terpisah dengan pool solo dan concurrency=1. Runner membuat queue benchmark.<run_id> yang unik agar worker lain tidak mengambil job eksperimen. Task covid.benchmark.country membaca data, menghitung rolling mean tujuh hari, dan memuat hasil ke PostgreSQL.')
    report.p('Mode replay membaca arsip JSON historis IDN yang sama pada setiap job. Setiap job memiliki job_id yang berbeda walaupun job tersebut memakai input yang sama. Task menyimpan nama file dan SHA-256 input untuk penelusuran. Mode live mengakses API disease.sh berdasarkan negara yang dipilih runner. Tim memisahkan hasil kedua mode karena akses jaringan mengubah karakteristik workload.')
    report.p('Runner mengukur makespan sejak publish pertama sampai seluruh result diterima. Pengukuran mencakup publish, waktu antre, eksekusi, transaksi PostgreSQL, penyimpanan result, dan pengambilan result. Pengukuran mengecualikan startup worker serta capture_hold. Tim menghitung throughput sebagai jumlah job selesai dibagi makespan. Tim menghitung speedup sebagai makespan satu worker dibagi makespan skenario pembanding.')
    report.p('Task mengunci metadata berdasarkan run_id dan job_id, kemudian mengganti hasil job dalam satu transaksi. Primary key mencegah duplikasi baris ketika task yang sama dieksekusi ulang. Runner mencocokkan job unik, result task, dan jumlah baris PostgreSQL sebelum menerima hasil skenario. Tim perlu mengulang skenario untuk memperoleh median dan variasi hasil; satu pengukuran hanya menunjukkan kondisi host saat pengujian.')
    report.p('Opsi --demo-delay menambahkan jeda per task untuk membantu capture state STARTED. Jeda tersebut masuk ke makespan, sehingga hasil demonstrasi memakai file terpisah. Opsi --capture-hold mempertahankan worker Online setelah task selesai dan tidak masuk ke makespan. Runner menyimpan hasil skenario sebelum jeda capture agar hasil tetap tersedia ketika pengguna menghentikan demonstrasi.')


def commands(report):
    report.sub('Persiapan dan reproduksi pengujian')
    report.code('python3 -m venv .venv\nsource .venv/bin/activate\npython -m pip install --upgrade pip\npython -m pip install -e .\ndocker compose up -d rabbitmq postgres')
    report.p('Pengguna menjalankan Flower pada terminal terpisah sebelum menerbitkan workflow atau job benchmark.')
    report.code('python -m celery -A covid_etl.celery_app:app flower --address=127.0.0.1 --port=5555 --persistent=True --db=data/processed/flower_celery.db')
    report.p('Pengguna menjalankan satu batch replay dengan worker Celery lokal. Scheduler menunggu callback selesai sebelum menghentikan worker demo.')
    report.code('covid-scheduler --with-worker --mode replay --cycles 1 --wait')
    report.p('Pengguna menjalankan benchmark dan membuka http://localhost:5555 untuk mengambil capture halaman Workers dan Tasks.')
    report.code('covid-benchmark --mode replay --workers 1 2 4 --jobs 24 --capture-hold 30')
    report.p('Pengguna dapat menjalankan demonstrasi terpisah ketika memerlukan capture task yang masih aktif.')
    report.code('covid-benchmark --mode replay --workers 4 --jobs 24 --demo-delay 2 --capture-hold 120 --output benchmark_demo.json')
    report.p('Pengguna dapat menjalankan layanan dalam Docker. Pengguna menghentikan Flower lokal terlebih dahulu apabila port 5555 masih dipakai.')
    report.code('docker compose up -d --build rabbitmq postgres worker flower\ndocker compose --profile benchmark run --rm benchmark')
    report.p('Scheduler produksi menjalankan siklus pengambilan sesuai interval yang ditentukan. Pengguna memulai service scheduler secara terpisah ketika memerlukan pengambilan data periodik.')
    report.code('docker compose up -d scheduler\ncovid-reports')


def benchmark_results(report, benchmark):
    report.sub('Hasil benchmark Celery')
    report.p(f"File benchmark.json mencatat mode {benchmark['mode']} pada {benchmark['waktu']} dengan demo_delay_s={benchmark['demo_delay_s']}. Setiap skenario mengirim {benchmark['jobs_per_scenario']} job. Tabel berikut menyajikan hasil pengukuran yang diverifikasi melalui PostgreSQL.")
    report.table(['Worker', 'Job', 'Baris', 'Makespan (s)', 'Job/s', 'Speedup'], [
        [str(row[key]) for key in ['workers', 'jobs_done', 'rows_verified', 'makespan_s', 'jobs_per_s', 'speedup']]
        for row in benchmark['scenarios']
    ])
    report.p('Penambahan worker mengurangi makespan pada pengukuran replay ini. Result backend PostgreSQL dan proses pengambilan result menjadi bagian dari pengukuran. Tim belum menghitung confidence interval karena pengujian ini hanya memakai satu pengukuran per skenario. Hasil ini belum mewakili deployment pada beberapa host atau latency API publik.')
    for row in benchmark['scenarios']:
        distribution = ', '.join(str(count) for count in row['jobs_per_worker'].values())
        report.p(f"Skenario {row['workers']} worker mencatat pembagian job per worker sebagai berikut: {distribution}. Run tersebut memakai identitas {row['run_id']}. Prefetch membantu pembagian pekerjaan, tetapi prefetch tidak menjamin jumlah job yang sama pada setiap run.")


def evidence(report):
    report.sub('Bukti monitoring worker dan task')
    report.p('Tim mengambil capture dari Flower yang menerima event worker Celery nyata. Halaman Workers menampilkan identitas dan status worker. Halaman Tasks menampilkan task covid.benchmark.country beserta state, runtime, dan worker pelaksananya. Capture demonstrasi memakai jeda per task; tim menggunakan benchmark.json tanpa jeda sebagai sumber angka kinerja.')
    report.image('reports/assets/flower/workers.png', 'Gambar. Flower menampilkan worker Celery benchmark yang sedang Online.')
    report.image('reports/assets/flower/tasks.png', 'Gambar. Flower menampilkan task Celery benchmark beserta worker dan state eksekusinya.')
    report.p('Pengguna mencocokkan run_id pada arguments atau result task dengan file hasil benchmark. Worker yang telah dihentikan runner muncul sebagai Offline. Status tersebut menunjukkan akhir proses worker dan tidak mengubah state SUCCESS dari task yang sudah selesai.')


def references(report):
    report.heading('DAFTAR PUSTAKA')
    report.p('Tim menggunakan 25 referensi berikut sebagai dasar data, metode, dan implementasi. Nomor dalam kurung siku pada pembahasan merujuk pada nomor daftar ini. Tim menelusuri metadata artikel ilmiah dan dokumentasi resmi pada 16 Desember 2026.')
    for item in json.loads(Path(__file__).with_name('references.json').read_text()):
        report.blocks.append(('reference', f"[{item['id']}] {item['text']} {item['url']}"))


def pipeline_results(report, pipeline):
    summary = pipeline['summary']
    report.sub('Hasil satu batch ETL Celery')
    report.p(f"Workflow Celery menyelesaikan batch {pipeline['batch_id']} dalam mode {pipeline['mode']}. Callback menghasilkan {pipeline['unified_rows']} baris gabungan. File pipeline.json menyimpan hasil callback dan rincian etl_runs pada batch yang sama.")
    report.table(['Indikator', 'Hasil tersimpan'], [
        ['Batch', pipeline['batch_id']],
        ['OWID Indonesia', f"{summary['owid_idn_rows']} baris; {summary['owid_rentang'][0]} sampai {summary['owid_rentang'][1]}"],
        ['disease.sh Indonesia', f"{summary['dsh_rows']} baris historis"],
        ['Worldometers', f"{summary['wm_negara']} negara pada snapshot"],
        ['Berita', f"{summary['berita_n']} judul"],
        ['Data gabungan', f"{pipeline['unified_rows']} baris"],
    ])
    report.p(f"Sistem membandingkan OWID dan disease.sh pada irisan {summary['unified_overlap_rows']} tanggal. Sistem memakai toleransi selisih kasus sebesar {summary['unified_toleransi_kasus']} dan memperoleh kecocokan {summary['unified_cocok_pct']} persen. Persentase tersebut mengukur kesesuaian terhadap aturan toleransi proyek, bukan akurasi terhadap sumber kebenaran independen.")


def build_reports(renderer):
    benchmark = json.loads((DATA_PROC / 'benchmark.json').read_text())
    pipeline = json.loads((DATA_PROC / 'pipeline.json').read_text())
    if not benchmark.get('complete') or benchmark['demo_delay_s']:
        raise ValueError('Laporan memerlukan benchmark lengkap tanpa demo delay.')
    proposal = Report('Proposal UAS MK Komputasi Berbasis Jaringan_Kelompok 1', 'PROPOSAL')
    proposal.heading('BAB I. PENDAHULUAN')
    proposal.sub('Latar belakang')
    background(proposal)
    proposal.sub('Rumusan masalah')
    proposal.p('Penelitian ini mengkaji cara sistem mengintegrasikan data multiformat, cara workflow Celery memisahkan tahap ETL, serta cara jumlah worker memengaruhi penyelesaian job. Penelitian ini juga mengkaji cara Flower memperlihatkan identitas dan aktivitas worker sebagai bukti pengujian.')
    proposal.sub('Tujuan dan manfaat')
    proposal.p('Tim akan membangun aggregator data COVID-19 yang menjalankan extract, transform, dan load secara periodik. Tim akan mengevaluasi makespan, throughput, pembagian job, dan ketepatan jumlah baris hasil. Tim akan melampirkan capture Flower pada laporan kemajuan serta laporan akhir agar pembaca dapat menelusuri aktivitas worker.')
    proposal.sub('Ruang lingkup')
    proposal.p('Tim memusatkan integrasi historis pada data Indonesia dan memakai snapshot negara lain sebagai pembanding. Tim menggunakan judul berita untuk NLP sederhana. Pengujian menggunakan satu host dan dua mode sumber, yaitu replay serta live. Penelitian ini mengevaluasi sistem ETL dan messaging, sedangkan pengembangan model prediksi wabah berada di luar cakupan proyek.')
    proposal.heading('BAB II. LANDASAN DAN RANCANGAN SISTEM')
    literature(proposal)
    architecture(proposal)
    proposal.heading('BAB III. METODE PELAKSANAAN DAN EVALUASI')
    proposal.p('Tim akan merancang skema data dan routing task terlebih dahulu. Tim akan mengimplementasikan fungsi extract, transform, load, dan callback gabungan. Tim akan menguji satu batch sebelum membandingkan skenario worker. Tim akan menyimpan identitas run serta bukti visual pada setiap eksperimen.')
    method(proposal)
    proposal.sub('Kriteria penerimaan')
    proposal.table(['Aspek', 'Kriteria yang diperiksa tim'], [
        ['Integrasi', 'Tim memeriksa hasil CSV, JSON, HTML, dan asal data.'],
        ['Workflow', 'Tim memeriksa penyelesaian seluruh chain sebelum callback gabungan.'],
        ['Penyelesaian job', 'Tim mencocokkan job unik, result task, dan baris PostgreSQL.'],
        ['Monitoring', 'Tim merekam worker Online serta task ETL dan benchmark pada Flower.'],
        ['Skalabilitas', 'Tim membandingkan 1, 2, dan 4 worker pada workload yang sama.'],
        ['Pelaporan', 'Tim mencantumkan sedikitnya 20 referensi yang dapat ditelusuri.'],
    ])
    references(proposal)
    proposal.heading('LAMPIRAN. RENCANA DEMONSTRASI DAN REPRODUKSI')
    commands(proposal)

    progress = Report('Laporan Kemajuan UAS MK Komputasi Berbasis Jaringan_Kelompok 1', 'LAPORAN KEMAJUAN')
    progress.heading('BAB I. PENDAHULUAN')
    background(progress)
    progress.p('Laporan ini menyampaikan implementasi yang telah tersedia, hasil pengujian awal, kendala, dan rencana lanjutan. Revisi ini menyatukan pipeline serta benchmark pada Celery dan mengelompokkan kode pada package covid_etl.')
    literature(progress)
    progress.heading('BAB II. STATUS IMPLEMENTASI')
    source_structure(progress)
    architecture(progress)
    progress.heading('BAB III. HASIL PENGUJIAN AWAL')
    pipeline_results(progress, pipeline)
    benchmark_results(progress, benchmark)
    evidence(progress)
    progress.heading('BAB IV. KENDALA DAN RENCANA LANJUTAN')
    progress.p('Koordinasi callback memerlukan result backend yang mendukung chord. Tim menggunakan PostgreSQL sebagai result backend dan memverifikasi penyelesaian seluruh chain sebelum join. Konfigurasi broker, backend, routing, dan event berada pada satu modul agar pipeline serta benchmark memakai pengaturan yang konsisten.')
    progress.p('Pengujian replay telah memeriksa workflow dan penyimpanan hasil. Tim masih perlu mengulang pengukuran untuk memperoleh variasi hasil, mencatat sumber daya host, dan menguji kegagalan worker pada workflow Celery. Tim belum menggunakan hasil pengujian terdahulu dari implementasi lain sebagai bukti ketahanan Celery.')
    method(progress)
    references(progress)
    progress.heading('LAMPIRAN. PETUNJUK REPRODUKSI')
    commands(progress)

    final = Report('Laporan Akhir UAS MK Komputasi Berbasis Jaringan_Kelompok 1', 'LAPORAN AKHIR')
    final.heading('BAB I. PENDAHULUAN')
    final.sub('Latar belakang')
    background(final)
    final.sub('Tujuan dan ruang lingkup')
    final.p('Tim membangun aggregator yang mengintegrasikan data COVID-19 multiformat melalui workflow Celery dan RabbitMQ. Tim mengevaluasi penyelesaian batch, kesesuaian hasil database, dan skalabilitas worker. Tim memakai Flower untuk menghubungkan bukti visual dengan identitas task serta hasil pengukuran.')
    final.heading('BAB II. LANDASAN TEORI DAN GAMBARAN SISTEM')
    literature(final)
    architecture(final)
    final.image('reports/assets/arsitektur.png', 'Gambar. Workflow Celery menjalankan chain sumber, callback gabungan, penyimpanan PostgreSQL, dan monitoring Flower.')
    final.heading('BAB III. IMPLEMENTASI DAN METODE PENGUJIAN')
    source_structure(final)
    final.sub('Transformasi dan konsistensi hasil')
    final.p('Transform task menyamakan identitas negara melalui alias serta ISO3, mengurutkan tanggal, dan menghitung indikator epidemiologis. Modul NLP menjalankan normalisasi teks, tokenisasi, stopword filtering, TF-IDF, klasifikasi topik berbasis aturan, dan penilaian sentimen berbasis leksikon. Hasil tersebut merangkum judul berita; proyek belum mengukur akurasi NLP karena proyek belum menyediakan label acuan manual.')
    final.p('Sistem menyimpan hasil transform dengan batch_id dan memakai file sementara yang unik sebelum mengganti file stabil secara atomik. Chord meneruskan path hasil chain kepada callback gabungan. Primary key dan transaksi menjaga konsistensi hasil benchmark ketika job yang sama dieksekusi ulang. Log operasional dapat mencatat beberapa percobaan task karena log mencerminkan eksekusi yang terjadi.')
    method(final)
    final.heading('BAB IV. HASIL DAN PEMBAHASAN')
    pipeline_results(final, pipeline)
    final.sub('Durasi tahap pipeline')
    final.table(['Tahap', 'Sumber', 'Baris', 'Durasi (s)'], [
        [row['stage'], row['source'], '' if row['rows_out'] is None else str(int(row['rows_out'])), str(row['duration_s'])]
        for row in pipeline['stages']
    ])
    final.p('Tabel tersebut menampilkan durasi job yang dicatat worker. Penjumlahan durasi task tidak sama dengan wall-clock batch karena beberapa task dapat berjalan bersamaan dan chord memerlukan waktu koordinasi. Tim memakai log task untuk menelusuri tahap yang dominan tanpa menganggap penjumlahan durasi sebagai speedup.')
    benchmark_results(final, benchmark)
    evidence(final)
    final.heading('BAB V. KESIMPULAN DAN KETERBATASAN')
    final.p(f"Workflow Celery berhasil mengintegrasikan sumber CSV, JSON, dan HTML, kemudian menghasilkan {pipeline['unified_rows']} baris gabungan pada batch yang diuji. Benchmark menyelesaikan 24 job pada setiap skenario dan memverifikasi 17.520 baris PostgreSQL per skenario. Flower menampilkan identitas worker serta task ETL dan benchmark melalui satu aplikasi.")
    final.p('Penambahan worker mengurangi makespan pada pengukuran replay yang tersedia. Pengukuran tersebut memakai satu host dan arsip IDN yang sama, sehingga pengukuran belum mewakili workload API publik atau deployment pada beberapa host. Tim perlu mengulang skenario untuk memperoleh median dan variasi hasil. Jeda demonstrasi hanya membantu capture dan tidak menjadi dasar perbandingan kinerja.')
    final.p('Sumber historis memiliki batas pembaruan, scraper bergantung pada struktur HTML, dan NLP berbasis aturan belum memahami konteks secara menyeluruh. Tim perlu menambahkan pengujian kegagalan worker, evaluasi retry, pencatatan sumber daya, dan label acuan NLP. Konfigurasi late acknowledgement mendukung redelivery, tetapi tim belum mengklaim jaminan exactly-once atau ketahanan terhadap seluruh kondisi kegagalan.')
    references(final)
    final.heading('LAMPIRAN. REPRODUKSI DAN BUKTI PENGUJIAN')
    commands(final)
    final.p('Folder data/processed menyimpan benchmark.json untuk pengukuran, benchmark_demo.json untuk demonstrasi, pipeline.json untuk hasil batch, serta logs untuk log worker lokal. Folder reports/assets/flower menyimpan capture dashboard. Generator Word membaca hasil tersimpan dan tidak menjalankan eksperimen ketika pengguna membuat ulang laporan.')
    for report in [proposal, progress, final]:
        renderer(report)
