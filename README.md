# Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservices

> **Repositori Uji Eksperimental Skripsi Sarjana**  
> **Judul Penelitian**: *"Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice"*

---

## Daftar Isi
1. [Ringkasan & Tujuan Penelitian](#1-ringkasan--tujuan-penelitian)
2. [Variabel Eksperimental & Aturan Keadilan (Fairness)](#2-variabel-eksperimental--aturan-keadilan-fairness)
3. [Arsitektur Sistem](#3-arsitektur-sistem)
4. [Teknologi yang Digunakan](#4-teknologi-yang-digunakan)
5. [Struktur Direktori Proyek](#5-struktur-direktori-proyek)
6. [Panduan Instalasi & Setup Lengkap](#6-panduan-instalasi--setup-lengkap)
7. [Dataset & Manifest Deterministik](#7-dataset--manifest-deterministik)
8. [Tahapan Eksperimen (Fase 1 s/d Fase 4)](#8-tahapan-eksperimen-fase-1-sd-fase-4)
   - [Fase 1: Implementasi Testbed](#fase-1-implementasi-testbed)
   - [Fase 2: Validasi Fungsional & Ekuivalensi](#fase-2-validasi-fungsional--ekuivalensi)
   - [Fase 3: Pilot Benchmark & Tooling](#fase-3-pilot-benchmark--tooling)
   - [Fase 4: Matriks Benchmark Penuh (18 Kondisi)](#fase-4-matriks-benchmark-penuh-18-kondisi)
9. [Metodologi Pengumpulan & Analisis Metrik](#9-metodologi-pengumpulan--analisis-metrik)
10. [Panduan Tanya Jawab Bimbingan (FAQ Dosen Pembimbing)](#10-panduan-tanya-jawab-bimbingan-faq-dosen-pembimbing)

---

## 1. Ringkasan & Tujuan Penelitian

Penelitian ini bertujuan untuk melakukan evaluasi empiris perbandingan performa antara dua protokol komunikasi populer:
1. **REST** di atas **HTTP/1.1** (menggunakan format `multipart/form-data` biner).
2. **gRPC** di atas **HTTP/2** (menggunakan serialisasi biner **Protocol Buffers**).

Fokus utama penelitian adalah **kinerja protokol komunikasi** saat mentransmisikan muatan (*payload*) gambar biner berukuran relatif besar antara Gateway Service dan AI Inference Service. 

Beban kerja AI (inferensi model klasifikasi citra **ResNet-50**) digunakan sebagai *controlled workload* realistis. Akurasi klasifikasi dan pelatihan model berada di luar cakupan penelitian (*out of scope*).

---

## 2. Variabel Eksperimental & Aturan Keadilan (Fairness)

Untuk memastikan validitas ilmiah, penelitian menerapkan aturan eksperimen ketat sesuai [AGENTS.md](AGENTS.md) dan [BLUEPRINT.md](BLUEPRINT.md):

### 2.1 Variabel Bebas (Independent Variable)
- **Protokol Komunikasi**: REST (HTTP/1.1) vs gRPC (HTTP/2 + Protobuf).

### 2.2 Variabel Terikat (Dependent Variables)
1. **Response Time / Latency (ms)**: Waktu round-trip lengkap dari klien ke gateway hingga kembali ke klien (Mean, Median, Min, Max, P90, P95, P99).
2. **Throughput (Requests/sec)**: Jumlah permintaan yang berhasil diselesaikan per satuan waktu.
3. **Network Payload Size (Bytes/MB)**: Volume traffic jaringan riil yang ditransmisikan (ditangkap via Wireshark / TShark).
4. **CPU Utilization (%)**: Penggunaan prosesor pada container Gateway dan AI Service.
5. **Memory Usage (MiB / %)**: Konsumsi RAM container Gateway dan AI Service.
6. **Diagnostic AI Timing (ms)**: Waktu internal decoding/preprocessing dan waktu inferensi PyTorch.

### 2.3 Variabel Kontrol (Controlled Variables) & Aturan Keadilan
- **Dataset Identik**: File gambar, urutan transmisi, dan byte biner yang dikirim ke REST dan gRPC 100% sama.
- **Shared Inference Pipeline**: Baik REST adapter maupun gRPC adapter memanggil fungsi inferensi internal yang persis sama (`SharedInferenceService`), dengan batch size yang sama (`AI_BATCH_SIZE=16`) dan in-memory decoding (tanpa penulisan ke disk storage).
- **Gateway Murni (Forwarding-Only)**: Gateway Go hanya bertindak sebagai reverse proxy/forwarder protokol. Gateway dilarang memanipulasi biner gambar, dilarang kompresi, dilarang konversi Base64, dan dilarang menyimpan gambar ke disk.
- **Isolasi Startup & Model Lifecycle**: Unduhan model, inisialisasi bobot, dan deterministik *warm-up* diselesaikan saat startup container sebelum status `/ready` aktif, sehingga tidak mengkontaminasi pengukuran latensi request.
- **Integritas Dataset**: Dataset gambar di `Vehicles/` tidak boleh diubah, dikompresi, atau dihapus (diverifikasi otomatis via SHA-256 checksum).

---

## 3. Arsitektur Sistem

```
                     CLIENT / LOAD GENERATOR
                                |
                      +---------+---------+
                      |                   |
                     REST                gRPC
                   HTTP/1.1             HTTP/2
                      |                   |
                      v                   v
                REST Gateway        gRPC Gateway (Go)
                      |                   |
                   HTTP/1.1             gRPC
                      |                   |
                      +---------+---------+
                                |
                                v
                           AI SERVICE (Python)
                                |
                      +---------+---------+
                      |                   |
                 REST Adapter        gRPC Adapter
                      |                   |
                      +---------+---------+
                                |
                                v
                      Shared Inference Service
                                |
                                v
                         In-Memory Decoding (PIL)
                                |
                                v
                       Preprocessing Processor
                                |
                                v
                      Pretrained ResNet-50 (.eval())
                                |
                                v
                            Prediction
```

### Penjelasan Komponen Arsitektur:
1. **Client / Load Generator**: Mengirim batch gambar berdasarkan file manifest CSV menggunakan thread konkuren.
2. **Gateway Service (Go)**:
   - Server REST HTTP/1.1 di port `8000` (meneruskan body multipart secara streaming langsung ke AI Service).
   - Server gRPC HTTP/2 di port `50050` (meneruskan pesan Protobuf ke AI Service gRPC).
   - Ditulis dalam bahasa Go untuk throughput tinggi dan overhead minimal.
3. **AI Service (Python)**:
   - FastAPI di port `8001` (`/predict`, `/health`, `/ready`).
   - gRPC Server di port `50051`.
   - Menggunakan model `microsoft/resnet-50` dari Hugging Face Transformers + PyTorch CPU.
   - Keduanya bermuara pada class singleton `SharedInferenceService` di memory.

---

## 4. Teknologi yang Digunakan

| Komponen | Teknologi | Keterangan |
|---|---|---|
| **Gateway** | Go 1.25+ | Standard `net/http` + `google.golang.org/grpc` |
| **AI Inference Service** | Python 3.11+ | FastAPI, Uvicorn, PyTorch (CPU), Transformers, Pillow |
| **AI Model** | ResNet-50 | Pretrained ImageNet (`microsoft/resnet-50`) |
| **Interface Schema** | Protocol Buffers v3 | File: `proto/prediction.proto` |
| **Containerization** | Docker & Compose | Multi-container terisolasi di WSL2 (`ai-network`) |
| **Network Traffic Capture** | Wireshark / TShark | Analisis paket pcap pada Linux bridge interface |
| **Resource Monitoring** | Docker Engine API | Pengambilan sampel CPU, RAM, I/O per detik via `docker stats` |
| **Load Generator** | Python (Concurrent) & JMeter | Skrip benchmark mandiri + JMeter Test Plan (`.jmx`) |
| **Visualisasi** | Matplotlib & Pandas | Pembuatan chart otomatis di `.venv` terisolasi |

---

## 5. Struktur Direktori Proyek

```
grpc-rest-benchmark/
├── AGENTS.md                   # Rulebook keadilan eksperimen
├── BLUEPRINT.md                # Dokumen spesifikasi teknis lengkap skripsi
├── README.md                   # Panduan komprehensif proyek
├── .env.example                # Template variabel lingkungan
├── .env                        # Konfigurasi aktif lokal
├── .gitignore                  # Filter repository git
├── docker-compose.yml          # Orkestrasi multi-container
│
├── Vehicles/                   # Dataset citra kendaraan (JPG/PNG)
│   ├── Auto Rickshaws/
│   ├── Bikes/
│   ├── Cars/
│   ├── Motorcycles/
│   ├── Planes/
│   ├── Ships/
│   └── Trains/
│
├── proto/
│   └── prediction.proto        # Skema Protocol Buffers gRPC
│
├── gateway/                    # Source code Go Gateway
│   ├── cmd/main.go             # Entrypoint server REST & gRPC
│   ├── internal/
│   │   ├── config/             # Parser environment variables
│   │   ├── client/             # Klien upstream ke AI REST & gRPC
│   │   ├── rest/               # Handler HTTP/1.1 multipart forwarding
│   │   └── grpc/               # Handler HTTP/2 Protobuf forwarding
│   ├── proto/prediction/       # Stubs protobuf Go ter-generate
│   ├── Dockerfile              # Dockerfile multistage alpine
│   ├── go.mod
│   └── go.sum
│
├── ai-service/                 # Source code Python AI Service
│   ├── app/
│   │   ├── main.py             # Entrypoint FastAPI + gRPC server runner
│   │   ├── config/settings.py  # Konfigurasi Pydantic
│   │   ├── inference/
│   │   │   ├── model.py        # Model lifecycle, loading, deterministik warmup
│   │   │   └── service.py      # Shared inference pipeline (PIL + PyTorch)
│   │   ├── rest/routes.py      # REST route adapter (/predict, /health, /ready)
│   │   └── grpc/servicer.py    # gRPC servicer adapter (Predict RPC)
│   ├── proto/                  # Stubs protobuf Python ter-generate
│   ├── Dockerfile              # Dockerfile Python 3.11-slim
│   └── requirements.txt        # Dependensi AI Service
│
├── experiment/                 # Tooling pengujian dan manifest
│   ├── manifests/              # File manifest dataset deterministik
│   │   ├── inventory.csv       # Katalog seluruh dataset (5.587 gambar)
│   │   ├── small.csv           # 10 gambar (~1,68 MB)
│   │   ├── medium.csv          # 50 gambar (~7,71 MB)
│   │   └── large.csv           # 100 gambar (~15,33 MB)
│   ├── jmeter/
│   │   ├── rest_benchmark_plan.jmx # Test plan Apache JMeter
│   │   └── README.md           # Panduan eksekusi JMeter
│   └── scripts/
│       ├── generate_inventory.py   # Pembuat inventory.csv
│       ├── generate_manifests.py   # Pembuat manifest deterministik (seed 42)
│       ├── test_rest.py            # Klien uji mandiri REST
│       ├── test_grpc.py            # Klien uji mandiri gRPC
│       ├── verify_equivalence.py   # Skrip validasi ekuivalensi Fase 2
│       ├── monitor_resources.py    # Background recorder CPU & Memory
│       ├── capture_network.py      # Background recorder Wireshark/TShark
│       ├── run_benchmark.py        # Engine load generator presisi tinggi
│       ├── run_pilot.py            # Orkestrator pilot benchmark Fase 3
│       ├── run_full_benchmark.py   # Orkestrator matriks 18 kondisi Fase 4
│       └── generate_charts.py      # Pembuat grafik komparasi & laporan
│
├── results/                    # Direktori output hasil benchmark
│   ├── raw/
│   │   ├── rest/               # CSV mentah per-request REST
│   │   └── grpc/               # CSV mentah per-request gRPC
│   ├── processed/              # CSV rekapitulasi matriks & laporan markdown
│   ├── network/                # File packet capture (.pcap) & ringkasan traffic
│   ├── resources/              # CSV log CPU & Memori per detik
│   └── charts/                 # Grafik visual hasil analisis (.png)
│
└── .venv/                      # Virtual environment lokal (terisolasi)
```

---

## 6. Panduan Instalasi & Setup Lengkap

### 6.1 Prasyarat Sistem
- **Sistem Operasi**: Windows 10/11 dengan **WSL2** (Ubuntu/Arch/Debian).
- **Docker**: Docker Engine & Docker Compose berjalan di dalam WSL2.
- **Python**: Python 3.11 atau lebih baru (terpasang di host Windows).
- **Alat Opsional**: `uv` (Fast Python package manager) atau Python standard `venv`.

### 6.2 Langkah 1: Clone Repository & Konfigurasi Lingkungan
Pastikan file `.env` sudah siap di root proyek:
```powershell
cp .env.example .env
```
Isi konfigurasi default `.env`:
```ini
GATEWAY_REST_PORT=8000
GATEWAY_GRPC_PORT=50050
AI_REST_PORT=8001
AI_GRPC_PORT=50051
AI_REST_ADDR=http://ai-service:8001
AI_GRPC_ADDR=ai-service:50051
AI_MODEL=microsoft/resnet-50
AI_BATCH_SIZE=16
LOG_LEVEL=INFO
DEVICE=cpu
```

### 6.3 Langkah 2: Menyiapkan Virtual Environment Python Lokal (`.venv`)
Agar tidak mengotori Python global, buat dan instal dependensi pengujian ke dalam `.venv`:
```powershell
# 1. Buat virtual environment lokal
python -m venv .venv

# 2. Instal dependensi benchmark & visualisasi
.\.venv\Scripts\pip install requests grpcio grpcio-tools protobuf matplotlib pandas
```

### 6.4 Langkah 3: Menjalankan Microservices via Docker Compose
Jalankan container Gateway dan AI Service di WSL2:
```powershell
wsl bash -c "cd '/mnt/d/a_kuliah/SEMESTER 7/project' && docker compose up -d --build"
```
Periksa status kontainer:
```powershell
wsl docker ps
```
Pastikan container `ai-service` dan `gateway` telah aktif.

### 6.5 Langkah 4: Verifikasi Kesiapan Layanan (Health & Readiness)
Uji endpoint kesiapan melalui terminal:
```powershell
curl.exe http://localhost:8000/ready
# Output yang diharapkan: {"status":"ready"}
```

---

## 7. Dataset & Manifest Deterministik

### 7.1 Dataset Citra Kendaraan (`Vehicles/`)
Dataset citra kendaraan mencakup 7 kategori transportasi:
- `Auto Rickshaws`, `Bikes`, `Cars`, `Motorcycles`, `Planes`, `Ships`, `Trains`.
- Total gambar: **5.587 file** citra biner (`.jpg`, `.jpeg`, `.png`) dengan total ukuran **873,66 MB**.

### 7.2 Pembuatan Manifest Deterministik
Eksperimen menggunakan skrip deterministik dengan **fixed seed = 42** untuk memastikan keterulangan (*reproducibility*):

```powershell
# 1. Generate inventarisasi lengkap seluruh dataset
.\.venv\Scripts\python.exe experiment/scripts/generate_inventory.py

# 2. Generate kelompok payload Small, Medium, Large
.\.venv\Scripts\python.exe experiment/scripts/generate_manifests.py
```

### Karakteristik Kelompok Muatan:
| Nama Manifest | Jumlah Gambar | Ukuran Byte Riil | Perkiraan Ukuran | Deskripsi Sampling |
|---|:---:|:---:|:---:|---|
| **Small** (`small.csv`) | 10 gambar | 1.678.261 bytes | ~1,68 MB (1,60 MiB) | Balanced category sampling, seed=52 |
| **Medium** (`medium.csv`) | 50 gambar | 7.714.281 bytes | ~7,71 MB (7,36 MiB) | Balanced category sampling, seed=92 |
| **Large** (`large.csv`) | 100 gambar | 15.330.250 bytes | ~15,33 MB (14,62 MiB) | Balanced category sampling, seed=142 |

---

## 8. Tahapan Eksperimen (Fase 1 s/d Fase 4)

Penelitian dibagi menjadi 4 fase bertahap sesuai metodologi pada [BLUEPRINT.md](BLUEPRINT.md):

### Fase 1: Implementasi Testbed
- Membangun Go Gateway, Python AI Service, skema Protobuf, containerization, dan dataset manifests.
- Status: **100% Selesai**.

### Fase 2: Validasi Fungsional & Ekuivalensi
Sebelum beban pengujian diterapkan, sistem harus membuktikan kesetaraan fungsional secara mutlak.
Jalankan skrip validasi ekuivalensi:
```powershell
.\.venv\Scripts\python.exe experiment/scripts/verify_equivalence.py
```
**Hasil yang Divalidasi:**
- Jumlah gambar yang diterima REST dan gRPC: **10 == 10**
- Total byte biner yang diterima: **1.678.261 bytes == 1.678.261 bytes**
- Prediksi kelas & label untuk seluruh gambar: **100% Identik**
- Integritas dataset (SHA-256): **100% Utuh tanpa perubahan**

### Fase 3: Pilot Benchmark & Tooling
Menguji pipeline pengumpulan metrik pada skala kecil (Small payload, 10 VU, 10 requests):
```powershell
.\.venv\Scripts\python.exe experiment/scripts/run_pilot.py
```
Skrip ini menguji koordinasi background resource monitor (`docker stats`), network packet capture (`tshark`), dan load generator.
Hasil rekapitulasi pilot tersimpan di `results/processed/pilot_summary.csv`.

### Fase 4: Matriks Benchmark Penuh (18 Kondisi)
Mengeksekusi matriks eksperimen komparatif lengkap:

$$\text{2 Protokol (REST, gRPC)} \times \text{3 Ukuran Payload (Small, Medium, Large)} \times \text{3 Concurrency (10, 25, 50 VU)} = \mathbf{18\ Kondisi}$$

> **Catatan Kalibrasi Hardware**:  
> Concurrency dikalibrasi pada **10, 25, dan 50 virtual users** (menggantikan 100 VU) untuk menyesuaikan kapasitas memori fisik mesin uji (~4 GB RAM) agar pengujian terbebas dari *memory thrashing* / OOM freeze dan seluruh kondisi menghasilkan *Success Rate* 100%.

#### Cara Menjalankan Benchmark Penuh:
```powershell
# Jalankan menggunakan uv:
uv run .\experiment\scripts\run_full_benchmark.py

# Atau jalankan menggunakan .venv:
.\.venv\Scripts\python.exe experiment/scripts/run_full_benchmark.py
```

#### Fitur Khusus pada Orchestrator:
- `--resume`: Melanjutkan pengujian dari kondisi terakhir jika proses sebelumnya terjeda tanpa mengulang kondisi yang sudah selesai.
- `--cooldown 8`: Memberikan jeda 8 detik antar-kondisi agar CPU dan RAM kembali ke kondisi *idle baseline*.
- Otomatis memperbarui file ringkasan [benchmark_matrix_summary.csv](results/processed/benchmark_matrix_summary.csv) setiap kali satu kondisi selesai.

---

## 9. Metodologi Pengumpulan & Analisis Metrik

Selama setiap kondisi benchmark berjalan, metrik dikumpulkan melalui 3 kanal pengukuran independen:

1. **Latensi & Throughput (Application Level)**:
   - Dicatat per-request dengan `time.perf_counter()` berpresisi mikrodetik.
   - Disimpan di `results/raw/<protocol>/<condition_id>.csv`.
   - Menghitung Mean, Median, Min, Max, P90, P95, dan P99 latency.
2. **Network Traffic Size (Transport/Network Level)**:
   - Ditangkap secara independen menggunakan **TShark** pada Linux bridge interface `br-2fb2597a7ff5`.
   - File mentah `.pcap` disimpan di `results/network/<condition_id>.pcap`.
   - Mengekstrak total byte paket riil dan jumlah frame.
3. **CPU & Memory Utilization (System Level)**:
   - Diambil setiap 1 detik dari Docker daemon via `docker stats --no-stream`.
   - Disimpan di `results/resources/<condition_id>_resources.csv`.
   - Mengekstrak nilai puncak (*peak*) dan rata-rata (*mean*).

### Pembuatan Grafik & Laporan Analisis
Setelah benchmark selesai, jalankan generator grafik:
```powershell
.\.venv\Scripts\python.exe experiment/scripts/generate_charts.py
```
Output grafik otomatis tersimpan di `results/charts/`:
- `response_time_comparison.png`: Grafik batang perbandingan latensi rata-rata.
- `throughput_comparison.png`: Grafik batang perbandingan throughput (req/s).
- `network_traffic_comparison.png`: Grafik batang perbandingan volume traffic jaringan (MB).
- `resource_utilization_comparison.png`: Grafik perbandingan utilisasi CPU % dan konsumsi Memori (MiB).
- `final_benchmark_report.md`: Laporan komparasi analitis komprehensif dalam format tabel Markdown.

---

## 10. Panduan Tanya Jawab Bimbingan (FAQ Dosen Pembimbing)

Berikut panduan menjawab pertanyaan kritis yang berpotensi diajukan oleh dosen pembimbing:

### Q1: *"Mengapa menggunakan model ResNet-50 yang sudah dilatih (pretrained), kenapa tidak melatih model sendiri?"*
> **Jawaban:**  
> Fokus dan variabel bebas utama dalam penelitian ini adalah **protokol komunikasi (REST vs gRPC)**, bukan akurasi atau arsitektur model machine learning. Model pretrained `microsoft/resnet-50` digunakan sebagai **beban kerja komputasi realistis (controlled workload)** yang merepresentasikan pipeline microservice AI di industri. Melatih atau mengubah arsitektur model justru akan menambah variabel perancu (*confounding variable*).

### Q2: *"Bagaimana Anda menjamin bahwa perbandingan antara REST dan gRPC benar-benar adil (fair equivalence)?"*
> **Jawaban:**  
> Kami menerapkan **Shared Inference Architecture**:
> 1. Dataset citra biner, urutan file, dan byte yang dikirim untuk kedua protokol 100% identik (dikontrol melalui file manifest deterministik).
> 2. Adapter REST dan adapter gRPC hanya bertugas mem-parsing protokol dan kemudian mendelegasikan pemrosesan ke fungsi inferensi in-memory yang persis sama (`SharedInferenceService`).
> 3. Decoding citra dilakukan murni di RAM tanpa ada I/O disk.
> 4. Go Gateway bertindak *forwarding-only*, tanpa memanipulasi biner gambar atau melakukan inferensi.
> 5. Kesetaraan ini telah diuji dan dibuktikan secara empiris melalui skrip `verify_equivalence.py`, di mana seluruh output kelas prediksi antara REST dan gRPC terbukti 100% identik.

### Q3: *"Mengapa konkurensi diubah menjadi 10, 25, dan 50 virtual users, bukan 100?"*
> **Jawaban:**  
> Ini merupakan bentuk **kalibrasi kapasitas hardware empiris** (*hardware constraints*). Pada payload Large (100 gambar $\approx$ 15,3 MB), konkurensi 100 VU akan mengirim 10.000 gambar ($\approx$ 1,53 GB biner) secara simultan. Ketika didecode menjadi tensor PyTorch di memori, kebutuhan RAM melonjak hingga > 3,5 GB, melampaui RAM fisik mesin uji (4 GB) dan memicu crash *Out-Of-Memory* (OOM).  
> Level 10, 25, dan 50 VU tetap merepresentasikan tiga spektrum beban yang valid: **Beban Rendah (10 VU)**, **Beban Sedang (25 VU)**, dan **Beban Tinggi (50 VU)**, sekaligus menjamin pengujian berjalan stabil dengan tingkat keberhasilan 100%.

### Q4: *"Bagaimana cara Anda mengukur ukuran paket jaringan secara objektif?"*
> **Jawaban:**  
> Kami tidak mengandalkan estimasi teoritis, melainkan menggunakan tool packet sniffer industri **Wireshark / TShark** yang langsung memantau antarmuka bridge Docker (`br-2fb2597a7ff5`). Seluruh paket HTTP/1.1 dan HTTP/2 ditangkap ke dalam file format `.pcap` untuk mengukur total byte transport riil (termasuk TCP/IP headers dan payload).

---

*Dokumen ini disusun untuk kebutuhan bimbingan, dokumentasi teknis, dan keterulangan eksperimen skripsi sarjana.*
