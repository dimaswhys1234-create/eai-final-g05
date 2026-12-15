# Final Project EAI — Kelompok 5

## Judul Proyek
**Sistem Terintegrasi Peminjaman Alat Lab (Aplikasi A) dan Inventaris Lab (Aplikasi B)**

Proyek ini merupakan implementasi integrasi aplikasi enterprise (*Enterprise Application Integration*) yang menghubungkan sistem **Peminjaman Alat Lab (Aplikasi A)** dengan sistem **Inventaris Lab (Aplikasi B)** menggunakan arsitektur terdistribusi (REST API, kontrak integrasi, serta *messaging/event streaming*).

---

## Anggota Kelompok 5

| NIM | Nama Lengkap |
| :--- | :--- |
| `2413000013` | Nazar Rifa Anggara |
| `2413000012` | Dimas Wahyu Saputra |
| `2413000008` | Annisa Nur Rahma |

---

## URL & Port Lokal

| Layanan / Komponen | Direktori | Port | URL / Endpoint Lokal | Keterangan |
| :--- | :--- | :---: | :--- | :--- |
| **API Aplikasi A** (Peminjaman Alat Lab) | `app-a/` | `8001` | `http://localhost:8001` | Layanan backend peminjaman alat |
| **API Aplikasi B** (Inventaris Lab) | `app-b/` | `8002` | `http://localhost:8002` | Layanan backend inventaris & stok alat |
| **UI Aplikasi A** (Web Peminjaman) | `web-a/` | `3000` | `http://localhost:3000` | Antarmuka pengguna Aplikasi A |
| **UI Aplikasi B** (Web Inventaris) | `web-b/` | `3001` | `http://localhost:3001` | Antarmuka pengguna Aplikasi B |
| **RabbitMQ** (AMQP / Management) | — | `5672` / `15672` | `amqp://localhost:5672` / `http://localhost:15672` | Message broker lokal |
| **Kafka** (Bootstrap Server) | — | `9092` | `localhost:9092` | Event streaming broker lokal |

---

## Struktur Direktori

```text
eai-final-g05/
├── app-a/              # Backend Aplikasi A (Peminjaman Alat Lab)
├── app-b/              # Backend Aplikasi B (Inventaris Lab)
├── web-a/              # Frontend Aplikasi A (UI Peminjaman Alat Lab)
├── web-b/              # Frontend Aplikasi B (UI Inventaris Lab)
├── contracts/          # Spesifikasi API & skema event/message (OpenAPI, AsyncAPI, JSON Schema)
├── tests/              # Pengujian integrasi & end-to-end antar aplikasi
├── docs/               # Dokumentasi arsitektur, diagram alur, dan panduan proyek
├── .env.example        # Contoh konfigurasi environment lokal
├── .gitignore          # Daftar file/folder yang diabaikan Git
├── CONTRIBUTIONS.md    # Pembagian tugas awal anggota kelompok
└── README.md           # Informasi utama proyek
```

---

## Panduan Awal Setup Lokal

1. Salin file `.env.example` menjadi `.env`:
   ```bash
   cp .env.example .env
   ```
2. Sesuaikan nilai placeholder pada `.env` (termasuk kredensial RabbitMQ dan konfigurasi Kafka lokal).
3. Pembagian tugas masing-masing anggota dapat dilihat pada [CONTRIBUTIONS.md](./CONTRIBUTIONS.md).
