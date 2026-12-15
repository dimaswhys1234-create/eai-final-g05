# Pembagian Tugas Awal — Kelompok 5

Dokumen ini mencatat rencana pembagian tugas awal untuk proyek **Final Project EAI: Peminjaman Alat Lab (Aplikasi A) dan Inventaris Lab (Aplikasi B)**. Pembagian dapat disesuaikan kembali seiring perkembangan implementasi dan integrasi sistem.

## Tabel Pembagian Tugas Awal

| NIM | Nama Anggota | Fokus & Peran Awal | Area Kerja / Direktori | Rincian Tugas Awal |
| :--- | :--- | :--- | :--- | :--- |
| `2413000013` | **Nazar Rifa Anggara** | Arsitektur Integrasi, Kontrak Data, & Pengujian | `contracts/`, `tests/`, `docs/` | - Menyusun desain arsitektur integrasi (sinkron & asinkron)<br>- Mendefinisikan kontrak API & skema event/message (RabbitMQ & Kafka)<br>- Menyiapkan kerangka pengujian integrasi antar Aplikasi A & B serta dokumentasi teknis |
| `2413000012` | **Dimas Wahyu Saputra** | Aplikasi A — Peminjaman Alat Lab | `app-a/`, `web-a/` | - Merancang dan mengembangkan layanan API Peminjaman Alat Lab (`app-a`, port `8001`)<br>- Membangun antarmuka pengguna Peminjaman Alat Lab (`web-a`, port `3000`)<br>- Mengintegrasikan alur pengajuan/pengembalian alat dengan broker & Aplikasi B |
| `2413000008` | **Annisa Nur Rahma** | Aplikasi B — Inventaris Lab | `app-b/`, `web-b/` | - Merancang dan mengembangkan layanan API Inventaris Lab (`app-b`, port `8002`)<br>- Membangun antarmuka pengguna Inventaris Lab (`web-b`, port `3001`)<br>- Mengelola sinkronisasi stok, status alat, serta konsumsi/publikasi event inventaris |

---

## Catatan Kolaborasi

- Setiap perubahan kontrak integrasi di folder `contracts/` disepakati bersama sebelum diimplementasikan di `app-a/` dan `app-b/`.
- Gunakan konfigurasi lokal berdasarkan `.env.example` dan pastikan file `.env` tidak ikut ter-commit ke repositori.
