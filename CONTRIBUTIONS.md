# Pembagian Tugas — Kelompok 5

Dokumen ini mencatat pembagian peran dan tanggung jawab anggota Kelompok 5 untuk proyek **Final Project EAI: Peminjaman Alat Lab (Aplikasi A) dan Inventaris Lab (Aplikasi B)**.

## Tabel Pembagian Tugas

| NIM | Nama Anggota | Peran & Fokus | Area Kerja / Direktori | Rincian Tugas |
| :--- | :--- | :--- | :--- | :--- |
| `2413000012` | **Dimas Wahyu Saputra** | Peran Utama Sistem & Full-Stack Coding | `contracts/`, `app-a/`, `app-b/`, `web-a/`, `web-b/`, `compose.yaml`, `.env.example` | - Merancang arsitektur integrasi dan kontrak komunikasi (`contracts/openapi-app-b.yaml`, `contracts/inventory.proto`, `contracts/messaging-contracts.md`)<br>- Mengembangkan seluruh kode backend & worker (`app-a/`, `app-b/`) termasuk REST API, gRPC server/client, RabbitMQ outbox/consumer/retry/dead-letter, dan Kafka dispatcher/consumer<br>- Mengembangkan antarmuka pengguna frontend (`web-a/`, `web-b/`) serta konfigurasi orkestrasi lokal (`compose.yaml`, `.env.example`) |
| `2413000008` | **Annisa Nur Rahma** | Pengujian Sistem (Testing), Reproduksibilitas, & Video Demo (3–5 Menit) | `tests/`, `docs/reproducibility.md`, `README.md` | - Menyusun dan menjalankan pengujian otomatis unit, kontrak, dan integrasi broker (`tests/`)<br>- Melakukan pengujian *fresh clone* pada folder bersih serta mencatat hasil skenario *happy path*, skenario kegagalan, dan *Kafka replay* di dokumentasi (`docs/reproducibility.md`, `README.md`)<br>- Menyiapkan dan merekam video demo sistem terintegrasi berdurasi 3–5 menit beserta penjelasan alur transaksi dan skenario kegagalan |

---

## Catatan Kesiapan Demo & Kolaborasi

- Sesuai aturan proyek, **setiap anggota tetap memahami dan siap menjelaskan satu API, satu pesan (command/event), serta satu bukti pengujian saat sesi demo**.
- Setiap perubahan kontrak integrasi di folder `contracts/` disepakati bersama sebelum diimplementasikan dan diuji ulang.
- Gunakan konfigurasi lokal berdasarkan `.env.example` dan pastikan file `.env` tidak ikut ter-commit ke repositori.
