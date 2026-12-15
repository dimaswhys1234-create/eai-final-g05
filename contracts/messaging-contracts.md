# Messaging & Event Contracts — Final Project EAI Kelompok 5

Dokumen ini mendefinisikan kontrak komunikasi asinkron antara **Aplikasi A (Peminjaman Alat Lab)** dan **Aplikasi B (Inventaris Lab)** menggunakan **RabbitMQ** (perintah/command) dan **Apache Kafka** (event perubahan status).

---

## 1. Ringkasan Topologi Broker

| Broker | Jenis Pesan | Nama Channel / Queue / Topic | Exchange / DLX | Routing / Partition Key | Producer | Consumer |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **RabbitMQ** | Command (`ProcessLoan`) | `loan.commands.queue` | `loan.commands.exchange` (direct) | `transaction_id` (atau routing key `loan.process`) | Aplikasi A (`app-a`) | Aplikasi B (`app-b`) |
| **RabbitMQ** | Dead-Letter / Failed Queue | `loan.commands.failed` | `loan.commands.dlx` (direct) | `loan.commands.failed` | RabbitMQ DLX (otomatis saat pesan gagal / melebihi batas retry) | Operator / Monitoring / Retry Worker |
| **Kafka** | Domain Event (`loan.status.changed`) | `loan.status.changed` | — | `transaction_id` | Aplikasi B (`app-b`) | Aplikasi A (`app-a`) |

---

## 2. Konfigurasi RabbitMQ (`loan.commands.queue` & `loan.commands.failed`)

### 2.1 Queue Utama: `loan.commands.queue`
- **Tipe Queue**: Durable (`durable = true`)
- **Exchange**: `loan.commands.exchange` (`direct`, durable)
- **Routing Key**: `transaction_id` (atau routing key standar `loan.process` dengan `transaction_id` disematkan pada properti pesan / header dan wajib di dalam body payload; bila memakai direct routing per transaksi atau topik, gunakan `transaction_id` sebagai kunci korelasi & pengurutan logis).
- **Dead-Letter Arguments** pada deklarasi `loan.commands.queue`:
  - `x-dead-letter-exchange`: `loan.commands.dlx`
  - `x-dead-letter-routing-key`: `loan.commands.failed`

### 2.2 Dead-Letter / Failed Queue: `loan.commands.failed`
- **Tipe Queue**: Durable (`durable = true`)
- **Dead-Letter Exchange**: `loan.commands.dlx` (`direct`, durable)
- **Binding Routing Key**: `loan.commands.failed`
- **Kebijakan Penanganan Error**:
  1. Pesan dengan format JSON invalid, field wajib hilang, atau gagal diproses setelah batas maksimal retry (misal 3 kali percobaan dengan backoff) harus di-`nack(requeue=false)` atau di-`reject(requeue=false)` oleh consumer Aplikasi B agar otomatis masuk ke `loan.commands.failed`.
  2. Pesan di `loan.commands.failed` tidak boleh dibuang otomatis; digunakan untuk audit kegagalan, inspeksi operator, atau *manual/scheduled replay*.

---

## 3. Konfigurasi Apache Kafka (`loan.status.changed`)

- **Nama Topic**: `loan.status.changed`
- **Partition Key**: `transaction_id`
  - Menggunakan `transaction_id` sebagai Kafka message key memastikan seluruh event untuk satu transaksi peminjaman yang sama selalu masuk ke partisi yang sama sehingga urutan perubahan status (misalnya `PENDING_APPROVAL` → `APPROVED` → `HANDED_OVER` → `RETURNED`) terjaga secara ketat.
- **Delivery Semantics**: At-least-once delivery; consumer (`app-a`) wajib bersifat **idempoten** menggunakan kombinasi `event_id` dan perbandingan `aggregate_version`.

---

## 4. Aturan Field Wajib & Standar Format

Seluruh payload command dan event wajib memenuhi ketentuan berikut:

| Field | Tipe | Wajib Pada | Keterangan |
| :--- | :--- | :--- | :--- |
| `message_id` | `string` (UUID v4) | Command RabbitMQ (`ProcessLoan`) | Identifier unik tiap pengiriman pesan command untuk keperluan deduplikasi/idempotensi. |
| `event_id` | `string` (UUID v4) | Event Kafka (`loan.status.changed`) | Identifier unik tiap event domain yang dipublikasikan untuk keperluan deduplikasi consumer. |
| `schema_version` | `string` (SemVer) | Command & Event | Versi skema kontrak payload, misal `"1.0.0"`. |
| `correlation_id` | `string` (UUID v4) | Command & Event | ID korelasi end-to-end untuk melacak alur satu permintaan dari UI A → App A → App B → Kafka → App A. |
| `transaction_id` | `string` | Command & Event | Identifier unik transaksi peminjaman alat lab; juga dipakai sebagai **partition/routing key**. |
| `occurred_at` | `string` (ISO-8601) | Command & Event | Timestamp kejadian lengkap dengan zona waktu (offset), misal `"2026-12-15T12:10:00+07:00"`. |
| `aggregate_version` | `integer` (`>= 1`) | Command & Event | Nomor versi progresif state transaksi peminjaman (`1`, `2`, `3`, ...) untuk menjaga urutan state dan mencegah *stale overwrite*. |

---

## 5. Contoh Payload JSON Lengkap

### 5.1 RabbitMQ Command — `ProcessLoan` (`loan.commands.queue`)

Dikirim oleh **Aplikasi A** ke queue `loan.commands.queue` ketika mahasiswa/peminjam mengajukan peminjaman alat lab dan hasil pengecekan awal gRPC `CheckAssetAvailability` menyatakan stok tersedia.

- **AMQP Properties yang disarankan**:
  - `content_type`: `application/json`
  - `delivery_mode`: `2` (persistent)
  - `message_id`: sama dengan field `message_id` pada payload
  - `correlation_id`: sama dengan field `correlation_id` pada payload
  - `routing_key`: `TXN-20261215-0001` (`transaction_id`, atau header `x-transaction-id: TXN-20261215-0001` jika binding queue memakai routing key statis)

```json
{
  "message_id": "5f4e8c2a-7d19-4c8b-9a3e-1b2c3d4e5f01",
  "command_type": "ProcessLoan",
  "schema_version": "1.0.0",
  "correlation_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
  "transaction_id": "TXN-20261215-0001",
  "occurred_at": "2026-12-15T12:10:00+07:00",
  "aggregate_version": 1,
  "data": {
    "loan_id": "LN-20261215-0001",
    "borrower": {
      "borrower_id": "USR-2413000012",
      "nim": "2413000012",
      "name": "Dimas Wahyu Saputra",
      "email": "dimas.wahyu@lab.example.ac.id",
      "study_program": "Rekayasa Perangkat Lunak"
    },
    "item": {
      "asset_id": "AST-001",
      "asset_code": "LAB-MIC-01",
      "asset_name": "Mikroskop Binokuler Olympus CX23",
      "quantity": 2,
      "unit": "unit"
    },
    "loan_purpose": "Praktikum Biologi Sel Semester Ganjil",
    "lab_location": "Lab Biologi Dasar",
    "requested_at": "2026-12-15T12:10:00+07:00",
    "planned_pickup_at": "2026-12-15T13:00:00+07:00",
    "due_at": "2026-12-17T16:00:00+07:00",
    "requested_status": "PENDING_APPROVAL",
    "notes": "Mohon disiapkan dengan lensa objektif 40x dan 100x."
  }
}
```

---

### 5.2 Kafka Event — `loan.status.changed` (Topic: `loan.status.changed`)

Dipublikasikan oleh **Aplikasi B** ke topic Kafka `loan.status.changed` dengan **Kafka Partition Key = `transaction_id`** setiap kali status peminjaman berubah (misalnya setelah memproses `ProcessLoan`, saat operator menyetujui peminjaman, saat menyerahkan alat, saat alat dikembalikan, atau saat peminjaman ditolak/gagal).

- **Kafka Record Metadata**:
  - **Topic**: `loan.status.changed`
  - **Key**: `"TXN-20261215-0001"` (`transaction_id`)
  - **Headers**:
    - `event_type`: `loan.status.changed`
    - `schema_version`: `1.0.0`
    - `correlation_id`: `9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d`

```json
{
  "event_id": "8a9c1d3e-4f50-4b2a-8c7d-9e0f1a2b3c02",
  "event_type": "loan.status.changed",
  "schema_version": "1.0.0",
  "correlation_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
  "transaction_id": "TXN-20261215-0001",
  "occurred_at": "2026-12-15T12:12:00+07:00",
  "aggregate_version": 2,
  "data": {
    "loan_id": "LN-20261215-0001",
    "previous_status": "PENDING_APPROVAL",
    "new_status": "APPROVED",
    "borrower": {
      "borrower_id": "USR-2413000012",
      "nim": "2413000012",
      "name": "Dimas Wahyu Saputra"
    },
    "item": {
      "asset_id": "AST-001",
      "asset_code": "LAB-MIC-01",
      "asset_name": "Mikroskop Binokuler Olympus CX23",
      "quantity": 2,
      "unit": "unit",
      "available_stock_remaining": 5,
      "location": "Lab Biologi Dasar - Lemari A2"
    },
    "actor": {
      "actor_type": "OPERATOR",
      "actor_id": "OPR-101",
      "actor_name": "Siti Aminah"
    },
    "due_at": "2026-12-17T16:00:00+07:00",
    "reason": "Peminjaman disetujui operator dan stok alat telah direservasi."
  }
}
```

#### Nilai `new_status` yang Valid pada Event `loan.status.changed`
- `PENDING_APPROVAL` — Command `ProcessLoan` diterima Aplikasi B dan menunggu persetujuan operator.
- `APPROVED` — Operator menyetujui peminjaman dan stok alat telah direservasi.
- `HANDED_OVER` — Operator telah menyerahkan fisik alat kepada peminjam.
- `REJECTED` — Peminjaman ditolak (misalnya oleh operator atau karena stok berubah saat pemrosesan command).
- `RETURNED` — Alat telah dikembalikan ke Inventaris Lab dan stok dipulihkan.
- `FAILED` — Pemrosesan internal gagal secara permanen (berkorelasi dengan penanganan `loan.commands.failed`).
