# Technical Test Data Engineer - Lion Parcel
## _Solusi Pipeline Data ELT Cloud-Native_

[![Python Version](https://img.shields.io/badge/Python-3.9-blue.svg)](https://www.python.org/downloads/release/python-390/)
[![Docker Compose](https://img.shields.io/badge/Docker%20Compose-v2-blue.svg)](https://docs.docker.com/compose/)
[![AWS Stack](https://img.shields.io/badge/AWS-S3%2C%20Redshift-orange.svg)](https://aws.amazon.com/)

Dokumen ini menjelaskan desain, arsitektur, dan panduan operasional untuk solusi pipeline data end-to-end. Tujuan utama dari proyek ini adalah membangun pipeline ELT (Extract, Load, Transform) yang tangguh untuk memindahkan dan memproses data dari source database (PostgreSQL) ke Data Warehouse (AWS Redshift Serverless).

Pipeline ini menangani:
- **Retail Transactions**: Beban Inkremental berdasarkan `updated_at`.
- **Soft Delete Handling**: Logika `MERGE` di Redshift untuk sinkronisasi baris yang ditandai `deleted_at`.
- **Bonus JSON Summary**: Beban Penuh bulanan dengan agregasi `load_time`.
- ✨ ELT Magic ✨

## Features

Solusi ini mengadopsi pola ELT: Python bertanggung jawab untuk Extract dan Load data mentah (sebagai Parquet) ke S3, sedangkan Redshift melakukan Transformasi akhir.

### Arsitektur Pipeline ELT
1.  **Extract (E)**: Python terhubung ke PostgreSQL, menarik data inkremental berdasarkan High-Water Mark (HWM) yang disimpan di file `/app/last_run_main.txt`.
2.  **Load (L) ke S3**: Data diubah menjadi format Parquet yang dioptimalkan dan diunggah ke S3 staging bucket.
3.  **Load (L) ke Redshift**: Perintah `COPY` memuat data Parquet ke tabel staging sementara di Redshift.
4.  **Transform (T)**: Logika SQL `MERGE` (DELETE + INSERT) dieksekusi di Redshift untuk menerapkan pembaruan, soft delete, dan data baru ke tabel akhir.

### Struktur Data Warehouse (Redshift)
Tabel DWH dirancang dengan kunci distribusi dan pengurutan untuk performa query yang optimal:

| Tabel | Tipe Load | Kunci Desain |
| :--- | :--- | :--- |
| `dwh_retail_transactions` | Incremental (MERGE) | `DISTKEY(id)`, `SORTKEY(updated_at)` |
| `dwh_json_summary` | Full Load (TRUNCATE & INSERT) | `DISTKEY(id)`, `SORTKEY(runtime_date)` |

### Persistensi dan Idempotency
Untuk memastikan pipeline dapat di-restart tanpa kehilangan status, kami menggunakan Named Volumes Docker:
- **`app_data`**: Mempersistenkan checkpoint HWM (`/app/last_run_main.txt`) dan flag eksekusi bulanan.
- **`postgres_data`**: Mempersistenkan data PostgreSQL agar data awal tidak perlu dibuat ulang.

## Tech

Proyek ini menggunakan beberapa teknologi open source dan cloud:

- [PostgreSQL](https://www.postgresql.org/) - Database Sumber
- [Python](https://www.python.org/) - Skrip ETL
- [AWS S3](https://aws.amazon.com/s3/) - Staging Layer
- [AWS Redshift Serverless](https://aws.amazon.com/redshift/redshift-serverless/) - Data Warehouse (DWH)
- [Parquet](https://parquet.apache.org/) - Format file
- [Docker Compose](https://docs.docker.com/compose/) - Orkestrasi

## Docker Execution

Pipeline ini dirancang untuk berjalan di dalam kontainer Docker.

### Prerequisites
1.  Docker Desktop harus berjalan (Status "Running").
2.  Pastikan semua file Python (`main_etl.py`, `bonus_etl.py`, `entrypoint.sh`, `requirements.txt`) berada di dalam sub-direktori `app/`.
3.  Pastikan IAM Role Redshift Anda (untuk perintah `COPY`) telah diasosiasikan dengan Namespace Redshift Serverless dan memiliki izin `AmazonS3ReadOnlyAccess`.

### Configuration
Buat dan isi file `.env` di root proyek:

```env
#--- AWS Credentials
AWS_ACCESS_KEY_ID=ISI_ACCESS_KEY_ANDA
AWS_SECRET_ACCESS_KEY=ISI_SECRET_KEY_ANDA
AWS_REGION=isi_region_anda
#--- Redshift Connection
REDSHIFT_HOST=isi_host_redshift_anda.xxxx.redshift-serverless.amazonaws.com
REDSHIFT_DB=dev
REDSHIFT_USER=awsuser
REDSHIFT_PASSWORD=isi_password_redshift_anda
#--- S3 & IAM Role for COPY ---
S3_BUCKET_NAME=isi_nama_bucket_s3_anda
REDSHIFT_IAM_ROLE_ARN=arn:aws:iam::xxxx:role/isi_nama_role_redshift
```
### Running the Stack
Jalankan perintah ini dari root proyek untuk build dan run.
```bash
# Lakukan build ulang untuk memastikan semua perbaikan kode di-apply
docker-compose build
```
## Development & Testing

Panduan untuk memverifikasi logika pipeline.

### FASE I: Uji Incremental Load dan Soft Delete

#### 4.1. Uji Penambahan Data Baru (INSERT)

* **Tujuan**: Memastikan pipeline mendeteksi baris baru.
* **Tindakan**: Masukkan transaksi baru di PostgreSQL.
    ```bash
    docker exec -it source_db psql -U user -d lionparcel -c "INSERT INTO retail_transactions (customer_id, last_status, pos_origin, pos_destination, updated_at) VALUES (104, 'NEW_ORDER', 'Jakarta', 'B', NOW());"
    ```
* **Tunggu**: 60 detik.
* **Verifikasi (Redshift Query)**: Cek total baris.
    ```bash
    docker exec -it etl_app python -c "import redshift_connector; import os; conn = redshift_connector.connect(host=os.environ ['REDSHIFT_HOST'], database=os.environ ['REDSHIFT_DB'], user=os.environ['REDSHIFT_USER'], password=os.environ['REDSHIFT_PASSWORD']); cursor = conn.cursor(); cursor.execute('SELECT COUNT(*) FROM public.dwh_retail_transactions;'); print('Total Rows:', cursor.fetchone()[0]); conn.close();"
    ```

#### 4.2. Uji Soft Delete di PostgreSQL

* **Tindakan**: Tandai transaksi ID 103 sebagai terhapus.
    ```bash
    docker exec -it source_db psql -U user -d lionparcel -c "UPDATE retail_transactions SET deleted_at = NOW(), updated_at = NOW() WHERE id = 103;"
    ```
* **Tunggu**: 60 detik.

#### 4.3. Verifikasi Soft Delete di Redshift (Kunci Sukses)

* **Tujuan**: Memastikan kolom `deleted_at` diperbarui.
* **Verifikasi**:
    ```bash
    docker exec -it etl_app python -c "import redshift_connector; import os; conn = redshift_connector.connect(host=os.environ['REDSHIFT_HOST'], database=os.environ['REDSHIFT_DB'], user=os.environ ['REDSHIFT_USER'], password=os.environ['REDSHIFT_PASSWORD']); cursor = conn.cursor(); cursor.execute('SELECT deleted_at FROM public.dwh_retail_transactions WHERE id = 103;'); result = cursor.fetchone(); print('Soft Delete Status:', 'SUCCESS' if result is not None and result[0] is not None else 'FAILED (NULL)'); conn.close();"
    ```
* **Output Diharapkan**: `Soft Delete Status: SUCCESS`.

#### 4.4. Uji Pembaruan Data Non-Delete (Update Status)

* **Tujuan**: Memastikan operasi MERGE dapat memperbarui kolom biasa.
1.  **Tindakan**: Perbarui status ID 104.
    ```bash
    docker exec -it source_db psql -U user -d lionparcel -c "UPDATE retail_transactions SET last_status = 'PROCESSED_WAREHOUSE', updated_at = NOW() WHERE id = 104;"
    ```
2.  **Tunggu**: 60 detik.
3.  **Verifikasi**:
    ```bash
    docker exec -it etl_app python -c "import redshift_connector; import os; conn = redshift_connector.connect(host=os.environ['REDSHIFT_HOST'], database=os.environ['REDSHIFT_DB'], user=os.environ['REDSHIFT_USER'], password=os.environ ['REDSHIFT_PASSWORD']); cursor = conn.cursor(); cursor.execute('SELECT last_status, deleted_at FROM public.dwh_retail_transactions WHERE id = 104;'); result = cursor.fetchone(); print(f'New Status: {result[0]}'); print(f'Deleted Status is NULL: {result[1] is None}'); conn.close();"
    ```
* **Output Diharapkan**: `New Status: PROCESSED_WAREHOUSE` dan `Deleted Status is NULL: True`.

---

### FASE II: Uji Bonus Job (Task Bonus)

#### 4.5. Jalankan Pipeline Bonus Job (Manual)

* **Tindakan**: Memicu full load bulanan.
    ```bash
    docker exec etl_app python /app/bonus_etl.py
    ```

#### 4.6. Verifikasi Agregasi Data di Redshift

* **Tujuan**: Memastikan data JSON diagregasi dan dikonversi ke menit.
* **Verifikasi**:
    ```bash
    docker exec -it etl_app python -c "import redshift_connector; import os; conn = redshift_connector.connect(host=os.environ ['REDSHIFT_HOST'], database=os.environ['REDSHIFT_DB'], user=os.environ ['REDSHIFT_USER'], password=os.environ['REDSHIFT_PASSWORD']); cursor = conn.cursor(); cursor.execute('SELECT COUNT(*), MIN(load_time), MAX(load_time) FROM public.dwh_json_summary;'); count, min_lt, max_lt = cursor.fetchone(); print(f'Bonus Job Rows: {count}'); print(f'Load Time (Minutes) Range: {min_lt:.4f} to {max_lt:.4f}'); conn.close();"
    ```
* **Output Diharapkan**: `Bonus Job Rows:` > 0 dan `Load Time (Minutes) Range` berupa nilai desimal kecil.

#### 4.7. Pembersihan Lingkungan

* **Tindakan**: Untuk menghentikan dan menghapus semua data (termasuk checkpoint ETL dan data PostgreSQL):
    ```bash
    docker-compose down -v
    ```

---

## License

MIT