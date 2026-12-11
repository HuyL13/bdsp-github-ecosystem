# Kiến trúc hệ thống (GKE Lakehouse — Topic 3: GitHub Ecosystem)

Ảnh sơ đồ kiến trúc: ![BDSP GKE Architecture](architecture.png)

```mermaid
flowchart LR
    GH[(GH Archive<br/>data.gharchive.org<br/>.json.gz theo giờ)]
    AR[(GCP Artifact Registry<br/>& Cloud Build amd64)]

    subgraph GKE[GKE Standard Zonal — us-central1-a — namespace bdsp]
        direction LR

        subgraph STORAGE[Node pool: storage — 1 x e2-standard-2 — bdsp/role=storage]
            DL[Downloader Job<br/>8 workers]
            DRV[Spark Driver<br/>--driver-node storage]
            MINIO[(MinIO S3<br/>PVC 250 GiB pd-balanced<br/>raw/ · warehouse/ · spark-logs/)]
            PG[(PostgreSQL 16<br/>PVC 5 GiB<br/>Iceberg JDBC Catalog + Superset DB)]
        end

        subgraph COMPUTE[Node pool: compute — 3 x e2-standard-2 — bdsp/role=compute]
            OP[Spark Operator<br/>v2.5.2]
            EX1[Spark Executor 1<br/>1c / 2 GiB]
            EX2[Spark Executor 2<br/>1c / 2 GiB]
            EX3[Spark Executor 3<br/>1c / 2 GiB]
            TRINO[Trino 1.45.0<br/>Coordinator + Worker]
            SUP[Apache Superset 5.0.0<br/>Dashboard & SQL Lab]
        end
    end

    GH -->|HTTPS| DL -->|PutObject .json.gz| MINIO
    AR -.->|pull amd64 images| COMPUTE
    OP -->|SparkApplication| DRV
    DRV --- EX1 & EX2 & EX3
    EX1 & EX2 & EX3 -->|S3A: đọc raw| MINIO
    EX1 & EX2 & EX3 -->|S3FileIO: Parquet zstd| MINIO
    DRV -->|ACID MERGE / snapshot| PG
    TRINO -->|Iceberg metadata| PG
    TRINO -->|scan Parquet zstd| MINIO
    SUP -->|Trino SQL| TRINO
    SUP -->|metadata| PG
```

## Luồng dữ liệu

| Bước | Từ → Đến | Định dạng & công nghệ | Ghi chú vận hành |
|---|---|---|---|
| 1. Ingestion | GH Archive → `s3://raw/gharchive/YYYY/MM/DD/` | `.json.gz` nguyên bản (720 file = 60 GiB) | Chạy trên node `storage` để raw không qua mạng nội bộ 2 lần |
| 2. Curate (ETL) | `raw` → `lake.curated.*` (11 bảng) | Apache Iceberg (Parquet `zstd`), partition `days(created_at)` | Spark 3.5.7 (`MERGE INTO` idempotent, snapshot chốt `5251356623844230468`) |
| 3. Experiment Layouts | `lake.curated.events` → `lake.exp.events_part_b` & Parquet | Layout B `(days(created_at), type)` & Parquet tuần | Đo partitioning & storage format (serving tắt) |
| 4. Analytics & Serve | Trino trên catalog Iceberg `lake` | Distributed SQL (`sql/analytics/`, `sql/hoang/`) | Tắt bằng `serving.sh stop` khi benchmark Spark |
| 5. Visualize | Apache Superset 5.0.0 → Trino | Dashboard ≥ 6 biểu đồ + bộ lọc ngày | Export zip lưu trong `dashboards/` |

## Trạng thái các Gate

| Gate | Thành phần | Trạng thái trên GKE | Bằng chứng |
|---|---|---|---|
| **G1** | GKE 4 node (`1 storage + 3 compute`) + MinIO PVC 250 GiB | ✅ PASS | `experiments/gke-pilot/check-g1.txt` |
| **G2** | Spark Operator 2.5.2 + Iceberg JDBC Catalog (Postgres) | ✅ PASS | `experiments/gke-pilot/check-g2.txt` |
| **G3** | Tuần curated `2024-01-10..16` (33,66M event, khớp kind) | ✅ PASS | `experiments/gke-pilot/week-2024-01-10-16-verify.txt` |
| **G4** | Trino 1.45.0 quét catalog `lake` (30 ngày) | ✅ PASS | `experiments/gke-serving/check-g4.txt` |
| **G5** | Apache Superset 5.0.0 → Trino SQL Lab | ✅ PASS | `experiments/gke-serving/check-g5.txt` |
| **G6** | 30 ngày 2024 (`147.033.443` event, snapshot `5251356623844230468`) | ✅ PASS | `docs/data-quality.md`, `experiments/gke-pilot/g6-30days-summary.txt` |
