# Kiến trúc hệ thống

```mermaid
flowchart LR
    GH[(GH Archive<br/>data.gharchive.org<br/>.json.gz theo giờ)]

    subgraph K8S[Kubernetes cluster — namespace bdsp]
        direction LR
        DL[Downloader<br/>CronJob]

        subgraph STORAGE[node: bdsp/role=storage]
            MINIO[(MinIO S3<br/>raw/ · warehouse/ · spark-logs/)]
            PG[(PostgreSQL<br/>Iceberg JDBC catalog)]
        end

        subgraph COMPUTE[nodes: bdsp/role=compute]
            OP[Spark Operator]
            DRV[Spark driver]
            EX1[executor]
            EX2[executor]
            TRINO[Trino]
        end

        SUP[Superset]
    end

    GH -->|HTTP| DL -->|put .json.gz| MINIO
    OP -->|SparkApplication| DRV
    DRV --- EX1 & EX2
    EX1 & EX2 -->|S3A: đọc raw| MINIO
    EX1 & EX2 -->|S3FileIO: ghi Iceberg Parquet| MINIO
    DRV -->|commit snapshot| PG
    TRINO -->|metadata| PG
    TRINO -->|scan Parquet| MINIO
    SUP -->|SQL| TRINO
```

## Luồng dữ liệu

| Bước | Từ → Đến | Định dạng | Phụ trách |
|---|---|---|---|
| 1. Ingestion | GH Archive → `s3://raw/gharchive/YYYY/MM/DD/` | `.json.gz` gốc, không sửa | Độ |
| 2. Curate | `raw` → `lake.curated.*` | Iceberg (Parquet), partition theo `days(created_at)` | Độ |
| 3. Aggregate | `lake.curated.*` → `lake.gold.*` | Iceberg | Hoàng |
| 4. Serve | Trino trên catalog `lake` | SQL | Huy (hạ tầng), Hoàng (query) |
| 5. Visualize | Superset → Trino | Dashboard | Hoàng |

## Trạng thái

| Gate | Thành phần | Trạng thái |
|---|---|---|
| G1 | K8s 4 node + MinIO | ✅ chạy trên kind |
| G2 | Spark Operator + Iceberg JDBC catalog | ✅ chạy trên kind |
| G3 | Bảng curated `lake.curated.*` | ✅ |
| G4 | Trino | ✅ chạy trên kind |
| G5 | Superset | ✅ chạy trên kind |
