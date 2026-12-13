# Mining the Global Open-Source Software Ecosystem

**Big Data Storage and Processing — Capstone Project 3 (2026)**  
School of ICT, Hanoi University of Science and Technology

Thành viên: **Huy** · **Hiếu** · **Hoàng**

## Câu hỏi nghiên cứu

> Làm thế nào để một nền tảng dữ liệu có khả năng mở rộng mô tả được sự tiến hoá của hệ sinh thái mã nguồn mở
> và phát hiện các repository/cộng đồng có hoạt động thay đổi nhanh?

## Trạng thái hoàn thành (Chốt trên GKE — 30 ngày năm 2024 · 147,03M event)

| Mốc / Hạng mục | Trạng thái | Kết quả & Đường dẫn |
|---|---|---|
| G1–G2: GKE Standard (8 vCPU) + MinIO (250Gi) + Spark + Iceberg | ✅ | [docs/architecture.md](docs/architecture.md) · [docs/architecture.png](docs/architecture.png) · [docs/SETUP.md](docs/SETUP.md) |
| G3 & G6: Dữ liệu chốt 30 ngày 2024 (`147.033.443` event, `60 GiB` raw, `0` lỗi) | ✅ | Snapshot `5251356623844230468` · [docs/data-quality.md](docs/data-quality.md) · [docs/schema/event-schema.md](docs/schema/event-schema.md) |
| G4–G5: Trino 1.45 + Apache Superset 5.0 Dashboard (7 biểu đồ + bộ lọc ngày) | ✅ | [dashboards/github-ecosystem-30days-dashboard.zip](dashboards/github-ecosystem-30days-dashboard.zip) · [Ảnh dashboard](docs/img/superset-dashboard-30days.png) |
| Analytics A1–A9 trên toàn bộ 147,03M event | ✅ | [sql/analytics/](sql/analytics/) · [experiments/analytics/results/](experiments/analytics/results/) · [docs/analytics-results.md](docs/analytics-results.md) |
| Storage Format (`JSON.gz` vs `Parquet` vs `Iceberg`) | ✅ | Gọn **15–16×**, nhanh **7,6×–71×** · [experiments/storage-format/README.md](experiments/storage-format/README.md) |
| Partitioning (`days(created_at)` vs `(days(created_at), type)`) | ✅ | Nhanh tới **4,49×** (đánh đổi 450 file / skew 270×) · [experiments/partitioning/README.md](experiments/partitioning/README.md) |
| Data-Scale (`10M → 50M+ → 100M+ → 147M` event) | ✅ | Tuyến tính **~1,88–1,94M event/s** · [experiments/data-scale/README.md](experiments/data-scale/README.md) |
| Scale-out (`1 → 2 → 3` node vật lý & `1 → 2 → 4` executor) | ✅ | **`2,50×` / `83%` efficiency** (chạy ngược `3→2→1`, trung vị 4 lượt khớp `summary.md`) · [experiments/scale-out/README.md](experiments/scale-out/README.md) |
| Fault Tolerance (Kill Executor Pod × 2 & Xoá VM GCP thật × 2) | ✅ | Pod **+9–11%**; VM `Ready` lại sau **150–157s**; checksum khớp **100%** · [experiments/fault-tolerance/README.md](experiments/fault-tolerance/README.md) |
| Execution Plan (Spark AQE + Trino `EXPLAIN ANALYZE`) | ✅ | Stage 0 = 67% CPU, 860,6 MiB shuffle; Pruning cắt **179× I/O** / **99,46% dòng** · [experiments/execution-plan/README.md](experiments/execution-plan/README.md) |
| Báo cáo, Slide thuyết trình & Kịch bản Demo | ✅ | [report.md](docs/report/report.md) · [report.pdf](docs/report/report.pdf) · [slides.pdf](docs/report/slides.pdf) · [demo.md](docs/report/demo.md) · [video-script.md](docs/report/video-script.md) |

## Kiến trúc hệ thống

![Kiến trúc Lakehouse trên GKE](docs/architecture.png)

```text
GH Archive (.json.gz theo giờ — 720 file = 60 GiB)
   → Downloader K8s Job (node storage, 8 luồng, MD5 idempotent)
   → MinIO S3 raw/ (PVC 250Gi pd-balanced, 237 MB/s đọc O_DIRECT)
   → Spark 3.5.7 on GKE (3 node compute, parse JSON, MERGE INTO ACID)
   → Apache Iceberg 1.10 + Postgres 16 JDBC Catalog (11 bảng curated = 13 GiB + 9 bảng gold)
   → Trino 1.45 (SQL serving)
   → Apache Superset 5.0 (7 biểu đồ + bộ lọc ngày)
```

Triển khai chính thức trên **Google Kubernetes Engine (GKE Standard)** (`us-central1-a`, 1 node `storage` + 3 node `compute` × `e2-standard-2` = 8 vCPU). Xem hướng dẫn tái dựng từ đầu tại [docs/SETUP.md](docs/SETUP.md) và nhật ký vận hành chi phí tại [docs/infra/gcp-log.md](docs/infra/gcp-log.md).

## Bắt đầu nhanh

### 1. Phát triển local trên `kind`
```bash
bash infra/scripts/deploy.sh                                   # dựng cụm kind + MinIO + Postgres + Spark + Iceberg
bash infra/scripts/check-g1.sh && bash infra/scripts/check-g2.sh
bash infra/scripts/submit-job.sh spark-jobs/examples/hello_lake.py
```

### 2. Chạy trên GKE (GCP)
```bash
GCP_PROJECT=<project-id> bash infra/gcp/create-cluster.sh
GCP_PROJECT=<project-id> bash infra/gcp/setup-registry.sh --mirror
# Dừng cụm về 0 VM sau khi làm xong (giữ nguyên PVC 250Gi):
GCP_PROJECT=<project-id> bash infra/gcp/stop.sh
# Bật lại cụm để demo/bảo vệ:
GCP_PROJECT=<project-id> bash infra/gcp/start.sh
```
Chi tiết đầy đủ: [docs/SETUP.md](docs/SETUP.md) · [infra/cluster/gke.md](infra/cluster/gke.md).

## Cấu trúc repository

```text
infra/          # Helm values, manifests K8s, script triển khai kind & GKE (infra/gcp/)
ingestion/      # Downloader Python 8 luồng (MD5 idempotent) + K8s Job
spark-jobs/     # Job curate (parse_events.py, data_quality.py), benchmark G7, analytics gold
sql/            # 9 query phân tích hệ sinh thái A1–A9 (sql/analytics/) & query mẫu Hoàng
dashboards/     # Export Superset 30 ngày (.zip đã kiểm chứng re-import)
experiments/    # Toàn bộ script, driver log, CSV kết quả & README của mọi thí nghiệm
docs/           # Kiến trúc, schema, data quality, analytics, hướng dẫn SETUP, báo cáo & slides
```

## Tài liệu chính

- **Báo cáo & Thuyết trình:** [docs/report/report.md](docs/report/report.md) · [docs/report/report.pdf](docs/report/report.pdf) · [docs/report/slides.pdf](docs/report/slides.pdf) · [docs/report/demo.md](docs/report/demo.md) · [docs/report/video-script.md](docs/report/video-script.md)
- **Hướng dẫn dựng hệ thống:** [docs/SETUP.md](docs/SETUP.md) · [infra/cluster/gke.md](infra/cluster/gke.md) · [docs/infra/gcp-log.md](docs/infra/gcp-log.md)
- **Thiết kế dữ liệu & Chất lượng:** [docs/schema/dataset-scope.md](docs/schema/dataset-scope.md) · [docs/schema/event-schema.md](docs/schema/event-schema.md) · [docs/data-quality.md](docs/data-quality.md)
- **Phân tích hệ sinh thái:** [docs/analytics-plan.md](docs/analytics-plan.md) · [docs/analytics-results.md](docs/analytics-results.md)

## Quy ước làm việc

- `main` luôn chạy được và chứa toàn bộ sản phẩm đã kiểm chứng.
- Mọi thí nghiệm đều có script + raw log + CSV kết quả lưu trong `experiments/<tên-thí-nghiệm>/` để tái lập được.
- Không commit credentials, email cá nhân, kubeconfig hay đường dẫn máy cục bộ.
