# Quyết định hạ tầng (W1–W2, Huy)

## 1. Kiểm kê phần cứng

| Máy | CPU | RAM | Disk trống | Ghi chú |
|---|---|---|---|---|
| Máy Huy | Intel Core Ultra 7 155H (16 nhân / 22 luồng) | 31,4 GB (Docker dùng ~16 GB) | C: 181 GB, D: 298 GB | Đang chạy cụm kind dev |
| Máy Độ | _cần điền_ | | | |
| Máy Hoàng | _cần điền_ | | | |

**Ước lượng nhu cầu** (dataset 30–80 GB nén):

| Thành phần | RAM | Disk |
|---|---|---|
| MinIO (raw `.json.gz` + Iceberg Parquet + bản thí nghiệm Parquet) | 1–2 GB | ~1,5–2,5 × dataset ⇒ 100–200 GB |
| Postgres (catalog) | 256 MB | < 1 GB |
| Spark driver | 1–2 GB | — |
| Spark executor × 4 | 4 × 2–4 GB | shuffle spill 20–50 GB |
| Trino coordinator + worker | 4–6 GB | — |
| Superset, Prometheus, Grafana | 2–3 GB | ~5 GB |
| **Tổng** | **~20–30 GB** | **~150–250 GB** |

## 2. Quyết định: kind cho phát triển, k3s nhiều máy (hoặc cloud) cho thí nghiệm

- **W3–W9: mỗi thành viên tự dựng `kind` trên máy mình** bằng cùng `infra/scripts/deploy.sh`. Ai cũng có ngay một cụm K8s thật 4 node, không phụ thuộc mạng giữa các máy, và chứng minh được hệ thống dựng lại được (reproducible). Code dùng chung qua Git, dữ liệu dev mỗi máy tự nạp. Hướng dẫn: `docs/HANDOFF-Do.md`.
- **W10–W11 (thí nghiệm): k3s trên ≥ 3 máy thật hoặc VM cloud.** Mọi node kind chạy chung một máy nên cùng tranh CPU/disk. Kết quả scale-out 1 → 2 → 4 worker trên kind sẽ **bị méo**, cần cụm thật để đo cho đúng.
- Toàn bộ manifest dùng chung cho cả hai (chỉ khác bước nạp image, xem `infra/cluster/k3s.md`).

**Việc cần làm:** đến W8, Độ và Hoàng cho biết máy có tham gia cụm k3s được không. Nếu không đủ máy thì dùng student credit (GCP/Azure) thuê 3 VM khoảng 4 vCPU / 16 GB.

> **Cảnh báo dung lượng:** Docker Desktop lưu dữ liệu trên ổ C: (181 GB trống). Trước khi nạp dữ liệu đầy đủ, chuyển *Disk image location* của Docker Desktop sang ổ D: (Settings → Resources → Advanced).

## 3. Lựa chọn công nghệ và lý do

| Lớp | Chọn | Lý do | Phương án khác đã cân nhắc |
|---|---|---|---|
| Điều phối | Kubernetes (kind/k3s) | Đề bắt buộc K8s/cloud; k3s nhẹ, cài một lệnh | Docker Compose (đề không chấp nhận), Docker Swarm |
| Object storage | MinIO | API S3 chuẩn, có trong reference architecture, Spark/Trino đều hỗ trợ | HDFS (nặng, nhiều thành phần); SeaweedFS |
| Table format | Apache Iceberg | Snapshot/time travel, hidden partitioning (`days(created_at)`), schema evolution, compaction; Spark và Trino hỗ trợ tốt. Đề yêu cầu so sánh với Parquet thuần | Delta Lake (Trino hỗ trợ kém hơn), Parquet thuần (không có ACID/snapshot) |
| Catalog | Iceberg JDBC trên Postgres | Đơn giản nhất mà Spark và Trino đều dùng chung được | Hive Metastore (thêm 1 service Java nặng), Nessie, REST catalog |
| Xử lý | Spark 3.5.7 | Xử lý JSON lồng nhau mạnh, AQE, có Spark UI để phân tích execution plan (yêu cầu của đề) | Flink (thiên về streaming), Dask |
| Chạy job | Spark Operator | Job là YAML khai báo, dễ tái lập, dễ chỉnh số executor cho thí nghiệm scale-out | `spark-submit` thủ công |
| Truy cập S3 | S3A (file thô) + Iceberg S3FileIO (bảng) | S3A cần để đọc `.json.gz`; S3FileIO là IO khuyến nghị của Iceberg | Chỉ dùng S3A |

| SQL serving | Trino 484 | Đọc thẳng Iceberg qua cùng JDBC catalog, không phải copy dữ liệu; có `EXPLAIN ANALYZE` cho thí nghiệm partition | ClickHouse (phải nạp lại dữ liệu vào kho riêng) |
| Dashboard | Superset 5.0.0 | Nối Trino sẵn, SQL Lab cho phân tích | Grafana (thiên về time-series; chỉ dùng cho giám sát) |
| Giám sát | kube-prometheus-stack | Metric CPU/RAM/network theo pod, scrape 10 s | Chỉ dùng Spark UI (không có metric tài nguyên node) |

## 4. Rủi ro đã biết

| Rủi ro | Ảnh hưởng | Xử lý |
|---|---|---|
| **Image MinIO chính thức đã bị gỡ** (`minio/minio`, `quay.io/minio/minio` không pull được, MinIO ngừng phát hành bản community từ 2025) | Không cài MinIO theo hướng dẫn cũ được | Dùng `bitnamilegacy/minio:2025.7.23`, bản đóng gói cuối, pull được. Bản này đã đóng băng, không còn cập nhật bảo mật, chấp nhận được cho đồ án. Nếu image này cũng mất: thay bằng SeaweedFS hoặc RustFS (đều có API S3) và chỉ cần sửa `infra/k8s/minio.yaml` |
| Đo scale-out trên kind bị méo | Kết luận sai về speedup | Chạy thí nghiệm chính trên k3s nhiều máy (mục 2) |
| Ổ C: đầy khi nạp dữ liệu | Docker/cụm hỏng | Chuyển disk image Docker sang D: trước G6 |
| Một node MinIO là single point of failure | Kill node storage làm hỏng toàn bộ | Thí nghiệm fault tolerance chỉ kill node `compute`. (Stretch) MinIO distributed 4 pod (erasure coding) |
