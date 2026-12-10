# Bằng chứng Pilot trên GKE (2026-12-09)

Tập hợp kết quả kiểm chứng cụm GKE Standard (`bdsp`, `us-central1-a`, 1 node `storage` + 3 node `compute` × `e2-standard-2` = 8 vCPU, K8s `v1.36.4-gke.2377003`) cho giai đoạn pilot 1 ngày (`2024-01-10`) theo kế hoạch [`docs/infra/gcp-plan.md`](../../docs/infra/gcp-plan.md).

## Tóm tắt kết quả

| Hạng mục | Kết quả | Tệp bằng chứng |
|---|---|---|
| Nodes & PVC | 4 node `Ready` (`1 storage + 3 compute`), PVC `data-minio-0` `250Gi` (`standard-rwo`) và `data-postgres-0` `5Gi` đều `Bound` | [`nodes-and-pvc.txt`](nodes-and-pvc.txt), [`storage-classes.txt`](storage-classes.txt) |
| Node Allocatable (`e2-standard-2`) | `cpu: 1930m`, `memory: 6170232Ki` (~5,88 GiB), `ephemeral-storage: ~17,5 GiB` | [`node-allocatable.txt`](node-allocatable.txt) |
| Gate G1 (`check-g1.sh`) | **PASS** (buckets `raw/`, `warehouse/`, `spark-logs/`, round-trip OK) | [`check-g1.txt`](check-g1.txt) |
| Gate G2 (`check-g2.sh`) | **PASS** (2 executor trên `compute`, 20.000 dòng Iceberg + 2 snapshot) | [`check-g2.txt`](check-g2.txt) |
| Pilot `2024-01-10` Download (24 giờ, 8 luồng trên `storage`) | `SUMMARY {"ok": 24}`, **68 s** | [`pilot-2024-01-10.txt`](pilot-2024-01-10.txt) |
| Pilot `2024-01-10` Curate (`--driver-node storage --executors 3`) | `COMPLETED` trong **441 s**, `raw_lines = valid_unique = 5.048.176` (khớp tuyệt đối mốc kind, 0 lỗi, 0 trùng, `minio-0` 0 restart) | [`pilot-2024-01-10.txt`](pilot-2024-01-10.txt) |
| Đĩa MinIO `250Gi` `pd-balanced` (`O_DIRECT`, 4 GiB, bỏ qua page cache) | Ghi `bs=4M`: **226 MB/s**; Đọc `bs=4M` × 3 lượt: **237 / 237 / 237 MB/s**; Đọc `bs=256K` (1 GiB): **174 MB/s** | [`minio-disk-bench.txt`](minio-disk-bench.txt) |
| Đối soát tuần `2024-01-10..16` trên GKE | Download 6 ngày (`144` giờ): **173 s**; Curate khớp từng ngày với `docs/data-quality.md`, tổng **33.659.115 event** (34 trùng, 0 lỗi); chạy lại `2024-01-10` thêm **0 dòng** trên cả 11 bảng; `commit_count < 0` = **0**, `asset_count < 0` = **0**; PVC dùng **17 GiB / 246 GiB** (`14G` raw + `2.9G` warehouse) | [`week-2024-01-10-16-verify.txt`](week-2024-01-10-16-verify.txt), [`storage-usage-week1.txt`](storage-usage-week1.txt) |

## Lệnh tái lập chính

```bash
# 1. Tạo cụm & Artifact Registry (mirror image nền tránh Docker Hub 429)
GCP_PROJECT=<PROJECT_ID> bash infra/gcp/create-cluster.sh --yes
GCP_PROJECT=<PROJECT_ID> bash infra/gcp/setup-registry.sh --mirror

# 2. Deploy G1/G2 (Cloud Build tạo image amd64, PVC MinIO 250Gi)
export REGISTRY=us-central1-docker.pkg.dev/$GCP_PROJECT/bdsp
export MINIO_IMAGE=$REGISTRY/minio:2025.7.23 POSTGRES_IMAGE=$REGISTRY/postgres:16-alpine PYTHON_IMAGE=$REGISTRY/python:3.11-slim
export BUILD_WITH=cloudbuild USE_EXISTING_CLUSTER=1 MINIO_SIZE=250Gi
bash infra/scripts/deploy.sh && bash infra/scripts/check-g1.sh && bash infra/scripts/check-g2.sh

# 3. Pilot 1 ngày 2024-01-10
bash ingestion/run-download.sh 2024-01-10 2024-01-10 8
bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py \
  --name pilot-2024-01-10 --driver-node storage --executors 3 --executor-cores 1 --executor-memory 2g \
  -- --start 2024-01-10 --end 2024-01-10

# 4. Đo ghi/đọc trực tiếp (O_DIRECT, 4 GiB) đĩa MinIO
kubectl -n bdsp exec minio-0 -- dd if=/dev/zero of=/bitnami/minio/data/.bench_4g bs=4M count=1024 oflag=direct
kubectl -n bdsp exec minio-0 -- dd if=/bitnami/minio/data/.bench_4g of=/dev/null bs=4M iflag=direct
kubectl -n bdsp exec minio-0 -- rm -f /bitnami/minio/data/.bench_4g
```

## Nhận xét phục vụ báo cáo

1. **Allocatable thực tế** (`1930m` CPU, `5,88 GiB` RAM) xác nhận không nên chạy Trino/Superset cùng lúc với Spark benchmark (`serving.sh stop`), và việc ghim driver lên node `storage` (`--driver-node storage`) giải phóng trọn 3 node `compute` cho 3 executor mà không gây OOM hay restart trên `minio-0`.
2. **Thông lượng đĩa MinIO (`250Gi` `pd-balanced`)**: tốc độ đọc trực tiếp đạt **237 MB/s** ổn định qua 3 lần đọc 4 GiB (sát trần 240 MB/s của PD-balanced trên `e2-standard-2`) và **174 MB/s** với block 256 KiB; ghi tuần tự đạt **226 MB/s**. Mức này đủ cho workload Spark đọc Parquet zstd (~470 MB/ngày), chưa cần nâng lên `premium-rwo` (SSD).
3. **Lưu ý vận hành khi bật lại cụm (`infra/gcp/start.sh`)**: nếu pool `storage` lên trước pool `compute` vài phút, các pod hệ thống (`kube-dns` 260m, `metrics-server`, `spark-operator`, …) sẽ dồn hết lên node `storage` (tổng request ~`973m / 1930m`), khiến driver ghim `--driver-node storage` (`1000m`) bị `Pending` thiếu `43m` CPU. Giải pháp: bật pool `compute` trước hoặc restart `deploy/kube-dns` sau khi cụm lên để phân tán pod hệ thống sang `compute`.
