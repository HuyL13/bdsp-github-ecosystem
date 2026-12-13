# Hướng dẫn dựng lại hệ thống từ đầu (`SETUP.md`)

Tài liệu này hướng dẫn dựng lại toàn bộ nền tảng Lakehouse GitHub Ecosystem (**G1 → G5**, nạp thử 1 ngày dữ liệu và chạy 1 thí nghiệm) từ **tài khoản GCP Free Trial trống** (hoặc tài khoản GCP thông thường). Các lệnh dưới đây đã được kiểm chứng thực tế trên macOS (Apple Silicon `arm64`) và tương thích Linux / Windows Git Bash.

> **Lưu ý chi phí:** Không bấm *Upgrade/Activate* tài khoản trả phí khi dùng Free Trial. Đặt Budget Alert (25% / 50% / 80%) ngay trên GCP Billing. Hết mỗi buổi làm việc, **luôn chạy `bash infra/gcp/stop.sh --yes`** để đưa cả hai node pool về 0 VM (phí VM = $0/giờ, giữ nguyên PVC 250 GiB ~ $0,8/ngày).

---

## 0. Yêu cầu công cụ cục bộ

Cài đặt `gcloud`, `kubectl`, `helm`, và `gke-gcloud-auth-plugin`:

```bash
# macOS (Homebrew)
brew install --cask google-cloud-sdk
brew install kubernetes-cli helm
gcloud components install gke-gcloud-auth-plugin

# Windows (winget)
# winget install Google.CloudSDK Kubernetes.kubectl Helm.Helm
# gcloud components install gke-gcloud-auth-plugin
```

Đăng nhập và chọn project GCP:

```bash
gcloud auth login
export GCP_PROJECT="<YOUR_GCP_PROJECT_ID>"
gcloud config set project "$GCP_PROJECT"
```

Clone repository:

```bash
git clone https://github.com/HuyL13/bdsp-github-ecosystem.git
cd bdsp-github-ecosystem
```

---

## 1. Tạo cụm GKE Standard & Artifact Registry (~12 phút)

Cụm gồm 4 node `e2-standard-2` (tổng đúng **8 vCPU** — vừa giới hạn cứng của GCP Free Trial):
- Pool `storage` (1 node, label `bdsp/role=storage`): chạy MinIO (PVC `250Gi`), PostgreSQL (PVC `5Gi`), Downloader Job và Spark Driver (`--driver-node storage`).
- Pool `compute` (3 node, label `bdsp/role=compute`, tắt autoscaler): chạy Spark Executors, Trino và Superset.

```bash
# Xem trước lệnh (không tạo tài nguyên)
DRY_RUN=1 bash infra/gcp/create-cluster.sh

# Tạo cụm thật (tốn credit khi VM chạy)
bash infra/gcp/create-cluster.sh --yes

# Bật các API cần thiết, tạo Artifact Registry repo "bdsp" và mirror image nền tránh Docker Hub 429
bash infra/gcp/setup-registry.sh --mirror
```

Export biến môi trường từ output của `setup-registry.sh --mirror`:

```bash
export REGISTRY="us-central1-docker.pkg.dev/$GCP_PROJECT/bdsp"
export MINIO_IMAGE="$REGISTRY/minio:2025.7.23"
export POSTGRES_IMAGE="$REGISTRY/postgres:16-alpine"
export PYTHON_IMAGE="$REGISTRY/python:3.11-slim"
export BUILD_WITH=cloudbuild          # Build image amd64 trên Cloud Build (an toàn cả khi chạy từ Mac arm64)
export USE_EXISTING_CLUSTER=1
export MINIO_SIZE=250Gi               # Đặt đúng ngay lần đầu (PVC không thu nhỏ được)
```

---

## 2. Triển khai nền tảng lưu trữ & Spark Operator (G1 & G2, ~7 phút)

```bash
bash infra/scripts/deploy.sh

# Kiểm chứng Gate G1 (nodes, MinIO buckets, object round-trip)
bash infra/scripts/check-g1.sh

# Kiểm chứng Gate G2 (SparkApplication -> S3A MinIO -> Iceberg JDBC catalog Postgres)
bash infra/scripts/check-g2.sh
```

Kỳ vọng: cả hai lệnh in `G1 CHECK: PASS` và `G2 CHECK: PASS`; `kubectl -n bdsp get pvc` cho thấy `data-minio-0` (`250Gi`) và `data-postgres-0` (`5Gi`) đều `Bound`.

---

## 3. Triển khai lớp Serving: Trino & Superset (G4 & G5, ~9 phút)

```bash
bash infra/scripts/deploy-serving.sh

# Kiểm chứng Gate G4 (Trino quét catalog Iceberg "lake")
bash infra/scripts/check-g4.sh

# Kiểm chứng Gate G5 (Superset đăng nhập admin + SQL Lab truy vấn qua Trino)
bash infra/scripts/check-g5.sh
```

Mở giao diện web cục bộ (MinIO Console, Trino UI, Superset UI):

```bash
bash infra/scripts/ui.sh
```

> **Quan trọng trước khi chạy Spark ETL / Benchmark:** tắt Trino & Superset để nhường RAM node `compute`:
> ```bash
> bash infra/scripts/serving.sh stop
> ```

---

## 4. Nạp thử 1 ngày dữ liệu GH Archive (`2024-01-10`, ~9 phút)

```bash
# 1. Tải 24 file giờ (2,38 GB .json.gz) trực tiếp trên node storage (~1 phút)
bash ingestion/run-download.sh 2024-01-10 2024-01-10 8

# 2. Parse JSON -> 11 bảng Iceberg (driver trên storage, 3 executor trên 3 node compute, ~7 phút)
bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py \
  --name pilot-2024-01-10 --driver-node storage --executors 3 --executor-cores 1 --executor-memory 2g \
  -- --date 2024-01-10
```

Kỳ vọng trong log driver: `raw_lines: 5048176`, `valid_unique: 5048176`, `rejected: {}`, `PARSE_EVENTS_OK`.

Để nạp nhiều ngày mẫu không liên tiếp (như 30 ngày G6 trong `docs/schema/dataset-scope.md`), dùng `--dates`:

```bash
bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py \
  --name curate-batch --driver-node storage --executors 3 \
  -- --dates "2024-01-24,2024-02-10,2024-02-24"
```

---

## 5. Chạy thử 1 thí nghiệm (ví dụ Scale-out hoặc Data-Scale)

Đảm bảo đã chạy `bash infra/scripts/serving.sh stop`:

```bash
# Chạy 1 lượt benchmark G7 trên dữ liệu đã nạp
bash infra/scripts/submit-job.sh spark-jobs/analytics/repo_monthly_benchmark.py \
  --name smoke-bench --driver-node storage --executors 3 -- --iterations 1

# Hoặc chạy thí nghiệm Scale-out vật lý (3 -> 2 -> 1 node, 4 lượt mỗi cấu hình)
export JOB=spark-jobs/analytics/repo_monthly_benchmark.py DRIVER_NODE=storage
NODE_SCALING=1 EXECUTORS="3 2 1" REPEATS=4 bash experiments/scale-out/run.sh
```

---

## 6. Dừng cụm sau buổi làm việc & Dọn dẹp cuối dự án

```bash
# Cuối mỗi buổi làm việc (đưa VM về 0, giữ nguyên PVC & dữ liệu)
bash infra/gcp/stop.sh --yes

# Bật lại cho buổi sau (tự động bật pool compute trước storage để tránh pod hệ thống chiếm CPU storage)
bash infra/gcp/start.sh --yes

# Hết dự án (HUỶ TOÀN BỘ DỮ LIỆU & PVC — chỉ chạy sau khi đã lưu mọi kết quả vào repo)
bash infra/gcp/delete.sh --i-have-saved-results bdsp
gcloud artifacts repositories delete bdsp --location=us-central1 --project="$GCP_PROJECT" --quiet
```

## Môi trường phát triển cục bộ (`kind`)

Để phát triển nhanh với 1 ngày dữ liệu trên máy cá nhân (không cần GCP):

```bash
bash infra/scripts/deploy.sh          # Tạo cụm kind + MinIO + Postgres + Spark Operator
bash infra/scripts/check-g1.sh && bash infra/scripts/check-g2.sh
```
