# Kịch bản Demo hệ thống (10–15 phút) & Video dự phòng

Kịch bản demo trực tiếp trên cụm GKE `bdsp` (`us-central1-a`, 30 ngày dữ liệu 2024 — **147.033.443 event**). Chuẩn bị thêm **1 bản quay video màn hình** toàn bộ kịch bản dưới đây trước buổi bảo vệ phòng trường hợp mạng hội trường chập chờn hoặc hết hạn trial.

---

## 0. Chuẩn bị trước giờ trình bày (~10 phút trước demo)

```bash
export GCP_PROJECT="<PROJECT_ID>"
export REGISTRY="us-central1-docker.pkg.dev/$GCP_PROJECT/bdsp"

# 1. Bật cụm (3 phút) và kiểm tra 4 node + MinIO/Postgres Ready
bash infra/gcp/start.sh --yes
kubectl get nodes -L bdsp/role -o wide

# 2. Bật Trino + Superset (1–2 phút) cho phần demo SQL & Dashboard
bash infra/scripts/serving.sh start
kubectl -n bdsp get pods -o wide

# 3. Mở port-forward cục bộ (trên terminal riêng)
bash infra/scripts/ui.sh
# -> MinIO Console : http://localhost:9001
# -> Trino UI      : http://localhost:8080
# -> Superset UI   : http://localhost:8088 (admin / mật khẩu trong secret superset-creds)
```

---

## 1. Kiến trúc & Dữ liệu Lakehouse trên GKE (2 phút)

1. Chạy `kubectl get nodes -L bdsp/role` và `kubectl -n bdsp get pods,pvc` để chỉ ra:
   - Tách biệt rõ 2 node pool (`1 storage` + `3 compute` × `e2-standard-2`).
   - PVC `data-minio-0` (`250Gi` `pd-balanced`) chứa **60 GiB raw `.json.gz`** (720 file) + **13 GiB curated Iceberg** (11 bảng, `147,03M` event).
2. Mở MinIO Console (`localhost:9001`) lướt nhanh bucket `raw/gharchive/2024/` và `warehouse/curated/`.

---

## 2. Truy vấn phân tán Trino trên 30 ngày dữ liệu (3 phút)

Chạy trực tiếp 2 câu SQL từ terminal (hiển thị Trino UI `localhost:8080` song song để thấy query phân tán chạy trên Coordinator + Worker):

```bash
# Kiểm tra đủ 30 ngày & 147,03 triệu event + danh sách 11 bảng curated
bash infra/scripts/trino-sql.sh "SHOW TABLES FROM lake.curated"
bash infra/scripts/trino-sql.sh "SELECT count(*) AS total_events, count(DISTINCT event_date) AS days, count(DISTINCT repo_id) AS repos, count(DISTINCT actor_id) AS actors FROM lake.curated.events"

# Chạy 1 câu Analytics A4 (Gini & Top 1% contributor) hoặc A6 (theo thứ & giờ UTC)
bash infra/scripts/trino-sql.sh "$(bash sql/hoang/render.sh sql/analytics/a06_temporal_hour_and_dow.sql 2024-01-10 2024-12-25)"
```

Nhấn mạnh: nhờ Iceberg + Parquet `zstd` (column pruning + partition pruning), truy vấn trên 147 triệu dòng hoàn tất chỉ trong vài giây thay vì hàng trăm giây như đọc `JSON.gz`.

---

## 3. Dashboard Apache Superset (3 phút)

1. Mở Superset (`http://localhost:8088`) → mở dashboard **`GitHub Ecosystem 2024 (30 Days — 147M Events)`**.
2. Giới thiệu 6 biểu đồ chính:
   - Event volume theo ngày & loại (A1/A2)
   - Phân bố hoạt động theo giờ UTC & thứ trong tuần (A6)
   - Mức độ tập trung contributor — Gini & Top 1% (A4/A9)
   - Top repo tăng hoạt động đột biến (A7)
   - Chỉ số đa dạng & duy trì cộng đồng — CDRI (A8)
   - Quan hệ Issue → PR & tỉ lệ merge (A5)
3. Thao tác trực tiếp **bộ lọc ngày (Date Range Filter)** (ví dụ lọc riêng tuần `2024-01-10..16`) để thấy tất cả biểu đồ cập nhật trực tiếp từ Trino.

---

## 4. Demo Live Fault Tolerance — Kill Spark Executor trực tiếp (4 phút)

1. Tắt serving để nhường RAM cho 3 executor Spark:
   ```bash
   bash infra/scripts/serving.sh stop
   ```
2. Submit job benchmark G7 chạy 2 vòng trên toàn bộ 30 ngày:
   ```bash
   bash infra/scripts/submit-job.sh spark-jobs/analytics/repo_monthly_benchmark.py \
     --name demo-fault --driver-node storage --executors 3 --executor-cores 1 --executor-memory 2g \
     --no-wait -- --iterations 2
   ```
3. Mở Spark UI (`kubectl -n bdsp port-forward demo-fault-driver 4040:4040` → `http://localhost:4040`, tab **Executors** & **Stages**).
4. Khi job đang chạy sang vòng 2, xoá nóng 1 executor pod:
   ```bash
   VICTIM=$(kubectl -n bdsp get pod -l job=demo-fault,spark-role=executor -o jsonpath='{.items[0].metadata.name}')
   kubectl -n bdsp delete pod "$VICTIM" --grace-period=0 --force
   ```
5. Quan sát trên Spark UI & `kubectl -n bdsp get pods -w`:
   - Spark ghi nhận `Lost executor` / `Resubmitting` task bị mất, Kubernetes lập tức tạo executor mới (`exec-4`).
   - Job vẫn hoàn tất `COMPLETED` và in đúng **`checksum = 9913694132953971`** giống hệt lần chạy không lỗi!

---

## 5. Kết thúc & Dừng cụm ngay sau demo

```bash
kubectl -n bdsp delete sparkapplication demo-fault --ignore-not-found
bash infra/gcp/stop.sh --yes
```

### Checklist quay video dự phòng
- [ ] Quay màn hình 1080p toàn bộ các bước 1 → 4 (thời lượng ~5–7 phút, có thể tua nhanh đoạn chờ pod Ready).
- [ ] Hiển thị rõ: số `147.033.443` event, dashboard Superset tương tác bộ lọc ngày, lệnh `kubectl delete pod --force`, tab Stages/Executors trên Spark UI thấy task retry, và dòng `BENCH {... "checksum": 9913694132953971}`.
- [ ] Lưu file video cục bộ trên máy trình bày (không commit file `.mp4` nặng lên git).
