# Bàn giao G4 + G5 cho Hoàng

**Trino (G4) và Superset (G5) đã chạy được** và nối cùng catalog Iceberg `lake` mà Spark ghi vào.
G3 (bảng `lake.curated.*`) của Hiếu cũng đã mở, nên bạn bắt đầu phần analytics được ngay.

## 1. Dựng trên máy bạn

Cài đặt Docker Desktop, kind, Helm như mục 1 của [HANDOFF-Hieu.md](HANDOFF-Hieu.md) (checkout branch `Hoang` thay vì `Do`). Cần máy ≥ 16 GB RAM.

```bash
git checkout Hoang && git pull origin Hoang
bash infra/scripts/deploy.sh           # cụm, MinIO, Postgres, Spark   (~15 phút lần đầu)
bash infra/scripts/check-g2.sh
bash infra/scripts/deploy-serving.sh   # Trino + Superset              (~10 phút lần đầu)
bash infra/scripts/check-g4.sh && bash infra/scripts/check-g5.sh
```

## 2. Nạp dữ liệu (1 ngày ≈ 2,4 GB, 5 triệu event)

```bash
bash ingestion/run-download.sh 2024-01-10 2024-01-10 8                         # vài phút
bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py -- --date 2024-01-10   # ~5 phút
```

Nạp thêm ngày: xem [HANDOFF-G3.md](HANDOFF-G3.md). Schema và query mẫu: [schema/event-schema.md](schema/event-schema.md).

> **Máy 16 GB:** khi parse dữ liệu, tắt serving cho đỡ RAM: `bash infra/scripts/serving.sh stop`, xong thì `... start`.

## 3. Chạy query

```bash
bash infra/scripts/trino-sql.sh "SELECT type, count(*) FROM lake.curated.events GROUP BY 1 ORDER BY 2 DESC"
bash infra/scripts/trino-sql.sh < sql/ten_query.sql
bash infra/scripts/ui.sh        # mở cổng và in mật khẩu: Superset :8088, Trino :8080, MinIO :9001
```

Trong Superset: datasource **`lake`** đã đăng ký sẵn. *SQL Lab* → chọn database `lake`, schema `curated`.
Tạo dataset từ bảng rồi dựng chart. Export dashboard vào thư mục `dashboard/` (dashboard nằm trong Postgres của cụm, **xoá cụm là mất**).

Query nặng viết bằng Spark: đặt trong `spark-jobs/analytics/`, chạy bằng `submit-job.sh`.

## 4. Huy cần từ bạn

| Gate / việc | Hạn | Nội dung |
|---|---|---|
| **G7** | Cuối W8 | 1 query aggregation nặng bằng Spark. Phải nhận `--iterations` và in dòng `BENCH {json}` như [`experiments/common/benchmark_job.py`](../experiments/common/benchmark_job.py) (chỉ cần thay phần tính `result`) |
| Cho Hiếu | W8 | 3–5 query đại diện cho thí nghiệm storage format |
