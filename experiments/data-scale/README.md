# Tập con Data-Scale (10M / 50M / 100M+ / 147M event) cho G6

Các tập con được cắt theo **khoảng thời gian UTC liên tiếp `[start, end)`** trực tiếp trên bảng chốt **`lake.curated.events`** (snapshot ID **`5251356623844230468`**, 30 ngày 2024, `147.033.443` event) — **không nhân bản dữ liệu** trên PVC và tương thích trực tiếp với tham số `--start` / `--end` của `spark-jobs/analytics/repo_monthly_benchmark.py` và `sql/hoang/render.sh`.

## Bảng chốt các mốc Data-Scale (đã kiểm chứng trên GKE)

| Mốc | Khoảng UTC `[start, end)` | Số ngày | Số event thực tế | Distinct repo | Distinct actor | Số file Iceberg | Dung lượng (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| **~10M** | `2024-01-10` → `< 2024-01-12` | 2 | **9.880.239** | 1.443.927 | 1.077.456 | 2 | 292,6 |
| **10M+** *(tuỳ chọn ≥10M)* | `2024-01-10` → `< 2024-01-13` | 3 | **14.646.481** | 1.886.940 | 1.371.541 | 3 | 421,0 |
| **50M+** | `2024-01-10` → `< 2024-03-11` | 11 | **55.130.449** | 5.037.216 | 3.224.630 | 11 | 1.411,6 |
| **100M+** | `2024-01-10` → `< 2024-08-11` | 21 | **103.349.972** | 9.971.082 | 5.787.455 | 21 | 2.822,0 |
| **Full G6 (147M)** | `2024-01-10` → `< 2024-12-25` | 30 | **147.033.443** | 14.388.270 | 7.821.015 | 30 | 4.103,9 |

*(Ghi chú: nếu cần mốc sát 50M dưới ngưỡng một chút, 10 ngày `2024-01-10` → `< 2024-02-25` có `49.842.870` event; 20 ngày `2024-01-10` → `< 2024-07-25` có `99.736.986` event — bảng cộng dồn đầy đủ cả 30 ngày nằm trong [`results/cohorts.log`](results/cohorts.log).)*

## Cách Hoàng sử dụng trực tiếp cho thí nghiệm Data-Scale

```bash
# Chạy Spark benchmark G7 trên từng mốc (tắt serving trước khi đo):
bash infra/scripts/serving.sh stop

# Mốc 10M (9,88M) — hoặc đổi --end 2024-01-13 cho 14,65M
bash infra/scripts/submit-job.sh spark-jobs/analytics/repo_monthly_benchmark.py \
  --driver-node storage --executors 3 -- --start 2024-01-10 --end 2024-01-12

# Mốc 50M+ (55,13M)
bash infra/scripts/submit-job.sh spark-jobs/analytics/repo_monthly_benchmark.py \
  --driver-node storage --executors 3 -- --start 2024-01-10 --end 2024-03-11

# Mốc 100M+ (103,35M)
bash infra/scripts/submit-job.sh spark-jobs/analytics/repo_monthly_benchmark.py \
  --driver-node storage --executors 3 -- --start 2024-01-10 --end 2024-08-11

# Mốc 147M (toàn bộ 30 ngày)
bash infra/scripts/submit-job.sh spark-jobs/analytics/repo_monthly_benchmark.py \
  --driver-node storage --executors 3
```

## Tệp bằng chứng
- Script kiểm chứng: [`verify_cohorts.py`](verify_cohorts.py)
- Log kiểm chứng trên GKE: [`results/cohorts.log`](results/cohorts.log)
