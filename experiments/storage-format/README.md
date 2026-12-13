# Thí nghiệm Storage Format: JSON.gz vs Parquet (zstd) vs Iceberg

So sánh 3 định dạng lưu trữ trên **cùng tập dữ liệu tuần liên tục `2024-01-10..2024-01-16`** (`33.659.115` event hợp lệ sau khử trùng; `33.659.149` dòng raw gồm 34 dòng trùng `id`, 168 file giờ) chạy trên cụm GKE `bdsp` (`1 storage + 3 compute` × `e2-standard-2`, serving tắt, `--driver-node storage --executors 3`, mỗi định dạng **3 lượt submit SparkApplication độc lập**):

- **Raw `JSON.gz`:** 168 file gốc `s3a://raw/gharchive/2024/01/{10..16}/*.json.gz` (nén gzip, không splittable, không có metadata partition/column pruning).
- **Parquet (`zstd`):** bảng Parquet thuần phân vùng `partitionBy("event_date")`, nén `zstd`, sắp xếp theo `(created_at, id)` tại `s3a://warehouse/exp_storage_format/parquet_events_week1` (**không có cột `payload_json`**).
- **Iceberg (`Parquet zstd`):** bảng lakehouse chính thức `lake.curated.events` (phân vùng ẩn `days(created_at)`, nén `zstd`, **có lưu cột `payload_json`** cho loại event hiếm, JDBC catalog + manifest metadata).

> **Lưu ý về so sánh dung lượng:** bảng Parquet thuần trong thí nghiệm này **không lưu cột `payload_json`**, trong khi bảng Iceberg `lake.curated.events` **có lưu cột `payload_json`** (cho ~0,7% event loại hiếm như `MemberEvent`, `GollumEvent`, `CommitCommentEvent`). Do đó chênh lệch ~30,6 MiB (~3,5%) giữa Iceberg (`901,1 MiB`) và Parquet (`870,5 MiB`) chủ yếu đến từ cột `payload_json` này (không phải overhead của định dạng Iceberg). Các truy vấn benchmark (`q1`–`q4`) đều không đọc cột `payload_json` (column pruning).

## 1. Dung lượng lưu trữ & Thời gian ETL

| Định dạng | Dung lượng tuần 7 ngày (MiB) | Tỉ lệ gọn so với JSON.gz | Tỉ lệ gọn so với JSON giải nén (~103 GiB) | Ghi chú ETL (3 executor, GKE) |
|---|---:|---:|---:|---|
| **Raw `JSON.gz`** (168 file) | **13.798,2** (~13,5 GiB) | 1,0× | ~7,5× | Lưu nguyên bản từ GH Archive |
| **Parquet (`zstd`)** (7 partition ngày) | **870,5** (~0,85 GiB) | **15,9×** | ~119× | ETL 1 ngày `2024-01-10` (raw → Parquet, khử trùng `id`, chỉ bảng `events`): **118,9 s** (`2.266,3 MiB → 114,0 MiB`, 19,9×); materialize 7 ngày từ Iceberg: **150,4 s** |
| **Iceberg (`lake.curated.events`)** (7 file) | **901,1** (~0,88 GiB) | **15,3×** | ~115× | Lớn hơn Parquet thuần ~3,5% do lưu thêm cột `payload_json` cho loại hiếm; curate đầy đủ cả 11 bảng + `MERGE` ACID: ~330–440 s/ngày |

## 2. Thời gian truy vấn & Scan Throughput (trung vị 3 lượt độc lập)

4 truy vấn đại diện lấy theo bộ query của Hoàng (PR #3) và truy vấn lọc có chọn lọc:
- **`q1_daily_overview`** (Hoàng Q01): full scan 7 ngày, `GROUP BY event_date, type` (`count`, `countDistinct(repo_id)`, `countDistinct(actor_id)`).
- **`q2_repo_actors_top50`** (Hoàng Q02): lọc non-bot, top 50 repo theo `countDistinct(actor_id)`.
- **`q3_push_concentration`** (Hoàng Q04): lọc `PushEvent` non-bot, `GROUP BY repo_id`, `HAVING pushes >= 20 AND actors >= 3`.
- **`q4_single_day_watch`**: lọc chọn lọc 1 ngày (`2024-01-15`) + `type = 'WatchEvent'` (kiểm tra partition pruning + predicate pushdown + column pruning).

| Query | `JSON.gz` (median, min–max) | `Parquet zstd` (median, min–max) | `Iceberg` (median, min–max) | Parquet / JSON.gz | Iceberg / JSON.gz | Chênh lệch Iceberg vs Parquet |
|---|---:|---:|---:|---:|---:|---:|
| `q1_daily_overview` | **399,7 s** (394,6–402,7) | **44,4 s** (43,7–46,1) | **52,8 s** (48,8–60,5) | **9,0×** | **7,6×** | +18,9% |
| `q2_repo_actors_top50` | **323,3 s** (322,0–330,4) | **21,7 s** (21,6–22,4) | **24,2 s** (22,4–24,2) | **14,9×** | **13,4×** | +11,4% |
| `q3_push_concentration` | **232,4 s** (230,5–244,9) | **14,4 s** (14,3–14,7) | **15,0 s** (14,2–15,8) | **16,1×** | **15,5×** | +3,9% |
| `q4_single_day_watch` | **172,5 s** (166,1–174,7) | **2,43 s** (2,33–2,52) | **2,80 s** (2,65–2,88) | **71,0×** | **61,6×** | +15,2% |

### Scan throughput trên `q1_daily_overview` (33,66 triệu event, 3 executor)

| Định dạng | Throughput (event/giây) | Băng thông đọc dữ liệu lưu trữ (MiB/s) |
|---|---:|---:|
| `JSON.gz` | **84.217** | 34,5 MiB/s (nghẽn CPU giải nén gzip + parse JSON văn bản) |
| `Parquet zstd` | **758.378** (**9,0×**) | 19,6 MiB/s (chỉ đọc đúng 4/11 cột cần thiết — column pruning) |
| `Iceberg (Parquet zstd)` | **637.785** (**7,6×**) | 17,1 MiB/s (kèm overhead đọc manifest + metadata JDBC) |

### Kiểm chứng tính đúng đắn (Checksum)
- **`Parquet` vs `Iceberg`:** **khớp 100% số dòng và checksum** trên cả 4 query qua toàn bộ 6 lượt chạy (`results/results.csv`).
- **`JSON.gz`:** khớp 100% số dòng và checksum ở `q2`, `q3`, `q4`; riêng `q1` có đúng `+34` dòng trùng `id` chưa khử (`33.659.149` vs `33.659.115`), minh chứng trực tiếp vai trò khử trùng ở tầng curated.

## 3. Nhận xét cho báo cáo

1. **Chuyển từ `JSON.gz` sang dạng cột (Parquet / Iceberg) đem lại bước nhảy vọt cả dung lượng lẫn tốc độ:** giảm dung lượng **15–16×** và tăng tốc truy vấn **7,6×–16×** cho các bài toán quét toàn tuần, lên tới **62×–71×** (`172,5 s → 2,4–2,8 s`) khi có lọc ngày + loại event nhờ kết hợp partition pruning và column pruning.
2. **Chi phí (overhead) của Iceberg so với Parquet thuần rất nhỏ (~4%–19%, hay 0,4–8 giây):** hoàn toàn chấp nhận được để đổi lấy các tính năng cốt lõi của kiến trúc Lakehouse mà Parquet thuần không có:
   - `MERGE INTO` ACID idempotent (chạy lại không trùng dòng).
   - Snapshot / Time-travel (`snapshot_id = 5251356623844230468`) bảo đảm tái lập thí nghiệm tuyệt đối.
   - Hidden partitioning (`days(created_at)` — người dùng lọc theo `created_at` mà không cần nhớ cột phân vùng).
   - Schema evolution khi payload GitHub thay đổi theo thời gian.

## Tệp bằng chứng
- Script: [`bench_storage_format.py`](bench_storage_format.py)
- Build & kích thước lưu trữ: [`results/build.log`](results/build.log), [`results/storage-sizes.txt`](results/storage-sizes.txt)
- Số liệu 9 lượt chạy (36 phép đo): [`results/results.csv`](results/results.csv) và driver logs `results/fmt-*-r{1..3}.driver.log`
