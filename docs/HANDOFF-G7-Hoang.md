# Hoàng → Huy/Hiếu: query và benchmark để review

## Gửi Huy: benchmark Spark

Job: [repo_monthly_benchmark.py](../spark-jobs/analytics/repo_monthly_benchmark.py).
Trạng thái: **đã chạy thử thành công trên kind máy Hoàng**, sẵn sàng review;
Huy đã review ngày 02/12 và đề xuất dùng làm benchmark G7 chính thức trong
[PR #3](https://github.com/HuyL13/bdsp-github-ecosystem/pull/3#issuecomment-7342804623).
Chưa chạy scale-out/fault tolerance chính thức.

Aggregation: theo `repo_id` và tháng UTC của `created_at`, đếm event và
`countDistinct(actor_id)`. Có shuffle và distinct aggregation; actor là người
thực hiện event, không khẳng định là tác giả commit. Mặc định giữ bot.

```bash
bash infra/scripts/submit-job.sh spark-jobs/analytics/repo_monthly_benchmark.py -- --iterations 1
```

Giới hạn ngày mẫu (end là mốc loại trừ):

```bash
bash infra/scripts/submit-job.sh spark-jobs/analytics/repo_monthly_benchmark.py -- --start 2024-01-10 --end 2024-01-11 --iterations 1
```

Job hỗ trợ `--table`, `--iterations`, `--start`, `--end`, `--exclude-bots`;
in `BENCH {json}` với các field mà script của Huy đọc. Không cần rebuild image
khi gửi job bằng ConfigMap.

Kết quả 02/12/2026 trên một ngày, hai executor × 1 core × 2 GB, driver 1 GB:

| Iteration | Input event | Giây aggregation + checksum | Nhóm kết quả | Checksum |
|---|---:|---:|---:|---:|
| 0 | 5.048.176 | 11,234561 | 883.666 | 441658277355828 |
| 1 | 5.048.176 | 6,067416 | 883.666 | 441658277355828 |
| 2 | 5.048.176 | 4,632874 | 883.666 | 441658277355828 |

[CSV](../experiments/hoang-one-day/results/run-20261202/benchmark.csv) và
[log driver](../experiments/hoang-one-day/results/run-20261202/benchmark-driver.log).
Ba iteration trong cùng một application không thay thế ba lần chạy application
độc lập cho mỗi cấu hình thí nghiệm. Lượt sau có thể hưởng lợi từ JVM/cache;
không diễn giải sự giảm runtime này thành speedup do thêm worker.
Checksum có tính xác suất, dùng cùng result count theo quy ước benchmark của nhóm.

Để dùng với script hiện có (chạy khi G6 và cụm thí nghiệm sẵn sàng):

```bash
JOB=spark-jobs/analytics/repo_monthly_benchmark.py EXECUTORS="1 2 4" REPEATS=3 bash experiments/scale-out/run.sh
JOB=spark-jobs/analytics/repo_monthly_benchmark.py ITERATIONS=4 bash experiments/fault-tolerance/run.sh
```

Chỉ chạy bốn executor trên cụm đủ RAM. Dùng cùng table, snapshot, bộ lọc và
cấu hình giữa baseline/fault; bảo đảm fault injection xảy ra khi job đang tính,
không chỉ giữa hai iteration. Số liệu kind một máy chỉ phục vụ phát triển.

## Gửi Hiếu: query đại diện

Các query đã chạy thành công qua Trino trên 5.048.176 event của ngày 2024-01-10.
Theo [schema v1](schema/event-schema.md), lọc `created_at` để pruning:

| Query | Mẫu truy vấn |
|---|---|
| [01](../sql/hoang/01_daily_overview.sql) | Group theo ngày/type, count và distinct repo/actor |
| [02](../sql/hoang/02_repo_actors.sql) | Distinct actor theo repo, lọc bot, top 50 |
| [03](../sql/hoang/03_hourly_activity.sql) | Group giờ/type, conditional count bot |
| [04](../sql/hoang/04_push_concentration.sql) | Lọc PushEvent, aggregation và window tính mức tập trung |
| [05](../sql/hoang/05_merged_prs.sql) | Lọc lifecycle PR, khử trùng theo repo/pr, aggregation |

Bốn query đầu dùng bảng `events`, query 05 dùng `pull_request_events`.
SQL hiện nhận ngày qua template; ví dụ chạy query 04 sau review:

```bash
sql=$(bash sql/hoang/render.sh sql/hoang/04_push_concentration.sql 2024-01-10 2024-01-17)
bash infra/scripts/trino-sql.sh "$sql"
```

Query 04 yêu cầu ít nhất ba actor và 20 push; query 03 giữ timestamp giờ đầy đủ.
[Đối soát](../sql/hoang/00_reconcile.sql) so nhóm repo/tháng cho cả khoảng nhiều tháng.
Xem [kết quả sửa review](REVIEW-Hoang-2026-12-03.md).
Đây là SQL Trino; khi chạy thí nghiệm JSON/Parquet qua Spark cần chuyển cú pháp
và mapping raw/curated nhưng giữ cùng ý nghĩa, cửa sổ dữ liệu và lọc bot.
Xem [analytics-plan](analytics-plan.md) để biết định nghĩa metric và giới hạn mẫu.

Nội dung này được bàn giao qua PR để Huy và Hiếu review. Chưa tự gửi tin nhắn
riêng hoặc chạy thí nghiệm trên cụm của thành viên khác.
