# Đặc tả chuyển đổi raw → curated

Code: [`spark-jobs/curate/parse_events.py`](../../spark-jobs/curate/parse_events.py). Schema đích: [event-schema.md](event-schema.md).

## Luồng

```
data.gharchive.org/YYYY-MM-DD-H.json.gz
  │  ingestion/downloader.py   (MD5 khớp x-goog-hash, retry, bỏ qua file đã có)
  ▼
s3://raw/gharchive/YYYY/MM/DD/YYYY-MM-DD-H.json.gz     (immutable, không bao giờ sửa)
  │  parse_events.py --date YYYY-MM-DD   (đơn vị xử lý = 1 thư mục ngày)
  ▼
spark.read.text  → from_json(schema tường minh) → kiểm tra hợp lệ ─┬─► rejected_lines
                                                                   ▼
                                     dropDuplicates(id) → MERGE INTO events, <loại>_events
                                                                   ▼
                                                              ingest_runs (metrics)
```

## Quy tắc

| # | Quy tắc | Lý do |
|---|---|---|
| 1 | Đọc từng dòng bằng `spark.read.text`, parse bằng `from_json` với **schema khai báo trong code**, không dùng `spark.read.json` suy luận schema | Suy luận schema phải quét toàn bộ 17 GB/ngày, và schema suy luận thay đổi theo dữ liệu (payload mỗi loại event một kiểu). Schema cố định = kết quả ổn định giữa các ngày |
| 2 | Field có trong schema nhưng không có trong JSON → `NULL`; field có trong JSON nhưng không có trong schema → bỏ qua | Chịu được schema thay đổi theo thời gian (ví dụ PushEvent mất `size`, `commits` từ 10/2025; CreateEvent thêm `full_ref`) |
| 3 | Dòng bị loại (vào `rejected_lines`, theo thứ tự kiểm tra): không phải JSON hoặc thiếu `id` → `unparseable_or_no_id`; `id` không phải số → `non_numeric_id`; thiếu `type` → `no_type`; thiếu/sai `created_at` → `no_created_at` | Không có các field này thì không đặt được khoá/partition. Giữ 2000 ký tự đầu của dòng để điều tra |
| 4 | `id`: chuỗi → `BIGINT` | Nhỏ hơn, so sánh/join nhanh hơn chuỗi |
| 5 | `created_at`: chuỗi ISO-8601 `...Z` → `TIMESTAMP` UTC; `event_date = to_date(created_at)` | Partition `days(created_at)`; `event_date` tiện cho GROUP BY |
| 6 | Khử trùng theo `id`: trong lô bằng `dropDuplicates(["id"])`, giữa các lô bằng `MERGE ... WHEN NOT MATCHED THEN INSERT` | Chạy lại một ngày không nhân đôi dữ liệu (idempotent) |
| 7 | Mỗi loại event có bảng riêng → các field quan trọng tách khỏi `payload` (xem event-schema.md). Loại hiếm/chưa tách → `events.payload_json` giữ nguyên payload | Truy vấn phân tích không phải parse JSON; không mất thông tin của loại hiếm |
| 8 | Không lưu nội dung văn bản dài (body issue/PR/comment, commit message), chỉ lưu `body_length`; không lưu email tác giả commit | Giảm dung lượng (body chiếm phần lớn JSON), tránh lưu dữ liệu cá nhân không cần cho phân tích |
| 9 | `labels[].name` → `ARRAY<STRING>` | Giữ thông tin label mà không cần struct lồng |
| 10 | `push_events.commit_count = coalesce(payload.size, size(payload.commits))` | `size` có trước 10/2025; mảng `commits` có khi `size` thiếu |
| 11 | Bỏ các trường URL (`url`, `*_url`, `avatar_url`, `gravatar_id`, `node_id`, `_links`) | Suy ra được từ `repo_name`/`id`, chiếm nhiều dung lượng |

## Metric mỗi lần chạy (`ingest_runs`)

`raw_lines = valid_unique + Σ rejected + duplicates_in_batch` (được kiểm tra trong `local_run.py`).
`added.<bảng>` = số dòng thực sự được thêm (lấy từ snapshot Iceberg); chạy lại cùng ngày cho `added = 0`.

## Chạy

```bash
# trên cụm
bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py -- --start 2024-01-10 --end 2024-01-16
bash infra/scripts/submit-job.sh spark-jobs/curate/data_quality.py

# trên laptop (Iceberg Hadoop catalog trong data/lake/, không cần cụm) + self-check
JAVA_HOME=<jdk 11/17> .venv/bin/python spark-jobs/curate/local_run.py --date 2024-01-10 --hours 2
```
