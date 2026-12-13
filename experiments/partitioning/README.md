# Thí nghiệm Partitioning: Layout A vs Layout B (30 ngày G6 — 147,03M event)

So sánh hai chiến lược phân vùng trên bảng Iceberg `events` (snapshot chốt `5251356623844230468`, **`147.033.443`** dòng, nén Parquet `zstd`) chạy trên cụm GKE `bdsp` (`1 storage + 3 compute` × `e2-standard-2`, serving tắt, `--driver-node storage --executors 3`, mỗi layout **3 lượt submit SparkApplication độc lập**):

- **Layout A (`lake.curated.events` — mặc định):** `PARTITIONED BY (days(created_at))`
- **Layout B (`lake.exp.events_part_b`):** `PARTITIONED BY (days(created_at), type)`
  - *Lý do chọn `type`:* cardinality thấp cố định (15 giá trị), xuất hiện trong đa số truy vấn phân tích (`WHERE type = 'PushEvent'` ở Q04, `WHERE type = 'WatchEvent'` cho stars, `ReleaseEvent` cho phát hành), đồng thời thể hiện rõ bài toán đánh đổi **partition pruning vs small files / skew** (vì `PushEvent` chiếm 64% còn `GollumEvent` chỉ 0,13%).

## 1. So sánh Metadata (`.files`, `.partitions`) & Rủi ro Small Files / Skew

| Chỉ số | Layout A (`days(created_at)`) | Layout B (`days(created_at), type`) | So sánh |
|---|---:|---:|---|
| Tổng số dòng | 147.033.443 | 147.033.443 | Khớp 100% |
| Số partition | **30** | **450** | 15× nhiều hơn |
| Số data file | **30** | **450** | 15× nhiều hơn |
| Tổng dung lượng (MiB) | **4.103,9** | **3.286,0** | **Layout B gọn hơn 19,9%** (nhóm theo `type` giúp Parquet dictionary/RLE nén tốt hơn và tách riêng nhóm có `payload_json`) |
| Kích thước file trung bình (MiB) | **136,8** | **7,3** | Layout A ở vùng lý tưởng (~128–256 MiB); Layout B rơi vào vùng file nhỏ |
| Kích thước file trung vị (MiB) | **140,4** | **2,1** | 50% số file của Layout B ≤ 2,1 MiB |
| File nhỏ nhất / lớn nhất (MiB) | 95,9 / 165,4 | **0,28 / 76,5** | Độ lệch cực lớn (~270×) |

### Phân bố kích thước file trong Layout B theo `type` (30 ngày = 30 file/loại)

| `type` | Tổng dòng | TB / file (MiB) | Tổng (MiB) | Ghi chú |
|---|---:|---:|---:|---|
| `PushEvent` | 94.139.406 | 64,51 | 1.935,27 | Chiếm 58,9% dung lượng, kích thước ổn |
| `CreateEvent` | 17.024.037 | 13,71 | 411,31 | |
| `PullRequestEvent` | 8.567.976 | 6,37 | 191,13 | |
| `WatchEvent` | 5.915.373 | 5,88 | 176,43 | |
| `IssueCommentEvent` | 5.367.850 | 3,85 | 115,63 | |
| `DeleteEvent` | 4.095.470 | 3,15 | 94,57 | |
| `IssuesEvent` | 3.661.236 | 2,21 | 66,24 | |
| `PullRequestReviewEvent` | 2.741.922 | 2,08 | 62,37 | |
| `CommitCommentEvent` | 190.687 | 1,72 | 51,58 | Lưu kèm `payload_json` |
| `ForkEvent` | 1.486.744 | 1,70 | 51,01 | |
| `MemberEvent` | 710.944 | 1,48 | 44,26 | Lưu kèm `payload_json` |
| `PullRequestReviewCommentEvent` | 1.692.495 | 1,19 | 35,60 | |
| `ReleaseEvent` | 797.458 | 0,69 | 20,57 | Small file (< 1 MiB) |
| `PublicEvent` | 455.363 | 0,56 | 16,82 | Small file (< 1 MiB) |
| `GollumEvent` | 186.482 | 0,44 | 13,24 | Small file (< 1 MiB, lưu kèm `payload_json`) |

## 2. Thời gian truy vấn (trung vị của 3 lượt độc lập, giây)

Mọi truy vấn đều cho **cùng số dòng kết quả và checksum giống hệt nhau** giữa Layout A và Layout B qua cả 6 lượt chạy (`results/results.csv`).

| Query | Phạm vi & bộ lọc | Layout A (median, min–max) | Layout B (median, min–max) | Tăng tốc (A / B) |
|---|---|---:|---:|---:|
| `q1_full_daily_type` | Full scan 30 ngày, `GROUP BY event_date, type` (Hoàng Q01) | **134,0 s** (125,8–138,0) | **124,3 s** (121,0–128,8) | **1,08×** |
| `q2_week_push_concentration` | Tuần `01/10..16` + `type = 'PushEvent'` (64% chọn lọc, Hoàng Q04) | **17,0 s** (15,5–18,5) | **13,3 s** (12,7–13,8) | **1,27×** |
| `q3_30d_watch_top_repos` | 30 ngày + `type = 'WatchEvent'` (4,0% chọn lọc) | **18,7 s** (17,7–20,2) | **10,2 s** (9,2–10,4) | **1,83×** |
| `q4_30d_release_rare_type` | 30 ngày + `type = 'ReleaseEvent'` (0,54% chọn lọc) | **11,1 s** (10,4–11,1) | **2,47 s** (2,15–2,47) | **4,49×** |
| `q5_week_gollum_date_and_type` | Tuần `01/10..16` + `type = 'GollumEvent'` (0,13% chọn lọc) | **4,01 s** (3,79–4,33) | **1,58 s** (1,53–1,83) | **2,54×** |

## 3. Phân tích & Kết luận cho báo cáo

1. **Lợi ích Partition Pruning rõ rệt ở truy vấn lọc theo `type`:**
   - Truy vấn lọc loại hiếm trên toàn bộ 30 ngày (`ReleaseEvent`, `0,54%` dữ liệu) nhanh hơn **4,49×** (`11,1 s → 2,47 s`) vì Layout B chỉ đọc 30 file nặng tổng cộng `20,6 MiB` thay vì quét qua 30 file `4.103,9 MiB` của Layout A.
   - Truy vấn `WatchEvent` (`4,0%` dữ liệu) nhanh hơn **1,83×**, và ngay cả `PushEvent` (`64%` dữ liệu) cũng nhanh hơn **1,27×** vì bỏ qua hoàn toàn 36% event khác.
2. **Bất ngờ tích cực ở Full-scan (`q1`, `1,08×`):** dù Layout B có gấp 15× số file (450 vs 30), tổng dung lượng trên đĩa lại nhỏ hơn 20% (`3,29 GiB` vs `4,10 GiB`) do dữ liệu cùng `type` có độ tương đồng cột/dictionary cao hơn, nên trên quy mô 30 ngày (450 file) chi phí mở file nhỏ chưa lấn át lợi ích giảm I/O đọc đĩa.
3. **Rủi ro dài hạn của Layout B (Small Files & Skew):**
   - Nếu mở rộng lên 1 năm (365 ngày) hoặc nhiều năm, Layout B sinh ra **5.475 file/năm**, trong đó ~20% là file < 1 MiB (`GollumEvent` 0,44 MiB, `PublicEvent` 0,56 MiB, `ReleaseEvent` 0,69 MiB), làm tăng chi phí metadata Iceberg/S3 `LIST/GET`.
   - **Khuyến nghị kiến trúc:** giữ **Layout A (`days(created_at)`)** làm bảng gốc `lake.curated.events` để tránh bùng nổ file nhỏ và giữ kích thước file tối ưu (~137 MiB/file), kết hợp **sắp xếp nội bộ theo `(type, created_at, id)`** (để Parquet row-group min/max pruning hoạt động tốt mà không tạo thêm file), hoặc chỉ dùng **Layout B** cho datamart phân tích chuyên lọc theo `type` kèm định kỳ compaction.

## Tệp bằng chứng
- Script: [`bench_partitioning.py`](bench_partitioning.py)
- Metadata: [`results/meta.log`](results/meta.log)
- Số liệu 6 lượt chạy (30 phép đo): [`results/results.csv`](results/results.csv) và driver logs `results/part-{a,b}-r{1..3}.driver.log`
