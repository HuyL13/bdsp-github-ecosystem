# Phạm vi dữ liệu (W1, Hiếu)

Script và số liệu thô: [`experiments/dataset-survey/`](../../experiments/dataset-survey/)
(`survey.py`, `local-2024-01-10.json`, `local-2025-11-15-h12.json`, `remote-sizes.json`).

## 1. Đo thực tế

**Một ngày đầy đủ, 2024-01-10 (thứ Tư), 24 file:**

| Chỉ số | Giá trị |
|---|---|
| Dung lượng `.json.gz` | **2,38 GB** (65–130 MB/giờ, trung bình 99 MB) |
| Dung lượng giải nén | **17,8 GB** (tỉ lệ nén 7,5×) |
| Số event | **5.048.176** (139k–275k/giờ) |
| Kích thước trung bình mỗi event | 3,5 KB JSON, 471 B gz |
| Dòng JSON hỏng | 0 |

**Phân bố `type` (2024-01-10):**

| type | events | % |
|---|---:|---:|
| PushEvent | 3.175.021 | 62,9 |
| CreateEvent | 581.434 | 11,5 |
| PullRequestEvent | 328.449 | 6,5 |
| IssueCommentEvent | 216.984 | 4,3 |
| WatchEvent | 205.902 | 4,1 |
| DeleteEvent | 127.116 | 2,5 |
| PullRequestReviewEvent | 122.594 | 2,4 |
| IssuesEvent | 88.893 | 1,8 |
| PullRequestReviewCommentEvent | 75.480 | 1,5 |
| ForkEvent | 50.793 | 1,0 |
| ReleaseEvent | 23.924 | 0,5 |
| PublicEvent | 15.905 | 0,3 |
| CommitCommentEvent | 14.934 | 0,3 |
| MemberEvent | 13.661 | 0,3 |
| GollumEvent | 7.086 | 0,1 |

**Dung lượng theo năm** (HEAD giờ 12 ngày 1 và 15 mỗi tháng, MB gz/giờ, trung bình):

| 2020 | 2021 | 2022 | 2023 | 2024 | 01–09/2025 | 10–12/2025 | 2026 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 54 | 72 | 89 | 97 | **106** | 95 | 42 | 22 |

Cuối tuần và ngày lễ thấp hơn ngày thường khoảng 30–40%.

## 2. Phát hiện quan trọng: payload bị cắt từ khoảng 10/2025

So sánh payload 2024-01-10 với 2025-11-15 (giờ 12): dung lượng giảm còn ~1/3 vì GitHub cắt bớt nội dung payload của Events API:

| Event | 2024 | từ ~10/2025 |
|---|---|---|
| PushEvent | `size`, `distinct_size`, `commits[]` | **mất cả ba**, chỉ còn `ref/head/before/push_id` |
| PullRequestEvent | `pull_request` đầy đủ (title, user, merged, additions, deletions, commits…) | `pull_request` chỉ còn `id/number/url/head/base` |
| CreateEvent, DeleteEvent | | thêm `full_ref` |
| ForkEvent, CommitCommentEvent | | thêm `action` |
| (mới) | | `DiscussionEvent` |

Hệ quả: các metric "số commit", "PR được merge", "additions/deletions" **không tính được** cho dữ liệu sau 10/2025.
Parser vẫn đọc được cả hai dạng (field thiếu thành NULL, `commit_count` lấy `size` hoặc độ dài `commits[]`), nhưng phân tích nên dùng giai đoạn payload đầy đủ.

## 3. Quyết định phạm vi

**Năm 2024, hai phần:**

1. **Mẫu cả năm:** ngày **10 và 24 mỗi tháng** → 24 ngày. Dùng cho câu hỏi *tiến hoá hệ sinh thái* theo tháng.
2. **Một tuần liên tục:** **2024-01-10 → 2024-01-16** (7 ngày). Dùng cho G3 (giao sớm cho Hoàng) và cho
   phát hiện thay đổi nhanh ở độ phân giải ngày.

Tổng cộng **30 ngày khác nhau** (ngày 10/01 nằm trong cả hai):

| | Ngày | gz (ước lượng) | Event (ước lượng) |
|---|---:|---:|---:|
| Tuần G3 | 7 | ~16 GB | ~33M |
| Mẫu cả năm | 24 | ~55 GB | ~115M |
| **Tổng (không trùng)** | **30** | **~65–72 GB** | **~145–150M** |

Đạt mục tiêu của đề (30–80 GB, ≥ 100M event).

**Lý do:**

- **2024** là năm đầy đủ gần nhất *trước* khi payload bị cắt (mục 2), và là năm lớn nhất (106 MB/giờ).
- **Lấy mẫu ngày cố định** thay vì vài tháng liên tục: phủ cả 12 tháng với cùng dung lượng, nên thấy được xu hướng cả năm.
  Ngày 10 và 24 tránh ngày 1 (đầu tháng, Tết dương lịch), cách nhau 2 tuần. Vì là ngày cố định nên rơi vào
  mọi thứ trong tuần (6 thứ Tư, 4 thứ Bảy, 4 Chủ nhật, …), không bị lệch về ngày thường.
- **Tuần liên tục** bổ sung cho mẫu thưa: metric theo ngày (sao/fork tăng đột biến) cần dữ liệu liền nhau.
- **Mốc data scale** (G6) cắt theo số ngày: ~2 ngày ≈ 10M, ~10 ngày ≈ 50M, ~20 ngày ≈ 100M, cả 30 ngày ≈ 150M.

Danh sách ngày (dùng cho downloader và parser):

```
tuần:  2024-01-10 .. 2024-01-16
mẫu:   2024-MM-10 và 2024-MM-24, MM = 01..12
```

## 4. Ước lượng dung lượng lưu trữ

| Lớp | Dung lượng |
|---|---|
| Raw `.json.gz` (MinIO `raw/`) | ~70 GB |
| Curated Iceberg (Parquet zstd, tất cả bảng) | đo: **~470 MB/ngày** (≈ 20% file gz; `events` 150 MB, `push_events` 237 MB) → **~14 GB** |
| Bản Parquet thuần cho thí nghiệm storage-format | ≈ curated, ~14 GB |
| Layout partition B (bản sao bảng `events`) | ~5 GB |
| **Tổng** | **~105 GB** |

**Việc cần Huy:** PVC MinIO hiện là 100 Gi, không đủ (~105 GB, chưa tính snapshot cũ của Iceberg và compaction). Cần ~200 Gi trên cụm thí nghiệm.
Máy dev của Hiếu chỉ còn ~36 GB trống, chỉ chứa được tuần G3; toàn bộ phạm vi phải nạp trên cụm k3s/cloud.
