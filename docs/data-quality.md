# Báo cáo data quality

Sinh bởi [`spark-jobs/curate/data_quality.py`](../spark-jobs/curate/data_quality.py) trên bảng `lake.curated.*`.
**Phiên bản hiện tại: tuần G3, 2024-01-10 → 2024-01-16**, nạp trên cụm kind (MinIO + Spark Operator).
Chạy lại `bash infra/scripts/submit-job.sh spark-jobs/curate/data_quality.py` sau khi nạp toàn bộ phạm vi, rồi cập nhật file này.

## Tóm tắt

| Chỉ số | Tuần G3 |
|---|---:|
| Dòng raw | 33.659.149 |
| Dòng bị loại (JSON hỏng / thiếu id, type, created_at) | **0** |
| Trùng `id` trong ngày | **34** (0–11 mỗi ngày) |
| Event hợp lệ, duy nhất (`events`) | **33.659.115** |
| Raw `.json.gz` trong MinIO | 14 GB (168 file) |
| Curated Iceberg, tất cả bảng | ~2,9 GB (≈ 20% raw gz) |
| Thời gian tải (K8s Job, 8 luồng) | 12 phút |
| Thời gian parse trên cụm kind (2 executor × 1 core × 2 GB) | ~8 phút / ngày |

### Theo ngày

| Ngày | Thứ | Dòng raw | Bị loại | Trùng `id` | Hợp lệ, duy nhất |
|---|---|---:|---:|---:|---:|
| 2024-01-10 | T4 | 5.048.176 | 0 | 0 | 5.048.176 |
| 2024-01-11 | T5 | 4.832.067 | 0 | 4 | 4.832.063 |
| 2024-01-12 | T6 | 4.766.247 | 0 | 5 | 4.766.242 |
| 2024-01-13 | T7 | 3.899.437 | 0 | 5 | 3.899.432 |
| 2024-01-14 | CN | 4.227.700 | 0 | 11 | 4.227.689 |
| 2024-01-15 | T2 | 5.528.301 | 0 | 1 | 5.528.300 |
| 2024-01-16 | T3 | 5.357.221 | 0 | 8 | 5.357.213 |

## Phát hiện

1. **Không có dòng JSON hỏng** trong 33,7M dòng. Nhánh loại dòng vẫn được kiểm tra bằng file "bẩn" tự sinh trong `local_run.py --hours N`
   (dòng cụt, thiếu type, id không phải số, dòng trùng đều bị bắt đúng).
2. **Có event trùng `id`** (34 dòng/tuần, cùng một event xuất hiện 2 lần trong file nguồn). Khử trùng theo `id` là cần thiết; `MERGE`
   chặn thêm cả trùng giữa các ngày (tổng `events` = đúng tổng `valid_unique` của 7 ngày).
3. **Nạp lại sau sự cố không nhân đôi dữ liệu**: hai lần chạy đầu của ngày 2024-01-10 bị chết giữa chừng (VM Docker hết RAM, xem dưới).
   Lần chạy lại chỉ thêm 3 bảng còn thiếu, 8 bảng đã ghi trước đó thêm 0 dòng.
4. **Payload rỗng**: một số rất ít `IssueCommentEvent` có `payload = {}` ngay trong file gốc (ví dụ `id` 34729441835), nên các cột payload của chúng là NULL.
   Query nên lọc `comment_id IS NOT NULL` khi cần.
5. **Cuối tuần thấp hơn ~20–25%** (T7 3,9M, CN 4,2M so với 4,8–5,5M ngày thường). Theo giờ: thấp nhất 131.733 (CN 02h), cao nhất 286.864 (T2 12h UTC).
6. Schema thay đổi theo thời gian: ngoài phạm vi 2024, xem `docs/schema/dataset-scope.md` mục 2.

## Phân bố theo `type` (tuần G3)

| type | events | % |
|---|---:|---:|
| PushEvent | 22.337.727 | 66,36 |
| CreateEvent | 3.514.546 | 10,44 |
| PullRequestEvent | 1.983.854 | 5,89 |
| WatchEvent | 1.360.648 | 4,04 |
| IssueCommentEvent | 1.272.151 | 3,78 |
| DeleteEvent | 799.087 | 2,37 |
| PullRequestReviewEvent | 657.100 | 1,95 |
| IssuesEvent | 533.426 | 1,58 |
| PullRequestReviewCommentEvent | 397.116 | 1,18 |
| ForkEvent | 322.590 | 0,96 |
| ReleaseEvent | 154.032 | 0,46 |
| PublicEvent | 103.417 | 0,31 |
| CommitCommentEvent | 95.664 | 0,28 |
| MemberEvent | 84.080 | 0,25 |
| GollumEvent | 43.677 | 0,13 |

## Tỉ lệ NULL theo cột (%)

Mọi cột khoá (`id`, `type`, `created_at`, `actor_id`, `repo_id`, `repo_name`) **không có NULL**.

| Bảng | Dòng | Cột có NULL | Giải thích |
|---|---:|---|---|
| events | 33.659.115 | org_id/org_login 76,7 · payload_json 99,3 | Repo cá nhân không thuộc org; payload_json chỉ có ở loại hiếm (đúng thiết kế) |
| pull_request_events | 1.983.854 | pr_closed_at 52,5 · pr_merged_at 62,4 · head_repo_id ≈ 0 | PR chưa đóng / chưa merge; repo nguồn đã bị xoá |
| issues_events | 533.426 | issue_closed_at 60,1 · state_reason 58,7 | Issue chưa đóng |
| create_events | 3.514.546 | ref 31,8 · description 58,5 | `ref` NULL khi `ref_type = repository`; repo không có mô tả |
| pull_request_review_comment_events | 397.116 | in_reply_to_id 60,4 | Comment đầu tiên, không phải trả lời |
| release_events | 154.032 | name 3,4 · published_at 0,2 | Release không đặt tên; bản nháp |
| issue_comment_events | 1.272.151 | các cột payload ≈ 0 | Payload rỗng từ nguồn (phát hiện 4) |
| pull_request_review_events | 657.100 | submitted_at ≈ 0 | |
| push_events, fork_events, delete_events | | — | |

Mọi NULL ở trên đều **có nghĩa nghiệp vụ** (trạng thái chưa xảy ra), không phải lỗi parse.

## Sự cố vận hành khi nạp (để Huy và nhóm biết)

| Sự cố | Nguyên nhân | Xử lý |
|---|---|---|
| Job 4 executor × 2 GB chết, MinIO và Postgres bị kill | VM Docker (12 GB) hết RAM: 4 × (2 GB + overhead) + driver + MinIO + control plane > 12 GB (`SystemOOM`) | Trên laptop 16 GB dùng mặc định **2 executor × 2 GB** |
| MinIO bị restart do liveness probe | Probe timeout 1 s quá gắt khi I/O nặng | Nới `timeoutSeconds: 5`, `failureThreshold: 6` trong `infra/k8s/minio.yaml` |
