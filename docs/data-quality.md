# Báo cáo data quality

Sinh bởi [`spark-jobs/curate/data_quality.py`](../spark-jobs/curate/data_quality.py) trên bảng `lake.curated.*`.
**Phiên bản hiện tại: G6 đầy đủ — 30 ngày năm 2024** (tuần `2024-01-10..16` + mẫu ngày 10 và 24 cả 12 tháng 2024), nạp trên cụm GKE (`bdsp`, `us-central1-a`: 1 `storage` + 3 `compute` × `e2-standard-2`).
Tuần G3 (`2024-01-10..16`, `33.659.115` event) đã đối soát khớp tuyệt đối từng ngày giữa `kind` và GKE ([`experiments/gke-pilot/week-2024-01-10-16-verify.txt`](../experiments/gke-pilot/week-2024-01-10-16-verify.txt)).

## Tóm tắt

| Chỉ số | Tuần G3 (7 ngày) | G6 đầy đủ (30 ngày) |
|---|---:|---:|
| Dòng raw | 33.659.149 | **147.033.570** |
| Dòng bị loại (JSON hỏng / thiếu `id`, `type`, `created_at`) | **0** | **0** |
| Trùng `id` trong ngày | 34 (0–11/ngày) | **127** (0–17/ngày) |
| Event hợp lệ, duy nhất (`lake.curated.events`) | 33.659.115 | **147.033.443** |
| Giá trị âm (`commit_count < 0`, `asset_count < 0`) | 0 | **0** |
| Raw `.json.gz` trong MinIO (`raw/`) | 14 GiB (168 file) | **60 GiB** (720 file) |
| Curated Iceberg (Parquet zstd, 11 bảng, `warehouse/`) | ~2,9 GiB | **13 GiB** (`12.682,9 MiB` data file, **347** file) |
| Thời gian tải trên GKE (K8s Job trên `storage`, 8 luồng) | 4 phút (1 + 6 ngày) | **~15,4 phút** (68s + 173s + 680s cho 30 ngày) |
| Thời gian curate trên GKE (3 executor × 1c/2g, driver trên `storage`) | ~5,5 phút/ngày | **~6,3 phút/ngày** (23 ngày sau: 2.857s + 3.078s + 2.987s ≈ 2,5 giờ) |

### Snapshot chốt cho G6 (dùng chung cho mọi thí nghiệm)

- Bảng chính `lake.curated.events`:
  - **`snapshot_id`: `5251356623844230468`**
  - Thời điểm commit (UTC): `2026-12-10 12:55:21.939`
  - Tổng số dòng: **`147.033.443`** · Số data file: **`30`** (1 file/ngày) · Dung lượng data file: **`4.103,9 MiB`** (`4.303.219.746` bytes)

| Bảng (`lake.curated.*`) | Số dòng | Số file | Dung lượng (MiB) | Snapshot ID |
|---|---:|---:|---:|---|
| `events` | 147.033.443 | 30 | 4.103,9 | `5251356623844230468` |
| `push_events` | 94.139.406 | 47 | 6.553,9 | `6932759013823133186` |
| `create_events` | 17.024.037 | 30 | 692,6 | `6208595539785334176` |
| `pull_request_events` | 8.567.976 | 30 | 607,5 | `379761807839322200` |
| `issue_comment_events` | 5.367.850 | 30 | 151,8 | `2472730052489818746` |
| `delete_events` | 4.095.470 | 30 | 130,6 | `6955666496377702413` |
| `issues_events` | 3.661.236 | 30 | 171,1 | `1520682925772349727` |
| `pull_request_review_events` | 2.741.922 | 30 | 86,1 | `6489799239184006500` |
| `pull_request_review_comment_events` | 1.692.495 | 30 | 66,0 | `5601709850184638315` |
| `fork_events` | 1.486.744 | 30 | 85,6 | `6699993565470162690` |
| `release_events` | 797.458 | 30 | 33,8 | `2529657918702618881` |

### Theo ngày (30 ngày G6)

| Ngày | Thứ | Dòng raw | Bị loại | Trùng `id` | Hợp lệ, duy nhất |
|---|---|---:|---:|---:|---:|
| 2024-01-10 | T4 | 5.048.176 | 0 | 0 | 5.048.176 |
| 2024-01-11 | T5 | 4.832.067 | 0 | 4 | 4.832.063 |
| 2024-01-12 | T6 | 4.766.247 | 0 | 5 | 4.766.242 |
| 2024-01-13 | T7 | 3.899.437 | 0 | 5 | 3.899.432 |
| 2024-01-14 | CN | 4.227.700 | 0 | 11 | 4.227.689 |
| 2024-01-15 | T2 | 5.528.301 | 0 | 1 | 5.528.300 |
| 2024-01-16 | T3 | 5.357.221 | 0 | 8 | 5.357.213 |
| 2024-01-24 | T4 | 5.233.470 | 0 | 5 | 5.233.465 |
| 2024-02-10 | T7 | 4.656.029 | 0 | 2 | 4.656.027 |
| 2024-02-24 | T7 | 6.294.264 | 0 | 1 | 6.294.263 |
| 2024-03-10 | CN | 5.287.580 | 0 | 1 | 5.287.579 |
| 2024-03-24 | CN | 3.818.381 | 0 | 4 | 3.818.377 |
| 2024-04-10 | T4 | 5.845.307 | 0 | 0 | 5.845.307 |
| 2024-04-24 | T4 | 5.489.203 | 0 | 3 | 5.489.200 |
| 2024-05-10 | T6 | 4.831.035 | 0 | 6 | 4.831.029 |
| 2024-05-24 | T6 | 4.585.884 | 0 | 10 | 4.585.874 |
| 2024-06-10 | T2 | 5.201.285 | 0 | 5 | 5.201.280 |
| 2024-06-24 | T2 | 5.040.716 | 0 | 6 | 5.040.710 |
| 2024-07-10 | T4 | 4.991.951 | 0 | 3 | 4.991.948 |
| 2024-07-24 | T4 | 4.802.817 | 0 | 5 | 4.802.812 |
| 2024-08-10 | T7 | 3.612.993 | 0 | 7 | 3.612.986 |
| 2024-08-24 | T7 | 3.831.047 | 0 | 6 | 3.831.041 |
| 2024-09-10 | T3 | 4.913.703 | 0 | 17 | 4.913.686 |
| 2024-09-24 | T3 | 5.314.898 | 0 | 1 | 5.314.897 |
| 2024-10-10 | T5 | 5.400.881 | 0 | 1 | 5.400.880 |
| 2024-10-24 | T5 | 5.370.355 | 0 | 1 | 5.370.354 |
| 2024-11-10 | CN | 4.522.332 | 0 | 1 | 4.522.331 |
| 2024-11-24 | CN | 4.648.290 | 0 | 4 | 4.648.286 |
| 2024-12-10 | T3 | 5.311.826 | 0 | 1 | 5.311.825 |
| 2024-12-24 | T3 | 4.370.174 | 0 | 3 | 4.370.171 |
| **Tổng** | **30 ngày** | **147.033.570** | **0** | **127** | **147.033.443** |

## Phát hiện

1. **Không có dòng JSON hỏng** trong toàn bộ **147,03 triệu** dòng (720 file giờ). Nhánh loại dòng vẫn được kiểm tra bằng file "bẩn" tự sinh trong `local_run.py --hours N`.
2. **Có event trùng `id`** (127 dòng/30 ngày, 0–17 dòng/ngày; cao nhất ngày `2024-09-10` có 17 dòng). Khử trùng theo `id` + `MERGE` bảo đảm không có trùng trong ngày lẫn giữa các ngày (`147.033.570 − 127 = 147.033.443`).
3. **Chạy lại an toàn (idempotent):** chạy lại ngày `2024-01-10` trên GKE sau khi đã nạp đủ tuần thêm đúng **`0` dòng** ở cả 11 bảng; không còn giá trị `-1` ở `commit_count` và `asset_count` (`= 0`).
4. **Payload thay đổi/thiếu trong năm 2024:**
   - `IssueCommentEvent`: một số rất ít sự kiện có `payload = {}` ngay trong file gốc nên các cột payload là NULL; query nên lọc `comment_id IS NOT NULL` khi cần.
   - `ForkEvent`: trên tuần `01/2024` không có NULL ở `forkee_owner_id/login`, nhưng trên cả 30 ngày 2024 tỉ lệ NULL là **11,7%** (GitHub bỏ trường `forkee.owner` ở một bộ phận `ForkEvent` từ giữa/cuối năm).
5. **Biến động theo ngày/giờ:** thấp nhất `2024-08-10` (T7, `3,61M` event; giờ thấp nhất `23h UTC`: `111.385`), cao nhất `2024-02-24` (T7, `6,29M` event do đột biến `4,97M` `PushEvent`; giờ cao nhất `12h UTC`: `327.075`). Ngày `2024-12-24` (đêm Giáng sinh) giảm còn `4,37M`.
6. Schema thay đổi mạnh ngoài phạm vi 2024 (từ ~10/2025): xem `docs/schema/dataset-scope.md` mục 2.

## Phân bố theo `type` (30 ngày G6)

| type | events | % |
|---|---:|---:|
| PushEvent | 94.139.406 | 64,03 |
| CreateEvent | 17.024.037 | 11,58 |
| PullRequestEvent | 8.567.976 | 5,83 |
| WatchEvent | 5.915.373 | 4,02 |
| IssueCommentEvent | 5.367.850 | 3,65 |
| DeleteEvent | 4.095.470 | 2,79 |
| IssuesEvent | 3.661.236 | 2,49 |
| PullRequestReviewEvent | 2.741.922 | 1,86 |
| PullRequestReviewCommentEvent | 1.692.495 | 1,15 |
| ForkEvent | 1.486.744 | 1,01 |
| ReleaseEvent | 797.458 | 0,54 |
| MemberEvent | 710.944 | 0,48 |
| PublicEvent | 455.363 | 0,31 |
| CommitCommentEvent | 190.687 | 0,13 |
| GollumEvent | 186.482 | 0,13 |

## Tỉ lệ NULL theo cột (%)

Mọi cột khoá (`id`, `type`, `created_at`, `actor_id`, `repo_id`, `repo_name`) **không có NULL**.

| Bảng | Dòng | Cột có NULL | Giải thích |
|---|---:|---|---|
| `events` | 147.033.443 | `org_id`/`org_login` 72,4 · `payload_json` 99,3 | Repo cá nhân không thuộc org; `payload_json` chỉ lưu cho loại hiếm |
| `pull_request_events` | 8.567.976 | `pr_closed_at` 51,8 · `pr_merged_at` 62,7 · `head_repo_id` ≈ 0 | PR chưa đóng / chưa merge; repo nguồn đã xoá |
| `issues_events` | 3.661.236 | `state_reason` 73,7 · `issue_closed_at` 75,2 | Issue chưa đóng |
| `create_events` | 17.024.037 | `ref` 29,7 · `description` 60,7 | `ref` NULL khi `ref_type = repository`; repo không có mô tả |
| `pull_request_review_comment_events` | 1.692.495 | `in_reply_to_id` 61,4 | Comment đầu tiên, không phải trả lời |
| `fork_events` | 1.486.744 | `forkee_owner_id`/`forkee_owner_login` 11,7 | Một phần payload `ForkEvent` trong năm 2024 không kèm `forkee.owner` |
| `release_events` | 797.458 | `name` 3,7 · `published_at` 0,1 | Release không đặt tên; bản nháp |
| `issue_comment_events` | 5.367.850 | các cột payload ≈ 0 | Payload rỗng từ nguồn (phát hiện 4) |
| `pull_request_review_events` | 2.741.922 | `submitted_at` ≈ 0 | |
| `push_events`, `delete_events` | | — | Không có NULL; đã xác nhận `commit_count < 0` = 0 |

## Sự cố vận hành khi nạp

| Sự cố | Nguyên nhân | Xử lý |
|---|---|---|
| Job 4 executor × 2 GB chết trên `kind` (laptop 16 GB) | VM Docker (12 GB) hết RAM (`SystemOOM`) | Trên laptop 16 GB dùng mặc định **2 executor × 2 GB** |
| MinIO bị restart do liveness probe | Probe timeout 1 s quá gắt khi I/O nặng | Nới `timeoutSeconds: 5`, `failureThreshold: 6` trong `infra/k8s/minio.yaml` |
| Driver `--driver-node storage` bị `Pending` sau `start.sh` trên GKE | Pool `storage` bật trước `compute` làm `kube-dns` và pod hệ thống dồn lên `storage` (`973m / 1930m`, thiếu `43m` cho driver `1000m`) | Đã sửa trong PR #13 (`start.sh` bật `compute` trước `storage`, dư `1264m` CPU trên `storage`) |
