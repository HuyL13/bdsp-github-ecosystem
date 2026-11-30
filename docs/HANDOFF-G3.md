# Bàn giao G3 (Độ → Hoàng, Huy)

## Tin nhắn cho Hoàng

> **G3 đã mở** 🎉
>
> Tuần **2024-01-10 → 2024-01-16** (**33,7M event**, 0 dòng lỗi, đã khử trùng theo `id`) đã có trong catalog Iceberg `lake`, namespace **`lake.curated`**:
>
> - `events`: mọi event (id, type, created_at, event_date, actor_*, repo_*, org_*, public, payload_json)
> - Bảng riêng theo loại: `push_events`, `pull_request_events`, `issues_events`, `issue_comment_events`, `pull_request_review_events`, `pull_request_review_comment_events`, `fork_events`, `create_events`, `delete_events`, `release_events`
> - Gắn sao không có bảng riêng: `events WHERE type = 'WatchEvent'`
> - Partition `days(created_at)`, nên lọc theo `created_at`/`event_date` sẽ được pruning. Khoá `id` duy nhất, join bảng riêng với `events` qua `id`.
>
> Tài liệu: schema và query mẫu ở `docs/schema/event-schema.md`, data quality (NULL theo cột, phân bố theo type/giờ) ở `docs/data-quality.md`, phạm vi dữ liệu ở `docs/schema/dataset-scope.md`.
>
> Tự nạp trên cụm của bạn (sau `deploy.sh`):
> ```bash
> bash ingestion/run-download.sh 2024-01-10 2024-01-16 8      # ~12 phút, 14 GB
> bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py -- --start 2024-01-10 --end 2024-01-16   # ~8 phút/ngày
> ```
> Muốn thử nhanh thì nạp 1–2 ngày trước. Trên máy 16 GB giữ mặc định 2 executor × 2 GB, 4 executor sẽ làm VM Docker hết RAM.
>
> Lưu ý khi viết metric:
> - PR được merge = `pull_request_events WHERE action = 'closed' AND merged`.
> - `org_id` NULL ~77% (repo cá nhân), là bình thường.
> - Không lưu nội dung body/commit message, chỉ có `body_length`.
> - Dữ liệu sau 10/2025 bị GitHub cắt payload (mất commits, merged, additions…), nên phạm vi chốt là năm 2024.
>
> Tiếp theo (G6, cuối W7): nạp 24 ngày mẫu (ngày 10 và 24 mỗi tháng 2024, tổng ~150M event) + layout partition B + mốc 10M/50M/100M.
> Bạn cần query nào cho thí nghiệm storage-format (W8) thì gửi mình 3–5 query đại diện nhé.

## Tin nhắn cho Huy

> Mình đã dựng cụm bằng `deploy.sh` trên máy mình (macOS, Docker 12 GB): **G1, G2 PASS**, và đã nạp tuần G3 (33,7M event) lên cụm. Có 3 việc liên quan hạ tầng:
>
> 1. **OOM khi chạy 4 executor × 2 GB** trên VM Docker 12 GB: kernel kill `coredns` và `postgres` (`SystemOOM`), job chết với lỗi DNS/JDBC.
>    2 executor × 2 GB thì chạy ổn. Nên ghi vào `infra/README.md`/handoff: máy 16 GB dùng tối đa 2 executor.
> 2. **Liveness probe MinIO quá gắt**: timeout mặc định 1 s làm MinIO bị restart khi I/O nặng. Mình đã sửa `infra/k8s/minio.yaml`
>    (`timeoutSeconds: 5`, `failureThreshold: 6`) trong PR này, bạn review giúp.
> 3. **Dung lượng**: toàn bộ phạm vi (30 ngày 2024) ≈ 70 GB raw + ~14 GB curated + bản Parquet thí nghiệm + layout B ≈ **105 GB**,
>    vượt PVC MinIO 100 Gi. Trên cụm thí nghiệm cần ~**200 Gi**. Trên laptop parse mất ~8 phút/ngày (2 core), nên nạp đủ (G6) nên chạy trên k3s/cloud.
>    Bạn cho mình biết khi nào cụm đó sẵn sàng.
>
> Chi tiết: `docs/data-quality.md` (mục "Sự cố vận hành"), `docs/schema/dataset-scope.md` (mục 4).
