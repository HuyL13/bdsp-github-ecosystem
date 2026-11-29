# TASKS — Độ: Ingestion & Data Modeling

> Branch: `Do` · Thư mục chính: `ingestion/`, `spark-jobs/curate/`, `docs/schema/`, `experiments/storage-format/`, `experiments/partitioning/`
> Xem thứ tự phụ thuộc chung: [docs/WORKFLOW.md](docs/WORKFLOW.md)

## Vai trò

Đưa dữ liệu GH Archive từ nguồn vào hệ thống, parse JSON lồng nhau, thiết kế schema và bảng Iceberg.
Chịu trách nhiệm thí nghiệm **storage format** và **partitioning**.
Gắn với tiêu chí chấm: *Semi-structured data handling (15%)*, *Storage and schema design (15%)*, *Storage-format experiments (15%)*.

**Độ nằm giữa đường găng**: chờ cụm của Huy, đầu ra là đầu vào của Hoàng.

## Ai chờ Độ / Độ chờ ai

| Gate | Hạn | Độ chờ | Từ ai | Trong lúc chờ |
|---|---|---|---|---|
| G1 | Cuối W3 | K8s + MinIO | Huy | Viết downloader, test ghi ra ổ local |
| G2 | Cuối W4 | Spark on K8s + Iceberg catalog | Huy | Viết parser bằng Spark local trên vài file mẫu |

| Gate | Hạn | Độ giao | Cho ai |
|---|---|---|---|
| G3 | Giữa W5 | Bảng curated (~1 tuần dữ liệu) + schema v1 | Hoàng |
| G6 | Cuối W7 | Toàn bộ dữ liệu, 2 layout partition, các mốc 10M/50M/100M+ event | Hoàng |

> Trước G3, gửi cho Hoàng **vài file Parquet mẫu** (chạy local) để Hoàng viết query sớm.

## Checklist theo tuần

### W1: Khảo sát dữ liệu (làm ngay)
- [ ] Tải thử 1–2 ngày từ `https://data.gharchive.org/YYYY-MM-DD-H.json.gz`.
- [ ] **Đo dung lượng thật** (gz và giải nén) mỗi giờ/ngày, số event mỗi giờ.
- [ ] Liệt kê các `type` event và tần suất (PushEvent, PullRequestEvent, IssuesEvent, WatchEvent, ForkEvent, CreateEvent…).
- [ ] **Chốt phạm vi**: mấy tháng, có lấy mẫu không (ví dụ: N ngày cố định mỗi tháng). Mục tiêu 30–80 GB và ≥ 100M event. Ghi lý do vào `docs/schema/dataset-scope.md`.

### W2: Thiết kế schema → góp vào **G0**
- [ ] Bản nháp schema:
  - Bảng chung `events`: `id, type, created_at, event_date, actor_id, actor_login, repo_id, repo_name, org_id, public`
  - Bảng riêng: `push_events`, `pull_request_events`, `issues_events`, `issue_comment_events`, `fork_events`, `watch_events`, `create_events`… với các field quan trọng tách từ `payload`
  - Cột `payload_json` (string) cho loại event hiếm hoặc field chưa tách
- [ ] Đề xuất 2 layout partition: (A) `days(created_at)`; (B) `days(created_at), type` hoặc `days(created_at), bucket(repo_id, N)`.
- [ ] Ước lượng dung lượng raw / curated.

### W3: Downloader (chờ **G1** để đẩy lên MinIO)
- [ ] `ingestion/downloader.py`: tải theo khoảng giờ, retry, checksum, **idempotent** (chạy lại không tải trùng), log file thiếu/lỗi.
- [ ] Ghi vào `s3://raw/gharchive/YYYY/MM/DD/YYYY-MM-DD-H.json.gz`, **không sửa file gốc**.
- [ ] Đóng gói thành K8s CronJob/Job (`ingestion/k8s/`).

### W4: Parser (chờ **G2** để chạy trên cụm)
- [ ] `spark-jobs/curate/parse_events.py`: đọc raw JSON, xử lý field thiếu, field thay đổi theo thời gian, dòng hỏng.
- [ ] Test local trước, khi G2 mở thì chạy trên cụm.

### W5: Curated + data quality → mở **G3**
- [ ] Ghi bảng Iceberg (bảng chung + bảng riêng theo loại).
- [ ] Khử trùng theo `id`.
- [ ] **Báo cáo data quality** (`docs/data-quality.md`): số dòng lỗi, trùng, null theo cột, phân bố theo type/giờ.
- [ ] **Tài liệu event schema v1** (`docs/schema/event-schema.md`).
- [ ] Báo Hoàng: **G3 mở** (tên bảng, cột, ví dụ query).

### W6–W7: Nạp đầy đủ → mở **G6**
- [ ] Nạp toàn bộ phạm vi dữ liệu đã chốt.
- [ ] Tạo bảng theo **2 layout partition** (A và B).
- [ ] Đánh dấu/tạo các tập con **10M / 50M / 100M+ event** cho Hoàng chạy data scale.
- [ ] Viết **đặc tả chuyển đổi raw → curated** (`docs/schema/raw-to-curated.md`): mapping từng field, quy tắc làm sạch.
- [ ] Báo nhóm: **G6 mở**.

### W8: Thí nghiệm storage format
- [ ] Cùng một tập dữ liệu, so sánh **JSON.gz thô / Parquet / Iceberg**:
  - Dung lượng lưu trữ
  - Thời gian ETL
  - Scan throughput (MB/s, event/s)
  - Latency 3–5 query đại diện (lấy từ Hoàng)
- [ ] Lưu vào `experiments/storage-format/`.

### W9: Thí nghiệm partitioning
- [ ] So sánh layout A vs B: latency, số file/byte được quét (`EXPLAIN ANALYZE` của Trino, metric Spark).
- [ ] Bàn về **pruning** được lợi gì và rủi ro **file nhỏ / mất cân bằng** (đếm số file, kích thước trung bình mỗi file).
- [ ] Lưu vào `experiments/partitioning/`.

### W10–W11: Stretch + hỗ trợ
- [ ] (Stretch) Compaction file nhỏ bằng `rewrite_data_files` của Iceberg, đo trước/sau.
- [ ] (Stretch) Iceberg schema evolution: thêm cột mới mà không ghi lại dữ liệu.
- [ ] Hỗ trợ Huy chạy thí nghiệm scale-out/fault nếu cần.

### W12: Báo cáo
- [ ] Phần **Ingestion, data quality, schema, storage format, partitioning**.
- [ ] Slide 5–6 phút cho phần của mình.

## Sản phẩm của Độ
- `ingestion/`, `spark-jobs/curate/`
- `docs/schema/dataset-scope.md`, `docs/schema/event-schema.md`, `docs/schema/raw-to-curated.md`, `docs/data-quality.md`
- `experiments/storage-format/`, `experiments/partitioning/`
- Phần báo cáo: ingestion, schema, storage
