# TASKS — Độ: Ingestion & Data Modeling

> Branch: `Do` · Thư mục chính: `ingestion/`, `spark-jobs/curate/`, `docs/schema/`, `experiments/storage-format/`, `experiments/partitioning/`
> Xem thứ tự phụ thuộc chung: [docs/WORKFLOW.md](docs/WORKFLOW.md)

## 👉 Việc cần làm tiếp (cập nhật 01/12/2026)

**Trạng thái:** PR #2 đã merge vào `main`, **G3 đã mở**. Huy chạy thử ngày 2024-01-10 trên cụm: 5.048.176 event, số liệu khớp báo cáo, chạy lại thêm 0 dòng.

### 1. Làm ngay
- [ ] Lấy code mới:
  ```bash
  git checkout Do
  git pull origin Do
  bash infra/scripts/deploy.sh      # áp lại cấu hình MinIO, build lại image
  ```
- [ ] **Gửi Hoàng tin nhắn "G3 đã mở"**: nội dung soạn sẵn trong [docs/HANDOFF-G3.md](docs/HANDOFF-G3.md).
- [ ] **Kiểm tra giá trị `-1`** trong dữ liệu đã nạp. Parser cũ ghi `commit_count` / `asset_count` = -1 khi thiếu mảng (đã sửa).
  Chạy parse lại **không** sửa được dòng cũ vì `MERGE` chỉ thêm dòng mới. Lưu đoạn sau thành `spark-jobs/curate/fix_negative.py`:
  ```python
  from bdsp_spark import get_spark

  spark = get_spark("fix-negative")
  for table, col in [("push_events", "commit_count"), ("release_events", "asset_count")]:
      t = f"lake.curated.{table}"
      n = spark.table(t).where(f"{col} < 0").count()
      print(table, col, "rows < 0:", n)
      if n:
          spark.sql(f"UPDATE {t} SET {col} = NULL WHERE {col} < 0")
          print("fixed, remaining:", spark.table(t).where(f"{col} < 0").count())
  spark.stop()
  ```
  ```bash
  bash infra/scripts/submit-job.sh spark-jobs/curate/fix_negative.py
  ```
  Ghi kết quả vào `docs/data-quality.md`.

### 2. Làm được ngay trên máy mình (dùng tuần G3, chưa cần chờ ai)
- [ ] **Chốt layout partition B** (mục còn nợ của W2). Đề xuất `days(created_at), type`; phương án khác là `days(created_at), bucket(16, repo_id)`. Ghi lý do chọn vào `docs/schema/event-schema.md`.
- [ ] Tạo bảng layout B từ tuần G3 (đưa vào một job trong `spark-jobs/curate/`):
  ```sql
  CREATE TABLE lake.curated.events_layout_b USING iceberg
  PARTITIONED BY (days(created_at), type)
  AS SELECT * FROM lake.curated.events
  ```
  Đếm số file và kích thước trung bình mỗi file của 2 layout (bảng metadata `.files`, `.partitions`) để bàn về rủi ro file nhỏ.
  Khi lọc phải dùng `created_at` (không dùng `event_date`) thì mới có partition pruning.
- [ ] Viết script tạo **tập con 10M / 50M / 100M event** cắt theo ngày (~2 / ~10 / ~20 ngày). Tuần G3 (33,7M) đủ để thử mốc 10M.
- [ ] Viết trước script **thí nghiệm storage format** (W8): JSON.gz / Parquet / Iceberg, chạy thử trên 1–2 ngày.

### 3. Đang chờ người khác
| Cần gì | Từ ai | Dùng cho |
|---|---|---|
| Cụm thí nghiệm k3s/cloud (MinIO ~200 GB) | Huy | Nạp đủ 30 ngày (**G6**, cuối W7). Toàn bộ ~105 GB, không vừa laptop |
| 3–5 query đại diện | Hoàng | Thí nghiệm storage format |
| Trino (**G4**) | Huy | `EXPLAIN ANALYZE` cho thí nghiệm partition |

> Nhắn Huy chốt cụm thí nghiệm **sớm**: G6 trễ thì W10–W11 của cả nhóm bị dồn.
> Nếu cụm chưa có kịp, giao Hoàng bản tạm gồm những ngày đã nạp được.

### Lưu ý khi chạy
- Máy 16 GB: giữ mặc định **2 executor × 2 GB**.
- Commit trên branch `Do`, xong một phần thì mở PR vào `main`. **Không đưa `TASKS.md` vào `main`** (mỗi branch có file riêng), báo Huy khi merge.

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
- [x] Tải thử 1–2 ngày từ `https://data.gharchive.org/YYYY-MM-DD-H.json.gz`.
- [x] **Đo dung lượng thật** (gz và giải nén) mỗi giờ/ngày, số event mỗi giờ.
- [x] Liệt kê các `type` event và tần suất (PushEvent, PullRequestEvent, IssuesEvent, WatchEvent, ForkEvent, CreateEvent…).
- [x] **Chốt phạm vi**: mấy tháng, có lấy mẫu không (ví dụ: N ngày cố định mỗi tháng). Mục tiêu 30–80 GB và ≥ 100M event. Ghi lý do vào `docs/schema/dataset-scope.md`.

### W2: Thiết kế schema → góp vào **G0**
- [x] Bản nháp schema:
  - Bảng chung `events`: `id, type, created_at, event_date, actor_id, actor_login, repo_id, repo_name, org_id, public`
  - Bảng riêng: `push_events`, `pull_request_events`, `issues_events`, `issue_comment_events`, `fork_events`, `watch_events`, `create_events`… với các field quan trọng tách từ `payload`
  - Cột `payload_json` (string) cho loại event hiếm hoặc field chưa tách
- [ ] Đề xuất 2 layout partition: (A) `days(created_at)`; (B) `days(created_at), type` hoặc `days(created_at), bucket(repo_id, N)`.
- [x] Ước lượng dung lượng raw / curated.

### W3: Downloader (chờ **G1** để đẩy lên MinIO)
- [x] `ingestion/downloader.py`: tải theo khoảng giờ, retry, checksum, **idempotent** (chạy lại không tải trùng), log file thiếu/lỗi.
- [x] Ghi vào `s3://raw/gharchive/YYYY/MM/DD/YYYY-MM-DD-H.json.gz`, **không sửa file gốc**.
- [x] Đóng gói thành K8s CronJob/Job (`ingestion/k8s/`).

### W4: Parser (chờ **G2** để chạy trên cụm)
- [x] `spark-jobs/curate/parse_events.py`: đọc raw JSON, xử lý field thiếu, field thay đổi theo thời gian, dòng hỏng.
- [x] Test local trước (`spark-jobs/curate/local_run.py`), đã chạy trên cụm kind.

### W5: Curated + data quality → mở **G3**
- [x] Ghi bảng Iceberg (bảng chung + bảng riêng theo loại): tuần 2024-01-10..16 đã nạp trên cụm (33,7M event).
- [x] Khử trùng theo `id`.
- [x] **Báo cáo data quality** (tuần G3) (`docs/data-quality.md`): số dòng lỗi, trùng, null theo cột, phân bố theo type/giờ.
- [x] **Tài liệu event schema v1** (`docs/schema/event-schema.md`).
- [ ] Báo Hoàng: **G3 mở** (tên bảng, cột, ví dụ query). → xem mục "Việc cần làm tiếp" ở đầu file

### W6–W7: Nạp đầy đủ → mở **G6**
- [ ] Nạp toàn bộ phạm vi dữ liệu đã chốt.
- [ ] Tạo bảng theo **2 layout partition** (A và B).
- [ ] Đánh dấu/tạo các tập con **10M / 50M / 100M+ event** cho Hoàng chạy data scale.
- [x] Viết **đặc tả chuyển đổi raw → curated** (`docs/schema/raw-to-curated.md`): mapping từng field, quy tắc làm sạch.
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
