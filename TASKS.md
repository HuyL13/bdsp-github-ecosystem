# TASKS — Độ: Ingestion & Data Modeling

> Branch: `Do` · Thư mục chính: `ingestion/`, `spark-jobs/curate/`, `docs/schema/`, `experiments/storage-format/`, `experiments/partitioning/`
> Xem thứ tự phụ thuộc chung: [docs/WORKFLOW.md](docs/WORKFLOW.md)

## 👉 Việc cần làm tiếp (cập nhật 10/12/2026)

**Trạng thái:** cụm GKE đã dựng, G1/G2 PASS, pilot 2024-01-10 khớp **5.048.176 event** (curate 441 s, 3 executor). Cụm đang dừng (0 node), PVC 250 Gi còn dữ liệu.
Dự án kết thúc **cuối 12/2026**, nên hạn dưới đây đã nén. Hướng dẫn: `infra/cluster/gke.md`; kế hoạch: `docs/infra/gcp-plan.md`.
Mỗi buổi: `infra/gcp/start.sh --yes` → làm việc → `infra/gcp/stop.sh --yes`, ghi một dòng vào `docs/infra/gcp-log.md`.

### 1. Bằng chứng pilot (hạn 11/12)
Kết quả hiện chỉ có trong comment PR, báo cáo cần file trong repo.
- [x] Tạo `experiments/gke-pilot/` và commit: output `check-g1.sh`, `check-g2.sh`; `kubectl get nodes -L bdsp/role -o wide`; `kubectl describe node` (phần Allocatable); log tải 24 giờ; log driver job curate (có 441 s và 5.048.176); lệnh `dd` và output. **Kiểm tra không có key/mật khẩu/email trước khi commit.**
- [x] Điền `docs/infra/gcp-log.md` các lần tạo/bật/tắt đã làm (thời điểm UTC, lệnh, chi phí ngày nếu có).
- [x] Đo **đọc** đĩa MinIO với file vài GB (`fio` hoặc `mc support perf`), vì Spark chủ yếu đọc. Lần `dd` 512 MiB chỉ đo ghi và có thể còn trong vùng burst.

### 2. Nạp dữ liệu trên GKE (hạn 14/12)
- [x] Nạp tuần 2024-01-11..16. Số từng ngày phải khớp bảng trong `docs/data-quality.md` (số đo trên kind). Chạy lại một ngày để chứng minh thêm 0 dòng.
- [x] Kiểm tra `commit_count < 0` và `asset_count < 0` bằng 0 (parser đã sửa, dữ liệu mới phải sạch).
- [x] **G6:** nạp đủ 30 ngày theo `docs/schema/dataset-scope.md` (ngày 10 và 24 mỗi tháng 2024 + tuần 10–16/01). Ước lượng ~3,7 giờ curate, chia nhiều buổi được.
- [x] Cập nhật `docs/data-quality.md` cho 30 ngày: raw/valid/duplicate/rejected từng ngày, dung lượng raw và curated, số file, thời gian nạp.
- [x] **Chốt snapshot** của `lake.curated.events` (snapshot id + tổng số dòng) và báo Huy, Hoàng. Mọi thí nghiệm sau dùng snapshot này.

### 3. Thí nghiệm của Độ (hạn 18/12)
- [ ] **Layout partition B** (`days(created_at), type` hoặc `days(created_at), bucket(16, repo_id)`), ghi lý do vào `docs/schema/event-schema.md`. So với layout A: số file, kích thước trung bình mỗi file (bảng `.files`, `.partitions`), thời gian 3–5 query (lọc theo `created_at` để có partition pruning).
- [ ] **Tập con data-scale 10M / 50M / 100M+ event** cắt theo ngày; ghi số dòng thực của từng tập. Hoàng dùng tập này để đo data-scale.
- [ ] **Storage format:** JSON.gz / Parquet / Iceberg trên cùng dữ liệu; đo dung lượng, thời gian ghi, thời gian 3–5 query (lấy query của Hoàng trong PR #3). Kết quả vào `experiments/storage-format/` và `experiments/partitioning/`.
- [ ] Khi benchmark: `bash infra/scripts/serving.sh stop` (Trino, Superset chiếm RAM node compute); mỗi cấu hình ≥ 3 lần.

### 3b. Serving G4/G5 trên GKE (sau snapshot G6)
Mọi thao tác trên cụm do Độ làm; Huy chỉ sửa code và viết báo cáo.
- [x] `deploy-serving.sh`, `check-g4.sh`, `check-g5.sh`; commit output.
- [ ] Hẹn giờ bật cụm cho Hoàng chạy query 30 ngày và dựng dashboard.
- [ ] `serving.sh stop` trước mỗi lần đo thí nghiệm.

### 4. Chạy thí nghiệm scale-out và fault tolerance (19–23/12, Độ tự chạy)
Độ giữ quyền bật/tắt, resize và xoá VM nên Độ chạy; Huy phân tích và viết báo cáo. Lệnh chi tiết: comment ngày 10/12 ở issue #6.
- [ ] Chạy thử 1 lượt để biết thời gian mỗi lượt trên 30 ngày.
- [ ] Scale-out vật lý: `NODE_SCALING=1 DRIVER_NODE=storage EXECUTORS="1 2 3" REPEATS=3` (`experiments/scale-out/run.sh`).
- [ ] Scale-out phụ: 1 → 2 → 4 executor trên 2 node (`EXEC_REQUEST_CORES=0.7`).
- [ ] Fault: kill pod executor, rồi `KILL_MODE=node` (xoá VM); mỗi loại ≥ 2 lần; chụp Spark UI; checksum phải giống lần không lỗi.
- [ ] Commit thư mục `results/` của cả hai thí nghiệm + ảnh chụp qua PR; ghi `gcp-log.md`; `stop.sh` khi xong.

### 5. Báo cáo và dọn dẹp (24–31/12)
- [ ] Viết phần **Ingestion, Data modeling, Data quality, Storage format/Partitioning** của báo cáo; slide phần của Độ.
- [ ] Sau khi mọi kết quả đã vào repo và nhóm đồng ý: `infra/gcp/delete.sh`, xoá repo Artifact Registry, kiểm tra billing về 0.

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
