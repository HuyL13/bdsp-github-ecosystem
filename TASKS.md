# TASKS — Độ: Ingestion & Data Modeling

> Branch: `Do` · Thư mục chính: `ingestion/`, `spark-jobs/curate/`, `docs/schema/`, `experiments/storage-format/`, `experiments/partitioning/`
> Xem thứ tự phụ thuộc chung: [docs/WORKFLOW.md](docs/WORKFLOW.md)

## 👉 NHIỆM VỤ CUỐI — Độ làm xong danh sách này là cả nhóm xong bài tập lớn (cập nhật 11/12/2026)

**Quyết định của nhóm:** từ giờ **Độ tự viết code và tự chạy** mọi phần còn lại, kể cả phần analytics/dashboard trước đây của Hoàng và phần báo cáo. Code mặc định chạy trên Mac của Độ. Độ **tự merge PR của mình vào `main`** (không cần chờ review). Huy/Hoàng chỉ đọc và góp ý nếu cần; không ai khác chạy lệnh trên cụm.

**Hạn chót cả bài: 28/12/2026.** Đề: Topic 3 trong `BDSP_6_Project_Topics_2026.pdf` (tiêu chí chấm ở cuối file này).

### 0. Hiện trạng (đã xong, không làm lại)
| Hạng mục | Bằng chứng |
|---|---|
| Hạ tầng K8s trên GKE (1 storage + 3 compute), MinIO, Postgres JDBC catalog, Spark Operator, Trino, Superset | `infra/`, `infra/cluster/gke.md`, `experiments/gke-pilot/`, `experiments/gke-serving/` |
| Ingestion tự động, giữ nguyên file `.json.gz` theo giờ | `ingestion/`, raw 720 file = 60 GiB |
| Parse JSON lồng nhau, event schema, raw→curated spec, 11 bảng Iceberg | `docs/schema/*.md`, `spark-jobs/curate/` |
| G6: 30 ngày, 147.033.443 event, snapshot `5251356623844230468`, data quality | `docs/data-quality.md` |
| Storage format JSON.gz vs Parquet vs Iceberg | `experiments/storage-format/` (PR #15) |
| Partitioning layout A vs B | `experiments/partitioning/` (PR #15) |
| Tập con data-scale 10M/55M/103M/147M | `experiments/data-scale/README.md` (PR #15) |
| Fault: kill pod ×2, xoá VM ×2, checksum khớp | `experiments/fault-tolerance/results/` (PR #15) |
| Query Trino 01–05 + benchmark G7 `repo_monthly_benchmark.py` | `sql/hoang/`, `spark-jobs/analytics/` |

### 1. Merge các PR đang mở (làm đầu tiên)
- [ ] Merge PR #14, #15 (của Độ) và #16 (Huy: đo thời gian phục hồi node từ lúc xoá VM) vào `main`, rồi `git pull`.
- **Nghiệm thu:** `gh pr list` không còn PR mở; `main` có `experiments/partitioning/`, `experiments/storage-format/`, `experiments/data-scale/`.

### 2. Chạy lại 2 thí nghiệm có số đo chưa dùng được
**2a. Scale-out vật lý.** Số hiện tại có thể bị thổi phồng: cùng 1 executor, 1 node = 273,8 s nhưng 2 node = 219,3 s (lượt 1 node chạy đầu khi cache lạnh; khi còn 1 node, mọi pod hệ thống dồn lên node đó).
```bash
NODE_SCALING=1 DRIVER_NODE=storage EXECUTORS="3 2 1" REPEATS=4 bash experiments/scale-out/run.sh
kubectl get pods -A -o wide    # chụp lúc pool còn 1 node, lưu pods-n1.txt
```
- **Nghiệm thu:** bỏ lượt 1 của mỗi cấu hình (khởi động), 3 lượt còn lại lệch nhau < 10%; checksum giống hệt mọi lượt; `summary.md` có speedup và efficiency tính lại; README giải thích vì sao không tuyến tính (đĩa MinIO ~237 MB/s, shuffle, driver, pod hệ thống). Có CPU/RAM utilization (ảnh Cloud Monitoring hoặc `kubectl top nodes` trong lúc chạy).

**2b. Xoá VM ×2** (sau khi merge PR #16):
```bash
KILL_MODE=node DRIVER_NODE=storage EXECUTORS=3 ITERATIONS=2 KILL_AFTER=30 bash experiments/fault-tolerance/run.sh
```
- **Nghiệm thu:** mỗi lần có `node-timeline.csv` + `node-recovery.txt` (bao lâu node NotReady, bao lâu Ready lại, tính từ lúc kill); checksum khớp baseline; có ảnh Spark UI (tab Stages: task bị chạy lại / stage resubmit) cho ít nhất 1 lần kill pod và 1 lần xoá VM.

### 3. Analytics bắt buộc của đề (trước đây của Hoàng)
Viết SQL vào `sql/analytics/` (dùng `{{START_DATE}}`/`{{END_DATE}}` + `sql/hoang/render.sh`), chạy trên Trino với **toàn bộ 30 ngày** (`2024-01-10` → `2024-12-25`), lưu output vào `experiments/analytics/results/`.

| # | Yêu cầu của đề | Đã có | Cần làm |
|---|---|---|---|
| A1 | Event volume theo type, active repo theo thời gian | Q01 | Chạy trên 30 ngày |
| A2 | Unique contributors; xu hướng Push/Issue/PR/Fork | Q01, Q02 | Thêm query xu hướng theo ngày cho 4 loại |
| A3 | Repository growth trajectories | — | Top repo: số event/actor theo từng ngày mẫu |
| A4 | Contributor concentration | Q04 | Thêm **Gini** + **top 1% actor chiếm bao nhiêu % event** (toàn bộ và theo loại) |
| A5 | Issue → pull request relationship | Q05 (merged PR) | Repo có cả issue và PR: tỉ lệ PR/issue, thời gian issue→PR nếu payload cho phép; nêu rõ giới hạn |
| A6 | Phân bố thời gian | Q03 (giờ) | Thêm theo **thứ trong tuần** |
| A7 | Repo tăng hoạt động bất thường | — | Ngày mẫu sau / trung bình các ngày mẫu trước, ngưỡng tối thiểu để loại repo nhỏ |
| A8 | **Metric cộng đồng tự định nghĩa** | — | Ví dụ: tỉ lệ actor quay lại hoặc "contributor diversity" của repo; ghi động cơ, công thức, kết quả, diễn giải |
| A9 | Lọc bot | Có trong query | Ghi % event của bot và ảnh hưởng lên A4 |

- **Nghiệm thu:** mỗi mục A1–A9 có: file SQL, output CSV/log trên 30 ngày, 2–4 câu diễn giải trong `docs/analytics-results.md`. Ít nhất 5 query quét toàn bộ bảng `events` (không chỉ bảng nhỏ đã tổng hợp).

### 4. Dashboard Superset trên GKE
- [ ] Dựng dashboard từ các query mục 3: tối thiểu 6 biểu đồ (volume theo type/ngày, active repo, theo giờ + thứ, concentration/Gini, repo tăng bất thường, metric cộng đồng) và 1 bộ lọc ngày.
- [ ] Export dashboard (zip) vào `dashboards/`; chụp ảnh toàn trang vào `docs/img/`.
- **Nghiệm thu:** import lại file export vào Superset chạy được; ảnh có dữ liệu 30 ngày.

### 5. Data-scale (10M → 50M → 100M+)
- [ ] Chạy `repo_monthly_benchmark.py` trên 4 mốc ở `experiments/data-scale/README.md`, mỗi mốc 3 lần, cùng cấu hình 3 executor, serving tắt.
- **Nghiệm thu:** `experiments/data-scale/results/` có CSV + `summary.md`: thời gian, throughput (event/s) theo số event, biểu đồ, giải thích tuyến tính hay không và vì sao.

### 6. Execution plan (bắt buộc riêng của Topic 3)
- [ ] Lấy plan của benchmark G7 (`df.explain("formatted")` trong job, hoặc `EXPLAIN ANALYZE` trên Trino) và ảnh Spark UI (SQL tab/DAG) của 1 lần chạy 30 ngày.
- [ ] Bổ sung cho thí nghiệm partitioning: plan hoặc số **file/bytes scanned** của 1 query lọc `type` trên layout A vs B.
- **Nghiệm thu:** `experiments/execution-plan/README.md` chỉ ra stage shuffle chính, kích thước shuffle, có skew không (task dài nhất vs trung vị), và chi phí lớn nhất nằm ở đâu.

### 7. Báo cáo, slide, demo (theo đúng mục chấm điểm)
- [ ] **Báo cáo kỹ thuật** `docs/report/report.md` (xuất PDF), gồm: (1) câu hỏi nghiên cứu, dữ liệu, phạm vi; (2) kiến trúc + lý do chọn công nghệ (K8s/GKE, MinIO, Iceberg JDBC catalog, Spark, Trino, Superset) + sơ đồ; (3) ingestion & data quality; (4) xử lý JSON bán cấu trúc, event schema, chiến lược cột chung/cột riêng; (5) storage & schema design, partitioning; (6) analytics A1–A9; (7) storage-format; (8) data-scale; (9) scale-out + fault tolerance (cơ chế lineage, task chạy lại, mất shuffle, vai trò driver); (10) execution plan; (11) giới hạn và hướng phát triển. Dùng lại nội dung các README trong `experiments/` và `docs/`.
- [ ] **Sơ đồ kiến trúc** dạng ảnh `docs/architecture.png` (từ `docs/architecture.md`, cập nhật sang GKE).
- [ ] **Setup guide** `docs/SETUP.md`: từ tài khoản GCP trống đến chạy được G1–G5, nạp 1 ngày, chạy 1 thí nghiệm (dựa trên `infra/cluster/gke.md`).
- [ ] **Slide 15–20 phút** `docs/report/slides.pdf`, chia phần trình bày cho 3 người.
- [ ] **Kịch bản demo** `docs/report/demo.md` (bật cụm → query Trino → dashboard → kill executor trực tiếp) + **video quay sẵn** phòng khi demo live lỗi.
- **Nghiệm thu:** mỗi tiêu chí chấm ở bảng cuối có ít nhất một mục báo cáo + bằng chứng trong repo; mọi con số trong báo cáo trỏ được tới file kết quả.

### 8. Dọn dẹp cuối
- [ ] Ghi `docs/infra/gcp-log.md` đủ mọi lần bật/tắt/resize/xoá; ghi tổng chi phí đã dùng.
- [ ] Sau buổi bảo vệ (hoặc khi nhóm đồng ý): `infra/gcp/delete.sh`, xoá Artifact Registry, billing về 0.
- [ ] Cập nhật `README.md` ở `main`: trạng thái cuối, link báo cáo/slide/dashboard.

### Lịch đề xuất
| Hạn | Mục |
|---|---|
| 12/12 | 1 (merge) |
| 15/12 | 2 (chạy lại), 5 (data-scale), 6 (execution plan) — gộp trong 1–2 buổi bật cụm |
| 18/12 | 3 (analytics), 4 (dashboard) |
| 24/12 | 7 bản nháp báo cáo + slide; gửi Huy, Hoàng đọc |
| 28/12 | 7 bản cuối, 8 |

### Tiêu chí chấm Topic 3 → mục tương ứng
| Tiêu chí | Trọng số | Mục |
|---|---|---|
| Data-engineering architecture | 15% | 0, 7 (kiến trúc, SETUP) |
| Semi-structured data handling | 15% | 0 (schema, parse), 7 |
| Storage and schema design | 15% | 0, partitioning, 6 |
| Distributed analytics | 15% | 3, 6 |
| Storage-format experiments | 15% | storage-format (đã có), 7 |
| Scalability and fault tolerance | 15% | 2, 5 |
| Dashboard | 5% | 4 |
| Report, reproducibility, presentation | 5% | 7, 8 |

**Độ đánh dấu `[x]` từng mục kèm link PR/commit. Khi tất cả mục 1–8 đã `[x]` thì bài tập lớn hoàn thành.**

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
