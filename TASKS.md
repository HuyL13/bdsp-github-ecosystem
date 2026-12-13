# TASKS — Hiếu: Ingestion & Data Modeling

> Branch: `Do` · Thư mục chính: `ingestion/`, `spark-jobs/curate/`, `docs/schema/`, `experiments/storage-format/`, `experiments/partitioning/`
> Xem thứ tự phụ thuộc chung: [docs/WORKFLOW.md](docs/WORKFLOW.md)

## 👉 NHIỆM VỤ CUỐI — Hiếu làm xong danh sách này là cả nhóm xong bài tập lớn (cập nhật 11/12/2026)

**Quyết định của nhóm:** từ giờ **Hiếu tự viết code và tự chạy** mọi phần còn lại, kể cả phần analytics/dashboard trước đây của Hoàng và phần báo cáo. Code mặc định chạy trên Mac của Hiếu. Hiếu **tự merge PR của mình vào `main`** (không cần chờ review). Huy/Hoàng chỉ đọc và góp ý nếu cần; không ai khác chạy lệnh trên cụm.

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
- [x] Merge PR #14, #15 (của Hiếu) và #16 (Huy: đo thời gian phục hồi node từ lúc xoá VM) vào `main`, rồi `git pull` (đã merge toàn bộ + PR #17 hoàn thiện).
- **Nghiệm thu:** `gh pr list` không còn PR mở; `main` có `experiments/partitioning/`, `experiments/storage-format/`, `experiments/data-scale/`.

### 2. Chạy lại 2 thí nghiệm có số đo chưa dùng được
- [x] **2a. Scale-out vật lý (PR #17):** Đã chạy ngược `3 → 2 → 1` (`REPEATS=4`, bỏ lượt 1 warmup) tại `experiments/scale-out/results/20261211-084544/` (`pods-n1.txt`, `top-nodes.log`, `summary.md`, `experiments/scale-out/README.md`, `docs/img/scale-out.png`): trung vị 4 lượt khớp `summary.md` (`203,5s → 128,7s [1,58×, 79%, lệch 19,2%] → 81,4s [2,50×, 83%]`, PR #20), 12/12 lượt khớp checksum `9913694132953971`.
- [x] **2b. Xoá VM ×2 với PR #16 (PR #17):** Đã vá `pipefail` trong `experiments/fault-tolerance/run.sh`, chạy 2 lần tại `experiments/fault-tolerance/results/20261211-093656/` (`NotReady 57s → Ready 157s`) và `20261211-094709/` (`NotReady 51s → Ready 150s`), 100% khớp checksum, `experiments/fault-tolerance/README.md`, `docs/img/fault-tolerance.png`.

### 3. Analytics bắt buộc của đề (trước đây của Hoàng)
- [x] Đã viết đủ 9 file SQL `sql/analytics/a01..a09*.sql` (8/9 quét toàn bảng `events`), chạy trên đủ **30 ngày (`147,03M` event)** bằng `spark-jobs/analytics/run_analytics_gold.py` (`lake.gold.*`) + đối soát Trino, xuất 9 CSV vào `experiments/analytics/results/` và viết phân tích đầy đủ tại `docs/analytics-results.md` (PR #17).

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
- [x] Dựng dashboard từ các query mục 3: 7 biểu đồ (volume theo type/ngày, active repo & non-bot contributors, theo giờ UTC + Bot%, theo thứ, concentration/Gini, repo tăng bất thường A7, metric cộng đồng CDRI A8) và 1 bộ lọc ngày trên `lake.gold.*` (PR #17).
- [x] Export dashboard (zip) vào `dashboards/github-ecosystem-30days-dashboard.zip` (đã kiểm chứng re-import `{'message': 'OK'}`); chụp ảnh toàn trang vào `docs/img/superset-dashboard-30days.png` (PR #17).
- **Nghiệm thu:** import lại file export vào Superset chạy được; ảnh có dữ liệu 30 ngày.

### 5. Data-scale (10M → 50M → 100M+)
- [x] Chạy `repo_monthly_benchmark.py` trên 4 mốc `10M / 50M+ / 100M+ / 147M`, mỗi mốc 3 lần (12/12 khớp checksum), 3 executor, serving tắt: `17,7s → 33,8s → 53,4s → 78,2s` (~`1,88–1,94M ev/s`) tại `experiments/data-scale/results/`, `experiments/data-scale/README.md`, `docs/img/data-scale.png` (PR #17).
- **Nghiệm thu:** `experiments/data-scale/results/` có CSV + `summary.md`: thời gian, throughput (event/s) theo số event, biểu đồ, giải thích tuyến tính hay không và vì sao.

### 6. Execution plan (bắt buộc riêng của Topic 3)
- [x] Lấy formatted plan + số đo Spark UI REST API (`/api/v1/stages`) của benchmark G7 30 ngày (`experiments/execution-plan/capture_spark_plan.py`, Stage 0 = 67% CPU, 860,6 MiB shuffle, AQE 200→10→5 tasks, skew 3,80×/1,38×/1,22×) và biểu đồ `docs/img/execution-plan.png` (PR #17).
- [x] Bổ sung chứng minh partition pruning Layout A vs B (`WHERE type = 'ReleaseEvent'`): Spark `556,7 MiB → 3,1 MiB` (179× ít I/O, 6,36× nhanh); Trino `EXPLAIN ANALYZE` (`trino-explain-layout-{a,b}-release.txt`) bỏ qua 99,46% dòng và giảm 31,2× CPU (PR #17).
- **Nghiệm thu:** `experiments/execution-plan/README.md` chỉ ra stage shuffle chính, kích thước shuffle, có skew không (task dài nhất vs trung vị), và chi phí lớn nhất nằm ở đâu.

### 7. Báo cáo, slide, demo (theo đúng mục chấm điểm)
- [x] **Báo cáo kỹ thuật** `docs/report/report.md` và `docs/report/report.pdf` (11 trang, đủ 11 mục + phụ lục đối chiếu rubric Topic 3 + đủ 8 biểu đồ/ảnh thực tế) (PR #17).
- [x] **Sơ đồ kiến trúc** dạng ảnh `docs/architecture.png` (từ `docs/architecture.md`, cập nhật sang GKE) (PR #17).
- [x] **Setup guide** `docs/SETUP.md`: từ tài khoản GCP trống đến chạy được G1–G5, nạp 1 ngày, chạy 1 thí nghiệm (PR #17).
- [x] **Slide 15–20 phút** `docs/report/slides.pdf` (18 slides, chia đều 3 phần cho Huy, Hiếu, Hoàng) (PR #17).
- [x] **Kịch bản demo** `docs/report/demo.md` (bật cụm → kiểm tra GKE/snapshot → Trino `EXPLAIN ANALYZE` → Superset dashboard → kill executor trực tiếp + phương án dự phòng offline) (PR #17). *(Ghi chú: video quay màn hình dự phòng nhóm tự quay 3–5 phút khi tập dượt trước buổi bảo vệ.)*
- **Nghiệm thu:** mỗi tiêu chí chấm ở bảng cuối có ít nhất một mục báo cáo + bằng chứng trong repo; mọi con số trong báo cáo trỏ được tới file kết quả.

### 8. Dọn dẹp cuối
- [x] Ghi `docs/infra/gcp-log.md` đủ mọi lần bật/tắt/resize/xoá; ghi tổng chi phí ước tính (~<$10 / $300 trial); đã dừng cụm về 0 VM (`gcloud compute instances list` = 0) (PR #17).
- [ ] Sau buổi bảo vệ (khi nhóm đồng ý): chạy `infra/gcp/delete.sh`, xoá Artifact Registry, billing về 0 *(cố tình giữ PVC 250Gi đã tắt VM đến sau buổi bảo vệ)*.
- [x] Cập nhật `README.md` ở `main`: trạng thái cuối, link báo cáo/slide/dashboard (PR #17).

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

**Hiếu đánh dấu `[x]` từng mục kèm link PR/commit. Khi tất cả mục 1–8 đã `[x]` thì bài tập lớn hoàn thành.**

## Vai trò

Đưa dữ liệu GH Archive từ nguồn vào hệ thống, parse JSON lồng nhau, thiết kế schema và bảng Iceberg.
Chịu trách nhiệm thí nghiệm **storage format** và **partitioning**.
Gắn với tiêu chí chấm: *Semi-structured data handling (15%)*, *Storage and schema design (15%)*, *Storage-format experiments (15%)*.

**Hiếu nằm giữa đường găng**: chờ cụm của Huy, đầu ra là đầu vào của Hoàng.

## Ai chờ Hiếu / Hiếu chờ ai

| Gate | Hạn | Hiếu chờ | Từ ai | Trong lúc chờ |
|---|---|---|---|---|
| G1 | Cuối W3 | K8s + MinIO | Huy | Viết downloader, test ghi ra ổ local |
| G2 | Cuối W4 | Spark on K8s + Iceberg catalog | Huy | Viết parser bằng Spark local trên vài file mẫu |

| Gate | Hạn | Hiếu giao | Cho ai |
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
- [x] Đề xuất 2 layout partition: (A) `days(created_at)`; (B) `days(created_at), type` hoặc `days(created_at), bucket(repo_id, N)`.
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
- [x] Báo Hoàng: **G3 mở** (tên bảng, cột, ví dụ query).

### W6–W7: Nạp đầy đủ → mở **G6**
- [x] Nạp toàn bộ phạm vi dữ liệu đã chốt (30 ngày 2024, 147.033.443 event, snapshot `5251356623844230468`).
- [x] Tạo bảng theo **2 layout partition** (A và B).
- [x] Đánh dấu/tạo các tập con **10M / 50M / 100M+ event** cho Hoàng chạy data scale.
- [x] Viết **đặc tả chuyển đổi raw → curated** (`docs/schema/raw-to-curated.md`): mapping từng field, quy tắc làm sạch.
- [x] Báo nhóm: **G6 mở** (PR #14).

### W8: Thí nghiệm storage format
- [x] Cùng một tập dữ liệu, so sánh **JSON.gz thô / Parquet / Iceberg** (PR #15, #17):
  - Dung lượng lưu trữ (`13,8 GiB → 871 MiB / 901 MiB`, gọn 15–16×)
  - Thời gian ETL & Scan throughput (`84k → 638k–758k ev/s`)
  - Latency 4 query đại diện (nhanh 7,6×–71×)
- [x] Lưu vào `experiments/storage-format/`.

### W9: Thí nghiệm partitioning
- [x] So sánh layout A vs B: latency, số file/byte được quét (`EXPLAIN ANALYZE` của Trino, metric Spark) (PR #15, #17).
- [x] Bàn về **pruning** được lợi gì (nhanh tới 4,49×, cắt 179× I/O / 99,46% dòng) và rủi ro **file nhỏ / mất cân bằng** (450 file, skew 270×).
- [x] Lưu vào `experiments/partitioning/`.

### W10–W11: Stretch + hỗ trợ
- [ ] (Stretch) Compaction file nhỏ bằng `rewrite_data_files` của Iceberg, đo trước/sau.
- [ ] (Stretch) Iceberg schema evolution: thêm cột mới mà không ghi lại dữ liệu.
- [x] Hỗ trợ Huy chạy thí nghiệm scale-out/fault nếu cần (đã chạy trọn bộ trên GKE, PR #15 & #17).

### W12: Báo cáo
- [x] Phần **Ingestion, data quality, schema, storage format, partitioning** (toàn bộ 11 mục báo cáo `docs/report/report.pdf`, PR #17).
- [x] Slide 5–6 phút cho phần của mình (trọn bộ 18 slides `docs/report/slides.pdf` chia 3 phần Huy/Hiếu/Hoàng, PR #17).

## Sản phẩm của Hiếu
- `ingestion/`, `spark-jobs/curate/`
- `docs/schema/dataset-scope.md`, `docs/schema/event-schema.md`, `docs/schema/raw-to-curated.md`, `docs/data-quality.md`
- `experiments/storage-format/`, `experiments/partitioning/`
- Phần báo cáo: ingestion, schema, storage
