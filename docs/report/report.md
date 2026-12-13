# Báo cáo Kỹ thuật Bài tập lớn Big Data Storage & Processing (2026)

**ĐẠI HỌC BÁCH KHOA HÀ NỘI — TRƯỜNG CÔNG NGHỆ THÔNG TIN VÀ TRUYỀN THÔNG (SoICT)**  
**Học phần:** Big Data Storage & Processing · **Mã học phần:** IT4931  
**Giảng viên hướng dẫn:** PGS. TS. Nguyễn Bình Minh  
**Chủ đề 3:** *Mining the Global Open-Source Software Ecosystem — Kiến trúc Lakehouse Phân tán trên Google Kubernetes Engine (GKE)*  
**Học kỳ:** 2026.1 · **Phạm vi dữ liệu chốt (G6):** 30 ngày năm 2024 (`147.033.443` event, `60 GiB` raw `.json.gz`, snapshot Iceberg `5251356623844230468`)  
**Mã nguồn:** <https://github.com/HuyL13/bdsp-github-ecosystem>

| STT | Họ và tên | MSSV | Vai trò chính trong dự án |
|---:|---|---|---|
| 1 | Nguyễn Quang Huy | 20230040 | Hạ tầng K8s/GKE, kiến trúc Lakehouse, Scale-out & Fault Tolerance |
| 2 | Đỗ Trần Trung Hiếu | 20235076 | Ingestion & Data Quality, Event Schema, Storage Format & Partitioning, vận hành GKE |
| 3 | Nguyễn Việt Hoàng | 20230031 | Analytics A1–A9, benchmark G7 & đối soát, Data-Scale, Dashboard & Demo |

---

## 1. Câu hỏi nghiên cứu, Nguồn dữ liệu & Phạm vi

### 1.1 Bài toán & Câu hỏi nghiên cứu
Hệ sinh thái mã nguồn mở GitHub phát sinh hàng triệu sự kiện bán cấu trúc (JSON lồng nhau) mỗi ngày với schema thay đổi theo thời gian và tỉ trọng lớn lưu lượng tự động hoá (`[bot]`). Dự án xây dựng một nền tảng **Lakehouse phân tán hoàn chỉnh trên Kubernetes (GKE)** để trả lời 4 nhóm câu hỏi:
1. **Kiến trúc & Lưu trữ:** Làm thế nào lưu trữ và chuẩn hoá hàng trăm triệu sự kiện JSON lồng nhau thành mô hình bảng phân tích sạch, idempotent và tái lập theo snapshot?
2. **Định dạng & Phân vùng:** Chuyển đổi từ `JSON.gz` sang `Parquet zstd` / `Apache Iceberg` và phân vùng `days(created_at)` vs `(days(created_at), type)` đem lại lợi ích và đánh đổi (small files / skew) cụ thể ra sao?
3. **Phân tích Hệ sinh thái (A1–A9):** Mức độ tập trung đóng góp (Gini, Top 1%), vai trò của bot, nhịp thời gian theo giờ/thứ, quan hệ Issue → PR, hiện tượng bùng nổ kho mã nguồn và sức khoẻ cộng đồng (CDRI) trên GitHub năm 2024 như thế nào?
4. **Khả năng mở rộng & Chịu lỗi:** Hệ thống mở rộng theo quy mô dữ liệu (`10M → 147M`), theo số nút tính toán (`1 → 2 → 3` node vật lý vs `1 → 2 → 4` executor) và tự phục hồi khi chết executor pod hoặc bị xoá hẳn máy ảo VM ra sao?

### 1.2 Phạm vi dữ liệu chốt (G6)
Từ khảo sát thực tế ([`docs/schema/dataset-scope.md`](../schema/dataset-scope.md)), chúng tôi phát hiện **từ tháng 10/2025 GitHub cắt bỏ hàng loạt trường quan trọng trong payload Events API** (`PushEvent.size/commits`, `PullRequestEvent.merged/additions/deletions`), khiến dữ liệu sau 10/2025 không đủ tính các metric cốt lõi. Do đó nhóm chốt phạm vi **30 ngày năm 2024** (`720` file `.json.gz` theo giờ từ `data.gharchive.org`):
- **Tuần liên tục G3:** `2024-01-10 .. 2024-01-16` (7 ngày liền nhau để phân tích biến động chuỗi ngày và đối soát chéo giữa `kind` và GKE).
- **Mẫu đều cả năm 2024:** ngày `10` và `24` của cả 12 tháng (`2024-01-24` .. `2024-12-24`, tránh ngày đầu tháng/lễ và trải đều cả 7 thứ trong tuần).
- **Tổng quy mô thực đo:** **147.033.570 dòng raw** (`60 GiB` `.json.gz`, tương đương ~450 GiB JSON giải nén) → **147.033.443 event hợp lệ duy nhất**.

---

## 2. Kiến trúc Hệ thống & Lựa chọn Công nghệ

![Sơ đồ kiến trúc Lakehouse trên GKE](../architecture.png)

### 2.1 Hạ tầng GKE Standard (4 node `e2-standard-2` = 8 vCPU)
Cụm triển khai trên **Google Kubernetes Engine Standard** (zonal `us-central1-a`, K8s `v1.36.4-gke.2377003`) nằm trọn trong giới hạn cứng **8 vCPU** của tài khoản GCP Free Trial:
- **Node pool `storage` (`1 × e2-standard-2`, label `bdsp/role=storage`):** chạy MinIO S3 (PVC `250Gi` `pd-balanced`), PostgreSQL 16 (PVC `5Gi`), Downloader K8s Job và Spark Driver (`--driver-node storage`). Đặt Downloader cùng node với MinIO giúp 60 GiB raw chỉ đi qua mạng 1 lần; ghim Spark Driver lên `storage` giải phóng trọn 3 node `compute` cho executor và bảo vệ Driver khi thử nghiệm xoá VM `compute`.
- **Node pool `compute` (`3 × e2-standard-2`, label `bdsp/role=compute`, tắt autoscaler):** mỗi node có Allocatable thực đo **`1930m` CPU** và **`5,88 GiB` RAM** ([`experiments/gke-pilot/node-allocatable.txt`](../../experiments/gke-pilot/node-allocatable.txt)). Tắt autoscaler đảm bảo tính lặp lại tuyệt đối cho thí nghiệm scale-out.
- **Phát hiện vận hành & xử lý:** (1) Mac Apple Silicon (`arm64`) không thể build trực tiếp image cho node GKE (`amd64`), nên toàn bộ image Spark & Superset được build bằng **GCP Cloud Build** và đẩy lên **Artifact Registry** (kèm mirror `minio`, `postgres`, `python` để tránh giới hạn Docker Hub 429); (2) khi bật lại cụm (`start.sh`), phải bật pool `compute` **trước** pool `storage` (PR #13) để `kube-dns` và các pod hệ thống không dồn lên `storage` chiếm hết CPU của Spark Driver; (3) trước mỗi benchmark Spark luôn chạy `serving.sh stop` để giải phóng RAM của Trino & Superset.

### 2.2 Lý do chọn các thành phần công nghệ

| Thành phần | Công nghệ chọn | Lý do kỹ thuật |
|---|---|---|
| Điều phối cụm | **GKE Standard** (K8s v1.36) | Các máy ảo và mạng tách biệt vật lý thật; hỗ trợ resize node pool và xoá VM cho thí nghiệm chính thức |
| Lưu trữ đối tượng | **MinIO** (S3-compatible, PVC `250Gi` `pd-balanced`) | Giao thức S3 chuẩn cho cả Spark S3A/S3FileIO và Trino; đọc `O_DIRECT` thực đo **237 MB/s**, ghi **226 MB/s** ([`minio-disk-bench.txt`](../../experiments/gke-pilot/minio-disk-bench.txt)) |
| Table Format & Catalog | **Apache Iceberg 1.10.0** + **PostgreSQL JDBC Catalog** | Hỗ trợ `MERGE INTO` ACID idempotent, hidden partitioning `days(created_at)`, time-travel snapshot cố định cho mọi thí nghiệm; dùng chung một catalog cho cả Spark và Trino |
| Xử lý phân tán | **Apache Spark 3.5.7** (Kubeflow Spark Operator 2.5.2) | Mạnh cho ETL JSON bán cấu trúc, shuffle spill ra đĩa khi tính toán 147M dòng, và tự phục hồi theo lineage |
| Truy vấn tương tác & BI | **Trino 1.45.0** + **Apache Superset 5.0.0** | Trino quét trực tiếp catalog Iceberg `lake` với độ trễ thấp; Superset cung cấp SQL Lab và Dashboard tương tác |

Hướng dẫn dựng lại từ tài khoản GCP trống: [`docs/SETUP.md`](../SETUP.md).

---

## 3. Ingestion & Báo cáo Data Quality

- **Pipeline tải dữ liệu ([`ingestion/downloader.py`](../../ingestion/downloader.py)):** chạy dưới dạng K8s Job trên node `storage` (8 luồng song song), tự retry, đối chiếu MD5 **idempotent** và lưu nguyên bản `.json.gz` vào `s3://raw/gharchive/YYYY/MM/DD/`. Tổng thời gian tải đủ 30 ngày (`720` file = `60 GiB`) trên GKE chỉ mất **~15,4 phút** (`68 s` pilot + `173 s` tuần 6 ngày + `680 s` cho 23 ngày còn lại, 0 file lỗi).
- **Pipeline chuẩn hoá ([`spark-jobs/curate/parse_events.py`](../../spark-jobs/curate/parse_events.py)):** xử lý 30 ngày với tốc độ trung bình **~6,3 phút/ngày** (3 executor × 1c/2g), khử trùng theo `id` và ghi bằng `MERGE INTO` vào 11 bảng Iceberg. Chạy lại ngày `2024-01-10` thêm đúng **`0` dòng** trên cả 11 bảng ([`week-2024-01-10-16-verify.txt`](../../experiments/gke-pilot/week-2024-01-10-16-verify.txt)).
- **Kiểm định chất lượng dữ liệu ([`docs/data-quality.md`](../data-quality.md)):**
  - **147.033.570 dòng raw → 0 dòng JSON hỏng → 127 dòng trùng `id` → 147.033.443 event hợp lệ duy nhất** (tuần `2024-01-10..16` khớp tuyệt đối từng ngày giữa `kind` và GKE: `33.659.115` dòng).
  - Kiểm tra giá trị bất thường sau bản vá `F.size(NULL)`: `commit_count < 0` = **0**, `asset_count < 0` = **0**.
  - Mọi cột khoá (`id`, `type`, `created_at`, `actor_id`, `repo_id`, `repo_name`) **0% NULL**. Phát hiện dịch chuyển schema ngay trong năm 2024: `forkee_owner_id/login` của `ForkEvent` có `0%` NULL ở tháng 1 nhưng tăng lên **11,7% NULL** trên cả 30 ngày 2024.
  - **Snapshot chốt G6 (`lake.curated.events`):** `5251356623844230468` (`2026-12-10 12:55:21 UTC`, 30 file, `4.103,9 MiB`; tổng 11 bảng curated = `13 GiB` / 347 file; tổng PVC dùng cuối cùng `76 / 246 GiB` = 31%).

---

## 4. Xử lý JSON Bán cấu trúc & Thiết kế Event Schema

Dữ liệu GH Archive có trường `payload` mang cấu trúc hoàn toàn khác nhau cho 15 loại event và có thể thiếu field theo thời gian. Thay vì làm phẳng thành một bảng "rộng" hàng trăm cột đa số NULL hoặc để nguyên JSON chậm khi truy vấn, chúng tôi áp dụng **mô hình lai (Hybrid Core + Typed Sub-tables)** ([`docs/schema/event-schema.md`](../schema/event-schema.md), [`docs/schema/raw-to-curated.md`](../schema/raw-to-curated.md)):
1. **Bảng cốt lõi `lake.curated.events` (`147,03M` dòng, `4,10 GiB`):** chứa 11 cột chuẩn hoá dùng chung cho mọi event (`id`, `type`, `created_at`, `event_date`, `actor_id/login`, `repo_id/name`, `org_id/login`, `public`) cộng thêm cột **`payload_json` chỉ lưu cho 0,7% event hiếm** (`MemberEvent`, `GollumEvent`, `CommitCommentEvent`, sự kiện mới) để không mất dữ liệu mà vẫn giữ 99,3% dòng có `payload_json = NULL`.
2. **10 bảng chuyên biệt theo loại** (`push_events` 94,1M, `create_events` 17,0M, `pull_request_events` 8,57M, `issue_comment_events` 5,37M, `delete_events` 4,10M, `issues_events` 3,66M, `pull_request_review_events` 2,74M, `pull_request_review_comment_events` 1,69M, `fork_events` 1,49M, `release_events` 0,80M): mỗi bảng tách tường minh các cột quan trọng, lược bỏ nội dung văn bản dài (chỉ lưu `body_length`) và bảo vệ chống `F.size(NULL) = -1`.
3. **Bảng vận hành:** `ingest_runs` (JSON metrics từng ngày) và `rejected_lines` (lưu tối đa 2.000 ký tự đầu của dòng hỏng cùng lý do loại).

---

## 5. Thiết kế Lưu trữ & Thí nghiệm Partitioning (Layout A vs B)

Chi tiết đầy đủ: [`experiments/partitioning/README.md`](../../experiments/partitioning/README.md).

![So sánh Partitioning Layout A vs Layout B](../img/partitioning.png)

So sánh **Layout A** (`PARTITIONED BY (days(created_at))`, `lake.curated.events`) và **Layout B** (`PARTITIONED BY (days(created_at), type)`, `lake.exp.events_part_b`) trên toàn bộ **147.033.443 dòng** (3 lượt submit SparkApplication độc lập/layout, checksum khớp 100%):

| Chỉ số / Query | Layout A (`days(created_at)`) | Layout B (`days(created_at), type`) | So sánh |
|---|---:|---:|---|
| Số file / Dung lượng tổng | **30 file** · 4.103,9 MiB | **450 file** · **3.286,0 MiB** | Layout B gọn hơn **19,9%** nhưng tăng 15× số file |
| Kích thước file (TB / trung vị / min–max) | **136,8** / 140,4 MiB (95,9–165,4) | **7,3** / 2,1 MiB (**0,28–76,5**) | Skew 270× (`PushEvent` 64,5 MiB vs `GollumEvent` 0,44 MiB) |
| `q1_full_daily_type` (Full scan 30 ngày) | 134,0 s | **124,3 s** | **1,08×** |
| `q2_week_push_concentration` (Tuần + Push 64%) | 17,0 s | **13,3 s** | **1,27×** |
| `q3_30d_watch_top_repos` (30 ngày + Watch 4%) | 18,7 s | **10,2 s** | **1,83×** |
| `q4_30d_release_rare_type` (30 ngày + Release 0,54%) | 11,1 s | **2,47 s** | **4,49× nhanh hơn** |
| `q5_week_gollum_date_and_type` (Tuần + Gollum 0,13%) | 4,01 s | **1,58 s** | **2,54× nhanh hơn** |

**Đánh đổi & Quyết định:** Layout B tăng tốc tới **4,49×** (Spark giảm **179× I/O** từ `556,7 MiB → 3,1 MiB`; Trino cắt **93,3% file** và giảm **31,2× CPU**), nhưng nếu nhân lên quy mô nhiều năm sẽ tạo hàng nghìn file < 1 MiB. Do đó giữ **Layout A** làm bảng chuẩn hoá gốc (`~137 MiB/file`) và chỉ dùng **Layout B** cho datamart chuyên lọc theo `type`.

---

## 6. Phân tích Phân tán Hệ sinh thái GitHub (A1–A9) & Dashboard Superset

Chi tiết toàn bộ 9 truy vấn và CSV 30 ngày: [`docs/analytics-results.md`](../analytics-results.md), [`sql/analytics/`](../../sql/analytics/), [`experiments/analytics/results/`](../../experiments/analytics/results/).

### 6.1 Các phát hiện chính trên 147,03 triệu event năm 2024
- **Tác động cực lớn của Bot (A9 & A4):** chỉ **5.396 tài khoản `[bot]` (`0,07%`)** tạo ra **33,53 triệu event (`22,81%` toàn GitHub)**, tập trung mạnh ở `CommitCommentEvent` (`62,16%`), `IssuesEvent` (`41,35%`), `ReleaseEvent` (`38,44%`) và tăng vọt lên **`35,23%` lúc 01h UTC** do cron GitHub Actions. Lọc bỏ bot làm hệ số **Gini giảm từ `0,8318` xuống `0,7826`** và tỉ trọng **Top 1% giảm từ `57,64%` xuống `45,29%` (-12,35 điểm %)**.
- **Phân hoá theo loại hành động (A4):** `PushEvent` tập trung cao nhất (Gini `0,7968`, Top 1% chiếm `51,92%`), trong khi `ForkEvent` phân tán nhất (Gini `0,3793`).
- **Nhịp thời gian (A2 & A6):** ngày thường (T2–T5) đạt `5,05M–5,26M event/ngày` (~650k–700k người dùng non-bot), cuối tuần giảm `~14%` tổng event và `~30%` số người dùng; đỉnh trong ngày rơi vào `12h–16h UTC`.
- **Quan hệ Issue → PR (A5):** tách rõ kho đóng gói tự động hoá cao (`Homebrew/homebrew-core` tỉ lệ PR/Issue `113,9×`, merge `0,80 giờ`; `NixOS/nixpkgs` `8,3×`) với sản phẩm người dùng cuối nặng Issue (`microsoft/vscode` `0,25×`, `zed-industries/zed` `0,21×`).
- **Phát hiện kho bùng nổ (A7):** công thức `spike_ratio` bắt chính xác các hiện tượng viral năm 2024 dẫn dắt bởi sao (`WatchEvent`): `wzdnzd/aggregator` (`87,4×`), `zen-browser/desktop` (`65,8×`, 1.230 sao mới ngày 24/08), `nicbarker/clay` (`50,1×`), `RSSNext/Follow` (`47,7×`), `coollabsio/coolify` (`36,9×`).
- **Metric cộng đồng tự định nghĩa CDRI (A8):** kết hợp Entropy Shannon chuẩn hoá (CDI) × Tỉ lệ quay lại (Retention) phân tách rõ cộng đồng khỏe mạnh (`Expensify/App` score `0,3506`, `elastic/kibana` `0,3081`, `llvm/llvm-project` `0,3014`, `NixOS/nixpkgs` `0,2628`) khỏi kho nặng tự động hoá (`MetaMask/eth-phishing-detect` score `0,0198`).

### 6.2 Dashboard Apache Superset (G5 — 7 biểu đồ + 1 bộ lọc ngày)
File export tái lập: [`dashboards/github-ecosystem-30days-dashboard.zip`](../../dashboards/github-ecosystem-30days-dashboard.zip) (đã kiểm chứng import lại `{'message': 'OK'}`).

![Dashboard Apache Superset trên GKE với dữ liệu 30 ngày](../img/superset-dashboard-30days.png)

---

## 7. Thí nghiệm Storage Format (`JSON.gz` vs `Parquet` vs `Iceberg`)

Chi tiết: [`experiments/storage-format/README.md`](../../experiments/storage-format/README.md). Đo trên cùng tuần liên tục `2024-01-10..16` (`33.659.115` event curated / `33.659.149` dòng raw, 3 lượt submit độc lập/định dạng):

![So sánh Storage Format: JSON.gz vs Parquet vs Iceberg](../img/storage-format.png)

| Tiêu chí | Raw `JSON.gz` | `Parquet (zstd)` *(không `payload_json`)* | `Iceberg (Parquet zstd)` *(có `payload_json`)* |
|---|---:|---:|---:|
| Dung lượng 7 ngày (MiB) | 13.798,2 (1,0×) | **870,5 (gọn 15,9×)** | **901,1 (gọn 15,3×)** |
| `q1_daily_overview` (7 ngày, median) | 399,7 s (`84k ev/s`) | **44,4 s (9,0× · `758k ev/s`)** | **52,8 s (7,6× · `638k ev/s`)** |
| `q2_repo_actors_top50` (Hoàng Q02) | 323,3 s | **21,7 s (14,9×)** | **24,2 s (13,4×)** |
| `q3_push_concentration` (Hoàng Q04) | 232,4 s | **14,4 s (16,1×)** | **15,0 s (15,5×)** |
| `q4_single_day_watch` (1 ngày + Watch) | 172,5 s | **2,43 s (71,0×)** | **2,80 s (61,6×)** |

**Kết luận:** Dạng cột giúp giảm **15–16× dung lượng** và tăng tốc **7,6×–71×** nhờ loại bỏ chi phí giải nén gzip tuần tự + parse JSON, đồng thời áp dụng column/partition pruning. Overhead của Iceberg so với Parquet thuần chỉ **4%–19%** (`0,4–8 s`) — mức đánh đổi rất nhỏ để có ACID `MERGE`, snapshot time-travel và schema evolution.

---

## 8. Thí nghiệm Data-Scale (`10M → 50M → 100M → 147M` event)

Chi tiết: [`experiments/data-scale/README.md`](../../experiments/data-scale/README.md). Đo benchmark G7 trên 3 executor cố định (3 lượt độc lập/mốc, 100% khớp checksum):

![Biểu đồ Data-Scale](../img/data-scale.png)

| Mốc | Input rows | Ngày / File | Query s (median) | App s (median) | Throughput |
|---|---:|---:|---:|---:|---:|
| **10M** | 9.880.239 | 2 | **17,7 s** | 54 s | 557.640 ev/s |
| **50M+** | 55.130.449 | 11 | **33,8 s** | 69 s | 1.629.775 ev/s |
| **100M+** | 103.349.972 | 21 | **53,4 s** | 89 s | **1.935.603 ev/s** |
| **147M** | 147.033.443 | 30 | **78,2 s** | 117 s | **1.881.229 ev/s** |

Từ `10M → 50M`, throughput tăng gần 3× vì chi phí cố định của Spark được phân bổ đều và cả 3 executor nhận đủ file song song. Từ `50M → 100M → 147M`, hệ thống mở rộng **tuyến tính ổn định quanh mức ~1,88–1,94 triệu event/giây** mà không bị OOM.

---

## 9. Thí nghiệm Scale-out & Fault Tolerance

### 9.1 Scale-out (Chi tiết: [`experiments/scale-out/README.md`](../../experiments/scale-out/README.md))

![Biểu đồ Scale-out vật lý và phụ](../img/scale-out.png)

- **Scale-out vật lý chính thức (chạy ngược `3 → 2 → 1` node `compute`, `REPEATS=4`, thống nhất lấy trung vị cả 4 lượt khớp hoàn toàn với `summary.md`):**
  - *Lý do giữ cả 4 lượt:* do chạy ngược ngay sau Data-Scale nên page cache MinIO đã ấm sẵn từ đầu (không có cấu hình nào bị cold-cache ở lượt 1; thực tế lượt 1 lại là lượt nhanh nhất của cả 3 node `79,5 s` và 2 node `115,7 s`).
  - `1 node`: **203,5 s** (`1,00×`, 100%, biến thiên `9,5%`) → `2 nodes`: **128,7 s** (`1,58×`, **79%**, biến thiên **`19,2%` ⚠️ vượt ngưỡng 10%**) → `3 nodes`: **81,4 s** (**`2,50×`**, **83% efficiency**, biến thiên `9,4%`); cả 12/12 lượt khớp tuyệt đối checksum `9913694132953971`.
  - *Nguyên nhân không đạt lý tưởng `3,00×`:* (1) hai tầng shuffle mạng tổng cộng `860,6 MiB` cho `countDistinct(actor_id)` trên 19,83M nhóm; (2) đĩa MinIO đơn `250Gi pd-balanced` (~237 MB/s đọc `O_DIRECT`) chia sẻ cho cả 3 executor; (3) pha tuần tự trên Driver theo định luật Amdahl.
  - *Giải thích bất thường tại 2 node (dao động `19,2%` và hiệu suất `79%` < `83%` ở 3 node):* (a) Stage 0 có đúng **45 task** không chia hết cho 2 (`22 + 23` task, cộng độ lệch độ dài task `3,80×` giữa ngày bận/rảnh) tạo sóng lẻ ~15 s khiến một node ngồi chờ (ghi nhận trong `top-nodes.log`: `33%` vs `63%` CPU), trong khi 3 node chia tròn `45 ÷ 3 = 15 task/node`; (b) ở 2 node, hệ thống bắt đầu gánh shuffle mạng `860,6 MiB` với tổng bộ nhớ thực thi chỉ `~2,1 GiB` sát ngưỡng GC/spill đĩa (`137,4–137,9 s` ở lượt 2–3 vs `115,7–120,0 s` ở lượt 1 & 4), còn lên 3 node (`~3,15 GiB`) vừa hết sóng lẻ vừa giảm áp lực spill/GC nên hiệu suất tăng nhẹ từ `79%` lên `83%`.
- **Scale-out phụ trên 2 node (`1 → 2 → 4` executor, `EXEC_REQUEST_CORES=0.7`):** `219,3 s → 136,0 s (1,61×, 81%) → 132,9 s (1,65×, 41%)`. Khi vượt quá số vCPU vật lý của 2 node, hiệu năng đi ngang rõ rệt — chứng minh mở rộng theo **nút vật lý** (`3 node`: `81,4 s`) vượt trội so với tăng mật độ executor trên cùng máy (`4 exec`: `132,9 s`).
- **Tài nguyên đo bằng `kubectl top nodes`:** các node `compute` chạy ở mức `59%–63%` CPU và `50%–66%` RAM; node `storage` ở `7%–48%` CPU và `~58%` RAM.

### 9.2 Fault Tolerance (Chi tiết: [`experiments/fault-tolerance/README.md`](../../experiments/fault-tolerance/README.md))

![Biểu đồ Fault Tolerance và Timeline phục hồi VM](../img/fault-tolerance.png)

Thực hiện trên toàn bộ 30 ngày (`EXECUTORS=3, ITERATIONS=2, KILL_AFTER=30` giữa vòng lặp 2), **cả 4 lượt kiểm chứng đều hoàn tất với checksum `9913694132953971` giống hệt baseline**:
- **Kill Executor Pod × 2 (`KILL_MODE=pod`):** overhead toàn ứng dụng chỉ **+9,1% và +11,1%** (`254s → 277s` và `235s → 261s`). Spark phát hiện `Lost executor` / `FetchFailed`, tự động yêu cầu K8s tạo pod thay thế và tính lại các partition bị mất từ **RDD/Stage lineage**.
- **Xoá VM GCP thật × 2 (`KILL_MODE=node` + watcher PR #16 `node-timeline.csv`):**
  - **Lượt 1:** node `wtzd` chuyển `NotReady` sau **57 s**, bị xoá (`Absent`) ở `115 s`, và được GKE Managed Instance Group tự động tạo lại `Ready` sau **157 s**; app hoàn tất `381 s` vs baseline `201 s` (`+89,6%`).
  - **Lượt 2:** node chuyển `NotReady` sau **51 s**, trở lại `Ready` sau **150 s**; app hoàn tất `368 s` vs baseline `189 s` (`+94,7%`).
- **Vai trò của Driver (`--driver-node storage`):** tách Driver sang node `storage` đảm bảo sự cố mất VM `compute` chỉ làm giảm tạm thời số executor mà không bao giờ làm chết job.

---

## 10. Phân tích Execution Plan (Spark AQE & Trino `EXPLAIN ANALYZE`)

Chi tiết: [`experiments/execution-plan/README.md`](../../experiments/execution-plan/README.md).

![Execution Plan & Partition Pruning](../img/execution-plan.png)

- **Benchmark G7 (`147,03M` dòng, 30 ngày):**
  - **Stage 0 (67,0% tổng CPU — 169,9 s):** `BatchScan lake.curated.events` chỉ đọc `3/12` cột (`1.207,4 MiB` thay vì `4.103,9 MiB` — tiết kiệm `70,6%` I/O nhờ Parquet column pruning), ghi **594,4 MiB** shuffle đầu tiên. Task skew `3,80×` (median `4,02 s`, max `15,27 s`) do chênh lệch số dòng giữa các ngày mẫu (`3,6M` vs `6,3M`).
  - **Stage 2 (25,3% CPU — 64,2 s) & Stage 5 (7,6% CPU — 19,2 s):** Spark AQE gộp 200 partition mặc định xuống chỉ còn **10 task** và **5 task**, thực hiện tầng shuffle thứ hai **266,2 MiB** (tổng shuffle **860,6 MiB**) với độ cân bằng rất tốt (skew chỉ **`1,38×`** và **`1,22×`**).
- **Chứng minh Partition Pruning (`WHERE type = 'ReleaseEvent'`):** Spark cắt giảm I/O **179×** (`556,7 MiB → 3,1 MiB`, `45 → 8` task, nhanh hơn `6,36×`); Trino `EXPLAIN ANALYZE` cắt bỏ **93,3% splits** (`420/450` file), bỏ qua **99,46% số dòng** và giảm **31,2× CPU** (`11,85 s → 0,38 s`).

---

## 11. Giới hạn & Hướng phát triển

1. **Giới hạn hiện tại:**
   - **Tài nguyên GCP Free Trial (8 vCPU):** chỉ mở rộng tối đa 3 node `compute` và phải tắt Trino/Superset khi chạy benchmark Spark; một số truy vấn `COUNT(DISTINCT)` đa cột trên 147M dòng vượt giới hạn 1–2,5 GB/node của Trino 1–2 worker (cần Spark SQL spill đĩa hoặc tăng RAM worker Trino).
   - **Đĩa MinIO đơn (Single-node):** là điểm nghẽn chung khi tăng số node compute vượt quá 3–4 nút; đồng thời không có khả năng chịu lỗi nếu mất node `storage`.
   - **Phạm vi dữ liệu & Payload:** dữ liệu mẫu 30 ngày/2024 tránh được đợt cắt payload 10/2025 của GitHub, nhưng chưa phản ánh toàn bộ 365 ngày liên tục và không có khoá ngoại trực tiếp nối `issue_id ↔ pr_id`.
2. **Hướng phát triển:**
   - Chuyển lớp lưu trữ sang **Google Cloud Storage (GCS)** hoặc MinIO phân tán nhiều ổ (erasure coding) để loại bỏ nút cổ chai đĩa đơn.
   - Bổ sung định kỳ **Iceberg Compaction (`rewrite_data_files`)** và `expire_snapshots` để kiểm soát small files cho các bảng phân vùng sâu.
   - Tích hợp thu thập streaming (Kafka / Spark Structured Streaming) để cập nhật sự kiện GitHub theo thời gian gần thực.

---

## 12. Phân công công việc

Nhóm chia bài thành ba mảng, mỗi người phụ trách một mảng từ thiết kế, viết code đến viết phần báo cáo và trình bày phần đó trên slide. Ba mảng có khối lượng tương đương nhau; mỗi thành viên đóng góp khoảng **1/3** công việc. Các việc chung (họp chốt phạm vi dữ liệu, review chéo PR, đọc duyệt báo cáo) cả ba cùng làm.

| Thành viên | Mảng phụ trách | Công việc cụ thể | Mục báo cáo / Slide | Bằng chứng | Đóng góp |
|---|---|---|---|---|---:|
| **Nguyễn Quang Huy** (20230040) | Hạ tầng & khả năng mở rộng | Thiết kế kiến trúc Lakehouse; dựng cụm K8s (G1–G2: MinIO, Postgres, Spark Operator, Iceberg) và serving (G4: Trino, Superset); kế hoạch chuyển sang GKE và bộ script `infra/gcp/`; thiết kế thí nghiệm Scale-out và Fault Tolerance (thay số node, kill pod, xoá VM, đo thời gian phục hồi); review PR và điều phối tiến độ | Mục 2, 9 · Slide 2–7 | `infra/`, `docs/infra/`, `experiments/scale-out/`, `experiments/fault-tolerance/`; PR #9–#13, #16 | 33% |
| **Đỗ Trần Trung Hiếu** (20235076) | Dữ liệu & lưu trữ | Ingestion idempotent và báo cáo Data Quality; thiết kế Hybrid Event Schema (11 bảng curated); thí nghiệm Storage Format và Partitioning; phân tích Execution Plan; vận hành cụm GKE (tài khoản GCP của nhóm) và chạy các job, thí nghiệm trên cụm; xuất báo cáo PDF và slides | Mục 3, 4, 5, 7, 10 · Slide 8–13 | `ingestion/`, `spark-jobs/curate/`, `docs/schema/`, `docs/data-quality.md`, `experiments/{storage-format,partitioning,execution-plan}/`; PR #14, #15, #17 | 33% |
| **Nguyễn Việt Hoàng** (20230031) | Phân tích & trình bày kết quả | Đặc tả các câu hỏi phân tích A1–A9 và viết truy vấn mẫu; benchmark G7 và đối soát kết quả độc lập trên dữ liệu một ngày; thí nghiệm Data-Scale (10M → 147M event); nội dung dashboard Superset; kịch bản demo trực tiếp | Mục 6, 8 · Slide 14–18 | `docs/analytics-plan.md`, `sql/`, `experiments/hoang-one-day/`, `experiments/data-scale/`, `dashboards/`, `docs/report/demo.md`; PR #3 | 33% |

Ghi chú: do tài khoản GCP Free Trial chỉ có một chủ sở hữu, mọi thao tác bật/tắt cụm và submit job trên GKE đều thực hiện qua tài khoản của Hiếu; code và cấu hình thí nghiệm của từng mảng do người phụ trách mảng đó viết và review.

---

## 13. Sử dụng công cụ AI

**Công cụ:** nhóm dùng **Claude Code** (Anthropic), với các mô hình Claude Opus 5.5 và Claude Sonnet 5.5, chạy trong VS Code. Các commit có AI hỗ trợ đều ghi dòng `Co-Authored-By: Claude ...` trong lịch sử Git, nên có thể kiểm tra lại từng thay đổi.

| # | Vị trí sử dụng | Mục đích | Bằng chứng trong repo |
|---|---|---|---|
| 1 | Hạ tầng G1–G2 | Viết bản nháp đầu tiên của manifest K8s (cụm 4 node, MinIO, Postgres, Spark Operator), Dockerfile Spark + Iceberg, `deploy.sh`, `submit-job.sh` | `infra/k8s/`, `infra/spark/`, `infra/scripts/` |
| 2 | Serving G4–G5 | Viết manifest Trino, Superset, Prometheus/Grafana | `infra/k8s/`, `infra/scripts/deploy-serving.sh` |
| 3 | Chuyển sang GKE | Lập kế hoạch dùng GCP trial (giới hạn 8 vCPU, image amd64, chi phí); viết `infra/gcp/*.sh`, build image bằng Cloud Build; sửa lỗi `create-cluster.sh` và thứ tự bật node pool trong `start.sh` sau khi chạy thử trên cụm thật | `docs/infra/gcp-plan.md`, `infra/gcp/` |
| 4 | Script thí nghiệm | Viết script Scale-out (thay đổi số node) và Fault Tolerance (kill pod, xoá VM, đo thời gian node phục hồi) | `experiments/scale-out/`, `experiments/fault-tolerance/`, `experiments/common/lib.sh` |
| 5 | Xử lý dữ liệu | Tìm và sửa lỗi `F.size(NULL) = -1` làm `commit_count`/`asset_count` âm | `spark-jobs/curate/` |
| 6 | Review & quản lý công việc | Review PR, soạn danh sách việc và tiêu chí nghiệm thu, rà soát tính nhất quán của số liệu trong báo cáo (ví dụ phát hiện hai bộ số Scale-out khác nhau) | PR #3, #8, #15–#17, issue #6 |
| 7 | Tài liệu | README, `WORKFLOW.md`, hướng dẫn bàn giao, kịch bản quay video demo, định dạng trang bìa | `docs/`, `docs/report/video-script.md` |

**Những việc không giao cho AI:**
- Mọi số liệu trong báo cáo đều do nhóm đo trên cụm GKE thật; AI không tạo ra hay chỉnh sửa số đo.
- Vận hành cụm, chạy thí nghiệm, chụp dashboard và lựa chọn câu hỏi phân tích do nhóm tự làm.
- Code do AI viết đều được nhóm chạy thử trên cụm, đối chiếu checksum (`9913694132953971`) và review qua Pull Request trước khi merge; khi AI viết sai (ví dụ lệnh tạo node pool không hợp lệ, thứ tự bật node pool làm driver bị Pending), nhóm phát hiện khi chạy thật và sửa lại.

---

## Phụ lục: Đối chiếu Tiêu chí Chấm điểm Topic 3

| Tiêu chí chấm | Trọng số | Mục báo cáo | Bằng chứng trong Repository |
|---|---:|---|---|
| Data-engineering architecture | 15% | Mục 2 | `infra/`, `docs/architecture.png`, `docs/SETUP.md`, `experiments/gke-pilot/` |
| Semi-structured data handling | 15% | Mục 3, 4 | `ingestion/`, `spark-jobs/curate/`, `docs/schema/*.md`, `docs/data-quality.md` |
| Storage and schema design | 15% | Mục 4, 5, 10 | `experiments/partitioning/`, `docs/schema/event-schema.md`, `experiments/execution-plan/` |
| Distributed analytics | 15% | Mục 6, 10 | `sql/analytics/`, `experiments/analytics/results/`, `docs/analytics-results.md` |
| Storage-format experiments | 15% | Mục 7 | `experiments/storage-format/`, `docs/img/storage-format.png` |
| Scalability and fault tolerance | 15% | Mục 8, 9 | `experiments/data-scale/`, `experiments/scale-out/`, `experiments/fault-tolerance/` |
| Dashboard | 5% | Mục 6.2 | `dashboards/github-ecosystem-30days-dashboard.zip`, `docs/img/superset-dashboard-30days.png` |
| Report, reproducibility, presentation | 5% | Mục 1–13 | `docs/report/report.pdf`, `docs/report/slides.pdf`, `docs/report/demo.md`, `docs/SETUP.md` |
