# Thí nghiệm Scale-out trên GKE (30 ngày G6 — 147,03M event)

Đánh giá khả năng mở rộng ngang của Apache Spark trên GKE (`e2-standard-2`, `1930m` CPU / `~5,88 GiB` RAM allocatable mỗi node) bằng benchmark G7 [`spark-jobs/analytics/repo_monthly_benchmark.py`](../../spark-jobs/analytics/repo_monthly_benchmark.py) trên toàn bộ 30 ngày (`147.033.443` dòng đầu vào → `19.829.038` nhóm `repo × month`, checksum `9913694132953971`), tắt Trino/Superset (`serving.sh stop`), ghim driver lên node `storage` (`DRIVER_NODE=storage`).

![Biểu đồ Scale-out vật lý và phụ](../../docs/img/scale-out.png)

## 1. Scale-out vật lý chính thức (`3 → 2 → 1` node `compute`, `REPEATS=4`)

Thư mục kết quả chính thức: [`results/20261211-084544/`](results/20261211-084544/) (khớp 100% với [`summary.md`](results/20261211-084544/summary.md) do `summarize.py` sinh tự động).

### Lý do chọn thống nhất trung vị cả 4 lượt (không loại bỏ lượt 1)
- Đợt đo này chạy theo **thứ tự ngược (`3 → 2 → 1`)** ngay sau thí nghiệm Data-Scale trên cùng snapshot, nên page cache trên MinIO đã ấm sẵn từ trước: **không cấu hình nào bị hiện tượng cold-cache ở lượt 1** (khác hẳn lần đo sơ bộ `20261210-235817` chạy xuôi `1 → 2 → 3` khi cụm vừa bật lạnh khiến lượt 1 của 1 node bị phồng lên `292,7 s` / median `273,8 s`).
- Trên thực tế, ở đợt `20261211-084544`, lượt 1 lại là **lượt nhanh nhất** của cả 3 node (`79,5 s`) lẫn 2 node (`115,7 s`). Nếu loại bỏ máy móc lượt 1 cho mọi cấu hình thì vô tình bỏ mất lượt nhanh nhất của 2 node, kéo speedup 2 node tụt bất hợp lý từ `1,58×` xuống `1,44×` (`72%`). Do đó toàn bộ bảng biểu, biểu đồ và báo cáo thống nhất lấy **trung vị cả 4 lượt** trùng khớp hoàn toàn với `summary.md`.

### Bảng kết quả chính thức (trung vị 4 lượt độc lập — khớp `summary.md`)

| Nodes / Executors | 4 lượt đo `run 1..4` (s) | Query s (median) | Biến thiên `(max−min)/min` | App s (median) | Speedup | Efficiency | Checksum `9913694132953971` |
|---:|---|---:|---:|---:|---:|---:|---|
| **1 node (1 exec)** | 214,8 · 198,0 · 196,2 · 208,9 | **203,5 s** | 9,5% (đạt `< 10%`) | 240 s | **1,00×** | **100%** | ✅ 4/4 khớp |
| **2 nodes (2 exec)** | 115,7 · 137,9 · 137,4 · 120,0 | **128,7 s** | **19,2% (⚠️ vượt 10%)** | 170 s | **1,58×** | **79%** | ✅ 4/4 khớp |
| **3 nodes (3 exec)** | 79,5 · 82,1 · 87,0 · 80,7 | **81,4 s** | 9,4% (đạt `< 10%`) | 120 s | **2,50×** | **83%** | ✅ 4/4 khớp |

*(Ghi chú lưu trữ: thư mục sơ bộ [`results/20261210-235817/`](results/20261210-235817/) bị ảnh hưởng cold-cache ở 1 node `273,8 s` chỉ giữ lại làm lịch sử đo đạc, **không dùng** làm số liệu báo cáo.)*

## 2. Scale-out phụ (`1 → 2 → 4` executor trên 2 node `compute`)

Thư mục kết quả: [`results/20261211-004222/`](results/20261211-004222/) (`EXEC_REQUEST_CORES=0.7` để xếp vừa 2 executor/node trên 2 node `e2-standard-2`).

| Executors (trên 2 node) | Runs | Query s (median) | Min – Max | App s (median) | Speedup | Efficiency |
|---:|---:|---:|---:|---:|---:|---:|
| **1** | 3 | **219,3 s** | 218,5 – 220,6 | 265 s | **1,00×** | **100%** |
| **2** (1 exec/node) | 3 | **136,0 s** | 133,2 – 145,0 | 186 s | **1,61×** | **81%** |
| **4** (2 exec/node) | 3 | **132,9 s** | 130,9 – 134,7 | 202 s | **1,65×** | **41%** |

## 3. Tài nguyên thực tế (`kubectl top nodes`) & Phân bố pod khi còn 1 node

Thu thập định kỳ 30 s trong [`results/20261211-084544/top-nodes.log`](results/20261211-084544/top-nodes.log) và [`pods-n1.txt`](results/20261211-084544/pods-n1.txt):
- **3 node `compute` đang chạy benchmark:** CPU `1156m–1221m` (`59%–63%`), RAM `3,07–4,01 GiB` (`50%–66%`) — mỗi executor bão hoà trọn 1 vCPU cấp cho JVM.
- **Node `storage` (MinIO + Postgres + Spark Driver):** CPU `18%–48%` lúc đọc Parquet, giảm còn `7%–18%` ở pha shuffle; RAM `~3,5 GiB` (`58%`) — khẳng định driver không gây nghẽn chéo với MinIO.
- **Khi thu gọn về 1 node `compute` (`pods-n1.txt`):** các pod hệ thống (`kube-dns`, `metrics-server`, `l7-default-backend`, `gmp-operator`, `event-exporter-gke`, `konnectivity-agent`) dồn lên node `compute` duy nhất (`613m` CPU request / `31%`), trong lúc chạy benchmark node đạt `1128m–1183m` CPU (`58%–61%`) và `4,11–4,17 GiB` RAM (`68%–69%`).

## 4. Phân tích chuyên sâu: Vì sao không tuyến tính (`2,50×`) và vì sao 2 node dao động `19,2%` với hiệu suất (`79%`) thấp hơn 3 node (`83%`)?

1. **Pha shuffle mạng 2 tầng (`860,6 MiB` cho `countDistinct(actor_id)` trên 19,83M nhóm):** với 1 node mọi shuffle nằm cục bộ trên 1 VM; tăng lên 2–3 node phát sinh truyền shuffle qua mạng VPC giữa các VM và chi phí tuần tự hoá/giải tuần tự hoá.
2. **Nút cổ chai I/O đĩa MinIO đơn (`250Gi` `pd-balanced`, đọc `O_DIRECT` ~237 MB/s):** 3 executor đọc đồng thời 30 file Parquet (`4,10 GiB`) từ cùng 1 pod `minio-0` làm băng thông đĩa chia sẻ trở thành giới hạn trên.
3. **Chi phí tuần tự cố định trên Driver (Amdahl's Law):** lập kế hoạch Iceberg JDBC, tổng hợp cuối và cấp phát task không giảm khi thêm executor.
4. **Giải thích bất thường tại cấu hình 2 node (dao động `19,2%` vượt ngưỡng `10%` và hiệu suất `79%` < `83%` của 3 node):**
   - **Lệch sóng task ở Stage 0 (`45` task không chia hết cho `2`):** benchmark quét 30 ngày tạo ra đúng **45 task** ở Stage 0 (tỉ lệ lệch độ dài task `3,80×`, task dài nhất `15,3 s` do ngày bận `6,3M` vs ngày thưa `3,6M` dòng). Với **3 node**, `45 ÷ 3 = 15 task/executor` chia tròn không dư sóng cuối; với **2 node**, `45 ÷ 2 = 22 + 23 task` để lại sóng lẻ ở cuối Stage 0 khiến 1 executor ngồi chờ task straggler ~15 s (ghi nhận thực tế trong `top-nodes.log` lúc `02:05:46Z`: node `4j9g` tụt còn `33%` CPU trong khi `cdjw` vẫn `63%` CPU).
   - **Ngưỡng RAM tổng & GC/spill ở `2 × 2 GiB` heap:** khi chuyển từ 1 → 2 node, hệ thống bắt đầu chịu chi phí shuffle mạng `860,6 MiB` trong khi tổng bộ nhớ thực thi Spark chỉ mới là `2 × 1.048,8 MiB ≈ 2,1 GiB`, sát ngưỡng phải spill đĩa/GC khi gom `19,83M` nhóm hash (khiến lượt 2 & 3 bị chậm thêm ~17–22 s so với lượt 1 & 4: `137,4–137,9 s` vs `115,7–120,0 s`). Lên **3 node** (`~3,15 GiB` unified memory) vừa xóa sóng lẻ `45 ÷ 3`, vừa giảm áp lực GC/spill mỗi executor nên hiệu suất nhích từ `79%` lên `83%`.
5. **Giới hạn vCPU vật lý ở thí nghiệm phụ (`2 → 4` executor trên 2 node):** tăng từ 2 lên 4 executor trên cùng 2 VM `e2-standard-2` khiến thời gian đi ngang (`136,0 s → 132,9 s`, efficiency rớt còn `41%`), chứng minh nút nghẽn thật nằm ở **CPU vật lý + shuffle** và mở rộng theo **nút vật lý** (`3 node`: `81,4 s`) vượt trội hoàn toàn so với nhồi thêm executor trên 2 node (`4 exec`: `132,9 s`).
