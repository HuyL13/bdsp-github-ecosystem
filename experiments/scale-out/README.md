# Thí nghiệm Scale-out trên GKE (30 ngày G6 — 147,03M event)

Đánh giá khả năng mở rộng ngang của Apache Spark trên GKE (`e2-standard-2`, `1930m` CPU / `~5,88 GiB` RAM allocatable mỗi node) bằng benchmark G7 [`spark-jobs/analytics/repo_monthly_benchmark.py`](../../spark-jobs/analytics/repo_monthly_benchmark.py) trên toàn bộ 30 ngày (`147.033.443` dòng đầu vào → `19.829.038` nhóm `repo × month`, checksum `9913694132953971`), tắt Trino/Superset (`serving.sh stop`), ghim driver lên node `storage` (`DRIVER_NODE=storage`).

![Biểu đồ Scale-out vật lý và phụ](../../docs/img/scale-out.png)

## 1. Scale-out vật lý chính thức (`3 → 2 → 1` node `compute`, `REPEATS=4`)

Thư mục kết quả: [`results/20261211-084544/`](results/20261211-084544/).
Chạy theo **thứ tự ngược (`3 → 2 → 1`)** với **4 lượt độc lập** mỗi cấu hình và **bỏ lượt 1 (khởi động/warm-up)** để loại trừ hiệu ứng cold-cache từng làm phồng thời gian 1 node ở lần đo sơ bộ `20261210-235817` (`273,8 s` lạnh vs `198,0 s` ấm).

### Kết quả chính thức (bỏ lượt 1 khởi động — 3 lượt ổn định `run 2..4`)

| Nodes / Executors | 3 lượt đo ổn định (s) | Query s (median) | Biến thiên (max/min) | App s (median) | Speedup | Efficiency | Checksum khớp |
|---:|---|---:|---:|---:|---:|---:|---|
| **1 node (1 exec)** | 198,0 · 196,2 · 208,9 | **198,0 s** | 6,5% (< 10%) | 236 s | **1,00×** | **100%** | ✅ |
| **2 nodes (2 exec)** | 137,9 · 137,4 · 120,0 | **137,4 s** | 14,9% | 180 s | **1,44×** | **72%** | ✅ |
| **3 nodes (3 exec)** | 82,1 · 87,0 · 80,7 | **82,1 s** | 7,8% (< 10%) | 121 s | **2,41×** | **80%** | ✅ |

*(Nếu tính trung vị cả 4 lượt `summary.md`: `1 node` = `203,5 s`, `2 nodes` = `128,7 s` [1,58×, 79%], `3 nodes` = `81,4 s` [2,50×, 83%]. Mọi 12/12 lượt đều ra đúng `result_rows = 19.829.038` và `checksum = 9913694132953971`.)*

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

## 4. Vì sao tăng tốc không tuyến tính 100% (`2,41×` thay vì `3,00×`)?

1. **Pha shuffle mạng giữa nhiều nút (`countDistinct(actor_id)` trên 19,83M nhóm):** với 1 executor mọi shuffle diễn ra cục bộ trên đĩa của 1 VM; tăng lên 2–3 node phát sinh truyền shuffle qua mạng VPC giữa các VM và chi phí tuần tự hoá/giải tuần tự hoá qua nhiều partition.
2. **Nút cổ chai I/O đĩa MinIO đơn (`250Gi` `pd-balanced`, đọc `O_DIRECT` ~237 MB/s):** khi 3 executor đọc đồng thời 30 file Parquet (`4,10 GiB`) từ cùng 1 pod `minio-0`, băng thông đĩa + CPU phục vụ S3 chia sẻ chung làm giai đoạn quét không giảm đúng 3×.
3. **Chi phí tuần tự cố định trên Driver (Amdahl's Law):** lập kế hoạch truy vấn Iceberg JDBC, tổng hợp cuối cùng (`agg(count, sum(xxhash64))`), cấp phát task/heartbeat không tăng tốc khi thêm executor.
4. **Giới hạn vCPU vật lý ở thí nghiệm phụ (`2 → 4` executor trên 2 node):** tăng từ 2 lên 4 executor trên cùng 2 VM `e2-standard-2` (4 vCPU tổng, trừ hệ thống còn ~3,2 vCPU khả dụng) khiến thời gian gần như đi ngang (`136,0 s → 132,9 s`, efficiency rớt còn `41%`), chứng minh nút nghẽn thật nằm ở **CPU vật lý + shuffle**, nên mở rộng theo **nút vật lý** (`3 node`: `82,1 s`) vượt trội hoàn toàn so với nhồi thêm executor trên 2 node (`4 exec`: `132,9 s`).
