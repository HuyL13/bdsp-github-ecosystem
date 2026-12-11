# Phân tích Execution Plan (Spark 3.5.7 AQE & Trino 1.45.0)

Báo cáo phân tích kế hoạch thực thi vật lý (Physical Execution Plan), chi phí shuffle, mức độ lệch tải (task skew) và hiệu quả partition pruning trên dữ liệu **G6 30 ngày (147.033.443 event)**.

![Sơ đồ Execution Plan & phân bổ chi phí Stage/Shuffle của G7](../../docs/img/execution-plan.png)

## 1. Physical Plan & Phân tích Stage của Benchmark G7 (`repo_monthly_benchmark.py`)

Truy vấn G7 tính `count(*)` và `count(DISTINCT actor_id)` theo `(repo_id, date_trunc('month', created_at))` trên toàn bộ 30 ngày (`147.033.443` dòng → `19.829.038` nhóm), rồi tính tổng checksum.

### Cấu trúc Physical Plan (Spark AQE — trích từ [`results/spark-plan.driver.log`](results/spark-plan.driver.log))

```text
AdaptiveSparkPlan
+- HashAggregate (final count + xxhash64 checksum)         [Stage 9: 1 task]
   +- Exchange (SinglePartition)
      +- HashAggregate (partial count + checksum)          [Stage 5: 5 tasks, AQE coalesced]
         +- HashAggregate (final count + countDistinct)
            +- Exchange (hashpartitioning: repo_id, month) [Shuffle 2: 266,2 MiB]
               +- HashAggregate (partial countDistinct)    [Stage 2: 10 tasks, AQE coalesced]
                  +- HashAggregate (merge count per actor)
                     +- Exchange (hashpartitioning: repo_id, month, actor_id) [Shuffle 1: 594,4 MiB]
                        +- HashAggregate (partial count)   [Stage 0: 45 tasks]
                           +- Project (date_trunc)
                              +- BatchScan lake.curated.events [Output: created_at, actor_id, repo_id]
```

### Bảng số liệu chi tiết từng Stage (từ Spark UI REST API `/api/v1/applications/.../stages`)

| Stage | Vai trò chính | Số Task (AQE) | Input (MiB / dòng) | Shuffle Read | Shuffle Write | Tổng CPU Executor | Task median / max | Skew (max/med) | Tỉ trọng CPU |
|---|---|---:|---|---:|---:|---:|---:|---:|---:|
| **Stage 0** | `BatchScan` Iceberg (3/12 cột) + Partial `HashAggregate(repo, month, actor)` | 45 | **1.207,4 MiB** (147,03M dòng) | 0 MiB | **594,4 MiB** | **169,9 s** | 4,02 s / 15,27 s | **3,80×** | **67,0%** |
| **Stage 2** | Shuffle 1 → Merge `(repo, month, actor)` + Partial `COUNT(DISTINCT)` | 10 | 0 | **594,4 MiB** | **266,2 MiB** | **64,2 s** | 6,11 s / 8,42 s | **1,38×** | **25,3%** |
| **Stage 5** | Shuffle 2 → Final `GROUP BY (repo, month)` + Partial checksum | 5 | 0 | **266,2 MiB** | 325 B | **19,2 s** | 4,14 s / 5,05 s | **1,22×** | **7,6%** |
| **Stage 9** | Final `SinglePartition` checksum | 1 | 0 | 325 B | 0 | 0,1 s | 0,25 s / 0,25 s | 1,00× | 0,1% |

### 4 nhận định kỹ thuật cốt lõi
1. **Chi phí lớn nhất nằm ở Stage 0 (67,0% tổng CPU):** giải nén Parquet `zstd`, quét 147 triệu dòng và xây bảng băm cục bộ 3 khoá `(repo_id, month, actor_id)` để khử trùng trước khi đẩy qua mạng. Nhờ **column pruning**, `BatchScan` chỉ đọc **1.207,4 MiB** (3 cột `created_at`, `actor_id`, `repo_id`) thay vì toàn bộ `4.103,9 MiB` (**tiết kiệm 70,6% I/O**).
2. **Hai tầng Shuffle lớn (tổng 860,6 MiB):** `COUNT(DISTINCT actor_id)` buộc Spark thực hiện **2 Exchange liên tiếp** (`594,4 MiB` ở tầng `(repo, month, actor)` và `266,2 MiB` ở tầng `(repo, month)`), chiếm **32,9% tổng CPU** và giải thích trực tiếp lý do scale-out 3 node đạt `2,41×` (80% efficiency) thay vì `3,00×`.
3. **Adaptive Query Execution (AQE) hoạt động rất hiệu quả:** từ `200` shuffle partition mặc định, AQE tự động gộp (coalesce) xuống **10 task** ở Stage 2 và **5 task** ở Stage 5, loại bỏ hoàn toàn hàng trăm task nhỏ rỗng.
4. **Phân tích Skew:**
   - **Stage 0 có skew vừa phải (`3,80×`: median `4,02 s`, max `15,27 s`):** do sự chênh lệch kích thước giữa các ngày mẫu (`3,61M` ngày T7 vs `6,29M` ngày đột biến `2024-02-24`) và cách chia split 128 MiB của file Parquet.
   - **Stage 2 & Stage 5 rất cân bằng (`1,38×` và `1,22×`):** hash-partition theo `(repo_id, month, actor_id)` ở tầng 1 đã tách các "siêu repo" nhiều contributor ra thành nhiều khoá riêng trước khi gom về `(repo_id, month)` ở tầng 2, tránh được straggler nghiêm trọng.

---

## 2. Chứng minh Partition Pruning: Layout A vs Layout B (Spark & Trino `EXPLAIN ANALYZE`)

Truy vấn kiểm chứng: `SELECT event_date, repo_id, count(*) FROM <table> WHERE type = 'ReleaseEvent' GROUP BY event_date, repo_id` (lọc `ReleaseEvent` = `0,54%` dữ liệu, trả về `435.858` dòng).

| Engine & Chỉ số | Layout A (`days(created_at)`) | Layout B (`days(created_at), type`) | Mức giảm / Tăng tốc |
|---|---:|---:|---|
| **Spark:** Số task scan (Stage 10 vs 16) | 45 tasks | **8 tasks** | **5,6× ít task hơn** |
| **Spark:** Dòng quét (`inputRecords`) | 147.033.443 | **797.458** | **Bỏ qua 99,46% số dòng** |
| **Spark:** Dữ liệu đọc (`inputBytes`) | **556,7 MiB** | **3,1 MiB** | **Đọc ít hơn 179×** |
| **Spark:** Thời gian chạy | 13,28 s | **2,09 s** | **Nhanh hơn 6,36×** |
| **Trino (`EXPLAIN ANALYZE`):** Splits đọc | 30/30 file (4,67 GB logical) | **30/450 file** (`20,57 MB` physical / `10,65 MB` logical) | **Cắt bỏ 93,3% file (420/450)** |
| **Trino (`EXPLAIN ANALYZE`):** Fragment CPU | 11,85 s | **0,38 s** | **Ít CPU hơn 31,2×** |
| **Trino (`EXPLAIN ANALYZE`):** Peak Memory | 55,59 MB | **6,87 MB** | **Ít RAM hơn 8,1×** |

## Tệp bằng chứng
- Script Spark: [`capture_spark_plan.py`](capture_spark_plan.py)
- Spark formatted plan & UI stage JSON: [`results/spark-plan.driver.log`](results/spark-plan.driver.log)
- Trino `EXPLAIN ANALYZE`: [`results/trino-explain-layout-a-release.txt`](results/trino-explain-layout-a-release.txt), [`results/trino-explain-layout-b-release.txt`](results/trino-explain-layout-b-release.txt)
