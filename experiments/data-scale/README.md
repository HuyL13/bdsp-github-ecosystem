# Thí nghiệm Data-Scale (10M → 50M → 100M → 147M event)

Đo khả năng mở rộng theo **quy mô dữ liệu** trên cùng cấu hình cụm cố định (**3 executor × 1 core / 2 GiB** trên 3 node `compute`, driver ghim trên `storage`, `serving.sh stop`), sử dụng benchmark chính thức G7 [`spark-jobs/analytics/repo_monthly_benchmark.py`](../../spark-jobs/analytics/repo_monthly_benchmark.py) (tính `count(*)` + `countDistinct(actor_id)` theo `(repo_id, month)` và checksum) chạy trên snapshot chốt **`5251356623844230468`** của `lake.curated.events`.

Các mốc được cắt theo khoảng thời gian UTC liên tiếp `[start, end)` trực tiếp trên bảng Iceberg (không nhân bản dữ liệu). Mỗi mốc chạy **3 lượt submit SparkApplication độc lập**.

![Biểu đồ Data-Scale: thời gian và throughput theo số event](../../docs/img/data-scale.png)

## 1. Bảng chốt các mốc & Kết quả đo (3 lượt độc lập / mốc)

| Mốc | Khoảng UTC `[start, end)` | Ngày / File | Dung lượng (MiB) | Input rows | Result rows (`repo × month`) | Query s (median, min–max) | App s (median) | Throughput (event/s) | Hệ số thời gian (vs 10M) | Checksum khớp |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **10M** | `2024-01-10` → `< 2024-01-12` | 2 | 292,6 | **9.880.239** | 1.443.927 | **17,7 s** (16,2–18,2) | 54 s | **557.640** | 1,00× | ✅ yes |
| **50M+** | `2024-01-10` → `< 2024-03-11` | 11 | 1.411,6 | **55.130.449** (5,58×) | 5.669.163 | **33,8 s** (31,8–34,2) | 69 s | **1.629.775** | 1,91× | ✅ yes |
| **100M+** | `2024-01-10` → `< 2024-08-11` | 21 | 2.822,0 | **103.349.972** (10,46×) | 13.094.043 | **53,4 s** (53,3–54,9) | 89 s | **1.935.603** | 3,02× | ✅ yes |
| **147M** | `2024-01-10` → `< 2024-12-25` | 30 | 4.103,9 | **147.033.443** (14,88×) | 19.829.038 | **78,2 s** (75,7–81,8) | 117 s | **1.881.229** | 4,42× | ✅ yes |

*(Ghi chú: mọi lượt trong cùng một mốc cho cùng `result_rows` và `checksum` tuyệt đối; mốc 147M khớp đúng checksum `9913694132953971` của thí nghiệm Scale-out và Fault Tolerance.)*

## 2. Phân tích xu hướng tuyến tính

1. **Vùng dữ liệu nhỏ (`10M` → `50M`): tăng trưởng dưới tuyến tính (sub-linear)**
   - Dữ liệu tăng **5,58×** (`9,88M → 55,13M`), nhưng thời gian truy vấn chỉ tăng **1,91×** (`17,7 s → 33,8 s`), đẩy throughput từ **558k → 1,63M event/s** (**2,92×**).
   - *Nguyên nhân:* ở mốc 10M chỉ có **2 file Parquet** cho 3 executor (thiếu độ song song ban đầu, 1 executor rỗi ở stage đọc) và chi phí cố định của Spark (lập kế hoạch Iceberg, JIT warmup, tạo 200 partition shuffle rỗng/nhỏ) chiếm tỉ trọng lớn (~10–12 s).
2. **Vùng bão hoà (`50M` → `100M` → `147M`): mở rộng gần tuyến tính rất tốt**
   - Từ `50M → 100M` (dữ liệu **1,87×**): thời gian tăng **1,58×** (`33,8 s → 53,4 s`), throughput đạt đỉnh **1,94M event/s** khi cả 3 executor đều được cấp đủ task đọc song song (21 file).
   - Từ `100M → 147M` (dữ liệu **1,42×**, số nhóm `repo × month` tăng **1,51×** lên 19,83 triệu nhóm): thời gian tăng **1,46×** (`53,4 s → 78,2 s`), throughput giữ ổn định ở **1,88M event/s** (giảm nhẹ 2,8% do tăng kích thước hash table `COUNT(DISTINCT actor_id)` và shuffle spill nhỏ ở 19,83M nhóm).
3. **Kết luận:** với 3 node `e2-standard-2` (tổng 6 GiB heap executor), hệ thống xử lý tuyến tính ổn định ở mức **~1,88–1,94 triệu event/giây** qua mốc 100M–147M dòng mà không bị suy giảm mạnh hay OOM.

## 3. Tệp bằng chứng & lệnh tái lập

- Script xác minh mốc: [`verify_cohorts.py`](verify_cohorts.py) → [`results/cohorts.log`](results/cohorts.log)
- Số liệu đo 12 lượt: [`results/results.csv`](results/results.csv), [`results/summary.md`](results/summary.md), driver logs `results/ds-*-r{1..3}.driver.log`
- Lệnh chạy 1 mốc:
  ```bash
  bash infra/scripts/serving.sh stop
  bash infra/scripts/submit-job.sh spark-jobs/analytics/repo_monthly_benchmark.py \
    --driver-node storage --executors 3 -- --start 2024-01-10 --end 2024-08-11
  ```
