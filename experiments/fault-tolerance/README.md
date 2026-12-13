# Thí nghiệm Fault Tolerance trên GKE (Kill Executor Pod & Xoá VM thật)

Đánh giá khả năng tự phục hồi (lineage recomputation, task retry, shuffle fetch recovery, tự tái tạo VM bởi GKE Managed Instance Group) trên toàn bộ 30 ngày (`147.033.443` event, benchmark G7 `repo_monthly_benchmark.py`, `EXECUTORS=3`, `ITERATIONS=2`, `KILL_AFTER=30` giây sau vòng lặp 1, driver ghim trên `storage` bằng `DRIVER_NODE=storage`).

![Biểu đồ Fault Tolerance: độ trễ phục hồi và timeline tái tạo VM](../../docs/img/fault-tolerance.png)

## 1. Tổng hợp kết quả (6 lượt kiểm chứng — 100% khớp checksum `9913694132953971`)

| Kịch bản | Thư mục kết quả | Baseline (app s / vòng 1–2) | Kill (app s / vòng 1–2) | Overhead | Node NotReady → Ready (từ lúc kill) | Checksum khớp |
|---|---|---:|---:|---:|---|---|
| **Kill Executor Pod #1** | [`20261211-012012`](results/20261211-012012/) | 254 s (`103,5 / 79,6`) | 277 s (`95,9 / 128,1`) | **+9,1%** (+48,5 s vòng 2) | Pod thay thế ngay trên cùng node | ✅ yes |
| **Kill Executor Pod #2** | [`20261211-012941`](results/20261211-012941/) | 235 s (`100,5 / 78,3`) | 261 s (`96,7 / 116,7`) | **+11,1%** (+38,4 s vòng 2) | Pod thay thế ngay trên cùng node | ✅ yes |
| **Xoá VM GCP #1** *(PR #16 watcher)* | [`20261211-093656`](results/20261211-093656/) | 201 s (`89,2 / 72,1`) | 381 s (`89,8 / 251,5`) | **+89,6%** (+179,4 s vòng 2) | **NotReady sau 57 s → Ready lại sau 157 s** (`node-timeline.csv`) | ✅ yes |
| **Xoá VM GCP #2** *(PR #16 watcher)* | [`20261211-094709`](results/20261211-094709/) | 189 s (`81,3 / 66,3`) | 368 s (`80,5 / 249,3`) | **+94,7%** (+183,0 s vòng 2) | **NotReady sau 51 s → Ready lại sau 150 s** (`node-timeline.csv`) | ✅ yes |

*(Ngoài ra còn 2 lượt xoá VM đợt trước `20261211-013836` và `20261211-014931` cũng đạt `Results identical to baseline: yes` với overhead `+63% / +76%`.)*

## 2. Cơ chế phục hồi quan sát được trong log (`recovery-events.log`, `node-timeline.csv`)

1. **Khi xoá nóng Executor Pod (`KILL_MODE=pod`):**
   - `kubectl delete pod ... --force` cắt ngay kết nối giữa executor và driver; Spark ghi nhận `Lost executor` và `ExecutorPodsAllocator` lập tức yêu cầu Kubernetes tạo pod thay thế (`exec-4`) trên chính node `compute` đang rảnh.
   - Các task đang chạy dở và dữ liệu shuffle nằm trên đĩa cục bộ của executor chết gây lỗi `FetchFailed`; Spark dựa trên **RDD/Stage lineage** tự động resubmit stage cha bị mất shuffle, tính lại các partition bị ảnh hưởng và hoàn tất vòng 2 chỉ chậm hơn **+38–49 s (~10% tổng app)**.
2. **Khi xoá hẳn máy ảo VM (`KILL_MODE=node`):**
   - `gcloud compute instances delete` tiêu huỷ VM (`gke-bdsp-compute-3180e86a-wtzd`). Theo `node-timeline.csv`:
     - **0 → 51–57 s:** Kubernetes vẫn chờ hết ngưỡng heartbeat trước khi chuyển trạng thái node sang `NotReady` (đồng thời Spark phát hiện timeout kết nối executor & mất shuffle trên VM đó).
     - **57 → 115 s:** GKE node controller xác nhận VM đã mất và xoá đối tượng Node (`Absent`); Spark tiếp tục chạy phần việc còn lại trên **2 executor sống sót** (nên thời gian vòng 2 tăng lên ~250 s).
     - **150–157 s (~2,5 phút từ lúc kill):** GKE Managed Instance Group tự động khởi tạo VM thay thế (cùng tên), boot Container-Optimized OS + kubelet và đưa node trở lại trạng thái **`Ready`**.
3. **Vai trò sống còn của Driver (`--driver-node storage`):**
   - Nhờ tách Driver sang node `storage` độc lập, sự cố mất VM `compute` không bao giờ làm chết Driver hay làm hỏng trạng thái điều phối DAG. Nếu Driver nằm trên VM bị xoá, toàn bộ `SparkApplication` sẽ thất bại và phải submit lại từ đầu (được bảo vệ bởi `MERGE INTO` idempotent).
