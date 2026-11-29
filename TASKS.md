# TASKS — Huy: Platform & Reliability

> Branch: `Huy` · Thư mục chính: `infra/`, `experiments/scale-out/`, `experiments/fault-tolerance/`
> Xem thứ tự phụ thuộc chung: [docs/WORKFLOW.md](docs/WORKFLOW.md)

## Vai trò

Dựng và vận hành toàn bộ hạ tầng phân tán. Chịu trách nhiệm thí nghiệm **scale-out** và **fault tolerance**.
Gắn với tiêu chí chấm: *Data-engineering architecture (15%)*, *Scalability and fault tolerance (15%)*.

**Huy nằm đầu đường găng**: Độ và Hoàng không lên cụm được cho đến khi Huy mở G1, G2.

## Ai chờ Huy / Huy chờ ai

| Gate | Hạn | Huy giao | Cho ai |
|---|---|---|---|
| G1 | Cuối W3 | K8s ≥ 2 node + MinIO (bucket `raw/`, `warehouse/`) + access key | Độ |
| G2 | Cuối W4 | Spark on K8s đọc/ghi MinIO + Iceberg catalog | Độ |
| G4 | Cuối W5 | Trino đọc được Iceberg | Hoàng |
| G5 | Cuối W6 | Superset kết nối Trino | Hoàng |

| Gate | Hạn | Huy chờ | Từ ai | Trong lúc chờ |
|---|---|---|---|---|
| G7 | Cuối W8 | Query aggregation nặng làm benchmark | Hoàng | Dựng Prometheus/Grafana, viết script đo, tập kill pod trên job nhỏ |

## Checklist theo tuần

### W1–W2: Khảo sát và thiết kế
- [ ] Kiểm kê máy của nhóm (CPU, RAM, disk, mạng). Mục tiêu tổng ≥ 32–48 GB RAM, ≥ 200 GB disk.
- [ ] **Quyết định**: k3s trên máy nhóm hay VM cloud (GCP/Azure student credit). Chốt trước cuối W2.
- [ ] Vẽ sơ đồ kiến trúc (draw.io/Excalidraw) → `docs/architecture.png`.
- [ ] Ước lượng tài nguyên cho từng thành phần (MinIO, Spark driver/executor, Trino, Superset, Postgres).

### W3: Cụm K8s + MinIO → mở **G1**
- [ ] Cài k3s (1 server + ≥ 1 agent) hoặc cụm cloud. Lưu script cài vào `infra/cluster/`.
- [ ] Cài MinIO bằng Helm (`infra/minio/values.yaml`), tạo bucket `raw`, `warehouse`.
- [ ] Tạo K8s Secret cho MinIO key, gửi cách dùng cho Độ.
- [ ] Báo nhóm: **G1 mở**.

### W4: Spark + Iceberg → mở **G2**
- [ ] Cài Spark Operator (hoặc `spark-submit --master k8s://`). Build image Spark có sẵn jar Iceberg + hadoop-aws.
- [ ] Cài Postgres + Iceberg JDBC catalog (hoặc Nessie).
- [ ] Chạy job mẫu: đọc 1 file từ `raw/`, ghi 1 bảng Iceberg vào `warehouse/`.
- [ ] Viết `infra/README.md`: cách submit job lên cụm.
- [ ] Báo nhóm: **G2 mở**.

### W5–W6: Trino + Superset → mở **G4**, **G5**
- [ ] Cài Trino (Helm), cấu hình Iceberg connector trỏ cùng catalog.
- [ ] Cài Superset, thêm datasource Trino.
- [ ] Cài Prometheus + Grafana (kube-prometheus-stack) để đo CPU/RAM/network.

### W7–W9: Ổn định và tích hợp
- [ ] Tuning Spark (số executor, memory, `spark.sql.shuffle.partitions`, bật AQE).
- [ ] Script `make deploy` / `deploy.sh` dựng lại toàn bộ hệ thống từ đầu.
- [ ] Chạy thử end-to-end cùng Độ và Hoàng.
- [ ] Chuẩn bị script đo: ghi runtime, lấy metric từ Spark History Server + Prometheus.

### W10: Thí nghiệm scale-out (cần **G7** từ Hoàng)
- [ ] Chạy query benchmark với **1 → 2 → 4 executor/worker**, mỗi cấu hình ≥ 3 lần.
- [ ] Ghi: runtime, throughput (event/s), speedup, CPU/RAM utilization.
- [ ] Vẽ biểu đồ speedup, giải thích vì sao không tuyến tính (shuffle, I/O MinIO, skew).
- [ ] Lưu vào `experiments/scale-out/`.

### W11: Thí nghiệm fault tolerance
- [ ] Chạy query benchmark, giữa chừng `kubectl delete pod <executor>` (và thử 1 lần kill 1 node nếu được).
- [ ] Ghi: thời điểm kill, task/stage bị chạy lại (screenshot Spark UI), thời gian phục hồi, tổng runtime so với lần không lỗi.
- [ ] Kiểm tra **kết quả giống hệt** lần không lỗi (so count/checksum).
- [ ] Giải thích cơ chế: lineage, recompute partition, mất shuffle file, vai trò của driver.
- [ ] Lưu vào `experiments/fault-tolerance/`.

### W12: Báo cáo
- [ ] Phần **Kiến trúc và lý do chọn công nghệ** (vì sao Iceberg, vì sao Trino, vì sao K8s…).
- [ ] Phần **Scale-out** và **Fault tolerance**.
- [ ] **Setup guide** để người khác dựng lại được.
- [ ] Slide 5–6 phút cho phần của mình. Chuẩn bị demo live.

## Sản phẩm của Huy
- `infra/` (Helm values, manifests, script cài)
- `docs/architecture.png`, `docs/SETUP.md`
- `experiments/scale-out/`, `experiments/fault-tolerance/`
- Phần báo cáo: kiến trúc, scalability, fault tolerance
