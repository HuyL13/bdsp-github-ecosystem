# TASKS — Huy: Platform & Reliability

> Branch: `Huy` · Thư mục chính: `infra/`, `experiments/scale-out/`, `experiments/fault-tolerance/`
> Xem thứ tự phụ thuộc chung: [docs/WORKFLOW.md](docs/WORKFLOW.md)

## 👉 Việc cần làm tiếp (cập nhật 09/12/2026)

**Đã xong:** G1, G2, G4, G5; Prometheus/Grafana; script scale-out và fault tolerance (đã chạy thử trên kind, 1 ngày dữ liệu).
**Hướng mới:** dùng GCP trial của Hiếu (GKE) cho G6 và thí nghiệm chính thức; LAN giữ làm dự phòng. Kế hoạch: [docs/infra/gcp-plan.md](docs/infra/gcp-plan.md) (PR #10), đề xuất của Hiếu: PR #9, code Huy: PR #11, hướng dẫn: `infra/cluster/gke.md`.

- [x] Soạn kế hoạch GCP, đăng góp ý lên PR #9 cho Hiếu.
- [x] Script GKE (`infra/gcp/`), image từ registry/Cloud Build, PVC tham số hoá, `NODE_SCALING`, `KILL_MODE=node` (PR #11, chưa chạy trên GKE thật).
- [x] Hiếu dựng cụm GKE, G1/G2 PASS, pilot và tuần 10–16/01 khớp tham chiếu (PR #12). PR #3 của Hoàng đã merge, nhận benchmark G7.
- [ ] Chờ Hiếu: G6 30 ngày + snapshot id (hạn 14/12).
- [x] Giao Hiếu toàn bộ thao tác trên cụm, gồm deploy Trino/Superset (G4/G5). Huy không chạy lệnh trên cụm.
- [ ] **Hiếu tự chạy** scale-out và fault tolerance (Hiếu giữ quyền resize/xoá VM, hạn 23/12); Huy theo dõi issue #6, sửa script nếu lỗi.
- [ ] Từ kết quả Hiếu commit: vẽ biểu đồ speedup/throughput, giải thích vì sao không tuyến tính (đĩa MinIO ~237 MB/s, shuffle, driver), phân tích phục hồi lỗi (lineage, task chạy lại, thời gian node quay lại).
- [ ] Setup guide cuối cùng, báo cáo, slide.
- [ ] Nhắn Hoàng: G4, G5 đã mở, xem `docs/HANDOFF-Hoang.md`. Nhắn Hiếu: `git pull`, chạy lại `deploy.sh` (catalog schema V1).

## Vai trò

Dựng và vận hành toàn bộ hạ tầng phân tán. Chịu trách nhiệm thí nghiệm **scale-out** và **fault tolerance**.
Gắn với tiêu chí chấm: *Data-engineering architecture (15%)*, *Scalability and fault tolerance (15%)*.

**Huy nằm đầu đường găng**: Hiếu và Hoàng không lên cụm được cho đến khi Huy mở G1, G2.

## Ai chờ Huy / Huy chờ ai

| Gate | Hạn | Huy giao | Cho ai |
|---|---|---|---|
| G1 | Cuối W3 | K8s ≥ 2 node + MinIO (bucket `raw/`, `warehouse/`) + access key | Hiếu |
| G2 | Cuối W4 | Spark on K8s đọc/ghi MinIO + Iceberg catalog | Hiếu |
| G4 | Cuối W5 | Trino đọc được Iceberg | Hoàng |
| G5 | Cuối W6 | Superset kết nối Trino | Hoàng |

| Gate | Hạn | Huy chờ | Từ ai | Trong lúc chờ |
|---|---|---|---|---|
| G7 | Cuối W8 | Query aggregation nặng làm benchmark | Hoàng | Dựng Prometheus/Grafana, viết script đo, tập kill pod trên job nhỏ |

## Checklist theo tuần

### W1–W2: Khảo sát và thiết kế
- [x] Kiểm kê máy của nhóm (CPU, RAM, disk, mạng). → `docs/infra/decisions.md` (còn thiếu máy Hiếu, Hoàng) Mục tiêu tổng ≥ 32–48 GB RAM, ≥ 200 GB disk.
- [x] **Quyết định**: kind trên máy Huy để dev (W3–W9); k3s nhiều máy hoặc VM cloud để chạy thí nghiệm (W10–W11). Lý do: `docs/infra/decisions.md`.
- [ ] Chốt máy chạy thí nghiệm: hỏi Hiếu, Hoàng máy có tham gia cụm k3s được không, nếu không thì xin student credit cloud (trước W8).
- [x] Vẽ sơ đồ kiến trúc → `docs/architecture.md` (Mermaid)
- [x] Ước lượng tài nguyên cho từng thành phần (MinIO, Spark driver/executor, Trino, Superset, Postgres).

### W3: Cụm K8s + MinIO → mở **G1** ✅ (`bash infra/scripts/check-g1.sh` PASS)
- [x] Cụm kind 1 control-plane + 3 worker (`infra/cluster/kind-config.yaml`); hướng dẫn k3s nhiều máy ở `infra/cluster/k3s.md`
- [x] MinIO (`infra/k8s/minio.yaml`), bucket `raw`, `warehouse`, `spark-logs`
- [x] K8s Secret cho MinIO/Postgres (sinh ngẫu nhiên lúc deploy); cách lấy: `bash infra/scripts/port-forward.sh --creds`
- [ ] Báo nhóm: **G1 mở** (gửi Hiếu link `infra/README.md`).

### W4: Spark + Iceberg → mở **G2** ✅ (`bash infra/scripts/check-g2.sh` PASS)
- [x] Spark Operator 2.5.2 + image `bdsp/spark:3.5.7-iceberg1.10.0` (Iceberg, hadoop-aws, Postgres JDBC)
- [x] Postgres + Iceberg JDBC catalog (`infra/k8s/postgres.yaml`)
- [x] Job mẫu `infra/spark/jobs/smoke_iceberg.py`: S3A + Iceberg OK
- [x] `infra/README.md`: cách viết và submit job lên cụm
- [ ] Báo nhóm: **G2 mở**.

### W5–W6: Trino + Superset → mở **G4**, **G5** ✅
- [x] Cài Trino (Helm), cấu hình Iceberg connector trỏ cùng catalog.
- [x] Cài Superset, thêm datasource Trino.
- [x] Cài Prometheus + Grafana (kube-prometheus-stack) để đo CPU/RAM/network.

### W7–W9: Ổn định và tích hợp
- [ ] Tuning Spark (số executor, memory, `spark.sql.shuffle.partitions`, bật AQE).
- [x] Script `make deploy` / `deploy.sh` dựng lại toàn bộ hệ thống từ đầu.
- [ ] Chạy thử end-to-end cùng Hiếu và Hoàng.
- [x] Chuẩn bị script đo: ghi runtime, lấy metric từ Spark History Server + Prometheus.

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
