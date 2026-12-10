# Mining the Global Open-Source Software Ecosystem

**Big Data Storage and Processing — Capstone Project 3 (2026)**
School of ICT, Hanoi University of Science and Technology

Thành viên: **Huy** · **Độ** · **Hoàng**

## Câu hỏi nghiên cứu

> Làm thế nào để một nền tảng dữ liệu có khả năng mở rộng mô tả được sự tiến hoá của hệ sinh thái mã nguồn mở
> và phát hiện các repository/cộng đồng có hoạt động thay đổi nhanh?

## Kiến trúc

```
GH Archive (.json.gz theo giờ)
   → Downloader (K8s CronJob / Airflow)
   → MinIO  raw/  (giữ nguyên file gốc, immutable)
   → Spark on K8s (parse JSON, làm sạch)
   → Iceberg tables (events + bảng riêng theo loại event)
   → Trino (SQL serving)
   → Superset (dashboard)
```

Triển khai trên **Kubernetes** (k3s nhiều node hoặc cloud). Không dùng Docker Compose một máy.

## Cụm chung tiết kiệm — LAN ba máy

Phương án chính từ 03/12/2026: **Huy giữ storage/control-plane, Hoàng chạy
driver/executor, Độ chạy executor trên Mac qua Linux VM**, dùng LAN/Wi-Fi sẵn có,
không thuê cloud trả phí. Thiết kế đã rà soát; cụm ba máy **chưa được nghiệm thu**.

- [Kế hoạch, điều kiện mạng/ARM/RAM và gate L0–L5](docs/infra/lan-plan.md).
- [Việc của Huy, Độ, Hoàng và tiêu chí bàn giao](docs/infra/lan-tasks.md).
- [Hướng dẫn k3s và giới hạn script hiện tại](infra/cluster/k3s.md).
- **Đề xuất từ 09/12/2026:** dùng GCP trial (GKE) cho G6 và thí nghiệm chính thức, LAN giữ làm dự phòng: [kế hoạch](docs/infra/gcp-plan.md), [hướng dẫn GKE và script](infra/cluster/gke.md). Chưa chạy trên GKE thật.

Giữ dữ liệu dev nhỏ local; chỉ nạp 1 → 2 → 7 → 30 ngày mẫu lên lake chung sau
các gate tương ứng. Không coi bốn executor trên hai máy là bốn compute node.

## Bắt đầu nhanh

```bash
bash infra/scripts/deploy.sh                                   # dựng cụm kind + MinIO + Postgres + Spark + Iceberg
bash infra/scripts/check-g1.sh && bash infra/scripts/check-g2.sh
bash infra/scripts/submit-job.sh spark-jobs/examples/hello_lake.py
```

Hướng dẫn chi tiết (cài đặt Windows, viết job, đưa file vào MinIO): [docs/HANDOFF-Do.md](docs/HANDOFF-Do.md) · [infra/README.md](infra/README.md)

| Gate | Trạng thái |
|---|---|
| G1: K8s + MinIO | ✅ |
| G2: Spark on K8s + Iceberg | ✅ |
| G3: bảng curated `lake.curated.*` (tuần 2024-01-10..16) | ✅ [docs/HANDOFF-G3.md](docs/HANDOFF-G3.md) |
| G4: Trino · G5: Superset | ✅ `deploy-serving.sh`, [docs/HANDOFF-Hoang.md](docs/HANDOFF-Hoang.md) |
| G6–G8 | ⏳ xem [docs/WORKFLOW.md](docs/WORKFLOW.md) |

## Analytics của Hoàng — mẫu một ngày

Đã kiểm chứng ngày UTC **2024-01-10** trên cụm kind: **5.048.176 event**,
G1/G2/G4/G5 PASS, năm query Trino và benchmark Spark ba iteration có kết quả
nhất quán. Đây là kiểm chứng chức năng, chưa phải thí nghiệm scalability.

- [Kế hoạch analytics và định nghĩa metric](docs/analytics-plan.md)
- [Kết quả, log và cách tái lập](experiments/hoang-one-day/README.md)
- [Bàn giao benchmark G7 cho Huy và query cho Độ](docs/HANDOFF-G7-Hoang.md)
- [Tiến độ và phần việc tiếp theo của Hoàng](docs/PROGRESS-Hoang.md)

## Phân công

| Thành viên | Branch | Vai trò | Hướng dẫn chi tiết |
|---|---|---|---|
| Huy | `Huy` | Platform & Reliability: K8s, MinIO, Spark, Trino, Superset, scale-out, fault tolerance | `TASKS.md` trên branch `Huy` |
| Độ | `Do` | Ingestion & Data Modeling: downloader, parse JSON, schema, Iceberg, storage-format, partition | `TASKS.md` trên branch `Do` |
| Hoàng | `Hoang` | Analytics & Serving: query, metric cộng đồng, dashboard, data scale, execution plan | `TASKS.md` trên branch `Hoang` |

**Thứ tự phụ thuộc giữa các thành viên (ai chờ ai):** xem [docs/WORKFLOW.md](docs/WORKFLOW.md).

## Cấu trúc repo (dự kiến)

```
infra/          # Helm values, manifests K8s (Huy)
ingestion/      # downloader, CronJob (Độ)
spark-jobs/     # job parse/curate (Độ), job analytics (Hoàng)
sql/            # query Trino (Hoàng)
dashboard/      # export Superset (Hoàng)
experiments/    # script + log + kết quả thô của mọi thí nghiệm
docs/           # schema, đặc tả, báo cáo, sơ đồ kiến trúc
```

## Quy ước làm việc

- `main` luôn chạy được. Mỗi người làm trên branch của mình (hoặc nhánh con `Huy/xxx`), merge vào `main` qua **Pull Request**, cần ít nhất 1 người khác review.
- Mọi thí nghiệm lưu script + log + kết quả vào `experiments/<tên-thí-nghiệm>/` để tái lập được.
- Không commit credentials (MinIO keys, kubeconfig). Dùng K8s Secret và file `.env` đã có trong `.gitignore`.
- Họp 15 phút mỗi tuần: mỗi người báo đã xong gì, đang chặn ở đâu, cần gì từ người khác.

## Mốc 12 tuần (theo đề)

| Tuần | Mốc |
|---|---|
| W1 | Chốt đề, câu hỏi nghiên cứu, khảo sát dataset |
| W2 | Kiến trúc, data model, ước lượng dung lượng, kế hoạch thí nghiệm |
| W3–4 | Môi trường phân tán, ingestion, raw storage |
| W5 | Làm sạch, schema, curated storage |
| W6–7 | Xử lý phân tán |
| W8 | Truy vấn phân tích, serving layer |
| W9 | Dashboard, tích hợp end-to-end |
| W10 | Thí nghiệm scalability |
| W11 | Thí nghiệm fault tolerance và hiệu năng |
| W12 | Phân tích cuối, báo cáo, demo, thuyết trình |
