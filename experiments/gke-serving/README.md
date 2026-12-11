# Bằng chứng Serving (G4 Trino & G5 Superset) trên GKE (2026-12-10)

Triển khai và kiểm chứng lớp serving (Trino chart `1.45.0` + Superset `5.0.0` build `amd64` qua Cloud Build) trên cụm GKE `bdsp` (`us-central1-a`) ngay sau khi hoàn tất **G6 (30 ngày, `147.033.443` event)**.

## Tóm tắt kết quả

| Hạng mục | Kết quả | Tệp bằng chứng |
|---|---|---|
| Cloud Build image Superset `amd64` | `SUCCESS` (3m15s, đẩy lên Artifact Registry `bdsp/superset:5.0.0`) | — |
| Pod serving trên `compute` | `trino-coordinator` (1/1), `trino-worker` (1/1), `superset` (1/1) phân bổ trên 3 node `compute` riêng biệt, `0` restart | [`pods.txt`](pods.txt) |
| **Gate G4 (`check-g4.sh`)** | **PASS** — Trino nhận đủ 2 node active, 4 schema, 13 bảng trong `lake.curated`, quét `lake.smoke.events` = `20000` và toàn bộ **30 ngày** của `lake.curated.events` (**147.033.443** dòng) | [`check-g4.txt`](check-g4.txt) |
| **Gate G5 (`check-g5.sh`)** | **PASS** — Superset `health: OK`, SQL Lab truy vấn qua datasource `lake` → Trino trả đúng `[{'n': 20000}]` | [`check-g5.txt`](check-g5.txt) |

## Lệnh tái lập

```bash
export GCP_PROJECT=<PROJECT_ID>
export REGISTRY=us-central1-docker.pkg.dev/$GCP_PROJECT/bdsp
export BUILD_WITH=cloudbuild USE_EXISTING_CLUSTER=1

bash infra/scripts/deploy-serving.sh
bash infra/scripts/check-g4.sh
bash infra/scripts/check-g5.sh

# Tắt serving trước khi chạy benchmark Spark:
bash infra/scripts/serving.sh stop
```
