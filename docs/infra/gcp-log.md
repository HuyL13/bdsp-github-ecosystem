# Nhật ký thao tác GCP

Ghi mỗi lần tạo, bật, tắt, resize, xoá tài nguyên có phí. Không ghi email, key, mật khẩu.

| Thời điểm (UTC) | Ai | Việc | Lệnh / script | Ghi chú (chi phí ngày, lỗi) |
|---|---|---|---|---|
| 2026-12-09 14:43 | Độ | Tạo cụm GKE `bdsp` (`us-central1-a`: 1 `storage` + 3 `compute` × `e2-standard-2`) | `infra/gcp/create-cluster.sh --yes` | 4 node Ready (`v1.36.4-gke.2377003`), Allocatable `1930m` CPU / `~5,88 GiB` RAM |
| 2026-12-09 14:43 | Độ | Bật API, tạo Artifact Registry `bdsp` và mirror image nền (`minio`, `postgres`, `python`) | `infra/gcp/setup-registry.sh --mirror` | Cloud Build chạy OK ngay lần đầu (1m30s) |
| 2026-12-09 14:59 | Độ | Deploy G1/G2 (`MINIO_SIZE=250Gi`, Cloud Build Spark `amd64`) + kiểm tra G1/G2 | `infra/scripts/deploy.sh`, `check-g1.sh`, `check-g2.sh` | PVC `data-minio-0` 250Gi (`standard-rwo`) Bound; G1 PASS, G2 PASS |
| 2026-12-09 15:21 | Độ | Pilot 1 ngày `2024-01-10` (download + Spark curate 3 executor, driver trên `storage`) | `ingestion/run-download.sh 2024-01-10 2024-01-10 8`, `submit-job.sh ... --driver-node storage --executors 3` | Download 68s; Curate 441s, khớp chính xác **5.048.176** event; `minio-0` 0 restart |
| 2026-12-09 15:55 | Độ | Dừng cụm sau pilot (scale cả 2 pool về 0 node) | `infra/gcp/stop.sh --yes` | 0 VM chạy, giữ nguyên PVC 250Gi + 5Gi |
| 2026-12-09 16:19 | Độ | Bật lại cụm để đo đọc `O_DIRECT` đĩa MinIO và nạp tuần `2024-01-11..16` | `infra/gcp/start.sh --yes` | 4 node Ready sau 2m52s; MinIO `O_DIRECT` 4 GiB: ghi 226 MB/s, đọc 237 MB/s (×3) |
| 2026-12-09 16:25 | Độ | Nạp tuần `2024-01-11..16` + chạy lại `2024-01-10` (idempotent) + DQ & kiểm tra `-1` | `run-download.sh`, `submit-job.sh` (`parse_events.py`, `data_quality.py`) | Download 144h: 173s; Curate khớp từng ngày (`33.659.115` event, 0 lỗi, 0 `-1`, chạy lại thêm 0 dòng); PVC dùng 17/246 GiB |
| 2026-12-09 18:17 | Độ | Dừng cụm sau khi hoàn tất tuần G3 trên GKE | `infra/gcp/stop.sh --yes` | 0 VM chạy (`gcloud compute instances list` trống), giữ nguyên PVC 250Gi + 5Gi |
| 2026-12-10 10:12 | Độ | Bật cụm để nạp 23 ngày G6 còn lại và deploy serving G4/G5 | `infra/gcp/start.sh --yes` | PR #13 OK: `compute` lên trước `storage`, `storage` dùng `666m / 1930m` CPU |
| 2026-12-10 10:17 | Độ | Tải 23 ngày mẫu G6 (`552` file giờ, 8 luồng trên `storage`) | K8s Job `download-g6-23days` (`downloader.py`) | 680s, `552/552` OK (0 lỗi); tổng raw 30 ngày = `60 GiB` |
| 2026-12-10 10:29 | Độ | Curate 23 ngày G6 (3 batch `8+8+7`) + `data_quality.py` + chốt snapshot | `submit-job.sh` (`parse_events.py --dates`, `data_quality.py`) | Batch 1/2/3: 2.857s / 3.078s / 2.987s; đủ **30 ngày / 147.033.443 event**, `snapshot_id=5251356623844230468`, 0 lỗi, 0 `-1`; PVC `72 / 246 GiB` (30%) |
| 2026-12-10 13:26 | Độ | Deploy serving G4/G5 (Trino + Superset `amd64` qua Cloud Build) + kiểm tra | `deploy-serving.sh`, `check-g4.sh`, `check-g5.sh` | Superset build 3m15s; **G4 PASS** (Trino quét đủ 30 ngày) & **G5 PASS** |
| 2026-12-10 13:42 | Độ | Dừng cụm sau khi xong G6 và G4/G5 | `infra/gcp/stop.sh --yes` | 0 VM chạy (`gcloud compute instances list` trống), giữ nguyên PVC 250Gi + 5Gi |
| 2026-12-10 14:44 | Độ | Bật cụm chạy trọn bộ thí nghiệm Mục 3 & Mục 4 (tắt serving) | `infra/gcp/start.sh --yes`, `serving.sh stop` | 4 node Ready sau 3m35s; chạy Partitioning A vs B, Data-scale cohorts, Storage Format (`JSON.gz`/`Parquet`/`Iceberg`) |
| 2026-12-10 16:58 | Độ | Scale-out vật lý `1 → 2 → 3` node `compute` (resize 3 lần) | `NODE_SCALING=1 EXECUTORS="1 2 3" REPEATS=3 experiments/scale-out/run.sh` | 9 lượt OK (`273,8s → 135,5s → 96,2s`, speedup `2,85×`, efficiency `95%`), checksum khớp 100% |
| 2026-12-10 17:42 | Độ | Resize `compute` về 2 node chạy Scale-out phụ `1 → 2 → 4` executor | `gcloud container clusters resize ... --num-nodes 2`, `EXECUTORS="1 2 4" EXEC_REQUEST_CORES=0.7` | 9 lượt OK (`219,3s → 136,0s → 132,9s`, speedup `1,65×`), checksum khớp 100% |
| 2026-12-10 18:18 | Độ | Resize `compute` về 3 node chạy Fault Tolerance (2× kill pod, 2× xoá VM) | `experiments/fault-tolerance/run.sh` (`KILL_MODE=pod` ×2, `KILL_MODE=node` ×2) | Đã xoá 2 VM thật (`gke-bdsp-compute-3180e86a-vpv2` lúc `18:46:05Z`, `gke-bdsp-compute-3180e86a-n4s2` lúc `18:56:36Z`); GKE tự tạo lại Ready; cả 4 lượt checksum khớp baseline 100% |
| 2026-12-10 19:07 | Độ | Dừng cụm sau khi hoàn tất toàn bộ thí nghiệm Mục 3 & Mục 4 | `infra/gcp/stop.sh --yes` | 0 VM chạy (`gcloud compute instances list` trống), PVC dùng cuối cùng `76 / 246 GiB` (31%) |
