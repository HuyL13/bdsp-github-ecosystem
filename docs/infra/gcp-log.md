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
