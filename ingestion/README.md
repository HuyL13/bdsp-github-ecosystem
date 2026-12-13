# ingestion/ — tải GH Archive (Hiếu)

| File | Vai trò |
|---|---|
| `downloader.py` | Tải file giờ từ data.gharchive.org vào thư mục local hoặc `s3://raw/gharchive/` (chỉ dùng stdlib, thêm `boto3` khi ghi S3) |
| `k8s/download-job.yaml` | K8s Job chạy downloader trong cụm (image `python:3.11-slim`, script đưa vào qua ConfigMap) |
| `run-download.sh` | Tạo ConfigMap + Job, chờ xong, in file lỗi/thiếu |

Tính chất: **idempotent** (file đã có cùng MD5 thì bỏ qua), **checksum** (MD5 so với header `x-goog-hash` của nguồn),
**retry** có backoff, giờ không tồn tại (404) ghi `missing`, ghi file nguyên trạng (không giải nén, không sửa).
Mỗi file một dòng JSON trong manifest (`status`: ok / skipped / missing / failed); có file `failed` thì exit 1.

```bash
# Local (thử, không cần cụm)
python ingestion/downloader.py --start 2024-01-10 --dest data/raw --workers 8
python ingestion/downloader.py --start 2024-01-10T00 --end 2024-01-10T05 --dest data/raw

# Trên cụm -> MinIO
bash ingestion/run-download.sh 2024-01-10 2024-01-16          # tuần G3

# Toàn bộ phạm vi (docs/schema/dataset-scope.md)
for m in 01 02 03 04 05 06 07 08 09 10 11 12; do
  for d in 10 24; do bash ingestion/run-download.sh 2024-$m-$d; done
done
```

Lưu ý: data.gharchive.org trả **HTTP 403** cho User-Agent mặc định của Python (`Python-urllib`), nên downloader gửi `User-Agent: bdsp-hieuwnloader/1.0`.
