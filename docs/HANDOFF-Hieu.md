# Bàn giao G1 + G2 cho Hiếu

Hạ tầng đã chạy được và đã kiểm tra (`check-g1.sh`, `check-g2.sh` đều PASS trên máy Huy).
Hiếu **tự dựng cụm trên máy mình** bằng đúng code này, rồi bắt đầu phần ingestion và parse.

## 1. Chuẩn bị máy (làm một lần, khoảng 20–30 phút)

| Yêu cầu | Tối thiểu | Ghi chú |
|---|---|---|
| RAM | 16 GB (Docker dùng ≥ 10 GB) | Máy 16 GB: tắt bớt app khi chạy job |
| Ổ trống | ≥ 60 GB cho dev, ≥ 200 GB khi nạp đủ dữ liệu | Nên để disk image của Docker ở ổ nhiều chỗ trống |
| OS | Windows 10/11 (WSL2), macOS hoặc Linux | |

Cài đặt trên **Windows**:

1. **Docker Desktop**: https://www.docker.com/products/docker-desktop/ (đã có sẵn `kubectl`).
   - Settings → Resources → Advanced → *Disk image location*: chọn ổ nhiều chỗ trống (ví dụ D:).
2. **Git for Windows** (có Git Bash).
3. Trong PowerShell:
   ```powershell
   winget install Kubernetes.kind Helm.Helm
   ```
4. Mở **Git Bash mới** và clone repo:
   ```bash
   git clone https://github.com/HuyL13/bdsp-github-ecosystem.git
   cd bdsp-github-ecosystem
   git checkout Do
   git merge main            # lấy code hạ tầng mới nhất từ main
   ```

macOS/Linux: cài Docker, `kubectl`, `kind`, `helm` bằng brew/apt, phần còn lại giống hệt.

## 2. Dựng cụm (khoảng 10–15 phút lần đầu)

```bash
bash infra/scripts/deploy.sh      # cụm kind 4 node + MinIO + Postgres + image Spark + Spark Operator
bash infra/scripts/check-g1.sh    # phải in: G1 CHECK: PASS
bash infra/scripts/check-g2.sh    # phải in: G2 CHECK: PASS
```

Nếu `deploy.sh` báo `MISSING: kind` thì mở lại Git Bash (PATH chưa cập nhật sau winget).

## 3. Chạy job của Hiếu

Viết job trong `spark-jobs/curate/`, bắt đầu từ mẫu `spark-jobs/examples/hello_lake.py`:

```python
from bdsp_spark import get_spark

spark = get_spark("parse-events")
raw = spark.read.json("s3a://raw/gharchive/2024/01/01/")     # đọc .json.gz thô từ MinIO
# ... parse, làm sạch ...
events.writeTo("lake.curated.events").append()               # ghi bảng Iceberg
```

Gửi lên cụm (**không cần build lại image**, code được đưa vào qua ConfigMap, mất vài giây):

```bash
bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py -- --date 2024-01-01
bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py --executors 2 --executor-memory 3g
```

Script chờ job chạy xong và in log của driver. Xem Spark UI khi job đang chạy:
`kubectl -n bdsp port-forward <tên-job>-driver 4040:4040` rồi mở http://localhost:4040.

Chỉ cần build lại image (`bash infra/scripts/deploy.sh`) khi **thêm jar hoặc thư viện Python** vào `infra/spark/Dockerfile`.

## 4. Đưa file vào MinIO

**Từ máy (để thử nhanh):**

```bash
bash infra/scripts/port-forward.sh --creds   # in user/password
bash infra/scripts/port-forward.sh           # MinIO S3 :9000, console http://localhost:9001
```

Rồi dùng `boto3` / `mc` / console web với endpoint `http://localhost:9000`.

**Từ trong cụm (downloader chạy bằng CronJob/Job):**

- Endpoint: `http://minio.bdsp.svc.cluster.local:9000`
- Credentials: Secret `minio-creds` (key `root-user`, `root-password`) trong namespace `bdsp`
- Bucket: `raw` (file gốc), quy ước đường dẫn `raw/gharchive/YYYY/MM/DD/YYYY-MM-DD-H.json.gz`

## 5. Tóm tắt các thành phần sẵn có

| Thành phần | Giá trị |
|---|---|
| Namespace | `bdsp` |
| Bucket | `raw`, `warehouse`, `spark-logs` |
| Catalog Iceberg | `lake` (JDBC trên Postgres, warehouse `s3://warehouse/`) |
| Image Spark | `bdsp/spark:3.5.7-iceberg1.10.0` (Spark 3.5.7, Python 3.10, Iceberg 1.10.0) |
| Tài nguyên mặc định | driver 1 GB, executor 2 × (1 core, 2 GB). Máy 16 GB không tăng quá 2 executor |
| Node | `bdsp/role=storage` (MinIO, Postgres), `bdsp/role=compute` (Spark) |

## 6. Lưu ý

- **Không commit dữ liệu hay mật khẩu.** `.gitignore` đã chặn `*.json.gz`, `*.parquet`, `.env`.
- Mật khẩu MinIO/Postgres **khác nhau trên mỗi máy** (sinh ngẫu nhiên khi deploy).
- Tắt cụm cho nhẹ máy: tắt Docker Desktop (dữ liệu vẫn giữ). Xoá hẳn: `bash infra/scripts/teardown.sh`.
- Cụm kind trên một máy chỉ dùng để **phát triển**. Thí nghiệm hiệu năng sẽ chạy trên cụm nhiều máy sau (Huy lo).
- Lỗi hạ tầng (cụm không lên, job không submit được): báo Huy kèm output của lệnh bị lỗi.

## Việc tiếp theo của Hiếu

Xem `TASKS.md` trên branch `Do`: W1 (đo dung lượng GH Archive, chốt phạm vi) → W3 (downloader) → W4 (parser) → **G3** giao bảng curated cho Hoàng.
