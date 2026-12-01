# infra/ — Nền tảng phân tán (phụ trách: Huy)

Dựng toàn bộ hạ tầng bằng **một lệnh**, chạy được trên cụm `kind` ở máy cá nhân (dev) hoặc cụm k3s/cloud (bản cuối).

| Thành phần | Vai trò | File |
|---|---|---|
| Kubernetes (kind: 1 control-plane + 3 worker) | Điều phối mọi pod | `cluster/kind-config.yaml`, `cluster/k3s.md` |
| MinIO | Object storage S3: bucket `raw`, `warehouse`, `spark-logs` | `k8s/minio.yaml` |
| PostgreSQL | Iceberg JDBC catalog (Spark và Trino dùng chung) | `k8s/postgres.yaml` |
| Spark 3.5.7 + Iceberg 1.10.0 | Image dùng cho mọi job | `spark/Dockerfile`, `spark/lib/bdsp_spark.py` |
| Spark Operator 2.5.2 | Chạy job bằng YAML `SparkApplication` | `spark/operator-values.yaml`, `spark/apps/` |

Node được gắn nhãn `bdsp/role=storage` (MinIO, Postgres) và `bdsp/role=compute` (Spark driver/executor), để thí nghiệm kill worker không làm chết luôn storage.

## Yêu cầu

- Docker Desktop (WSL2), cấp ≥ 12 GB RAM cho Docker
- `kubectl`, `kind`, `helm` (Windows: `winget install Kubernetes.kind Helm.Helm`)
- Git Bash để chạy script `.sh`

## Triển khai

```bash
bash infra/scripts/deploy.sh      # tạo cụm + MinIO + Postgres + build image Spark + Spark Operator
bash infra/scripts/check-g1.sh    # Gate G1: ≥ 2 worker, bucket tồn tại, ghi/đọc object OK
bash infra/scripts/check-g2.sh    # Gate G2: job Spark trên K8s đọc S3A + ghi bảng Iceberg OK
```

Script chạy lại nhiều lần không hỏng (idempotent). Mật khẩu MinIO/Postgres được **sinh ngẫu nhiên** lúc deploy và lưu trong K8s Secret, không nằm trong Git.

Xoá cụm: `bash infra/scripts/teardown.sh`.

## Dùng từ máy cá nhân (cho Độ, Hoàng)

```bash
bash infra/scripts/port-forward.sh --creds   # in user/password
bash infra/scripts/port-forward.sh           # MinIO :9000 (console :9001), Postgres :5432
```

Rồi đặt biến môi trường để `bdsp_spark.get_spark()` chạy ở local:

```bash
export S3_ENDPOINT=http://localhost:9000
export AWS_ACCESS_KEY_ID=...  AWS_SECRET_ACCESS_KEY=...
export ICEBERG_JDBC_URL=jdbc:postgresql://localhost:5432/iceberg
export ICEBERG_JDBC_USER=iceberg  ICEBERG_JDBC_PASSWORD=...
```

## Viết và chạy một job Spark mới

1. Viết job Python, dùng session chung:
   ```python
   from bdsp_spark import get_spark
   spark = get_spark("parse-events")
   raw = spark.read.json("s3a://raw/gharchive/2024/01/01/")       # file thô qua S3A
   raw.writeTo("lake.curated.events").append()                     # bảng Iceberg trong catalog `lake`
   ```
2. Đặt file vào `spark-jobs/curate/` (Độ) hoặc `spark-jobs/analytics/` (Hoàng). Mẫu: `spark-jobs/examples/hello_lake.py`.
3. Gửi lên cụm, **không cần build lại image** (thư mục job được đưa vào qua ConfigMap, mất vài giây):
   ```bash
   bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py -- --date 2024-01-01
   bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py --executors 4 --executor-memory 3g
   bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py --dry-run   # xem YAML sinh ra
   ```
   Script chờ job xong và in log driver.
4. Chỉ build lại image (`bash infra/scripts/deploy.sh`) khi thêm jar hoặc thư viện Python vào Dockerfile.
5. Theo dõi:
   ```bash
   kubectl -n bdsp get sparkapplications
   kubectl -n bdsp logs <tên-app>-driver -f
   kubectl -n bdsp port-forward <tên-app>-driver 4040:4040   # Spark UI
   ```

## Ghi chú cấu hình

- **Catalog Iceberg** tên `lake`, warehouse `s3://warehouse/`, metadata trong Postgres DB `iceberg`. Trino (G4) sẽ trỏ vào cùng catalog này.
- **Hai đường vào MinIO**: `s3a://` (Hadoop S3A, đọc file thô) và Iceberg `S3FileIO` (đọc/ghi bảng).
- **AQE bật sẵn**, timezone `UTC`.
- Tài nguyên mặc định cho job: driver 1 core / 1 GB, executor 2 × (1 core / 2 GB). Tăng dần khi chạy dữ liệu thật.
- **Máy 16 GB RAM: tối đa 2 executor × 2 GB.** Với VM Docker 12 GB, 4 executor làm hết RAM (`SystemOOM`), kernel kill `coredns`/`postgres` và job chết vì lỗi DNS/JDBC.

Lý do chọn từng công nghệ và rủi ro: xem [`docs/infra/decisions.md`](../docs/infra/decisions.md).
