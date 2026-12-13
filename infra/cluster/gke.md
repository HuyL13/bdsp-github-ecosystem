# Cụm GKE cho G6 và thí nghiệm chính thức

Kế hoạch và lý do: [docs/infra/gcp-plan.md](../../docs/infra/gcp-plan.md). Script nằm ở `infra/gcp/`.
**Chưa chạy thử trên GKE thật** (cần tài khoản có credit). Mọi lệnh có `DRY_RUN=1` để xem trước; các lệnh tốn tiền đòi `--yes`.

## 0. Chuẩn bị mỗi người
```bash
winget install Google.CloudSDK Kubernetes.kubectl Helm.Helm     # hoặc cài tương đương
gcloud auth login
gcloud config set project <PROJECT_ID>
gcloud components install gke-gcloud-auth-plugin               # kubectl dùng plugin này để đăng nhập GKE
export GCP_PROJECT=<PROJECT_ID>
```
Quyền (Hiếu cấp trong IAM): Huy `Kubernetes Engine Admin` + `Compute Instance Admin (v1)`; Hoàng `Kubernetes Engine Developer`.
Không commit kubeconfig hay key; credential nằm ở `~/.config/gcloud` và `~/.kube`.

## 1. Tạo cụm (người có quyền, 1 lần)
```bash
DRY_RUN=1 bash infra/gcp/create-cluster.sh        # xem lệnh
bash infra/gcp/create-cluster.sh --yes            # 1 storage + 3 compute x e2-standard-2 = 8 vCPU
bash infra/gcp/setup-registry.sh                  # bật API, tạo Artifact Registry repo "bdsp"
```
Thêm `--mirror` cho `setup-registry.sh` nếu pod bị `ImagePullBackOff` / HTTP 429 từ Docker Hub, rồi `export` các biến `MINIO_IMAGE`, `POSTGRES_IMAGE`, `PYTHON_IMAGE` mà script in ra.

## 2. Deploy nền tảng (G1, G2)
Image build bằng **Cloud Build** (đúng amd64, kể cả khi chạy từ Mac Apple Silicon):
```bash
export REGISTRY=us-central1-docker.pkg.dev/$GCP_PROJECT/bdsp
export BUILD_WITH=cloudbuild USE_EXISTING_CLUSTER=1 MINIO_SIZE=250Gi    # MINIO_SIZE: đặt đúng ngay lần đầu, PVC không thu nhỏ được
bash infra/scripts/deploy.sh
bash infra/scripts/check-g1.sh && bash infra/scripts/check-g2.sh
```
Nếu build lỗi quyền, cấp cho service account của Cloud Build vai trò `Artifact Registry Writer`.

## 3. Serving (G4, G5) và dừng khi benchmark
```bash
bash infra/scripts/deploy-serving.sh && bash infra/scripts/check-g4.sh && bash infra/scripts/check-g5.sh
bash infra/scripts/serving.sh stop        # trước khi benchmark: Trino và Superset tốn RAM của node compute
```
Monitoring tự dựng (Prometheus/Grafana) **không bật** trên GKE mặc định; dùng Cloud Monitoring. Chỉ bật `deploy-monitoring.sh` khi cần ảnh Grafana và có đủ RAM.

## 4. Nạp dữ liệu
Downloader tự chạy trên node `storage` (xem `ingestion/k8s/download-job.yaml`), nên raw không đi qua mạng giữa node.
```bash
bash ingestion/run-download.sh 2024-01-10            # pilot 1 ngày, đối soát 5.048.176 event
```
Các bước curated và G6 theo [HANDOFF-G3.md](../../docs/HANDOFF-G3.md) và [dataset-scope.md](../../docs/schema/dataset-scope.md).

## 5. Thí nghiệm
```bash
export DRIVER_NODE=storage                            # driver không chiếm slot compute
# Scale-out vật lý: N node compute cho N executor (cần quyền resize pool)
NODE_SCALING=1 EXECUTORS="1 2 3" REPEATS=3 JOB=spark-jobs/analytics/repo_monthly_benchmark.py bash experiments/scale-out/run.sh
# Fault tolerance: kill pod rồi kill cả VM
EXECUTORS=2 ITERATIONS=6 bash experiments/fault-tolerance/run.sh
KILL_MODE=node EXECUTORS=2 ITERATIONS=6 bash experiments/fault-tolerance/run.sh
```
`JOB` của Hoàng nằm ở PR #3 (chưa merge vào main tại thời điểm viết). Thí nghiệm 1→2→4 executor trên 2 node: dùng `EXEC_REQUEST_CORES=0.7` và không bật `NODE_SCALING`.
Trước khi đo chính thức, đo băng thông đĩa MinIO (xem gcp-plan §2 mục 5) và allocatable của node: `kubectl describe node | grep -A6 Allocatable`.

## 6. Hết buổi / hết dự án
```bash
bash infra/gcp/stop.sh --yes        # pool về 0 node, giữ PVC (~$0,8/ngày cho 250 GB)
bash infra/gcp/start.sh --yes       # bật lại, MinIO/Postgres tự khởi động lại
```
Ghi mỗi lần bật/tắt/resize/xoá vào [docs/infra/gcp-log.md](../../docs/infra/gcp-log.md).
Khi mọi kết quả đã nằm trong repo: `bash infra/gcp/delete.sh --i-have-saved-results bdsp` (xoá toàn bộ dữ liệu).
Trial hết hạn khoảng đầu 03/2027: lấy xong kết quả trước giữa 02/2027.
