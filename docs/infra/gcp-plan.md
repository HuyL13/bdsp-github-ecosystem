# Kế hoạch tận dụng GCP trial ($300) cho G6 và thí nghiệm chính thức

Người soạn: **Huy** (rà soát đề xuất của Hiếu: [gcp-proposal.md](gcp-proposal.md), PR #9). Ngày: **09/12/2026**.
Trạng thái: **kế hoạch, chưa tạo cluster, chưa phát sinh chi phí**. Con số chi phí và dung lượng là ước lượng, phải đo lại ở bước pilot.

## 1. Quyết định đề nghị

| Môi trường | Dùng cho |
|---|---|
| **GKE (GCP trial)** | G6 (nạp 30 ngày), data-scale, scale-out, fault tolerance, đo chính thức W10–W11 |
| **kind trên máy Huy** | Phát triển và kiểm thử nhanh với 1 ngày dữ liệu |
| **LAN 3 máy (PR #4, #8)** | Phương án dự phòng. Giữ tài liệu, **dừng đầu tư thêm** (Lima/Mac, iperf3, k3s ba máy) cho đến khi GKE pilot xong |

Lý do: mạng và máy tách biệt thật, cùng cấu hình, không phụ thuộc Wi-Fi hay máy ARM. Đây là "working distributed system on Kubernetes/cloud" đúng yêu cầu đề.
Repo đã tách sẵn hai nhãn `bdsp/role=storage|compute`, nên manifest gần như không đổi.

## 2. Điều chỉnh so với đề xuất của Hiếu

| # | Vấn đề | Điều chỉnh |
|---|---|---|
| 1 | **Mac của Hiếu là arm64, node GKE là amd64.** `docker build` trên Mac ra image arm64, pod sẽ lỗi `exec format error`. | Build bằng **Cloud Build** (`gcloud builds submit`), hoặc `docker buildx build --platform linux/amd64`. Cloud Build còn tránh việc đẩy image ~1 GB qua Wi-Fi nhà. |
| 2 | **e2-standard-2 chỉ cấp được ~1,9 vCPU và ~5,5–6 GiB cho pod** (GKE giữ lại cho hệ thống). Trino 2 pod (limit 3 GiB mỗi pod) + Superset (1,5 GiB) + executor (~3 GiB) không vừa cùng lúc. | Khi chạy benchmark: `bash infra/scripts/serving.sh stop`, tắt monitoring tự dựng (dùng Cloud Monitoring có sẵn). Chỉ bật serving khi làm dashboard và query Trino. |
| 3 | **Giới hạn 8 vCPU chỉ cho tối đa 3 node compute** (1 storage + 3 compute). Ma trận 1→2→4 executor trên 4 node thì không đủ. | Scale-out chính: **1 → 2 → 3 node compute**, mỗi node 1 executor 1 core (máy vật lý riêng). Phụ: **1 → 2 → 4 executor** trên 2 node (2 executor/node, phải hạ `spark.kubernetes.executor.request.cores`). Ghi rõ lý do trong báo cáo. Chốt khi pilot đo allocatable thực. |
| 4 | **Driver chiếm 1 slot compute.** Với 3 node compute, chạy 3 executor thì driver không có chỗ. | Ghim driver lên node `storage` (còn dư ~2 GiB, CPU driver thấp). Cần kiểm tra khi pilot rằng driver không tranh MinIO làm méo số đo; nếu méo thì dùng 2 executor + driver trên node thứ 3. |
| 5 | **MinIO nằm trên một đĩa PD duy nhất**, tốc độ PD tăng theo dung lượng. Đường cong scale-out sẽ phẳng ra vì đĩa, không phải vì Spark. | Đo băng thông đĩa MinIO ở pilot (`mc support perf` hoặc `dd`/`fio`). Đưa số đo vào phần giải thích "vì sao không tuyến tính". Nếu quá thấp, đổi PVC sang `premium-rwo` (SSD) cho riêng MinIO. |
| 6 | **Vai trò IAM `Kubernetes Engine Developer` không đủ cho fault test.** Resize node pool và xoá VM cần quyền cao hơn. | Người chạy thí nghiệm (Huy) cần `Kubernetes Engine Admin` + `Compute Instance Admin (v1)`, hoặc Hiếu tự thực hiện bước resize/xoá VM theo lịch hẹn. Hoàng chỉ cần quyền Developer. |
| 7 | **Docker Hub giới hạn pull ẩn danh** theo IP; node GKE dùng chung dải IP NAT. Image `bitnamilegacy/minio*`, `python:3.11-slim`, Spark Operator có thể bị 429. | Mirror các image đó vào Artifact Registry một lần, hoặc tạo remote repository. Ghi tag/digest đã dùng. |
| 8 | **Nâng cấp tài khoản trial lên trả phí sẽ bắt đầu tính tiền thẻ.** | Không bấm "Activate/Upgrade". Đặt budget alert 25/50/80% (chỉ cảnh báo, không tự dừng). |

## 3. Cluster và chi phí

- GKE Standard, zonal, `us-central1-a`. Pool `storage`: 1 × e2-standard-2 (on-demand, **không dùng Spot**). Pool `compute`: 3 × e2-standard-2, nhãn `bdsp/role=compute`, resize thủ công 0–3 (tắt autoscaler để thí nghiệm lặp lại được). Boot disk `--disk-size 50`.
- MinIO PVC **250 Gi** (sửa `storage: 100Gi` thành `250Gi` trong `infra/k8s/minio.yaml` **trước** deploy lần đầu; PVC không thu nhỏ được).
- Mọi thứ cùng một zone, nên không có phí egress giữa các pod.

Ước lượng tính lại (giá on-demand tham khảo, **xác nhận lại bằng billing thực**):

| Khoản | Ước lượng |
|---|---|
| e2-standard-2 | ~$0,067/giờ/node; 4 node ~$0,27/giờ |
| 150 giờ cụm chạy | ~$40 |
| PVC MinIO 250 GB (pd-balanced) | ~$25/tháng, tính cả khi cụm tắt |
| Boot disk, pool về 0 node | Không tốn (đĩa bị xoá theo VM) |
| Tổng ~3 tháng | **~$110–130** |

Nhận xét: chi phí bị chi phối bởi **thời gian giữ dữ liệu**, không phải giờ chạy. Cho phép chạy lặp nhiều hơn (5 lượt thay vì 3 mỗi cấu hình) mà vẫn trong ngân sách. Mục tiêu nội bộ: **dùng ≤ $150**, lấy xong kết quả trước **giữa tháng 02/2027**, chừa 2–3 tuần đệm trước khi trial hết hạn (~đầu 03/2027).

## 4. Lộ trình (ngày tương đối từ lúc Hiếu đồng ý và cấp quyền)

| Ngày | Việc | Người | Bằng chứng (gate) |
|---|---|---|---|
| D0 | Hiếu trả lời câu hỏi ở mục 7 của proposal; cấp IAM cho Huy, Hoàng; đặt budget alert | Hiếu | |
| D1 | Tạo cluster + 2 pool + nhãn; script `infra/gcp/` (create, stop, start, delete) | Huy | `kubectl get nodes -L bdsp/role` |
| D1–2 | Sửa script cho cluster có sẵn: `SPARK_IMAGE`, `SUPERSET_IMAGE` lấy từ biến môi trường; thêm bước build qua Cloud Build; mirror image | Huy | PR; **G1, G2 PASS trên GKE** (`check-g1.sh`, `check-g2.sh`) |
| D2 | Trino + Superset, kiểm tra G4, G5; sau đó dừng serving | Huy | `check-g4.sh`, `check-g5.sh` |
| D3 | **Pilot:** nạp 1 ngày 2024-01-10, đối soát **5.048.176 event** với kết quả kind; đo allocatable, băng thông MinIO, chi phí ngày đầu | Hiếu + Huy | DQ report; số đo ghi vào `experiments/` |
| D4–5 | Nạp tuần 2024-01-10..16, kiểm tra chạy lại an toàn (MERGE) | Hiếu | `docs/data-quality.md` |
| D5–8 | **G6:** nạp đủ 30 ngày (~70 GB gz, ~150M event), cohort 10M/50M/100M, hai layout/format | Hiếu | snapshot Iceberg, số dòng khớp |
| D8–9 | G7 trên GKE: chạy lại benchmark của Hoàng, chốt query nặng | Hoàng + Huy | `repo_monthly_benchmark.py` chạy được trên cluster |
| D9–11 | Scale-out 1→2→3 node, mỗi cấu hình ≥ 3 lượt, mỗi lượt là một lần submit riêng | Huy | `experiments/scale-out/results/` |
| D11–12 | Fault tolerance: kill executor pod, kill driver (ghi kết quả), xoá một node compute; kiểm tra kết quả giống hệt | Huy | `experiments/fault-tolerance/results/` |
| D12–13 | Data-scale 10M/50M/100M+, storage-format (Parquet/ORC/… layout A/B) | Hiếu + Hoàng | `experiments/` |
| D13–14 | **Sao lưu kết quả về repo:** log, CSV, ảnh Spark UI, ảnh Grafana, số billing; dừng cụm | Cả nhóm | |
| D14+ | Dashboard Superset (chụp ảnh, export JSON); viết báo cáo, slide, demo | Hoàng + cả nhóm | |
| Hạn cuối | Xoá cluster, PVC, Artifact Registry sau khi mọi kết quả đã vào repo | Hiếu | billing = 0 |

Quy tắc vận hành:
- Hết buổi làm việc: `infra/gcp/stop.sh` (cả hai pool về 0 node). PVC và dữ liệu giữ nguyên.
- Lệnh tạo, resize, xoá tài nguyên có phí do người có quyền thực hiện; ghi vào nhật ký `docs/infra/gcp-log.md` (ai, lúc nào, lệnh gì).
- Không commit kubeconfig, key, mật khẩu. Không đưa email Google vào repo.
- Demo cuối: cần cụm bật trong buổi demo. Ngoài ra chuẩn bị bản **quay video và ảnh chụp** phòng khi trial hết hoặc cụm lỗi.

## 5. Việc cần làm trong repo (Huy)

1. `infra/gcp/create-cluster.sh`, `stop.sh`, `start.sh`, `delete.sh` (tham số: project, zone; không hard-code project ID).
2. `deploy.sh`, `deploy-serving.sh`, `submit-job.sh`, `smoke-iceberg.yaml`: lấy image từ biến môi trường, bỏ `kind load` khi `USE_EXISTING_CLUSTER=1`, `imagePullPolicy` phù hợp với registry. Việc này dùng chung cho k3s LAN.
3. `infra/k8s/minio.yaml`: PVC 250 Gi (có thể cho tham số hoá bằng biến khi deploy).
4. `infra/cluster/gke.md`: hướng dẫn dựng lại cho người khác (cũng là tài liệu setup cho báo cáo).
5. Thí nghiệm: `submit-job.sh` thêm tuỳ chọn ghim driver lên node storage; script fault thêm bước xoá node (cần `gcloud`).
6. Kiểm tra `experiments/*/run.sh` chạy được khi `kubectl` trỏ vào GKE (hiện đã dùng `kubectl` thuần, không phụ thuộc kind).

## 6. Rủi ro

| Rủi ro | Cách giảm |
|---|---|
| Hết credit hoặc hết hạn trước khi xong | Mục tiêu ≤ $150; dừng cụm sau mỗi buổi; hoàn tất lấy kết quả trước giữa 02/2027 |
| Kết quả scale-out phẳng do đĩa MinIO | Đo đĩa ở pilot, đổi sang SSD nếu cần, giải thích trong báo cáo |
| Executor bị OOM vì allocatable nhỏ | Tắt serving khi benchmark; executor 2 GiB heap, theo dõi `kubectl top` |
| Một người giữ quyền chi phí | Hai người có quyền Admin trên project (Hiếu và Huy), tránh phụ thuộc một tài khoản |
| Mất dữ liệu khi cluster/PVC bị xoá | Lưu manifest raw và kết quả trong repo; thử restore ở pilot; không xoá PVC khi chưa có bản sao kết quả |

## 7. Câu hỏi còn mở (cho Hiếu)

1. Hiếu có đồng ý cấp cho Huy `Kubernetes Engine Admin` + `Compute Instance Admin (v1)` không, hay Hiếu muốn tự thực hiện resize/xoá VM?
2. Xác nhận trên console: phí quản lý GKE zonal có được miễn (free tier) với tài khoản trial không, và giới hạn 8 vCPU thực tế áp dụng thế nào.
3. Hạn trial chính xác (ngày) và số dư credit hiện tại.
