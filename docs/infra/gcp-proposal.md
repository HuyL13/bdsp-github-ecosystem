# Đề xuất: dùng GCP free trial ($300) cho G6 và thí nghiệm chính thức

Người đề xuất: **Hiếu**. Ngày: **09/12/2026**. Trạng thái: **chờ Huy và Hoàng đồng ý, chưa tạo cluster**.
Liên quan: [lan-plan.md](lan-plan.md) (PR #4), [lan-tasks.md](lan-tasks.md), [dataset-scope.md](../schema/dataset-scope.md).

## 1. Tóm tắt

Hiếu có tài khoản **Google Cloud free trial: $300, hạn 90 ngày**. Bản trial không tự trừ tiền thẻ: hết credit hoặc hết hạn thì tài nguyên bị dừng.

Đề xuất chia vai trò như sau:

| Môi trường | Dùng cho |
|---|---|
| **LAN 3 máy / kind** ([lan-plan.md](lan-plan.md)) | Dev, kiểm thử nhỏ |
| **GKE trên GCP** | G6 (nạp 30 ngày, ~150M event), thí nghiệm data-scale, scale-out, fault tolerance (W10–W11) |

Lý do:
- 3 máy cloud tách biệt thật, mạng ổn định. Không phải lo Wi-Fi, VM bridged, máy ARM, RAM laptop.
- Không tốn tiền mặt. Đúng nguyên tắc ở `lan-plan.md` §8: "credit cloud đủ điều kiện".
- Kế hoạch LAN vẫn giữ làm phương án dự phòng.

## 2. Hiện trạng đã kiểm tra (09/12/2026)

| Mục | Giá trị |
|---|---|
| Project ID | `secure-cipher-455318-j0` |
| Billing | Đã bật, gắn billing account trial |
| API đã bật | Compute Engine, Kubernetes Engine, Artifact Registry |
| Tài nguyên đang chạy | **Không có** (0 VM, 0 cluster), chưa phát sinh chi phí |
| Quota (đọc từ `gcloud`) | 32 vCPU toàn project; E2 ở `us-central1` 24 vCPU; ổ 4 TB; SSD 500 GB; 0 GPU |

Điều khoản trial ghi giới hạn **8 vCPU chạy đồng thời**, trong khi quota thực tế cao hơn. Đề xuất vẫn **giữ ≤ 8 vCPU**, vì credit mới là giới hạn thật.

## 3. Thiết kế cluster đề xuất

Dùng **GKE Standard**, zonal, `us-central1-a`. Đây là region rẻ; GH Archive cũng ở Mỹ.

| Node pool | Máy | Số node | Nhãn | Chạy |
|---|---|---|---|---|
| `storage` | e2-standard-2 (2 vCPU, 8 GB) | 1 | `bdsp/role=storage` | MinIO, Postgres (catalog), downloader |
| `compute` | e2-standard-2 | 2 khi bắt đầu, scale 0–3 | `bdsp/role=compute` | Spark driver/executor, Trino, Superset |

Tổng tối đa 4 node = 8 vCPU.

Tương thích với repo hiện tại:
- Nhãn `bdsp/role` giữ nguyên, nên manifest MinIO, Postgres, Spark, downloader không đổi selector.
- PVC dùng StorageClass mặc định của GKE, vì manifest không ghi `storageClassName`. MinIO đặt **250 Gi**, sửa `storage:` trong `infra/k8s/minio.yaml` **trước** lần deploy đầu.
- Node GKE là amd64, nên không có vấn đề image ARM.
- Image Spark/Superset đẩy lên **Artifact Registry** cùng region. Cần sửa tham chiếu image local trong `deploy.sh`, `smoke-iceberg.yaml`, `deploy-serving.sh`. Đây cùng là backlog existing-cluster trong `lan-plan.md` §5, nên sửa một lần dùng được cho cả GKE và k3s.

Thí nghiệm:
- **Scale-out**: resize pool `compute` 1 → 2 → 3 node. Đây là máy vật lý riêng, không phải nhiều executor trên một máy.
- **Fault tolerance**: kill executor pod (script hiện có), sau đó xoá hẳn một node compute. GKE tự tạo lại VM.
- **Storage** vẫn là single point of failure (1 node), giống thiết kế LAN.

## 4. Chi phí (ước lượng, xác nhận lại bằng billing thực tế sau khi tạo)

| Khoản | Ước lượng |
|---|---|
| 1 node e2-standard-2 | ~$0,07/giờ |
| Cluster đang chạy (3 node) | ~$0,20/giờ |
| Cluster tắt (pool về 0 node, còn ổ MinIO 250 GB) | ~$0,8/ngày |
| Phí quản lý GKE zonal | Free tier GKE thường miễn cho 1 cluster zonal; **cần xác nhận** |
| ~150 giờ chạy thật + ổ đĩa giữ 90 ngày | **~$100–150 / $300** |

Nếu để chạy 24/7 thì hết credit sau khoảng 45 ngày. Vì vậy có các quy tắc sau:
- **Hết buổi làm việc thì scale cả hai pool về 0.** Dữ liệu trên PVC vẫn còn.
- Có budget alert ở 25/50/80%.
- Mọi lệnh tạo, resize, xoá tài nguyên tốn tiền đều cần chủ tài khoản (Hiếu) duyệt.

**Hạn trial: 90 ngày, khoảng đầu tháng 03/2027.** Trước ngày hết hạn phải lấy kết quả thí nghiệm, log, báo cáo về repo. Tài nguyên sẽ bị dừng và có thể bị xoá sau khi trial kết thúc.

## 5. Cách truy cập cho cả nhóm

- Hiếu thêm Huy và Hoàng vào project qua IAM. Đề xuất role `Kubernetes Engine Developer` cho cả hai; thêm `Compute Viewer` nếu cần xem node.
  **Cần mỗi người gửi email Google** dùng để đăng nhập. Gửi riêng, không ghi vào repo.
- Mỗi người tự `gcloud auth login`, sau đó chạy `gcloud container clusters get-credentials bdsp --zone us-central1-a --project secure-cipher-455318-j0`.
- Không commit kubeconfig, key, Secrets. Credential nằm ở `~/.config/gcloud` và `~/.kube` trên máy từng người.

## 6. Kế hoạch triển khai (sau khi đồng ý)

| Bước | Việc | Người làm | Bằng chứng |
|---|---|---|---|
| 1 | Tạo cluster + 2 node pool, gắn nhãn, MinIO 250 Gi | Hiếu | `kubectl get nodes -L bdsp/role`, chi phí ngày đầu |
| 2 | Build và đẩy image Spark lên Artifact Registry; sửa script existing-cluster | Huy (Hiếu hỗ trợ) | PR + G1/G2 PASS trên GKE |
| 3 | Deploy serving (Trino, Superset), G4/G5 | Huy | G4/G5 PASS |
| 4 | Nạp 1 ngày (2024-01-10) end-to-end, đối soát 5.048.176 event | Hiếu + Hoàng | DQ report, query đối soát |
| 5 | Nạp đủ 30 ngày (G6), cohort 10M/50M/100M+, layout B | Hiếu | `docs/data-quality.md` cập nhật |
| 6 | Benchmark G7, data-scale, scale-out, fault | Hoàng + Huy | `experiments/*/results/` |
| 7 | Thu kết quả về repo, scale về 0 / xoá cluster trước hạn trial | Cả nhóm | |

## 7. Cần Huy và Hoàng trả lời

1. **Đồng ý dùng GKE cho G6 và thí nghiệm chính thức không?** LAN vẫn dùng để dev.
2. **Huy**: có muốn tự làm bước 2–3 (image registry, script existing-cluster) không? Có đồng ý GKE Standard thay cho k3s tự dựng trên VM không?
3. **Hoàng**: workload G7 (PR #3) có cần tài nguyên khác 3 × e2-standard-2 không, ví dụ RAM lớn hơn cho Trino?
4. Mỗi người gửi riêng email Google để Hiếu cấp quyền.
