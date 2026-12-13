# Cụm LAN ba máy — kế hoạch triển khai tiết kiệm

Ngày rà soát: **03/12/2026**. Chủ hạ tầng: **Huy**; dữ liệu và Mac: **Hiếu**;
analytics/đối soát: **Hoàng**. [Bảng việc và nghiệm thu](lan-tasks.md).

## 1. Quyết định và mức độ kiểm chứng

Ưu tiên **ba máy sẵn có, cùng LAN/Wi-Fi, một cụm k3s**, không thuê cloud trả phí.
Mỗi người tiếp tục phát triển bằng mẫu nhỏ local; full dataset chỉ nạp một lần
vào cụm chung. Không ghép ba cụm kind độc lập thành cụm phân tán.

**Kết luận rà soát: khả thi về thiết kế, chưa xác nhận hoạt động trên ba máy.**
Chỉ chuyển sang nạp lớn sau khi các gate L0–L3 dưới đây có bằng chứng.
Tài liệu này không phải cấu hình đã triển khai hoặc kết quả benchmark LAN.

| Đã kiểm tra | Kết quả / giới hạn |
|---|---|
| Hạ tầng hiện có | k3s + MinIO + JDBC catalog + Spark + Trino phù hợp; không cần thêm HDFS/Kafka/NoSQL |
| Máy Huy | [Kiểm kê trước đây](decisions.md): ~32 GB RAM, D còn ~298 GB; cần đo lại |
| Máy Hoàng | [PR #3](https://github.com/HuyL13/bdsp-github-ecosystem/pull/3) có báo cáo một ngày 5.048.176 event, hai executor 2 GB; chưa merge tại lúc rà soát |
| Mac của Hiếu | Đã chạy tuần G3 local theo [bàn giao](../HANDOFF-G3.md); chip/RAM/đĩa hiện tại chưa được xác nhận; Docker cấp 12 GB không phải tổng RAM vật lý |
| Image nền Spark | Registry Docker Hub ngày rà soát trả `linux/amd64` và `linux/arm64` cho `apache/spark:3.5.7-scala2.12-java17-python3-ubuntu` |
| MinIO và client | Registry trả cả hai kiến trúc cho `bitnamilegacy/minio:2025.7.23` và `bitnamilegacy/minio-client:2025.7.21` |
| Image dự án | Chưa build/chạy thử bản ARM64 của image custom; hỗ trợ của base image chưa đủ chứng minh custom image chạy được |
| Wi-Fi/VM | Chưa đo kết nối giữa guest Linux, pod-to-pod, DNS/Service, MTU hoặc throughput |

Không suy ra các gate của cụm LAN đã PASS từ kết quả kind trên máy cá nhân.
Phạm vi 30 ngày, schema và phân công gốc giữ theo [dataset-scope](../schema/dataset-scope.md)
và [workflow](../WORKFLOW.md).

## 2. Topology và ngân sách tài nguyên

```mermaid
flowchart LR
    H["Huy: Linux VM x86-64\nk3s server + MinIO + Postgres"]
    O["Hoàng: Linux VM x86-64\nk3s agent + Spark driver/executor"]
    D["Hiếu: Linux VM native architecture\nk3s agent + Spark executor"]
    H <-->|LAN / Wi-Fi| O
    H <-->|LAN / Wi-Fi| D
    O <-->|Spark shuffle / RPC| D
```

| Node name dự kiến | Linux guest | Vai trò / nhãn hiện có | Mục tiêu cấp VM, chưa phải số đo |
|---|---|---|---|
| `bdsp-huy` | Ubuntu x86-64 | `bdsp/role=storage` | 4 vCPU, RAM 8–12 GiB, storage thực trống ~250 GiB |
| `bdsp-hoang` | Ubuntu x86-64 | `bdsp/role=compute` | 4 vCPU, RAM 10–12 GiB, đĩa trống 40–60 GiB cho image/spill |
| `bdsp-hieu` | Ubuntu x86-64 nếu Intel; ARM64 nếu Apple Silicon | `bdsp/role=compute` | 2–4 vCPU, RAM ưu tiên 6–8 GiB, đĩa trống 20–30 GiB cho image/spill |

Chừa RAM cho host; không bật thêm cụm kind/Docker Desktop dev song song với VM
nếu gây tranh RAM. Không thay đổi/xóa cụm dev/PVC hiện có để dựng LAN.
Nếu Mac chỉ cấp được VM 4 GiB, chỉ pilot một executor nhỏ và đo; không cam kết
parse/full benchmark 2 GiB executor sẽ ổn. Hiếu xác nhận quota guest và disk thực.

Baseline: **2 executor, mỗi máy compute 1 executor**, mỗi executor 1 core/2 GiB
heap. Huy đặt rõ overhead, gợi ý executor **1 GiB** và driver **512 MiB** rồi
kiểm tra resource requests/limits sinh ra: một executor dự kiến ~3 GiB, driver
1 GiB heap dự kiến ~1,5 GiB. Heap không phải toàn bộ RAM pod.

Mac chỉ chạy executor và thành phần hệ thống cần thiết; driver, Spark Operator,
Trino, Superset và monitoring cần đặt có chủ đích trên node Windows/Linux x86-64.
Một executor trên Mac là đủ để máy này đóng góp tính toán; chưa bật bốn executor
trước khi cả hai worker đủ RAM/đĩa và job không spill quá mức.

## 3. L0 — kiểm kê, môi trường Linux và yêu cầu đề gốc

Mỗi người điền bằng số đo hiện tại vào issue của mình: CPU/kiến trúc, RAM host,
disk trống, OS, phiên bản hypervisor/WSL, RAM/vCPU/disk dành cho Linux, loại Wi-Fi
và thời gian có thể cùng bật máy. Không dùng số cũ như cấu hình đã xác nhận.

Windows ưu tiên Ubuntu VM có IP LAN hai chiều; WSL2 mirrored chỉ dùng khi host
hỗ trợ và qua L1. Không khẳng định WSL2 NAT mặc định hoạt động như bridged VM.
Mac dùng Ubuntu đúng kiến trúc CPU qua hypervisor sẵn có/phù hợp. Với UTM,
bridge trên Wi-Fi có thể cần cấu hình bổ sung; Shared/NAT không mặc nhiên cho
phép các guest ở máy khác truy cập vào. Không mua phần mềm VM trước pilot.

Huy chọn, ghi và ghim một phiên bản k3s/Kubernetes cùng Helm/Operator tương thích
qua pilot; không cài mặc định `latest` riêng ở từng máy. Các node dùng cùng
phiên bản k3s. Kubernetes có thể tạo nhiều node trên một máy nhưng không biến
chúng thành nhiều máy vật lý.

Cả nhóm đối chiếu **đề gốc/rubric**: ba máy hiện có cho một storage/control-plane
và hai compute node. Nếu đề bắt buộc bốn compute node, bốn executor trên hai
node không đáp ứng. Ghi yêu cầu và phương án được chấp nhận trước đo chính thức;
không tự giảm yêu cầu đề hoặc giả định bắt buộc thuê cloud.

## 4. L1 — nghiệm thu mạng trước khi tải dữ liệu

Ưu tiên Wi-Fi/router có sẵn, cùng nơi, không dùng guest/client isolation.
Đặt DHCP reservation hoặc IP guest ổn định, hostname riêng. IP ví dụ
`192.168.1.10/11/12` chỉ minh họa; chọn theo LAN thực, tránh trùng địa chỉ.
Kiểm tra LAN/VPN không chồng CIDR pod/service (k3s mặc định
`10.42.0.0/16`, `10.43.0.0/16`).

| Luồng | Cần kiểm tra / giới hạn firewall |
|---|---|
| Quản trị | TCP 22 tới Linux nếu dùng SSH, chỉ từ máy nhóm |
| Join/API | Agent → server TCP 6443; client quản trị được phép |
| Flannel mặc định | UDP 8472 hai chiều giữa IP Linux node; không mở ra Internet |
| Metrics/kubelet | TCP 10250 giữa các node theo nhu cầu |
| Pod overlay | Pod ở Hoàng ↔ pod ở Hiếu và pod storage; DNS và ClusterIP Service |

TCP port-forward/SSH tunnel tới API không thay thế UDP overlay và kết nối pod.
Không mở mọi cổng ra Internet, không tắt toàn bộ firewall để vượt kiểm tra.
Chọn đúng NIC/IP guest cho `--node-ip`/`--flannel-iface` nếu có nhiều interface.

Bằng chứng L1 tối thiểu (Huy điều phối, cả ba hỗ trợ):

1. Linux guest ở mỗi máy truy cập được guest hai máy còn lại, không chỉ host ping.
2. Đo `iperf3` hai chiều: storage↔từng worker và worker↔worker, 3 lượt/đường
   (~30 giây/lượt), ghi Mbit/s/retransmit, thời điểm, guest/host và điều kiện mạng.
3. Sau khi join k3s: 3 node Ready, hai agent schedulable; pin pod kiểm tra vào
   từng node, chạy TCP/UDP overlay, DNS và đọc/ghi object MinIO từ **cả hai worker**.
4. Chuyển object thử cỡ 128 MiB, đối chiếu checksum, lặp 3 lượt từ mỗi worker;
   không lẫn với kết quả GH Archive. Kiểm tra payload lớn để phát hiện MTU.
5. Chạy pilot liên tục ít nhất 30 phút không có node flap/timeout/restart bất thường.

Throughput là điều kiện lập lịch, không đặt một ngưỡng giả làm yêu cầu của Spark.
Ví dụ lý tưởng: 14 GB qua 50 Mbit/s mất ~37 phút, qua 100 Mbit/s ~19 phút;
thực tế còn overhead, chia sẻ airtime và shuffle. Không suy thời gian job từ
phép chia đó hoặc nhân 70 GB raw cho mọi query curated.

Nếu L1 không qua: kiểm tra isolation, firewall, bridge/mirrored, NIC và MTU;
thử mạng/router sẵn có khác. Chỉ cân nhắc mượn dây/adapter sau khi xác định nút
thắt. Nếu vẫn không được, giữ local nhỏ, ghi blocker trong issue; cloud miễn phí
hoặc mượn máy lab chỉ là dự phòng, không tự bật dịch vụ trả phí.

## 5. L2 — storage, images và scheduling

### Storage trên Huy

- Gắn virtual disk nằm trên ổ đủ dung lượng (dự kiến D) vào guest Linux; dùng
  filesystem Linux cho data, kiểm tra `df -h`, mount và đường chứa local-path PV.
  Repo ở D không chứng minh VM disk, Docker disk hay PV ở D.
- Huy cấu hình storage path trước tạo PVC; PVC MinIO 200 Gi, node có đủ dung
  lượng thực (~250 GiB trống là mục tiêu). local-path không bảo đảm quota 200 Gi.
- Bảo đảm local-path gắn PV với đúng node. Không tăng `volumeClaimTemplates`
  trên StatefulSet/PVC đang dùng bằng cách xóa tạo lại; nếu đã có data phải lập
  kế hoạch migration/backup riêng. Không xóa dữ liệu dev để lấy dung lượng.
- ~105 GB là ước lượng data; còn image, logs, snapshot, compaction. Đo đĩa sau
  mỗi mốc và giữ headroom trước khi nạp tiếp. Worker dùng đĩa riêng cho spill.

### Image và môi trường đa kiến trúc

Base Spark đã thấy cả amd64/arm64 trên registry, nhưng cần **build và smoke test
custom image** từ cùng commit cho từng kiến trúc. Dùng registry mà nhóm đã có
quyền hoặc import image native vào containerd từng node; không cần registry trả phí.
Với registry: dùng tag chung có manifest list cho amd64/arm64 hoặc cấu hình image
driver/executor riêng tương thích Spark Operator. Ghi tag/digest từng nền tảng.

Pin driver trên Hoàng x86-64, executor chạy native trên cả hai worker. Kiểm tra
Spark/Java/Python và dependency nhất quán giữa driver/executor; chạy kết quả
đối soát trên cả hai. Không dùng emulation x86 trên Apple Silicon để làm số đo
hiệu năng chính. Những image khác chưa chứng minh ARM64 thì đặt trên node x86-64.

### Những việc repo hiện tại chưa hỗ trợ đầy đủ — Huy phải sửa qua PR

| Chỗ cần sửa | Hiện tại | Điều kiện bàn giao |
|---|---|---|
| [`_env.sh`](../../infra/scripts/_env.sh) | `preflight` bắt buộc Docker, kind và RAM Docker ngay cả existing cluster | Tách nhu cầu build/client và runtime; quản trị k3s không phụ thuộc daemon Docker local |
| [`deploy.sh`](../../infra/scripts/deploy.sh) | existing cluster vẫn build Docker, chỉ in lời nhắc push | Luồng phân phối image thực sự hoạt động trước smoke; ghim phiên bản và context cụm |
| [`check-g2.sh`](../../infra/scripts/check-g2.sh), [`smoke-iceberg.yaml`](../../infra/spark/apps/smoke-iceberg.yaml) | Smoke dùng image local hardcoded | Smoke dùng image/tag đã phân phối, driver/executor đúng node |
| [`submit-job.sh`](../../infra/scripts/submit-job.sh) | Driver/executor đều chỉ chọn `bdsp/role=compute` | Thêm selector riêng cho driver và kiểm soát phân bố executor, overhead, timeout có giới hạn |
| [`deploy-serving.sh`](../../infra/scripts/deploy-serving.sh) + manifests serving | Superset local image hardcoded; serving có thể vào Mac | Image sẵn trên node đích; Trino/Superset chỉ trên Hoàng hoặc node x86 đủ RAM |
| [`operator-values.yaml`](../../infra/spark/operator-values.yaml) và monitoring | Chưa pin kiến trúc/node | Controller/webhook và thành phần nặng ở node phù hợp, tính RAM requests/limits |
| [`check-g1.sh`](../../infra/scripts/check-g1.sh) | Một client roundtrip, không chứng minh cả hai worker | Bổ sung bằng chứng per-node và trạng thái schedulable/Ready, giữ tương thích kiểm tra dev |

Giữ nhãn `bdsp/role=storage|compute`; thêm nhãn riêng ví dụ `bdsp/driver=true`,
`bdsp/serving=true` trên Hoàng. Không dùng một key role có hai giá trị cùng lúc.
Spread executor theo hostname và nhãn job, vẫn cho phép tối đa hai executor/node
khi đủ RAM; không dùng hard anti-affinity một executor/node rồi yêu cầu bốn
executor trên hai node. Quan sát placement thực, không coi preference là bảo đảm.
Các thay đổi này là **backlog triển khai**, tài liệu này chưa áp dụng chúng.

## 6. L3–L5 — nghiệm thu theo quy mô

| Gate LAN | Nội dung | Bằng chứng / người giao |
|---|---|---|
| L0 | Kiểm kê đủ, lịch chung, phiên bản, đối chiếu đề gốc | Issue ba người; Huy tổng hợp |
| L1 | Guest network, 3 node Ready, overlay/DNS/MinIO qua hai worker | Huy, Hiếu/Hoàng cùng kiểm tra |
| L2 | PV đúng đĩa, image native, pin/spread, RAM overhead | Huy; Hiếu xác nhận executor native trên Mac |
| L3 | 1 ngày UTC 2024-01-10, G1/G2/G4/G5 trên LAN, đối soát analytics | Hiếu ingestion/DQ, Hoàng query, Huy hạ tầng |
| L4 | 2 ngày rồi tuần 10–16/01; chạy lại ngày không tăng dòng ngoài dự kiến | Hiếu/Hoàng; log tài nguyên và placement của Huy |
| L5 | 30 ngày mẫu, cohort G6, snapshot chung, backup/restore, thí nghiệm | Cả nhóm theo phân công |

Ngày 10/01 tham chiếu 5.048.176 event; tuần G3 ~33,7M, phải đối soát kết quả thực.
30 ngày là hợp 7 ngày 10–16/01 với ngày 10/24 mỗi tháng 2024, loại trùng 10/01;
không tải 30 ngày liên tiếp hoặc tải lại mọi ngày cho mỗi cohort.

Hiếu giữ raw nén, xử lý từng ngày bằng parser có schema tường minh; ghi manifest,
reject/duplicate, uniqueness theo phạm vi, số dòng từng ngày và byte từng lớp.
Idempotence parser theo ngày không tự chứng minh uniqueness toàn bộ cohort.
Mốc 10M/50M/100M+ dùng số dòng thực, có thể chọn ngày/view thay vì nhân bản toàn
bộ bảng; các bản storage-format/layout là đầu vào thí nghiệm được quản lý riêng.

Hoàng dùng query/benchmark được review trong [PR #3](https://github.com/HuyL13/bdsp-github-ecosystem/pull/3)
sau khi merge hoặc chốt commit cụ thể được cả nhóm chấp nhận. Tài liệu không
giả định job đó đã nằm trên main. Không cộng distinct actor/repo theo ngày để
suy distinct tháng; dashboard ưu tiên Gold, benchmark giữ workload đã thống nhất.
Mẫu ngày thưa cả năm không đủ tính tăng trưởng so bốn tuần liên tục.

## 7. Đo hiệu năng và chịu lỗi có thể kết luận được

- Mỗi cấu hình ít nhất **3 SparkApplication độc lập**; chốt query/commit, snapshot,
  cohort, UTC/bot filter, tài nguyên, cache và monitoring. Ghi input rows, byte scan,
  shuffle read/write, spill, runtime job/query, count/checksum và placement.
- Executor scaling: 1 → 2; 4 chỉ khi RAM/đĩa đủ. Ghi số máy compute thực và cấu
  hình không đồng nhất; không gọi bốn executor trên hai máy là bốn worker vật lý.
  Nếu so máy yếu/mạnh, đo baseline riêng; không quy hết khác biệt CPU/ARM cho mạng.
- Theo dõi mạng Wi-Fi trong buổi đo, chạy lặp và báo độ dao động. Scale-out chậm
  hơn vẫn là kết quả hợp lệ nếu phân tích được network/shuffle/skew/bottleneck storage.
- Fault baseline đầu tiên: **kill executor pod**, giữ driver/storage. Script
  [`fault-tolerance/run.sh`](../../experiments/fault-tolerance/run.sh) hiện kill
  sau khi thấy một dòng BENCH; phải xác nhận stage/task đang chạy tại lúc kill,
  tránh kill giữa iteration hoặc sau job đã xong. Thu log recovery và đối soát.
- Thử mất compute node là thí nghiệm riêng, chỉ sau khi pin driver ở Hoàng:
  tạm ngắt agent/VM Hiếu, giữ cả máy Huy và Hoàng. Ghi thời gian phát hiện/recovery,
  khả năng reschedule do còn RAM và pod/PVC behavior; không hứa phục hồi tức thời.
- MinIO/Postgres/control-plane trên Huy là **single point of failure**. Không
  tuyên bố HA storage hoặc mất máy nào cũng chịu được; không kill Huy trong
  thí nghiệm compute. Backup không phải replication/HA.

Chế độ vận hành: ingestion/benchmark tắt Trino + Superset; serving bật sau khi
job nặng kết thúc. Monitoring nhẹ/Spark UI/event log phải đáp ứng chỉ số cần đo;
nếu rubric yêu cầu Prometheus/Grafana, Huy cấp budget và bật nhất quán giữa các run.

## 8. Sao lưu, lịch làm việc và chi phí

Máy Huy phải bật khi dùng lake; ba máy cùng bật khi thí nghiệm hai compute node.
Chốt từng buổi chạy, không yêu cầu laptop phục vụ 24/7. Tắt sleep khi chạy, tắt
job/serving và shutdown guest đúng cách khi kết thúc; không dùng teardown dev
để dọn cụm LAN. Dừng ghi khi backup catalog + warehouse để có bản nhất quán.

Hiếu/Huy tạo inventory backup gồm raw manifest/checksum và URL nguồn, warehouse
Iceberg đầy đủ metadata/data, dump PostgreSQL/catalog/Superset nếu dùng, image
digest, config và phiên bản. Bí mật/kubeconfig chuyển riêng, không đưa vào Git,
log hoặc issue. Hoàng kiểm tra khôi phục một bảng và query trong đích thử riêng;
không restore đè lake đang dùng. Có thể giữ backup curated (~14 GB ước lượng)
trên máy Hoàng, raw tái tải từ nguồn theo manifest nếu còn khả dụng; không coi
nguồn bên ngoài là backup bảo đảm vĩnh viễn.

Ngân sách mặc định: **0 tiền thuê cloud**, tận dụng router/Wi-Fi/phần mềm sẵn có.
Điện ví dụ tổng 300 W × 100 giờ = 30 kWh; đây là giả định, nhân đơn giá điện thực.
Không mua SSD/adapter trước kiểm kê và pilot. Nếu thiếu tài nguyên: hạ concurrency,
chạy theo đợt, mượn thiết bị/máy lab; chỉ xem xét credit cloud đủ điều kiện sau đó.
Mọi lựa chọn phát sinh trả phí phải có quyết định riêng của nhóm/người dùng.

## 9. Nguồn kỹ thuật và kiến thức áp dụng

Nguồn chính thức, kiểm tra ngày 03/12/2026:

- [K3s requirements / ports / architectures](https://docs.k3s.io/installation/requirements).
- [Flannel networking / interface selection](https://docs.k3s.io/networking/basic-network-options).
- [Microsoft WSL networking](https://learn.microsoft.com/en-us/windows/wsl/networking).
- [UTM network modes: Wi-Fi bridge có thể cần cấu hình thêm](https://docs.getutm.app/settings-qemu/devices/network/network/).
- [Spark 3.5.7 Kubernetes: local disk, resources, selectors](https://spark.apache.org/docs/3.5.7/running-on-kubernetes.html).
- [Docker multi-platform images](https://docs.docker.com/build/building/multi-platform/).
- [Spark SQL tuning / AQE](https://spark.apache.org/docs/3.5.7/sql-performance-tuning.html).
- [Iceberg 1.10 maintenance / snapshots](https://iceberg.apache.org/docs/1.10.0/maintenance/).

Áp dụng slide: Hadoop/MapReduce → task song song và chi phí shuffle; file systems/HDFS
→ I/O, compression, Parquet và locality; Spark → partition/lineage/persistence;
Presto → pushdown và query riêng với ETL; CAP/Dynamo/NoSQL → đánh đổi HA và chọn
storage theo workload; Kafka → chỉ thêm nếu có yêu cầu stream thực. Kiến thức
không buộc cài mọi công nghệ và không thay thế rubric gốc.
