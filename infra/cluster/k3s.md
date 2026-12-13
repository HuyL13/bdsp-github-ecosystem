# Triển khai k3s trên ba máy qua LAN/Wi-Fi

Phương án chính: **Huy storage/control-plane, Hoàng driver/compute, Hiếu compute**.
Không thuê cloud trả phí. [Kế hoạch đầy đủ](../../docs/infra/lan-plan.md) và
[phân công/nghiệm thu](../../docs/infra/lan-tasks.md) là tài liệu thực hiện.
Trạng thái ngày 03/12/2026: thiết kế đã rà soát, **chưa nghiệm thu cụm ba máy**.

## 1. Chuẩn bị Linux và mạng — L0/L1

Mỗi máy chạy một guest Ubuntu đúng kiến trúc CPU hoặc Linux native. Windows
VM bridge/external switch và Mac VM bridge phải được kiểm tra **qua Wi-Fi thực**;
không coi NAT/Shared/WSL localhost là kết nối đa máy. WSL2 mirrored có thể dùng
nếu được hỗ trợ và qua cùng phép thử. Không chạy ba cụm kind rồi coi là một cụm.

Huy ghi IP Linux/NIC, phiên bản k3s được chọn và kiểm tra CIDR không chồng LAN/VPN.
Chỉ mở các cổng cần thiết trong nhóm: TCP 6443, UDP 8472 nếu dùng Flannel VXLAN,
TCP 10250 khi cần metrics; SSH giới hạn cho người quản trị. Chứng minh guest,
pod overlay, DNS/Service và MinIO từ từng worker; xem checklist L1 trong kế hoạch.

## 2. Cài server/agent — Huy điều phối

Các lệnh sau minh họa **sau khi L0 đã chốt phiên bản và IP**, chạy trong Linux.
Chạy từ shell quản trị có quyền root trên guest đích (ví dụ `sudo -i`).
Thay biến bằng giá trị thực; không chạy mù trên máy đang chứa cụm/data cần giữ.
Token/kubeconfig gửi riêng, không lưu vào Git, shell log chia sẻ hoặc issue.

Server Huy (đặt `K3S_VERSION`, `HUY_NODE_IP`, `LAN_IFACE` trước):

```bash
: "${K3S_VERSION:?Chot phien ban k3s truoc khi cai}"
: "${HUY_NODE_IP:?IP Linux server tren LAN}"
: "${LAN_IFACE:?NIC Linux dung cho LAN}"
curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="$K3S_VERSION" sh -s - server \
  --node-name bdsp-huy --node-ip "$HUY_NODE_IP" --flannel-iface "$LAN_IFACE" \
  --disable traefik --write-kubeconfig-mode 600
```

Agent Hoàng/Hiếu (thêm `NODE_NAME`, `NODE_IP`, `K3S_TOKEN` riêng tư):

```bash
: "${K3S_VERSION:?Dung cung phien ban voi server}"
: "${HUY_NODE_IP:?IP Linux server tren LAN}"
: "${LAN_IFACE:?NIC Linux dung cho LAN}"
: "${NODE_NAME:?bdsp-hoang hoac bdsp-hieu}"
: "${NODE_IP:?IP Linux agent tren LAN}"
: "${K3S_TOKEN:?Nhan token rieng tu Huy}"
curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="$K3S_VERSION" \
  K3S_URL="https://$HUY_NODE_IP:6443" K3S_TOKEN="$K3S_TOKEN" sh -s - agent \
  --node-name "$NODE_NAME" --node-ip "$NODE_IP" --flannel-iface "$LAN_IFACE"
```

Huy lấy token từ server một cách riêng tư; kubeconfig gốc chỉ root đọc được.
Khi cấp kubeconfig client, dùng file quyền hạn chế và endpoint server được chứng
chỉ TLS chấp nhận; không dùng `insecure-skip-tls-verify` để bỏ kiểm tra.

## 3. Storage, image và nhãn — L2

Trước tạo PVC: Huy chuẩn bị đường local-path PV trên disk guest nằm ở ổ đủ dung
lượng; đo mount và dung lượng thực. MinIO yêu cầu 200 Gi, chừa headroom cho OS,
image, snapshot/compaction. Không patch `volumeClaimTemplates` rồi xóa StatefulSet
đang có dữ liệu; migration cần backup/kế hoạch riêng.

Nhãn cơ sở (dùng kubeconfig của đúng cụm LAN):

```bash
kubectl get nodes -o wide
kubectl label node bdsp-huy bdsp/role=storage --overwrite
kubectl label node bdsp-hoang bdsp-hieu bdsp/role=compute --overwrite
kubectl label node bdsp-hoang bdsp/driver=true bdsp/serving=true --overwrite
```

Hai nhãn bổ sung là mục tiêu cho selector riêng; **script hiện tại chưa dùng
chúng**. Huy sửa driver/executor scheduling, serving/operator placement và RAM
overhead theo backlog trước L2 PASS. Kiểm tra executor thực sự chạy ở cả hai máy.

Spark custom image phải chạy native amd64/arm64 nếu Mac là Apple Silicon. Có
thể dùng multi-platform registry hoặc import image native vào containerd từng
node; không dùng `kind load` cho k3s. Nếu import, phải có đúng tag ứng dụng tham
chiếu trên mọi node có thể chạy pod tương ứng. Ghi commit và digest từng platform.

## 4. Deployment chưa phải một lệnh hoàn chỉnh trên k3s

`USE_EXISTING_CLUSTER=1` hiện chỉ bỏ tạo kind/`kind load`; nó **chưa** bỏ yêu cầu
Docker/kind trong preflight và chưa tự phân phối custom image. G2 smoke và
Superset vẫn tham chiếu image local cố định; serving có thể bị schedule lên Mac.
Không copy cấu hình kind rồi đánh dấu đã sẵn sàng k3s.

Huy hoàn thành và review PR sửa các điểm trên, sau đó bàn giao lệnh deployment
cụ thể cùng context, phiên bản, image và storage profile. Khi luồng đó đã được
kiểm chứng, chạy G1/G2 trên LAN rồi G4/G5; không thay bằng kết quả kind trước đây.

## 5. Nạp dữ liệu và sử dụng

Qua L2 mới thử ngày UTC 10/01/2024, rồi hai ngày, tuần G3, 30 ngày mẫu. Hiếu giao
manifest/reference/DQ, Hoàng đối soát query; Huy ghi placement/RAM/đĩa/network.
Tắt serving khi parse/benchmark, bật riêng cho SQL/dashboard. Chạy thử native
trên Mac trước tăng executor hoặc dữ liệu.

Giữ máy Huy khi lake đang dùng, cả ba máy khi chạy hai compute node. Sao lưu
warehouse và catalog nhất quán, kiểm tra restore vào đích riêng. Không dùng
`teardown.sh` dev để dọn LAN và không xóa dữ liệu thành viên khác.

Nguồn, nghiệm thu, chi phí và giới hạn fault/scale-out: [lan-plan.md](../../docs/infra/lan-plan.md).
