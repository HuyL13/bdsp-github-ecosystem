# Triển khai lên nhiều máy thật bằng k3s

`kind` chạy mọi node trên **một** máy, chỉ dùng để phát triển. Để chạy thí nghiệm scale-out và fault tolerance cho báo cáo, nên dùng cụm nhiều máy (máy của 3 thành viên trong cùng mạng LAN, hoặc 3 VM cloud).

## 1. Máy server (control-plane)

```bash
curl -sfL https://get.k3s.io | sh -s - server --disable traefik --write-kubeconfig-mode 644
sudo cat /var/lib/rancher/k3s/server/node-token        # token để các máy khác join
```

## 2. Các máy agent (worker)

```bash
curl -sfL https://get.k3s.io | K3S_URL=https://<IP-server>:6443 K3S_TOKEN=<token> sh -
```

> Máy Windows: chạy k3s trong WSL2 Ubuntu hoặc một VM Linux, với mạng bridged để các máy thấy nhau.

## 3. Gắn nhãn node

```bash
kubectl label node <node-lưu-trữ> bdsp/role=storage
kubectl label node <node-tính-1> <node-tính-2> bdsp/role=compute
```

## 4. Đưa image Spark lên cụm

kind dùng `kind load`; k3s cần registry. Hai cách:

- **Docker Hub / GHCR** (đơn giản):
  ```bash
  docker tag bdsp/spark:3.5.7-iceberg1.10.0 ghcr.io/<user>/bdsp-spark:3.5.7-iceberg1.10.0
  docker push ghcr.io/<user>/bdsp-spark:3.5.7-iceberg1.10.0
  ```
  rồi sửa `image:` trong `infra/spark/apps/*.yaml`.
- **Import trực tiếp** vào từng node: `docker save ... | sudo k3s ctr images import -`.

## 5. Deploy

> **Dung lượng MinIO:** toàn bộ phạm vi dữ liệu cần khoảng 105 GB (`docs/schema/dataset-scope.md`). Trên cụm thí nghiệm, **trước lần deploy đầu tiên** sửa `storage: 100Gi` thành `200Gi` trong `infra/k8s/minio.yaml` (StatefulSet không cho đổi `volumeClaimTemplates` sau khi tạo). StorageClass `local-path` không tự giới hạn dung lượng, nên node lưu trữ phải thật sự còn ≥ 200 GB đĩa trống.

```bash
export KUBECONFIG=~/k3s.yaml           # copy từ /etc/rancher/k3s/k3s.yaml, sửa IP server
USE_EXISTING_CLUSTER=1 bash infra/scripts/deploy.sh
bash infra/scripts/check-g1.sh && bash infra/scripts/check-g2.sh
```

k3s có sẵn StorageClass `local-path` nên `volumeClaimTemplates` của MinIO/Postgres chạy không cần sửa.
