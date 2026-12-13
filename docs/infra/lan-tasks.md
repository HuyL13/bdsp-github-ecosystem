# Phân công triển khai cụm LAN ba máy

Kế hoạch chuẩn: [lan-plan.md](lan-plan.md). Ngày lập: **03/12/2026**.
Trạng thái ban đầu: **chưa nghiệm thu cụm LAN**; các checkbox bên dưới chưa hoàn thành.
Mục tiêu chi phí: dùng ba máy sẵn có, Wi-Fi trước, không thuê cloud trả phí.

## Công việc trên GitHub

Kế hoạch đang review trong [PR #4](https://github.com/HuyL13/bdsp-github-ecosystem/pull/4).
Các issue triển khai độc lập, không tự đóng khi merge PR tài liệu:

| Phụ trách | Issue | Bắt đầu ngay |
|---|---|---|
| Huy (`HuyL13`) | [#5 — mạng và k3s L0–L3](https://github.com/HuyL13/bdsp-github-ecosystem/issues/5) | Kiểm kê, version, sửa existing-cluster |
| Hiếu (`Hepha4438`) | [#6 — Mac/native executor và G6](https://github.com/HuyL13/bdsp-github-ecosystem/issues/6) | Chip/RAM/disk/guest và image native |
| Hoàng (`hanog435`) | [#7 — analytics/dashboard/data-scale](https://github.com/HuyL13/bdsp-github-ecosystem/issues/7) | PR #3, workload và analytics local |

## Thứ tự phối hợp

```text
Cả nhóm: L0 kiểm kê + rubric + lịch chung
  → Huy: L1 mạng + k3s
  → Huy/Hiếu: L2 storage + image native + placement
  → Hiếu/Hoàng/Huy: L3 một ngày end-to-end
  → Hiếu/Hoàng: L4 hai ngày, bảy ngày
  → Hiếu G6 + Hoàng G7 → L5 dữ liệu đủ và thí nghiệm của Huy/Hoàng/Hiếu
```

Chưa qua gate thì tiếp tục công việc local độc lập bên dưới. PR tài liệu không
đánh dấu hạ tầng hoặc thí nghiệm hoàn thành; từng người bàn giao code và bằng
chứng qua PR, giữ tối thiểu một người khác review theo quy ước repo.

## Huy — Platform & Reliability

- [ ] Tổng hợp kiểm kê, xác nhận IP/mạng/lịch, đối chiếu yêu cầu số node trong đề gốc.
- [ ] Chốt Ubuntu VM/WSL khả dụng và phiên bản k3s/Kubernetes/Helm/Operator, không latest tự động.
- [ ] L1: đo guest-to-guest, throughput/retransmit; nghiệm thu overlay/DNS/Service và MinIO từ mỗi worker.
- [ ] PV trên đúng đĩa Huy, dung lượng thực, 200 Gi trước triển khai mới; không xóa PVC cũ.
- [ ] PR hỗ trợ existing cluster: preflight/build/image distribution/G2 smoke, context và timeout.
- [ ] Pin driver Hoàng, pin serving/operator/monitoring x86, spread executor theo job; overhead rõ ràng.
- [ ] Kiểm chứng RAM/disk đủ cho baseline hai executor và ghi placement trên hai máy.
- [ ] G1/G2/G4/G5 trên LAN, bàn giao kubeconfig/credentials riêng, không commit Secrets.
- [ ] Chạy executor scaling/fault sau G6/G7; xác nhận fault giữa stage đang chạy.
- [ ] Backup/restore và tài liệu bật/tắt cụm, không thay thế bằng teardown/xóa dữ liệu.

**Làm trước khi chờ máy:** sửa luồng existing-cluster và manifests trong nhánh Huy,
thử render/dry-run để bảo toàn kind dev. Chưa tự dựng lại cụm của thành viên khác.
**Bàn giao:** PR cấu hình/script + log L1/L2/G1/G2 + inventory placement/version.
**Review:** Hiếu kiểm tra storage/ARM; Hoàng chạy query/smoke đối soát.

## Hiếu — Ingestion, Data Modeling & Mac worker

- [ ] Ghi chip Intel/Apple Silicon, RAM vật lý, disk hiện tại, OS/hypervisor và budget VM.
- [ ] Chuẩn bị Ubuntu đúng kiến trúc, hỗ trợ Huy kiểm tra mạng guest/Mac và agent join.
- [ ] Build/custom Spark image native cùng commit; smoke trên Mac, ghi tag/digest và Python/Java/Spark.
- [ ] L3: ngày 10/01/2024, raw manifest + checksum + tham chiếu theo ngày độc lập.
- [ ] Kiểm tra rejects/duplicates/uniqueness theo phạm vi; chạy lại ngày không tạo dòng dư.
- [ ] L4: hai ngày rồi tuần G3; cập nhật kích thước raw/curated/snapshot và spill quan sát được.
- [ ] G6: 30 ngày mẫu đúng danh sách, cohort thực 10M/50M/100M+, snapshot chốt chung.
- [ ] Hai layout + bản storage-format đủ so sánh, tránh sao chép không cần thiết.
- [ ] Giữ snapshot thí nghiệm, phối hợp backup/restore trước maintenance.

**Làm trước khi chờ LAN:** xác nhận phần cứng, image native, manifest/cohort/reference
và thiết kế storage-format trên mẫu local; chưa tải full dataset vào Mac.
**Bàn giao:** PR ingestion/modeling nếu cần + reference CSV/manifest không Secrets
+ thống kê byte/rows/snapshot cho từng cohort.
**Review:** Huy storage/triển khai; Hoàng schema và query.

## Hoàng — Analytics, Serving & Data-scale

- [ ] Ghi budget VM/đĩa và hỗ trợ network/placement checks trên máy mình.
- [ ] Hoàn thành review/merge [PR #3](https://github.com/HuyL13/bdsp-github-ecosystem/pull/3)
  với người review; không coi job G7 trên main trước merge.
- [ ] Chốt query benchmark, commit, UTC, bot filter, khoảng ngày, count/checksum và snapshot.
- [ ] L3/L4: năm query + reconcile trên ngày/tuần, có ca xuyên tháng để kiểm tra nhóm repo/tháng.
- [ ] Xây Gold và dashboard/export; bật serving riêng với Spark nặng.
- [ ] Data-scale trên cohort Hiếu cung cấp, ít nhất ba application độc lập/cấu hình.
- [ ] Thu EXPLAIN/Spark UI/event log, scan/shuffle/spill và đo một tối ưu trước/sau.
- [ ] Không cộng distinct ngày thành tháng; không suy bốn tuần liên tục từ mẫu ngày thưa.
- [ ] Kiểm tra count/checksum sau fault cùng Huy; kiểm tra restore vào đích riêng.
- [ ] Báo cáo nêu Wi-Fi, phần cứng khác nhau, số node/executor thực, cache và single point of failure.

**Làm trước khi chờ LAN:** tiếp tục analytics/dashboard trên mẫu một ngày đã có;
chốt workload G7, không chạy lại ingestion đầy đủ trên ba laptop.
**Bàn giao:** PR analytics/dashboard + kết quả L3/L4/data-scale và phần báo cáo.
**Review:** Hiếu metric/schema/cohort; Huy hiệu năng và cấu hình.

## Checklist một buổi chạy chung

- [ ] Xác nhận đúng context, commit/image, IP, node Ready và dữ liệu đầu vào.
- [ ] Cắm nguồn, tắt sleep, dừng cụm dev/job nền tranh tài nguyên.
- [ ] Chọn ingestion/benchmark hoặc serving; cấu hình monitoring nhất quán.
- [ ] Ghi đủ RAM host/guest/pod, disk, Wi-Fi và vị trí executor.
- [ ] Lưu kết quả đã loại Secrets vào `experiments/lan/results/<run-id>/` khi có run thực.
- [ ] Cập nhật issue gate/owner/bước tiếp theo, không dùng kế hoạch thay bằng chứng.
- [ ] Kết thúc job, lưu/backup khi cần rồi shutdown guest đúng cách.

## Tiêu chí dừng và dự phòng miễn phí

Nếu guest/overlay không thông, custom ARM image chưa chạy được, thiếu disk hoặc
RAM gây OOM, ghi blocker ở issue đúng người; chưa nạp 30 ngày. Ưu tiên sửa cấu
hình, giảm đồng thời, mượn mạng/dây/máy lab. Mac chỉ làm client là phương án
phát triển tạm thời, không coi là worker thứ ba. Cloud credit có thể xem xét
nếu cần, nhưng mọi chi phí trả tiền cần quyết định riêng trước khi phát sinh.
