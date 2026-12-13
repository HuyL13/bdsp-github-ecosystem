# Thứ tự làm việc và phụ thuộc giữa các thành viên

## Cập nhật cụm chung ngày 03/12/2026

Ưu tiên ba máy sẵn có qua LAN/Wi-Fi, **không thuê cloud trả phí**.
[Kế hoạch LAN và gate L0–L5](infra/lan-plan.md), [phân công từng người](infra/lan-tasks.md).
Huy: mạng/k3s/storage/placement; Hiếu: Mac/native image/ingestion/G6;
Hoàng: analytics/G7/serving/data-scale. Bắt đầu kiểm kê và phần local độc lập
ngay, chưa nạp đầy đủ trước khi qua nghiệm thu mạng và một ngày end-to-end.

Các gate G1–G5 đã có bên dưới phản ánh bàn giao trước đây; **chưa xác nhận PASS
trên cụm LAN**. Giữ gate G6/G7/G8 theo bằng chứng, không đóng gate bằng PR kế hoạch.
Benchmark Hoàng đang được review ở [PR #3](https://github.com/HuyL13/bdsp-github-ecosystem/pull/3);
chỉ sử dụng commit được thống nhất hoặc sau merge, không mặc định đã có trên main.

## Workflow các gate dự án

Pipeline có tính dây chuyền: **Hoàng cần dữ liệu của Hiếu, Hiếu cần cụm của Huy**.
Để không ai phải ngồi chờ, mỗi người **làm trước trên dữ liệu mẫu nhỏ ở máy cá nhân**, rồi chuyển lên cụm khi "cổng" (gate) tương ứng mở.

## Sơ đồ phụ thuộc

```
W1–2   Huy ── khảo sát máy, chọn k3s/cloud ─┐
       Hiếu  ── tải mẫu, bản nháp schema ─────┼──► G0: Thống nhất kiến trúc + schema nháp (cuối W2)
       Hoàng ─ danh sách query, metric ─────┘

W3     Huy: K8s + MinIO ────────────────────► G1 ──► Hiếu đẩy raw lên MinIO
W4     Huy: Spark on K8s + Iceberg catalog ─► G2 ──► Hiếu chạy job curate trên cụm
W5     Hiếu: bảng curated (dữ liệu nhỏ) ──────► G3 ──► Hoàng chạy query trên cụm
W5     Huy: Trino ──────────────────────────► G4 ──► Hoàng chạy SQL qua Trino
W6     Huy: Superset ───────────────────────► G5 ──► Hoàng làm dashboard (W9)
W7     Hiếu: nạp đủ dữ liệu + 2 layout ───────► G6 ──► Hoàng data scale; Hiếu thí nghiệm partition
W8     Hoàng: chốt query benchmark nặng ────► G7 ──► Huy scale-out (W10), fault (W11)
W11    Cả 3 nộp kết quả thí nghiệm ─────────► G8 ──► Ghép báo cáo + slide (W12)
```

## Bảng cổng (gate)

| Gate | Hạn | Người giao | Giao cái gì | Người chờ | Người chờ làm gì trong lúc đợi |
|---|---|---|---|---|---|
| **G0** | Cuối W2 | Cả 3 | Kiến trúc, schema nháp, ước lượng dung lượng, kế hoạch thí nghiệm | Cả 3 | — (làm song song) |
| **G1** ✅ | Cuối W3 | **Huy** | Cụm K8s ≥ 2 node + MinIO, bucket `raw/`, `warehouse/`, access key | **Hiếu** | Viết downloader, test ghi ra ổ cứng local |
| **G2** ✅ | Cuối W4 | **Huy** | Spark chạy trên K8s đọc/ghi được MinIO, Iceberg catalog hoạt động | **Hiếu** | Viết + test parser bằng Spark local trên vài file `.json.gz` |

> **G1, G2 đã mở.** Mỗi người tự dựng cụm trên máy mình bằng `bash infra/scripts/deploy.sh`. Hướng dẫn: [HANDOFF-Hieu.md](HANDOFF-Hieu.md).
| **G3** ✅ | Giữa W5 | **Hiếu** | Bảng curated (`events`, `push_events`, …) với ~1 tuần dữ liệu + tài liệu schema v1 | **Hoàng** | Viết query bằng Spark/DuckDB local trên file Parquet mẫu do Hiếu gửi |
| **G4** ✅ | Cuối W5 | **Huy** | Trino truy vấn được Iceberg catalog | **Hoàng** | Chạy query bằng Spark SQL |
| **G5** ✅ | Cuối W6 | **Huy** | Superset kết nối Trino | **Hoàng** | Hoàn thiện query, chưa cần dashboard |
| **G6** | Cuối W7 | **Hiếu** | Toàn bộ dữ liệu trong Iceberg, 2 layout partition, các mốc 10M/50M/100M+ event | **Hoàng**, **Hiếu** | Hoàng chạy analytics trên dữ liệu đang có |
| **G7** | Cuối W8 | **Hoàng** | 1 query aggregation nặng dùng làm benchmark chung (script Spark) | **Huy** | Dựng Prometheus/Grafana, script đo đạc, tập kill pod trên job nhỏ |
| **G8** | Cuối W11 | Cả 3 | Kết quả thí nghiệm trong `experiments/` + phần báo cáo của mình | **Hoàng** (gom báo cáo) | — |

## Đường găng (critical path)

```
Huy G1 → Huy G2 → Hiếu G3 → Hiếu G6 → Hoàng G7 → Huy scale-out/fault → Báo cáo
```

Nếu **G1/G2 trễ**, cả nhóm trễ theo. Huy cần quyết định **máy nhà hay cloud ngay W1–W2**, đừng để sang W4.
Nếu **G6 trễ**, thí nghiệm W10–W11 bị dồn. Hiếu nên chốt kế hoạch lấy mẫu dữ liệu sớm (W1).

## Ai làm trước, ai làm sau (tóm tắt)

1. **Làm trước:** Huy (hạ tầng) — mọi thứ chạy trên cụm đều cần Huy xong G1, G2.
2. **Làm giữa:** Hiếu (dữ liệu) — cần cụm của Huy, đầu ra là đầu vào của Hoàng.
3. **Làm sau:** Hoàng (phân tích) — cần dữ liệu curated của Hiếu và Trino/Superset của Huy.
4. **Vòng ngược lại:** Huy chờ Hoàng giao query benchmark (G7) để chạy thí nghiệm scale-out và fault tolerance.

## Khi bị chặn

- Báo ngay trong nhóm chat, không đợi đến buổi họp tuần.
- Người giao gate có thể giao **bản tạm** (ít dữ liệu hơn, chưa tối ưu) để người sau làm tiếp, sau đó thay bằng bản đầy đủ.
