# Tiến độ Hoàng — cập nhật 03/12/2026

## Phạm vi hoàn thành trong PR này

Đã chạy end-to-end trên **một ngày UTC 2024-01-10**, theo
[HANDOFF-Hoang](HANDOFF-Hoang.md) và [HANDOFF-G3](HANDOFF-G3.md).
Đây là mốc phát triển analytics ban đầu, không phải hoàn thành toàn bộ vai trò Hoàng.

- [x] Dựng cụm kind, xác nhận G1/G2/G4/G5 PASS trên máy Hoàng.
- [x] Tải đủ 24 giờ, parse 5.048.176 event; 0 rejected, 0 duplicate trong ngày.
- [x] Viết [kế hoạch analytics](analytics-plan.md), định nghĩa metric tập trung push
  và ghi rõ hạn chế về bot/actor/cửa sổ lấy mẫu.
- [x] Chạy thành công [năm query Trino](../sql/hoang/).
- [x] Chạy [benchmark Spark](../spark-jobs/analytics/repo_monthly_benchmark.py)
  ba iteration, count/checksum nhất quán; cross-check số repo với Trino.
- [x] Lưu script, kết quả và log trong [experiments](../experiments/hoang-one-day/README.md).
- [x] Chuẩn bị [bàn giao G7 và query storage-format](HANDOFF-G7-Hoang.md) để review.

Kết quả: **883.666 repo**, **683.259 actor** (gồm bot). Tổng SQL theo type và
giờ khớp parser. Bộ kiểm tra kết quả xác nhận cả 15 bước có exit code 0.

## Việc cần review / phụ thuộc

| Người | Việc cần làm tiếp |
|---|---|
| Huy | Đã review/đề xuất nhận G7; chờ merge bản sửa, chốt cụm và input/snapshot cho scale-out/fault |
| Hiếu | Review năm query để chọn workload storage-format; cung cấp G6 và các tập 10M/50M/100M+ |
| Hoàng + Hiếu | Chốt cách lấy liên kết issue → PR; schema hiện chưa có quan hệ trực tiếp để tính conversion |
| Cả nhóm | Chốt cửa sổ dữ liệu liên tục nếu muốn so sánh với bốn tuần trước; mẫu hiện tại chưa đủ |

Huy đã review và đề xuất nhận benchmark G7 chính thức trong PR #3; đang chờ
merge sau sửa review. [Trạng thái từng ý và kiểm chứng](REVIEW-Hoang-2026-12-03.md).
Sau khi Huy merge, đồng bộ checkbox trên branch `Hoang`; không đưa TASKS.md vào main.
Mẫu một ngày không chặn việc viết query, nhưng chưa đủ cho mọi phân tích thời gian.

## Phần còn lại của Hoàng

- [ ] Hoàn thiện analytics bắt buộc: contributor concentration top 1%/Gini,
  tăng trưởng repo, quan hệ issue/PR và metric trên toàn phạm vi.
- [ ] Kiểm tra ảnh hưởng automation ngoài heuristic login `[bot]`.
- [ ] Tạo bảng/view Gold nếu cần và dashboard Superset; export vào `dashboard/`.
- [ ] Data scale 10M/50M/100M+, mỗi cấu hình ít nhất ba lần chạy độc lập, sau G6.
- [ ] Execution plan + Spark UI, xác định scan/shuffle/skew và thử một tối ưu có đo trước/sau.
- [ ] Phần báo cáo, slide và tổng hợp báo cáo cuối của nhóm.

## Tài nguyên và vận hành

Lần thử dùng hai executor × 2 GB và WSL giới hạn 12 GB RAM, swap 4 GB; không đổi
pagefile Windows. Chạy Spark trước serving và không bật monitoring stack.
Trong các mẫu đo 5 giây, RAM khả dụng thấp nhất 6,05 GiB; committed cao nhất
29,02/32,21 GiB. Các số này bao gồm tải nền của Windows, không riêng dự án.

Docker đã được tắt sau kiểm chứng; cụm và dữ liệu vẫn giữ nguyên trên máy Hoàng.
Git chỉ chứa mã, metadata thí nghiệm và log, không chứa raw/Parquet hay Secrets.
Xem [hướng dẫn chạy tiếp](../experiments/hoang-one-day/README.md#sử-dụng-tiếp-và-giải-phóng-ram).
