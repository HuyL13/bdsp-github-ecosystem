# Hoàng — kế hoạch kiểm chứng analytics

## Phạm vi lần chạy đầu

Theo [phân công Hoàng](https://github.com/HuyL13/bdsp-github-ecosystem/blob/f3bc4fc72bf7abf8a5e9789b700c74388abdd5bf/TASKS.md), [HANDOFF-Hoang](HANDOFF-Hoang.md) và
[HANDOFF-G3](HANDOFF-G3.md): nạp đủ ngày UTC **2024-01-10**, chạy query trên
`lake.curated.*` qua Trino. Không thay phạm vi/schema do Hiếu bàn giao.
Ngày này có số tham chiếu 5.048.176 event trong [báo cáo của Hiếu](data-quality.md).

## Câu hỏi và metric

| Câu hỏi | Query | Quy tắc |
|---|---|---|
| Có bao nhiêu event, repo và actor hoạt động theo loại? | [01](../sql/hoang/01_daily_overview.sql) | Giữ bot để đối chiếu ingestion |
| Repo nào có nhiều actor tham gia? | [02](../sql/hoang/02_repo_actors.sql) | DISTINCT actor_id theo repo_id; bỏ login có đuôi `[bot]` |
| Hoạt động phân bố thế nào trong ngày? | [03](../sql/hoang/03_hourly_activity.sql) | Giờ UTC; hiển thị số event bot và login thiếu |
| Push tập trung vào bao nhiêu người? | [04](../sql/hoang/04_push_concentration.sql) | Số actor tối thiểu tạo ít nhất 50% PushEvent |
| Repo nào có nhiều PR merge? | [05](../sql/hoang/05_merged_prs.sql) | action=closed AND merged; khử trùng repo_id, pr_id |

Metric tự đề xuất: **actors_for_half_pushes**. Với repo có ít nhất 20 PushEvent
không thuộc login đuôi `[bot]` và ít nhất ba actor_id khác nhau, đếm push theo actor, sắp giảm dần và tìm số actor
ít nhất có tổng push đạt 50% tổng repo. Phá hoà bằng actor_id để tái lập.
Giá trị nhỏ thể hiện hoạt động push tập trung trong cửa sổ quan sát; không chứng
minh phụ thuộc tri thức, số tác giả commit hoặc bus factor thực của dự án.
Ngưỡng 20 là lựa chọn phân tích để giảm nhiễu repo quá ít hoạt động.
Ngưỡng ba actor bổ sung theo review Huy nhằm bỏ nhóm một actor ở top push.

Tất cả query lọc khoảng nửa mở bằng `created_at` để phù hợp partition Iceberg.
Ngày do [render.sh](../sql/hoang/render.sh) nhận từ tham số; query theo giờ giữ
timestamp đầy đủ khi khoảng có nhiều ngày. Đối soát Spark dùng số nhóm repo/tháng,
không dùng distinct repo khi chạy qua nhiều tháng.
Tên repo dùng hiển thị; khoá nhóm là repo_id. Actor của event không đồng nghĩa
contributor mã nguồn. Lọc đuôi `[bot]` là heuristic, không loại mọi automation.
Query PR lọc actor của sự kiện merge/close, không lọc tác giả PR.

## Quy trình và tài nguyên

1. Chạy deploy, kiểm tra G1/G2.
2. Nạp và parse một ngày, giữ 2 executor × 2 GB; chưa bật serving/monitoring.
3. Chạy data quality; đối chiếu tổng event, uniqueness, đủ giờ và số dòng lỗi.
4. Bật Trino/Superset, kiểm tra G4/G5 và chạy từng query một lần.
5. Lưu log/đầu ra trong [experiments/hoang-one-day](../experiments/hoang-one-day/).

Máy Windows dùng cấu hình WSL mới `memory=12GB`, `swap=4GB` để giữ dư địa cho host;
pagefile Windows không thay đổi. Ghi bộ nhớ mỗi 5 giây trong `memory.csv`.
Kết quả một lần chạy trên kind phục vụ kiểm chứng chức năng, không phải số đo
data scale/scale-out để kết luận hiệu năng phân tán.

## Các phần tiếp theo

- G7: [job Spark](../spark-jobs/analytics/repo_monthly_benchmark.py) đã chạy ba
  iteration với count/checksum nhất quán trên một ngày; xem [bàn giao](HANDOFF-G7-Hoang.md).
  Cần Huy review và nhận query trước khi đánh dấu gate đã bàn giao.
- G6: cần Hiếu cung cấp dữ liệu và tập 10M/50M/100M+ trước thí nghiệm data scale.
- Data scale: cùng query/cấu hình, mỗi mốc ít nhất ba lần; lưu số dòng thực tế,
  runtime, throughput, phiên bản và điều kiện cache.
- Execution plan: lấy EXPLAIN, Spark UI; xác định scan/shuffle/skew và đo trước/sau
  một thay đổi có căn cứ, không thay query exact bằng approximate mà bỏ qua sai số.
- Một ngày chưa đủ cho newcomer dài hạn hoặc tăng trưởng so với bốn tuần trước.
- Schema hiện chưa có liên kết trực tiếp issue → PR; không ghép số PR và issue
  để suy diễn conversion. Cần bàn với Hiếu nếu triển khai câu hỏi này.
- Dashboard export và báo cáo cuối sau khi query/metric được kiểm chứng.
