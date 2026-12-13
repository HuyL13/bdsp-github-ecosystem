# TASKS — Hoàng: Analytics & Serving

> Branch: `Hoang` · Thư mục chính: `sql/`, `spark-jobs/analytics/`, `dashboard/`, `experiments/data-scale/`, `experiments/execution-plan/`
> Xem thứ tự phụ thuộc chung: [docs/WORKFLOW.md](docs/WORKFLOW.md)

## Vai trò

Trả lời câu hỏi nghiên cứu bằng các query phân tích chạy trên toàn bộ dữ liệu, làm dashboard.
Chịu trách nhiệm thí nghiệm **data scale** và **phân tích execution plan**. Gom báo cáo cuối.
Gắn với tiêu chí chấm: *Distributed analytics (15%)*, *Dashboard (5%)*, một phần *Report (5%)*.

**Hoàng nằm cuối đường găng**: cần dữ liệu curated của Hiếu và Trino/Superset của Huy. Bù lại, Hoàng giao **query benchmark** cho Huy.

## Ai chờ Hoàng / Hoàng chờ ai

| Gate | Hạn | Hoàng chờ | Từ ai | Trong lúc chờ |
|---|---|---|---|---|
| G3 | Giữa W5 | Bảng curated + schema v1 | Hiếu | Viết query bằng Spark/DuckDB local trên Parquet mẫu |
| G4 | Cuối W5 | Trino | Huy | Chạy query bằng Spark SQL |
| G5 | Cuối W6 | Superset | Huy | Hoàn thiện query |
| G6 | Cuối W7 | Toàn bộ dữ liệu + tập 10M/50M/100M+ | Hiếu | Chạy analytics trên dữ liệu đang có |

| Gate | Hạn | Hoàng giao | Cho ai |
|---|---|---|---|
| G7 | Cuối W8 | 1 query aggregation nặng làm benchmark (script Spark chạy được) | Huy |
| — | W8 | 3–5 query đại diện cho thí nghiệm storage format | Hiếu |

## Checklist theo tuần

### W1–W2: Câu hỏi và kế hoạch → góp vào **G0**
- [ ] Viết rõ câu hỏi nghiên cứu và danh sách query cần trả lời (`docs/analytics-plan.md`).
- [ ] **Định nghĩa metric cộng đồng** do nhóm tự đề xuất (bắt buộc), ví dụ:
  - *Bus factor*: số contributor ít nhất chiếm ≥ 50% push/commit của repo
  - *Newcomer ratio*: tỉ lệ contributor lần đầu xuất hiện trong tháng
  - *Issue→PR conversion*: tỉ lệ issue có PR liên quan
  - Ghi: động cơ, công thức, cách diễn giải.
- [ ] Viết **kế hoạch thí nghiệm** chung cho nhóm (các biến, chỉ số đo, số lần lặp).

### W3–W4: Viết query trên dữ liệu mẫu (chưa cần cụm)
- [ ] Xin Hiếu vài file Parquet mẫu, cài Spark local hoặc DuckDB.
- [ ] Viết bản nháp các query bắt buộc (xem W6–W7) vào `sql/` và `spark-jobs/analytics/`.

### W5: Lên cụm (sau **G3**, **G4**)
- [ ] Chạy lại query trên bảng curated qua Spark và Trino.
- [ ] Báo Hiếu nếu schema thiếu field / cần đổi.

### W6–W7: Analytics bắt buộc
- [ ] Số event theo loại và số repo hoạt động theo thời gian.
- [ ] Số contributor duy nhất; xu hướng Push / Issue / PR / Fork; quỹ đạo tăng trưởng của repo.
- [ ] Mức độ tập trung contributor (top 1% chiếm bao nhiêu % hoạt động, hệ số Gini).
- [ ] Quan hệ issue → pull request.
- [ ] Phân bố hoạt động theo giờ / thứ trong tuần.
- [ ] Repo tăng hoạt động bất thường (ví dụ: tuần này / trung bình 4 tuần trước, kèm ngưỡng tối thiểu để loại repo nhỏ).
- [ ] Metric cộng đồng tự định nghĩa: tính trên toàn bộ dữ liệu, diễn giải kết quả.
- [ ] Lọc **bot** (login kết thúc bằng `[bot]`) và ghi rõ ảnh hưởng.

### W8: Serving + giao **G7**
- [ ] Đưa các query lên Trino, tạo view/bảng Gold nếu cần cho dashboard.
- [ ] Chọn **query benchmark** nặng (ví dụ: unique contributors theo repo theo tháng) → giao Huy kèm hướng dẫn chạy.
- [ ] Giao Hiếu 3–5 query đại diện cho thí nghiệm storage format.

### W9: Dashboard
- [ ] Superset: tổng quan event, top repo tăng nhanh, contributor concentration, metric cộng đồng, bộ lọc thời gian/loại event.
- [ ] Export dashboard vào `dashboard/`.

### W10: Thí nghiệm data scale (cần **G6**)
- [ ] Chạy cùng một query trên **10M → 50M → 100M+ event**, mỗi mốc ≥ 3 lần.
- [ ] Ghi runtime, throughput; vẽ biểu đồ, giải thích hình dạng đường cong.
- [ ] Lưu vào `experiments/data-scale/`.

### W11: Phân tích execution plan
- [ ] Chọn ≥ 1 query đắt nhất. Lấy `EXPLAIN` (Spark) + screenshot Spark UI (DAG, stage, shuffle read/write, task time).
- [ ] Chỉ ra chi phí chính: **shuffle**, **skew** (repo cực lớn, bot account), hay scan.
- [ ] Thử ≥ 1 cách giảm: bật AQE skew handling, salting, `approx_count_distinct`, lọc sớm. So sánh trước/sau.
- [ ] Lưu vào `experiments/execution-plan/`.

### W12: Báo cáo (Hoàng gom bản cuối)
- [ ] Phần **Analytics, metric cộng đồng, data scale, execution plan**.
- [ ] Gom phần của Huy và Hiếu thành báo cáo hoàn chỉnh, thống nhất format.
- [ ] Gom slide, tập dượt thuyết trình 15–20 phút (mỗi người ~5–6 phút).

## Sản phẩm của Hoàng
- `sql/`, `spark-jobs/analytics/`, `dashboard/`
- `docs/analytics-plan.md`
- `experiments/data-scale/`, `experiments/execution-plan/`
- Báo cáo cuối + slide
