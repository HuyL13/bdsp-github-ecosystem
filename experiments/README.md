# experiments/

## Đợt thí nghiệm LAN ba máy

Đọc [kế hoạch L0–L5](../docs/infra/lan-plan.md) và [phân công](../docs/infra/lan-tasks.md).
Chưa có kết quả LAN tại lúc lập kế hoạch. Lưu bằng chứng thực vào
`experiments/lan/results/<run-id>/` khi chạy; không commit kubeconfig/token/Secrets.

- Chốt commit, cohort/snapshot, UTC/bot filter; tối thiểu ba application độc lập/cấu hình.
- Ghi hostname/kiến trúc/tài nguyên pod, scan/shuffle/spill và điều kiện Wi-Fi/cache.
- Baseline 1 → 2 executor; 4 chỉ khi RAM và placement được kiểm chứng. Cụm có hai
  compute node; bốn executor không phải bốn máy. Đối chiếu rubric gốc trước kết luận.
- Script fault hiện xóa **executor pod**, không phải kill node. Chỉ tính lần thử
  khi xác nhận có stage/task đang chạy lúc fault; giữ driver/storage và đối soát kết quả.
- Tăng quy mô 1 → 2 → 7 → 30 ngày mẫu sau gate, không nhân bản lake cho mỗi mốc.

## Script hiện có

| Thư mục | Chủ | Chạy |
|---|---|---|
| `common/` | Huy | job benchmark (**tạm**, thay bằng query của Hoàng ở G7) và hàm dùng chung |
| `scale-out/` | Huy | `bash experiments/scale-out/run.sh` |
| `fault-tolerance/` | Huy | `bash experiments/fault-tolerance/run.sh` |
| `dataset-survey/` | Hiếu | khảo sát dữ liệu |
| [`hoang-one-day/`](hoang-one-day/README.md) | Hoàng | kiểm chứng một ngày, query Trino, benchmark Spark và log tài nguyên |

**Chuẩn bị:** `bash infra/scripts/serving.sh stop` (tắt Trino/Superset để số đo sạch, đỡ tốn RAM) và
`bash infra/scripts/deploy-monitoring.sh` nếu muốn xem CPU/RAM trên Grafana.

**Dùng job khác:** `JOB=spark-jobs/analytics/<file>.py bash experiments/scale-out/run.sh`.
Job phải nhận `--iterations` và in dòng `BENCH {json}` giống `common/benchmark_job.py`.

Mỗi lần chạy lưu vào `<thí-nghiệm>/results/<thời-gian>/` (CSV, log driver, bảng tóm tắt).

> Số đo trên cụm kind một máy **chỉ để kiểm tra script**. Kết quả đưa vào báo cáo phải đo trên cụm nhiều máy.
