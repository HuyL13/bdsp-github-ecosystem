# experiments/

| Thư mục | Chủ | Chạy |
|---|---|---|
| `common/` | Huy | job benchmark (**tạm**, thay bằng query của Hoàng ở G7) và hàm dùng chung |
| `scale-out/` | Huy | `bash experiments/scale-out/run.sh` |
| `fault-tolerance/` | Huy | `bash experiments/fault-tolerance/run.sh` |
| `dataset-survey/` | Độ | khảo sát dữ liệu |
| [`hoang-one-day/`](hoang-one-day/README.md) | Hoàng | kiểm chứng một ngày, query Trino, benchmark Spark và log tài nguyên |

**Chuẩn bị:** `bash infra/scripts/serving.sh stop` (tắt Trino/Superset để số đo sạch, đỡ tốn RAM) và
`bash infra/scripts/deploy-monitoring.sh` nếu muốn xem CPU/RAM trên Grafana.

**Dùng job khác:** `JOB=spark-jobs/analytics/<file>.py bash experiments/scale-out/run.sh`.
Job phải nhận `--iterations` và in dòng `BENCH {json}` giống `common/benchmark_job.py`.

Mỗi lần chạy lưu vào `<thí-nghiệm>/results/<thời-gian>/` (CSV, log driver, bảng tóm tắt).

> Số đo trên cụm kind một máy **chỉ để kiểm tra script**. Kết quả đưa vào báo cáo phải đo trên cụm nhiều máy.
