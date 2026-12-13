# spark-jobs/

| Thư mục | Chủ | Nội dung |
|---|---|---|
| `curate/` | Hiếu | Parse raw JSON → bảng Iceberg `lake.curated.*` |
| `analytics/` | Hoàng | Query/aggregation → `lake.gold.*`, query benchmark |
| `examples/` | Huy | Job mẫu `hello_lake.py`, copy để bắt đầu job mới |

Mọi job dùng `from bdsp_spark import get_spark` (catalog `lake` + `s3a://` đã cấu hình sẵn).

Chạy trên cụm, không cần build lại image:

```bash
bash infra/scripts/submit-job.sh spark-jobs/<thư-mục>/<job>.py [--executors N --executor-memory 3g] [-- tham số job]
```

Toàn bộ file `.py` trong **cùng thư mục** với job được gửi kèm, nên job có thể `import` module bên cạnh nó (trên driver).
Xem thêm: `infra/README.md`, `docs/HANDOFF-Hieu.md`.
