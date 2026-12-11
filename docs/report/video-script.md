# Kịch bản quay video demo (7–9 phút)

Video dự phòng cho buổi bảo vệ: phát thay demo live nếu mạng hoặc cụm gặp sự cố. Quay trên cụm GKE thật, dữ liệu 30 ngày (147.033.443 event).
Bổ sung cho [demo.md](demo.md) (demo live); thứ tự cảnh giống nhau để người trình bày nói theo được cả hai.

Có thể quay **từng cảnh riêng** rồi ghép; mỗi cảnh ghi rõ cần chuẩn bị gì. Thời lượng là sau khi cắt/tua.

---

## Chuẩn bị (không quay)

**Máy và phần mềm**
- Quay 1920×1080, 30 fps. Mac: QuickTime (`Cmd+Shift+5`) hoặc OBS. Bật "Do Not Disturb", tắt thông báo, đóng tab/ứng dụng không liên quan.
- Terminal: chữ ≥ 18 pt, nền tối, cửa sổ rộng ~120 cột. Đặt prompt ngắn: `export PS1='$ '`.
- Trình duyệt: zoom 110–125%, ẩn bookmark bar, chỉ để các tab dùng trong video.

**Không để lộ bí mật trên hình**
- **Không quay output của `bash infra/scripts/ui.sh`**: script in mật khẩu MinIO và Superset. Chạy nó trong một terminal riêng, thu nhỏ trước khi quay.
- Đăng nhập Superset và MinIO Console **trước** khi bấm quay.
- Chạy các lệnh `export GCP_PROJECT=...`, `gcloud ...` ngoài video (project ID, email tài khoản không cần xuất hiện).

**Bật hệ thống (~10 phút trước khi quay)**
```bash
export GCP_PROJECT=<PROJECT_ID> REGISTRY=us-central1-docker.pkg.dev/$GCP_PROJECT/bdsp
bash infra/gcp/start.sh --yes
bash infra/scripts/serving.sh start
kubectl -n bdsp get pods            # tất cả Running trước khi quay
bash infra/scripts/ui.sh            # terminal riêng, KHÔNG quay
```
Mở sẵn 4 tab: MinIO Console (`localhost:9001`), Trino UI (`localhost:8080`), Superset dashboard (`localhost:8088`), ảnh `docs/architecture.png`.

---

## Cảnh 1 — Mở đầu và kiến trúc (≈ 30 s)
**Hình:** `docs/architecture.png` toàn màn hình.
**Lời:** "Nhóm xây dựng nền tảng lakehouse phân tán trên Google Kubernetes Engine để phân tích hệ sinh thái GitHub: dữ liệu GH Archive được tải tự động vào MinIO, Spark parse JSON thành bảng Iceberg, Trino phục vụ SQL và Superset hiển thị dashboard. Dữ liệu là 30 ngày năm 2024, 147 triệu event, 60 GB file gốc."

## Cảnh 2 — Cụm Kubernetes thật trên GKE (≈ 45 s)
**Hình:** terminal.
```bash
kubectl get nodes -L bdsp/role -o wide
kubectl -n bdsp get pods -o wide
kubectl -n bdsp get pvc
```
**Chỉ vào:** 4 node (1 `storage`, 3 `compute`), MinIO + Postgres nằm trên node storage, Trino/Superset/Spark trên node compute; PVC 250 Gi.
**Lời:** "Cụm có 4 máy ảo tách vai trò: một node lưu trữ chạy MinIO và catalog Postgres, ba node tính toán chạy Spark và Trino."

## Cảnh 3 — Raw layer và lakehouse trong MinIO (≈ 45 s)
**Hình:** MinIO Console.
1. Bucket `raw` → `gharchive/2024/01/10/` → thấy 24 file `.json.gz` theo giờ (giữ nguyên file gốc).
2. Bucket `warehouse` → `curated/events/data/` → các thư mục partition theo ngày, file Parquet.
**Lời:** "Lớp raw giữ nguyên file nén gốc theo giờ, không sửa. Lớp curated là bảng Iceberg dạng Parquet, phân vùng theo ngày."

## Cảnh 4 — Truy vấn phân tán bằng Trino (≈ 90 s)
**Hình:** chia đôi màn hình: terminal (trái) + Trino UI (phải).
```bash
# 1) Quét trực tiếp 147M dòng (dùng approx_distinct để không chạm trần 1GB RAM mặc định của Trino 1 worker)
bash infra/scripts/trino-sql.sh "SELECT count(*) AS events, count(DISTINCT event_date) AS days, approx_distinct(repo_id) AS repos_approx, approx_distinct(actor_id) AS actors_approx FROM lake.curated.events"
# 2) Quét trực tiếp 147M dòng: tỉ lệ bot theo từng loại event (A9, chạy ~3–5 s, <100 MB RAM)
bash infra/scripts/trino-sql.sh "$(bash sql/hoang/render.sh sql/analytics/a09_bot_impact_analysis.sql 2024-01-10 2024-12-25)"
# 3) Xem bảng Gini + top 1% đã vật chất hoá đủ 30 ngày từ Spark (A4)
bash infra/scripts/trino-sql.sh "SELECT scope, unique_actors, total_events, gini, top_1pct_share_pct FROM lake.gold.a04_contributor_gini_concentration ORDER BY total_events DESC"
```
> *Lưu ý bộ nhớ Trino:* cấu hình mặc định `infra/trino/values.yaml` giới hạn `maxMemoryPerNode=1GB` (1 worker). Tránh chạy `COUNT(DISTINCT repo_id)` + `COUNT(DISTINCT actor_id)` chính xác hoặc `a04_contributor_gini_concentration.sql` trực tiếp trên 147M dòng khi chưa nâng RAM Trino để khỏi gặp `EXCEEDED_LOCAL_MEMORY_LIMIT` lúc quay.

**Chỉ vào:** `147033443` event, `30` ngày; tỉ lệ bot `22,81%` (riêng `CommitCommentEvent` `62,16%`); bảng Gini (toàn bộ non-bot `0,7826`, top 1% `45,29%` event). Trên Trino UI: query đang chạy, số split, thời gian.
**Lời:** "Đếm toàn bộ 147 triệu event và phân tích tỉ lệ bot chạy trực tiếp trên bảng chi tiết Iceberg chỉ mất vài giây nhờ định dạng cột Parquet và partition pruning; các chỉ số nặng bộ nhớ như Gini được Spark tính sẵn vào lớp gold để Trino và Superset phục vụ tức thì."

**(Tuỳ chọn, ≈ 30 s)** partition pruning:
```bash
bash infra/scripts/trino-sql.sh "EXPLAIN ANALYZE SELECT count(*) FROM lake.exp.events_part_b WHERE type = 'ReleaseEvent'"
```
Chỉ vào dòng số dòng/bytes đọc nhỏ so với layout A (số đối chiếu trong `experiments/execution-plan/`).

## Cảnh 5 — Dashboard Superset (≈ 90 s)
**Hình:** dashboard **GitHub Ecosystem 2024 (30 Days — 147M Events)**.
1. Cuộn chậm qua 7 biểu đồ, dừng ~5 s ở mỗi biểu đồ: volume theo ngày/loại, active repo + contributor, giờ UTC + % bot, thứ trong tuần, Gini/top 1%, repo tăng bất thường, CDRI.
2. Đổi **bộ lọc ngày** sang tuần `2024-01-10 → 2024-01-16` → các biểu đồ tải lại.
**Lời:** nêu 2–3 phát hiện: bot chiếm ~23% event; top 1% người dùng tạo ~45% event; hoạt động giảm cuối tuần và đỉnh 12–16h UTC; metric CDRI phân biệt cộng đồng khỏe với repo tự động hoá.

## Cảnh 6 — Fault tolerance: kill executor khi job đang chạy (≈ 3 phút sau khi tua)
Đây là cảnh quan trọng nhất. **Hình:** 3 vùng: terminal lệnh (trái trên), `kubectl get pods -w` (trái dưới), Spark UI (phải).

1. Nhường RAM cho Spark và chạy job benchmark 2 vòng trên toàn bộ 30 ngày:
   ```bash
   bash infra/scripts/serving.sh stop
   bash infra/scripts/submit-job.sh spark-jobs/analytics/repo_monthly_benchmark.py \
     --name demo-fault --driver-node storage --executors 3 --executor-cores 1 --executor-memory 2g \
     --no-wait -- --iterations 2
   kubectl -n bdsp get pods -l job=demo-fault -o wide -w       # cửa sổ dưới
   ```
2. Khi driver Running: `kubectl -n bdsp port-forward demo-fault-driver 4040:4040` → mở `localhost:4040`, tab **Executors** (thấy 3 executor trên 3 node).
3. Đợi vòng 1 xong (dòng `BENCH` đầu tiên):
   ```bash
   kubectl -n bdsp logs -f demo-fault-driver | grep --line-buffered '^BENCH'
   ```
4. Ngay sau dòng `BENCH` đầu, **kill 1 executor**:
   ```bash
   VICTIM=$(kubectl -n bdsp get pod -l job=demo-fault,spark-role=executor --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}')
   kubectl -n bdsp delete pod "$VICTIM" --grace-period=0 --force
   ```
5. **Quay rõ:**
   - Cửa sổ `-w`: executor bị xoá → Kubernetes tạo `exec-4` mới.
   - Spark UI tab **Executors**: 1 executor Dead, 1 executor mới Active.
   - Spark UI tab **Stages**: task Failed / stage được chạy lại (resubmitted).
6. Job xong: dòng `BENCH` thứ hai có `result_rows = 19829038` và **`checksum = 9913694132953971`**, giống hệt mọi lần chạy không lỗi.

**Lời:** "Khi mất một executor, driver phát hiện, Kubernetes tạo pod mới, Spark dùng lineage tính lại các partition bị mất và chạy lại task. Job hoàn thành với kết quả giống hệt lần không lỗi, chỉ chậm hơn. Trong thí nghiệm chính thức nhóm còn xoá hẳn một máy ảo; node mất sau khoảng 55 giây và được GKE tạo lại sau khoảng 155 giây."

**Tua nhanh** đoạn chờ (4–8×), chèn chữ "tua nhanh ×4" ở góc. Không tua đoạn kill và đoạn executor mới xuất hiện.

## Cảnh 7 — Kết quả thí nghiệm (≈ 60 s, quay ảnh tĩnh)
**Hình:** lần lượt `docs/img/storage-format.png`, `scale-out.png`, `data-scale.png`, `partitioning.png`, mỗi ảnh ~15 s.
**Lời:** dùng đúng số trong báo cáo (`docs/report/report.md`): Parquet/Iceberg gọn hơn JSON.gz ~15× và nhanh hơn 7–16×; speedup 1→3 node; data-scale gần tuyến tính; layout B nhanh hơn khi lọc theo type nhưng sinh nhiều file nhỏ.

## Cảnh 8 — Kết thúc (≈ 15 s)
```bash
kubectl -n bdsp delete sparkapplication demo-fault --ignore-not-found
bash infra/gcp/stop.sh --yes
```
**Lời:** "Sau mỗi buổi, cụm được thu về 0 máy ảo, dữ liệu vẫn giữ trên ổ đĩa. Toàn bộ code, cấu hình và hướng dẫn dựng lại nằm trong repo."

---

## Kiểm tra trước khi nộp video
- [ ] Không có mật khẩu, access key, email, project ID trên hình (xem lại từng khung có terminal).
- [ ] Thấy rõ các con số: `147033443`, 4 node, checksum `9913694132953971` ở cuối cảnh 6.
- [ ] Cảnh 6 thấy được cả 3 bằng chứng: pod bị xoá + pod mới, executor Dead trên Spark UI, task/stage chạy lại.
- [ ] Tổng thời lượng 7–9 phút; có phụ đề hoặc chữ chú thích ở các con số chính.
- [ ] Cụm đã `stop.sh` sau khi quay (kiểm tra `gcloud compute instances list` rỗng).
- [ ] Lưu video trên Drive của nhóm và máy trình bày; **không commit `.mp4` vào git**, chỉ ghi link vào `README.md`.
