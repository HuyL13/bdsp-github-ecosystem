# Hoàng — chạy thử một ngày trên cụm phát triển

**Kết quả 02/12/2026: PASS.** G1/G2/G4/G5, parse, data quality, benchmark và
năm query Trino đều thành công. 15 bước của script có exit code 0.

Theo [HANDOFF-Hoang](../../docs/HANDOFF-Hoang.md), [G3](../../docs/HANDOFF-G3.md)
và [analytics-plan](../../docs/analytics-plan.md). Phạm vi: ngày UTC **2024-01-10**.

## Tái lập

Cần Git Bash, Docker Desktop, kind và Helm theo hướng dẫn dự án. Từ gốc repo:

```bash
bash infra/scripts/deploy.sh
bash experiments/hoang-one-day/run.sh 2024-01-10 2024-01-11
```

`run.sh START_DATE END_DATE` nhận khoảng UTC nửa mở `[start, end)`; ngày cuối
không được tính. Ví dụ cả tuần G3: `2024-01-10 2024-01-17`.
Script chuyển end thành ngày cuối bao gồm khi gọi downloader/parser của Hiếu.
Số tải song song mặc định là 4, đổi qua biến `WORKERS`.
Script kiểm tra G1/G2, tải/parse khoảng đã chọn, kiểm tra chất lượng, submit benchmark
**ba SparkApplication riêng, mỗi application một iteration**, rồi bật Trino/Superset
và kiểm tra G4/G5, chạy năm query của Hoàng. Đây là hành vi mới sau review;
log ngày 02/12 vẫn ghi ba iteration chung một application.
Nếu serving đã cài trước đó, script tắt serving trước khi parse.
Mỗi bước có timeout 30 phút, dừng ở lỗi đầu tiên, lưu log và exit code.

## Cấu hình máy cho lần chạy 02/12/2026

- Máy Windows: RAM 31,7 GiB, CPU i7-11850H, 8 core / 16 luồng.
- Trước khi bật Docker, RAM khả dụng khoảng 20 GiB; committed khoảng 13,9 GiB.
- Tạo mới cấu hình WSL tại `%USERPROFILE%/.wslconfig`:

  ```ini
  [wsl2]
  memory=12GB
  swap=4GB
  ```

- Docker báo khoảng 11,68 GiB RAM usable; hai executor × 2 GB, driver 1 GB theo
  mặc định repo. Swap WSL khác pagefile Windows; không đổi pagefile Windows.
- Không triển khai Prometheus/Grafana cho lần kiểm tra chức năng này.
- Cấu hình WSL áp dụng cho WSL2 trên máy, không chỉ riêng dự án. Để hoàn tác,
  xoá đúng ba dòng cấu hình đã thêm (file trước đó chưa tồn tại), rồi khởi động
  lại WSL khi đã dừng các công việc liên quan. Không cần xoá cụm hoặc dữ liệu.

## Kết quả và ý nghĩa số đo

Log của lần chạy hiện tại: [results/run-20261202](results/run-20261202/).
Log được bỏ mã màu ANSI và khoảng trắng cuối dòng để đọc trên GitHub; không
thay đổi số liệu hoặc nội dung sự kiện. Metadata môi trường chỉ giữ giá trị cấu
hình cần tái lập, bỏ phần metadata đường dẫn do PowerShell tự gắn.
`memory.csv` lấy mẫu host mỗi 5 giây; `steps.csv` là thời gian toàn bước, gồm
khởi động pod/CLI. `benchmark-driver.log` đo aggregation + checksum bên trong
Spark; bước đếm input chạy trước khoảng đo và có thể làm ấm cache hệ thống.
Các query Trino chạy một lần để kiểm tra chức năng, chưa đo cold/warm cache.

Benchmark dùng [repo_monthly_benchmark.py](../../spark-jobs/analytics/repo_monthly_benchmark.py),
đếm chính xác actor duy nhất theo repo/tháng, mặc định giữ bot. Tương thích
`JOB=...` của script scale-out/fault-tolerance nhờ `--iterations` và `BENCH {json}`.
`--exclude-bots` tuỳ chọn; khi so sánh phải dùng cùng tập lọc và cùng snapshot.
Checksum là dấu kiểm tra xác suất, không phải chứng minh hai tập dữ liệu bằng
nhau tuyệt đối. Chưa đánh dấu nhóm đã nhận G7 chỉ vì job chạy được tại máy này.

Các số liệu trên kind một máy không thay thế thí nghiệm phân tán chính thức.
Một ngày không đủ để suy diễn xu hướng cả năm hoặc tăng trưởng nhiều tuần.

## Kết quả đã kiểm chứng

| Chỉ số | Kết quả |
|---|---:|
| File giờ tải thành công | 24/24 |
| Raw tải về | 2.376.062.161 byte (2,21 GiB) |
| Event hợp lệ | 5.048.176 |
| Event bị loại / ID trùng trong ngày | 0 / 0 |
| Repo duy nhất | 883.666 |
| Actor duy nhất, gồm bot | 683.259 |
| Loại event / nhóm giờ × loại | 15 / 360 |
| Thời gian tải, gồm tạo pod | 186 giây |
| Thời gian bước parse, gồm tạo pod | 282 giây |
| Thời gian data quality | 48 giây |
| Trino query 01 / 02 / 03 / 04 / 05, gồm CLI | 7 / 6 / 3 / 7 / 2 giây |

Đo tài nguyên toàn máy trong 331 mẫu, cách nhau 5 giây:

| Chỉ số Windows | Giá trị quan sát |
|---|---:|
| Đỉnh committed / commit limit | 29,02 / 32,21 GiB |
| RAM khả dụng thấp nhất | 6,05 GiB |
| Dư địa committed thấp nhất | 3,19 GiB |

Đây là tổng tải của Windows và ứng dụng nền cùng dự án, không phải lượng RAM
riêng các container. Mẫu 5 giây có thể bỏ sót đỉnh ngắn. Xem
[resource-summary.json](results/run-20261202/resource-summary.json).
Cấu hình đã chạy thành công cho một ngày; chưa suy rộng thành bảo đảm RAM
cho dataset đầy đủ, bốn executor hoặc nhiều job chạy cùng lúc.

Số nhóm repo/tháng của Spark khớp distinct repo của Trino vì mẫu chỉ có một tháng.
Ba lượt benchmark có cùng checksum `441658277355828` và cùng 883.666 nhóm;
thời gian aggregation + checksum là 11,234561 / 6,067416 / 4,632874 giây.
Xem [bàn giao G7 và query cho Hiếu](../../docs/HANDOFF-G7-Hoang.md).

Kiểm tra lại kết quả đã lưu trong PowerShell:

```powershell
./experiments/hoang-one-day/verify-results.ps1 -StartDate 2024-01-10 -EndDate 2024-01-11 -NoWrite
```

[verification.json](results/run-20261202/verification.json) xác nhận tổng theo
type/giờ khớp ingestion, cross-check Spark/Trino, các iteration nhất quán và
giới hạn hợp lệ của kết quả metric concentration.

Lưu ý: nhiều repo đứng đầu query push có một actor và tên gợi ý automation.
Đây là dấu hiệu cần xem xét thêm, không phải bằng chứng tất cả đều là bot.
Không diễn giải top push thành mức đóng góp của con người; heuristic `[bot]`
chưa loại mọi automation.

## Sử dụng tiếp và giải phóng RAM

Sau kiểm chứng, Docker được tắt để giải phóng RAM; cụm, Secrets và dữ liệu vẫn
giữ nguyên. Bật Docker Desktop, chờ các pod Ready rồi chạy query bằng Git Bash:

```bash
kubectl -n bdsp get pods
sql=$(bash sql/hoang/render.sh sql/hoang/01_daily_overview.sql 2024-01-10 2024-01-11)
bash infra/scripts/trino-sql.sh "$sql"
bash infra/scripts/ui.sh
```

`ui.sh` mở cổng và in thông tin đăng nhập cục bộ; không lưu mật khẩu vào Git.
Chưa có dashboard export do Hoàng tạo: lần này mới kiểm tra Superset phục vụ SQL.
Khi chạy Spark tiếp, dùng `bash infra/scripts/serving.sh stop`, xong dùng `start`.
Không chạy `teardown.sh` để nghỉ: lệnh đó xoá cụm và làm mất dữ liệu dev.

Nếu muốn đo bộ nhớ lại, chạy [monitor-memory.ps1](monitor-memory.ps1) ở một
terminal riêng với `-OutputCsv` và `-StopFile` là đường dẫn tuyệt đối. Dùng
file đầu ra mới; tạo StopFile hoặc Ctrl+C để dừng. Bộ đo dùng cùng các counter
Windows như lần thử này, lấy mẫu mỗi 5 giây. Số WSL private không phải số byte
đã ghi xuống swap/pagefile.

## Sửa theo review Huy ngày 03/12/2026

Tất cả SQL là template `{{START_DATE}}`/`{{END_DATE}}`; render bằng
[render.sh](../../sql/hoang/render.sh) trước khi gửi Trino. Script kiểm tra ngày ISO
và khoảng không rỗng. Query 03 nhóm bằng timestamp giờ đầy đủ để không trộn các
ngày; query 04 chỉ chọn repo có ít nhất 20 push và **ba actor_id khác nhau**.
Actor ID được dùng thay login để không đếm sai khi đổi tên. Bộ lọc này giảm nhóm
một actor nhưng không chứng minh các actor còn lại là người thật.

[reference-g3.csv](reference-g3.csv) chép nguyên số theo ngày của Hiếu từ
[data-quality.md tại commit c6d8208](https://github.com/HuyL13/bdsp-github-ecosystem/blob/c6d82089704072f0af1fab67f2105303810b786d/docs/data-quality.md#theo-ngày).
Đây là tham chiếu độc lập với lần chạy trên máy Hoàng, không phải đếm raw bằng
một parser thứ hai. Verifier so từng ngày: raw/rejected/duplicate/valid, daily SQL,
hourly SQL và tổng Spark/Trino. Không giả định luôn có 360 nhóm giờ/type hay 50 repo.
Reconcile đếm nhóm `(repo_id, tháng UTC)`, kể cả repo_id NULL, theo đúng GROUP BY Spark.

Lần chạy mới ghi ngày vào `run-config.json`, dùng:

```powershell
./experiments/hoang-one-day/verify-results.ps1 -Results ./experiments/hoang-one-day/results/TEN_LAN_CHAY -Reference ./experiments/hoang-one-day/reference-g3.csv
```

Ngoài tuần G3, truyền CSV tham chiếu độc lập cùng schema, đủ mỗi ngày trong khoảng.
`valid_unique` phải là số event của từng ngày UTC trong cohort sau khử trùng toàn
phạm vi; không cộng mù số unique theo từng batch nếu có ID trùng giữa ngày.
Verifier dừng khi thiếu tham chiếu, không tự lấy số kỳ vọng từ chính log đang kiểm tra.
Log cũ thiếu metadata phải truyền ngày và chỉ được đối soát repo trong một tháng.
`-NoWrite` kiểm tra mà không sửa log/kết quả lịch sử.

Kiểm chứng lần sửa: [review-20261203](results/review-20261203/) lưu sáu query
Trino chạy lại trên dữ liệu hiện có và fixture Trino hai tháng (3 event, 2 repo,
3 nhóm repo/tháng). Các kiểm tra PowerShell dùng fixture tổng hợp để bắt lỗi
đếm nhóm, sai tham chiếu, thiếu ngày, actor dưới ngưỡng và iteration giả làm submit.
Kiểm tra Bash mock tác vụ bên ngoài để xác nhận chuyển ngày cuối và ba lệnh submit.
**Không chạy lại toàn bộ tải/parse/ba application mới trong lần review này.**

```bash
bash experiments/hoang-one-day/test-runner.sh
bash experiments/hoang-one-day/check-review.sh 2024-01-10 2024-01-11 OUTPUT_MOI
```

```powershell
./experiments/hoang-one-day/test-verifier.ps1
```

Xem [trả lời review và bàn giao](../../docs/REVIEW-Hoang-2026-12-03.md) cho trạng thái từng ý.
