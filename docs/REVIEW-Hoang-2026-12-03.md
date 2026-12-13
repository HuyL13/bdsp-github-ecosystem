# Xử lý review Huy — PR #3

Nguồn: [review của HuyL13 ngày 02/12/2026](https://github.com/HuyL13/bdsp-github-ecosystem/pull/3#issuecomment-7342804623).
Nhánh sửa: `hoang-analytics-one-day`; tài khoản đẩy PR: `hanog435`.

## Trạng thái từng yêu cầu

| Ý review | Xử lý |
|---|---|
| 1. Query 04 chủ yếu một actor | Đã thêm ít nhất ba actor_id khác nhau, giữ ngưỡng 20 push. Actor ID tránh đếm hai lần khi đổi login. Chạy lại Trino: 50 kết quả, tối thiểu ba actor. Vẫn có thể có automation. |
| 2. Gắn cứng ngày và số kỳ vọng | SQL nhận khoảng UTC qua render.sh; run.sh nhận start/end loại trừ, chuyển sang end bao gồm cho ingestion/parser. Verifier lấy ngày từ metadata mới hoặc tham số log cũ; số kỳ vọng lấy CSV tham chiếu. |
| 3. Tham chiếu độc lập và nhiều tháng | CSV trích báo cáo của Hiếu tại commit cố định; đối chiếu từng ngày thay vì tự lấy số từ log Hoàng. SQL reconcile đếm nhóm repo/tháng theo GROUP BY, hỗ trợ repo_id NULL. Fixture Trino hai tháng có 2 repo nhưng 3 nhóm, verifier bắt được lỗi dùng 2 thay cho 3. |
| 4. Ba iteration khác ba application | run.sh mới submit ba SparkApplication tên riêng, mỗi application một iteration. Đã kiểm tra lệnh điều phối bằng mock; chưa thực thi lại ba application. Log 02/12 giữ nguyên và ghi rõ là ba iteration cùng application. Thí nghiệm chính thức tiếp tục dùng script của Huy. |
| 5. Phần việc còn thiếu | Giữ checklist chưa hoàn thành trong PROGRESS-Hoang: Gini/top 1%, growth, issue → PR, dashboard export, data scale, execution plan, báo cáo. Không đánh dấu toàn bộ Hoàng hoàn thành. |
| 6. Checkbox TASKS.md nhánh Hoang | Chờ Huy merge PR rồi đồng bộ theo yêu cầu review. TASKS.md không được thêm vào main qua PR này. |

## Bằng chứng kiểm chứng

[Log lần sửa](../experiments/hoang-one-day/results/review-20261203/) và
[validation.json](../experiments/hoang-one-day/results/review-20261203/validation.json):

- Chạy lại cả năm query và query đối soát trên Trino, dữ liệu UTC 2024-01-10 hiện có.
- Daily 15 dòng và hourly 360 dòng cùng tổng 5.048.176, khớp tham chiếu của Hiếu.
- Reconcile: 883.666 repo/tháng, 883.666 repo, 683.259 actor, ID không trùng.
- Query 04: 50 repo, mỗi repo ít nhất ba actor, đạt ngưỡng push.
- Fixture Trino xuyên 31/01–01/02: 3 event, 2 repo, **3 nhóm repo/tháng**.
- Contract test PowerShell: nhận fixture hai tháng; từ chối repo-month sai, số tham chiếu sai,
  thiếu ngày, actor dưới ngưỡng và iteration giả làm lần submit độc lập.
- Contract test Bash: khoảng hai tháng truyền đúng ngày cho download/parse/SQL/benchmark,
  ba lần submit riêng, 17 bước thành công khi tác vụ bên ngoài được mock;
  từ chối ngày không hợp lệ, khoảng rỗng và chuỗi ngày không an toàn.
- Kiểm tra log end-to-end cũ bằng verifier mới và `-NoWrite`: PASS, không sửa log lịch sử.

Lần review chỉ chạy SQL trên dữ liệu đã có; không tải/parse lại, không chạy Spark mới
và không coi fixture là dữ liệu GH Archive thực nhiều tháng. Chưa kiểm chứng end-to-end
với G6 hoặc cohort thực xuyên nhiều tháng. Docker đã được dừng lại sau kiểm tra,
giữ nguyên cụm và dữ liệu.

## Bàn giao tiếp

Huy review phần sửa (1)/(2) và merge PR khi đạt yêu cầu. Sau merge, Hoàng đồng bộ
nhánh `Hoang`, cập nhật checkbox TASKS.md đúng phần đã hoàn thành; không đánh dấu
thí nghiệm chính thức hoặc dashboard khi chưa có kết quả.

Hiếu cung cấp cohort G6 và tham chiếu theo ngày độc lập khi có dữ liệu ngoài tuần G3;
CSV hiện chỉ phủ 10–16/01/2024. Trước thí nghiệm lớn cần thống nhất snapshot,
bot filter, phạm vi UTC và khử trùng giữa ngày. Huy đã đề xuất nhận benchmark G7;
việc chạy scale-out/fault chính thức phụ thuộc cụm thí nghiệm và G6.

Hướng dẫn lệnh mới và nguồn CSV: [README thí nghiệm](../experiments/hoang-one-day/README.md).
Phần analytics còn lại: [PROGRESS-Hoang](PROGRESS-Hoang.md).
