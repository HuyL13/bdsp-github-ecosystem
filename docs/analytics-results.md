# Kết quả Phân tích Hệ sinh thái GitHub 2024 (Analytics A1–A9 — 30 ngày G6)

Toàn bộ 9 phân tích A1–A9 được chạy trên **toàn bộ 30 ngày dữ liệu G6 năm 2024** (`2024-01-10` → `< 2024-12-25`, snapshot chốt `5251356623844230468`, **147.033.443 event** từ `7.821.015` actor trên `14.388.270` repo). Mã SQL lưu trong [`sql/analytics/`](../sql/analytics/), kết quả CSV lưu trong [`experiments/analytics/results/`](../experiments/analytics/results/), và các bảng tổng hợp được ghi vào `lake.gold.*` phục vụ Dashboard Superset ([`docs/img/superset-dashboard-30days.png`](img/superset-dashboard-30days.png)).

> **Ghi chú thực thi:** 8/9 truy vấn quét trực tiếp toàn bảng `lake.curated.events` (147,03M dòng). Trino (`2 worker × 4G heap`) chạy trực tiếp A4, A5, A6, A9 (khớp tuyệt đối); toàn bộ 9 bảng `lake.gold.*` và 9 file CSV được Spark SQL (`spark-jobs/analytics/run_analytics_gold.py`) tính chính xác với cơ chế disk-spilling shuffle (không cần ước lượng xấp xỉ).

---

## A1. Khối lượng event theo `type` & repo hoạt động theo thời gian
- **SQL:** [`sql/analytics/a01_volume_by_day_type.sql`](../sql/analytics/a01_volume_by_day_type.sql) · **CSV:** [`a01_volume_by_day_type.csv`](../experiments/analytics/results/a01_volume_by_day_type.csv) (450 dòng = 30 ngày × 15 loại).
- **Diễn giải:** `PushEvent` chiếm ưu thế tuyệt đối (**64,03%**, 94,14M event), tiếp theo là `CreateEvent` (11,58%), `PullRequestEvent` (5,83%), `WatchEvent` (4,02%) và `IssueCommentEvent` (3,65%). Ngày cao điểm nhất đạt **6,29M event** (`2024-02-24` do đột biến 4,97M `PushEvent`), thấp nhất **3,61M event** (`2024-08-10`, Thứ Bảy). Số repo hoạt động mỗi ngày thường dao động từ **830k–895k repo**, giảm xuống **634k–678k repo** vào cuối tuần.

## A2. Số lượng contributor duy nhất & xu hướng Push / Issue / PR / Fork theo ngày
- **SQL:** [`sql/analytics/a02_core_type_trends.sql`](../sql/analytics/a02_core_type_trends.sql) · **CSV:** [`a02_core_type_trends.csv`](../experiments/analytics/results/a02_core_type_trends.csv) (30 dòng).
- **Diễn giải:** Trung bình ngày làm việc có **645k–698k unique non-bot contributor** (tổng 30 ngày: `7,82M` người), giảm mạnh khoảng **28%–33%** vào Thứ Bảy/Chủ Nhật (còn `455k–499k` người). Xu hướng `PullRequestEvent` (~300k–360k ngày thường → ~170k–180k cuối tuần) và `IssuesEvent` (~80k–90k → ~53k–57k) phản ánh nhịp làm việc công sở rõ hơn nhiều so với `PushEvent` và `WatchEvent` (vốn vẫn giữ mức cao nhờ dự án cá nhân và CI/CD tự động).

## A3. Quỹ đạo tăng trưởng của các kho mã nguồn hàng đầu (Repository Growth Trajectories)
- **SQL:** [`sql/analytics/a03_repo_growth_trajectories.sql`](../sql/analytics/a03_repo_growth_trajectories.sql) · **CSV:** [`a03_repo_growth_trajectories.csv`](../experiments/analytics/results/a03_repo_growth_trajectories.csv) (526 dòng cho top 20 repo theo tổng số actor non-bot).
- **Diễn giải:** Top 20 repo thu hút đông người tương tác nhất trong năm 2024 chia thành hai nhóm quỹ đạo rõ rệt: (1) nhóm **duy trì bền bỉ 30/30 ngày mẫu** như `home-assistant/core` (24.897 event), `ollama/ollama` (10.310 event), `langgenius/dify` (8.077 event), `codecrafters-io/build-your-own-x` (7.870 event); và (2) nhóm **bùng nổ theo sự kiện mở nguồn (viral launch)** như `zed-industries/zed` (23 ngày từ khi mở nguồn), `hacksider/Deep-Live-Cam` (24 ngày) và `maybe-finance/maybe` (10.623 lượt actor cộng dồn).

## A4. Mức độ tập trung đóng góp (Contributor Concentration — Gini & Top 1% / 5% / 10%)
- **SQL:** [`sql/analytics/a04_contributor_gini_concentration.sql`](../sql/analytics/a04_contributor_gini_concentration.sql) · **CSV:** [`a04_contributor_gini_concentration.csv`](../experiments/analytics/results/a04_contributor_gini_concentration.csv).

| Phạm vi (Non-bot) | Unique Actors | Total Events | **Gini** | **Top 1% share** | Top 5% share | Top 10% share |
|---|---:|---:|---:|---:|---:|---:|
| **ALL_EVENTS** | 7.815.619 | 113.501.249 | **0,7826** | **45,29%** | 61,29% | 70,68% |
| `PushEvent` | 4.916.360 | 70.867.740 | **0,7968** | **51,92%** | 64,66% | 72,80% |
| `IssueCommentEvent` | 697.903 | 3.394.109 | **0,6911** | **32,86%** | 53,29% | 64,05% |
| `PullRequestEvent` | 991.633 | 6.279.063 | **0,6536** | **24,79%** | 44,03% | 56,26% |
| `IssuesEvent` | 577.468 | 2.147.245 | **0,6264** | **26,14%** | 45,42% | 57,27% |
| `WatchEvent` | 1.859.048 | 5.915.373 | **0,5648** | **18,69%** | 38,14% | 50,33% |
| `ForkEvent` | 850.506 | 1.486.744 | **0,3793** | **15,24%** | 29,74% | 39,18% |

- **Diễn giải:** Hệ sinh thái GitHub tuân theo phân bố lũy thừa cực lệch: ngay cả khi đã loại `[bot]`, **Top 1% người dùng tạo ra 45,29% tổng event** (Gini = `0,7826`) và **51,92% tổng PushEvent** (Gini = `0,7968`, một phần do các tài khoản tự động không có hậu tố `[bot]` với tài khoản cao nhất đạt 2,46M push). Ngược lại, `ForkEvent` có độ tập trung thấp nhất (Gini = `0,3793`) vì phần lớn lập trình viên chỉ fork một vài kho phục vụ học tập hoặc đóng góp lẻ.

## A5. Quan hệ Issue → Pull Request
- **SQL:** [`sql/analytics/a05_issue_pr_relationship.sql`](../sql/analytics/a05_issue_pr_relationship.sql) · **CSV:** [`a05_issue_pr_relationship.csv`](../experiments/analytics/results/a05_issue_pr_relationship.csv) (top 50 repo có ≥ 20 issue và ≥ 20 PR).
- **Diễn giải:** Dữ liệu phân tách rõ hai mô hình vận hành dự án lớn: (1) **kho gói/cấu hình thiên về PR** như `Homebrew/homebrew-core` (tỉ lệ PR/Issue = **113,9×**, merge rate `84,8%`, trung vị merge **0,80 giờ**), `NixOS/nixpkgs` (`8,30×`, `54,8%`, `21,9 giờ`), `MetaMask/eth-phishing-detect` (`19,33×`, `92,7%`); và (2) **sản phẩm người dùng cuối thiên về báo lỗi Issue** như `microsoft/vscode` (`0,25×`, 3.180 issue vs 791 PR), `zed-industries/zed` (`0,21×`), `AdguardTeam/AdguardFilters` (`0,07×`).
- **Giới hạn dữ liệu (nêu rõ cho báo cáo):** Payload GH Archive không có khoá ngoại liên kết trực tiếp `issue_id ↔ pr_id` (liên kết thực tế nằm trong văn bản tự do như `"Fixes #123"` vốn không lưu để giảm dung lượng), do đó A5 đo ở mức kho mã nguồn (tỉ lệ PR/Issue, tỉ lệ merge, thời gian đóng issue & merge PR trung vị).

## A6. Phân bố thời gian theo Giờ (UTC) và Thứ trong tuần
- **SQL:** [`sql/analytics/a06_temporal_hour_and_dow.sql`](../sql/analytics/a06_temporal_hour_and_dow.sql) · **CSV:** [`a06_temporal_hour_and_dow.csv`](../experiments/analytics/results/a06_temporal_hour_and_dow.csv) (31 dòng = 7 thứ + 24 giờ).
- **Diễn giải:** Theo thứ trong tuần, Thứ Hai → Thứ Năm duy trì đỉnh **5,05M–5,26M event/ngày**, Thứ Sáu giảm nhẹ (`4,73M`), còn Thứ Bảy/Chủ Nhật giảm **~14%** xuống `4,46M–4,50M/ngày`. Theo giờ UTC, lưu lượng người dùng đạt đỉnh vào khung **12h–16h UTC** (giao thoa giờ làm việc chiều Châu Âu và sáng Bờ Đông Hoa Kỳ, ~240k–260k/giờ), trong khi **tỉ lệ bot vọt lên 32,61% (00h UTC) và 35,23% (01h UTC)** do các tác vụ cron GitHub Actions chạy vào nửa đêm UTC (so với mức nền `18,5%–20,0%` ban ngày).

## A7. Kho mã nguồn tăng hoạt động đột biến (Anomalous Activity Spikes)
- **SQL:** [`sql/analytics/a07_anomalous_repo_growth.sql`](../sql/analytics/a07_anomalous_repo_growth.sql) · **CSV:** [`a07_anomalous_repo_growth.csv`](../experiments/analytics/results/a07_anomalous_repo_growth.csv) (top 50 repo có ≥ 5 ngày nền trước đó, `prior_avg >= 10`, `peak_events >= 200`, `peak_actors >= 30`).
- **Diễn giải:** Công thức `spike_ratio = peak_events / prior_avg_events` phát hiện chính xác các hiện tượng "bùng nổ cộng đồng" nổi tiếng năm 2024: `wzdnzd/aggregator` (**87,36×**, 1.407 event ngày `2024-11-10` vs nền 16,1), `atherosai/ui` (**75,0×**), `zen-browser/desktop` (**65,8×**, 1.230 sao mới ngày `2024-08-24`), `wgh136/PicaComic` (**60,38×**), `nicbarker/clay` (**50,1×** ngày `2024-12-24`), `RSSNext/Follow` (**47,69×**, 1.018 sao mới ngày `2024-09-10`), `coollabsio/coolify` (**36,85×**, 1.925 actor ngày `2024-06-10`). Điểm chung là gần như toàn bộ đợt tăng đột biến được dẫn dắt bởi `WatchEvent` (lên xu hướng Hacker News / GitHub Trending) chứ không phải `PushEvent`.

## A8. Metric cộng đồng tự định nghĩa — Chỉ số Đa dạng & Duy trì (CDRI)
- **SQL:** [`sql/analytics/a08_community_diversity_retention.sql`](../sql/analytics/a08_community_diversity_retention.sql) · **CSV:** [`a08_community_diversity_retention.csv`](../experiments/analytics/results/a08_community_diversity_retention.csv) (top 50 repo có ≥ 500 event & ≥ 20 non-bot actor).
- **Hiếung cơ & Công thức:** Đếm tổng event không phân biệt được dự án cộng đồng khỏe mạnh với kho chỉ do 1–2 người/script vận hành. Chúng tôi đề xuất **Community Health Score = CDI × Retention**, gồm:
  1. **Contributor Diversity Index (CDI ∈ [0, 1]) — Entropy Shannon chuẩn hoá:** $\text{CDI} = -\frac{\sum_{i=1}^{K} p_i \ln p_i}{\ln K}$ với $p_i = \frac{\text{events}_i}{\text{total\_events}}$ (tiến về `1,0` khi đóng góp chia đều, về `0` khi một cá nhân áp đảo).
  2. **Repeat Actor Retention Rate (%):** tỉ lệ actor xuất hiện ở ≥ 2 ngày mẫu khác nhau trong kho.
- **Diễn giải:** Metric phân loại cực sắc nét: các cộng đồng phát triển lành mạnh, đồng đều và có độ gắn bó cao đạt điểm đứng đầu như `Expensify/App` (CDI **`0,7751`**, retention **`45,23%`**, score **`0,3506`**), `elastic/kibana` (`0,6662`, `46,24%`, **`0,3081`**), `llvm/llvm-project` (`0,7744`, `38,92%`, **`0,3014`**), `NixOS/nixpkgs` (`0,7151`, `36,75%`, **`0,2628`**). Trái lại, các kho nặng tự động hoá/mirror dù rất nhiều event lại có điểm rất thấp như `MetaMask/eth-phishing-detect` (CDI **`0,193`**, retention `10,24%`, score **`0,0198`**) hay `Homebrew/homebrew-core` (CDI `0,300`, score `0,0674`).

## A9. Phân tích lưu lượng Bot & Ảnh hưởng lên tập trung đóng góp (A4)
- **SQL:** [`sql/analytics/a09_bot_impact_analysis.sql`](../sql/analytics/a09_bot_impact_analysis.sql) · **CSV:** [`a09_bot_impact_analysis.csv`](../experiments/analytics/results/a09_bot_impact_analysis.csv).
- **Diễn giải:** Chỉ **5.396 tài khoản có hậu tố `[bot]`** (`0,07%` tổng số 7,82M tài khoản) sinh ra **`33.532.194` event = `22,81%` toàn bộ lưu lượng GitHub 2024**. Tỉ lệ bot đặc biệt cao ở các hành động tự động hoá CI/CD và kiểm duyệt: `CommitCommentEvent` (**62,16%**), `IssuesEvent` (**41,35%**), `ReleaseEvent` (**38,44%**), `IssueCommentEvent` (**36,77%**), `PullRequestEvent` (**26,71%**), `PushEvent` (**24,72%**), trong khi bằng **0,00%** ở `WatchEvent`, `ForkEvent`, `PublicEvent`.
- **Ảnh hưởng trực tiếp lên A4:** nếu không lọc bot, hệ số **Gini bị thổi phồng từ `0,7826` lên `0,8318` (+0,0492)** và tỉ trọng **Top 1% actor bị đẩy từ `45,29%` lên `57,64%` (+12,35 điểm phần trăm)** — khẳng định bước lọc bot là bắt buộc trước mọi phân tích hành vi con người.
