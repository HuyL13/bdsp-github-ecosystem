# Event schema v1 (bảng curated)

Tạo bởi [`spark-jobs/curate/parse_events.py`](../../spark-jobs/curate/parse_events.py). Catalog Iceberg `lake`, namespace **`lake.curated`**.
Quy tắc chuyển đổi chi tiết: [raw-to-curated.md](raw-to-curated.md). Phạm vi dữ liệu: [dataset-scope.md](dataset-scope.md).

## Quy ước chung

- Mọi thời gian là `TIMESTAMP` UTC (`spark.sql.session.timeZone=UTC`).
- Mọi bảng event được partition bằng **`days(created_at)`** (layout A, hidden partitioning của Iceberg):
  lọc theo `created_at` (ví dụ `WHERE created_at >= TIMESTAMP '2024-01-10'`) thì được **partition pruning**. `event_date` không phải cột partition: lọc theo nó chỉ bỏ qua được file nhờ thống kê min/max, nên thí nghiệm partition phải lọc theo `created_at`.
- `id` là khoá, **duy nhất** trong mỗi bảng (khử trùng khi nạp).
- Mọi bảng riêng theo loại có chung 7 cột đầu, nối với `events` qua `id` (cùng `event_date`):

| Cột chung | Kiểu | Nguồn JSON |
|---|---|---|
| `id` | BIGINT | `id` (chuỗi số → BIGINT) |
| `created_at` | TIMESTAMP | `created_at` |
| `event_date` | DATE | `to_date(created_at)` |
| `actor_id`, `actor_login` | BIGINT, STRING | `actor.id`, `actor.login` |
| `repo_id`, `repo_name` | BIGINT, STRING | `repo.id`, `repo.name` (`owner/name`) |

## `events` — mọi event, 1 dòng / event

| Cột | Kiểu | Ghi chú |
|---|---|---|
| `id` | BIGINT | |
| `type` | STRING | `PushEvent`, `PullRequestEvent`, … |
| `created_at`, `event_date` | TIMESTAMP, DATE | |
| `actor_id`, `actor_login` | BIGINT, STRING | |
| `repo_id`, `repo_name` | BIGINT, STRING | |
| `org_id`, `org_login` | BIGINT, STRING | NULL nếu repo không thuộc organization (~77%) |
| `public` | BOOLEAN | |
| `payload_json` | STRING | Payload gốc, **chỉ** cho loại không có bảng riêng (`MemberEvent`, `GollumEvent`, `CommitCommentEvent`, `DiscussionEvent`, loại mới). Đọc bằng `get_json_object` / `json_extract_scalar` |

`WatchEvent` (gắn sao, payload chỉ có `action=started`) và `PublicEvent` (payload rỗng) **không có bảng riêng**: dùng `events WHERE type = 'WatchEvent'`.

## Bảng riêng theo loại event

Chỉ liệt kê cột thêm ngoài 7 cột chung.

### `push_events` (PushEvent)
| Cột | Kiểu | Nguồn |
|---|---|---|
| `push_id` | BIGINT | `payload.push_id` |
| `ref` | STRING | `payload.ref` (`refs/heads/main`) |
| `head`, `before` | STRING | SHA sau/trước push |
| `commit_count` | INT | `payload.size`, nếu thiếu thì `size(payload.commits)` |
| `distinct_commit_count` | INT | `payload.distinct_size` (NULL từ 10/2025) |

### `pull_request_events` (PullRequestEvent)
| Cột | Kiểu | Nguồn `payload.pull_request.*` |
|---|---|---|
| `action` | STRING | `payload.action`: opened, closed, reopened, labeled, … |
| `number`, `pr_id` | INT, BIGINT | `payload.number`, `id` |
| `state`, `title`, `draft` | STRING, STRING, BOOLEAN | |
| `author_id`, `author_login`, `author_association` | | `user.*`, `author_association` (OWNER, MEMBER, CONTRIBUTOR, NONE…) |
| `pr_created_at`, `pr_closed_at`, `pr_merged_at` | TIMESTAMP | NULL nếu chưa đóng / chưa merge |
| `merged` | BOOLEAN | |
| `commits`, `additions`, `deletions`, `changed_files`, `comments`, `review_comments` | INT | |
| `labels` | ARRAY&lt;STRING&gt; | tên label |
| `head_ref`, `head_repo_id`, `base_ref` | | nhánh nguồn / repo nguồn (fork) / nhánh đích |

> "PR được merge" = `action = 'closed' AND merged`.

### `issues_events` (IssuesEvent)
`action`, `number`, `issue_id`, `title`, `state`, `state_reason`, `author_id`, `author_login`, `author_association`,
`comments` (INT), `issue_created_at`, `issue_closed_at`, `labels` (ARRAY&lt;STRING&gt;).

### `issue_comment_events` (IssueCommentEvent)
`action`, `issue_number`, `issue_id`, `is_pull_request` (comment trên PR hay issue), `comment_id`, `author_association`,
`body_length` (số ký tự, không lưu nội dung).

### `pull_request_review_events` (PullRequestReviewEvent)
`action`, `pr_number`, `pr_id`, `review_id`, `review_state` (approved, commented, changes_requested), `author_association`, `submitted_at`.

### `pull_request_review_comment_events` (PullRequestReviewCommentEvent)
`action`, `pr_number`, `pr_id`, `comment_id`, `review_id`, `in_reply_to_id`, `path` (file được comment), `author_association`, `body_length`.

### `fork_events` (ForkEvent)
`forkee_id`, `forkee_full_name`, `forkee_owner_id`, `forkee_owner_login` (repo mới tạo ra từ fork). `repo_*` là repo bị fork.

### `create_events` / `delete_events` (CreateEvent / DeleteEvent)
`ref`, `ref_type` (repository, branch, tag), `pusher_type`; `create_events` thêm `master_branch`, `description`.
`create_events WHERE ref_type = 'repository'` = repo mới.

### `release_events` (ReleaseEvent)
`action`, `release_id`, `tag_name`, `name`, `draft`, `prerelease`, `published_at`, `asset_count`.

## Bảng vận hành

| Bảng | Nội dung |
|---|---|
| `ingest_runs` | 1 dòng / ngày raw: `batch_date`, `metrics` (JSON: raw_lines, rejected theo lý do, duplicates_in_batch, valid_unique, số dòng thêm vào từng bảng) |
| `rejected_lines` | Dòng bị loại: `batch_date`, `source_file`, `reject_reason`, `value` (2000 ký tự đầu) |

## Ví dụ query

```sql
-- Repo được gắn sao nhiều nhất mỗi ngày
SELECT event_date, repo_name, count(*) AS stars
FROM lake.curated.events WHERE type = 'WatchEvent'
GROUP BY event_date, repo_name ORDER BY stars DESC LIMIT 20;

-- PR được merge và kích thước thay đổi theo repo
SELECT repo_name, count(*) AS merged_prs, sum(additions + deletions) AS lines_changed
FROM lake.curated.pull_request_events WHERE action = 'closed' AND merged
GROUP BY repo_name ORDER BY merged_prs DESC LIMIT 20;

-- Contributor bên ngoài (không phải owner/member) theo repo
SELECT repo_name, count(DISTINCT author_id) AS outside_contributors
FROM lake.curated.pull_request_events
WHERE action = 'opened' AND author_association NOT IN ('OWNER', 'MEMBER', 'COLLABORATOR')
GROUP BY repo_name ORDER BY 2 DESC LIMIT 20;

-- Org hoạt động nhiều nhất
SELECT org_login, count(*) FROM lake.curated.events WHERE org_id IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 20;
```
