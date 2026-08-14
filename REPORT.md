# POC Report – GitHub Connector

---

## 1. Vấn đề

Xây dựng một GitHub Connector POC — lấy dữ liệu từ một GitHub repository và lưu ra JSON files.

**Yêu cầu cụ thể:**
- Input: GitHub repository URL + optional Personal Access Token
- Output: 5 file JSON (`repository.json`, `issues.json`, `pull_requests.json`, `commits.json`, `users.json`)
- Tham khảo kiến trúc Airbyte Python CDK và open-source GitHub connector của Airbyte
- Giữ nguyên dữ liệu từ API, không normalize sớm


## 2. Cách triển khai

### 2.1 Nghiên cứu

Đọc source code thực tế của:
- `airbyte_cdk.sources.streams.http.HttpStream` — base class cho HTTP streams
- `source_github.streams.GithubStream` — GitHub connector implementation
- `airbyte_cdk.models.AirbyteMessage` — protocol models


### 2.2 Cấu trúc thư mục

```
C:\Py_Task1\
├── main.py                       # Entry point
├── config.json.example           # Config mẫu (Airbyte-style)
├── requirements.txt              # Chỉ 1 dependency: requests
├── README.md                     # Documentation đầy đủ
├── connector/
│   ├── github_client.py          # HTTP client (auth, retry, backoff)
│   ├── http_stream.py            # Base HttpStream (mirror CDK)
│   ├── github_stream.py          # GitHub-specific base
│   ├── state.py                  # State management
│   ├── writer.py                 # JSON output
│   └── streams/
│       ├── repository.py
│       ├── issues.py
│       ├── pull_requests.py
│       ├── commits.py
│       └── users.py
└── tests/                        # 39 unit tests
    ├── test_github_client.py     # 9 tests
    ├── test_streams.py           # 16 tests
    ├── test_url_parser.py        # 8 tests
    └── test_writer.py            # 6 tests
```

### 2.3 Các tính năng đã triển khai

| # | Tính năng | Mô tả |
|---|---|---|
| 1 | **CDK-faithful architecture** | Base class mirror đúng interface HttpStream của Airbyte CDK |
| 2 | **check_connection()** | Verify repo + token trước khi chạy  |
| 3 | **Python logging** | Logging timestamp, level (INFO/DEBUG/WARNING/ERROR) |
| 4 | **Retry + backoff** | Auto retry khi rate limit (429) hoặc server error (5xx), đọc X-RateLimit-Reset |
| 5 | **Incremental sync** | `--since` parameter, lưu state.json, lần chạy sau chỉ fetch data mới |
| 6 | **Config file** | `--config config.json` giống Airbyte connector |
| 7 | **ENV variable** | Đọc GITHUB_TOKEN từ environment variable |
| 8 | **Unit tests** | 39 tests mocked |
| 9 | **Error handling** | 404 (repo not found), 401 (auth failed), 422 (pagination exhausted), 429 (rate limit) |

### 2.4 GitHub API endpoints sử dụng

| Stream | Endpoint | Params |
|---|---|---|
| repository | `GET /repos/{owner}/{repo}` | — |
| issues | `GET /repos/{owner}/{repo}/issues` | `state=all`, `sort=updated`, `direction=asc`, `since` |
| pull_requests | `GET /repos/{owner}/{repo}/pulls` | `state=all`, `sort=updated`, `direction=asc` |
| commits | `GET /repos/{owner}/{repo}/commits` | `since` |
| users | `GET /repos/{owner}/{repo}/contributors` | `anon=true` |

---

## 3. Kết quả

### 3.1 Unit Tests

```
39 passed in 0.20s

test_github_client.py   9 tests  — GET, 404, 401, 429 retry, 5xx retry, auth
test_streams.py        16 tests  — paths, PR filter, since, transform, pagination
test_url_parser.py      8 tests  — valid/invalid URL parsing
test_writer.py          6 tests  — JSON output, unicode, empty, directory creation
```

### 3.2 E2E Tests

| # | Test Case | Kết quả | Chi tiết |
|---|---|---|---|
| 1 | Full sync (`airbytehq/airbyte-python-cdk`) | PASSED | 3,054 records trong 60s |
| 2 | Verify JSON files | PASSED | Tất cả 6 files valid JSON |
| 3 | Incremental `--since 2026-08-01` | PASSED | issues: 86→3, commits: 1842→7 |
| 4 | Repo không tồn tại (404) | PASSED | `Connection check FAILED: Repository not found` |
| 5 | URL sai domain | PASSED | `Expected a github.com URL` |
| 6 | Token sai (401) | PASSED | `Authentication failed` |
| 7 | Config file (`psf/requests`) | PASSED | 3,891 records từ config.json |

### 3.3 Kết quả chi tiết — Full Sync

**Repo:** `airbytehq/airbyte-python-cdk`

```
=======================================================
  EXTRACTION COMPLETE
=======================================================
  Stream                 Records  Output File
  --------------------  --------  -------------------------
  repository                   1  output/repository.json
  issues                      86  output/issues.json
  pull_requests             1018  output/pull_requests.json
  commits                   1842  output/commits.json
  users                      107  output/users.json
  --------------------  --------  -------------------------
  TOTAL                     3054
=======================================================
```

### 3.4 Kết quả Incremental Sync

**Repo:** `airbytehq/airbyte-python-cdk`, `--since 2026-08-01`

| Stream | Full Sync | Incremental (since 08-01) | Giảm |
|---|---|---|---|
| repository | 1 | 1 | — |
| issues | 86 | 3 | 96.5% |
| pull_requests | 1018 | 1018 | 0% (*) |
| commits | 1842 | 7 | 99.6% |
| users | 107 | 107 | — |

(*) PR endpoint không hỗ trợ `since` parameter native, cần filter client-side (future improvement).

---

## 4. Cách chạy

```bash
# Cài dependency
pip install -r requirements.txt

# Full sync
python main.py https://github.com/owner/repo --token ghp_xxxxx

# Incremental sync
python main.py https://github.com/owner/repo --token ghp_xxxxx --since 2026-08-01

# Config file
python main.py --config config.json

# Chạy tests
python -m pytest tests/ -v
```

---

## 5. Kết luận

POC đã chứng minh thành công:

**Có thể reuse pattern của Airbyte CDK** để xây dựng connector riêng mà không cần install toàn bộ CDK