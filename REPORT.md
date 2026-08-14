# POC Report – GitHub Connector


## 1. Vấn đề

Xây dựng một GitHub Connector POC — lấy dữ liệu từ một GitHub repository và lưu ra JSON files.

**Yêu cầu cụ thể:**
- Input: GitHub repository URL + optional Personal Access Token
- Output: 5 file JSON (`repository.json`, `issues.json`, `pull_requests.json`, `commits.json`, `users.json`)
- Tham khảo kiến trúc Airbyte Python CDK và open-source GitHub connector của Airbyte
- Giữ nguyên dữ liệu từ API, không normalize sớm

## 2. Cách triển khai (Mixed Architecture)

Thay vì tự code toàn bộ từ đầu hoặc sử dụng nguyên xi thư viện đóng gói `source-github` (rất cồng kềnh và khó tùy biến), dự án sử dụng chiến lược **"Mix"**:
- **Tái sử dụng (Reuse):** Sử dụng các module cốt lõi của thư viện `airbyte-cdk` (như `HttpStream`, `TokenAuthenticator`) để xử lý các logic chung (Gọi mạng, Phân trang, Retry tự động khi gặp lỗi 429/5xx).
- **Tự lập trình (Custom Code):** Tự viết các luồng xử lý API cụ thể (Concrete Streams) và bộ ghi file JSON cục bộ để giữ cho ứng dụng nhẹ, độc lập và xuất ra đúng định dạng JSON thô.

### 2.1 Các tính năng nổi bật

| # | Tính năng | Mô tả |
|---|---|---|
| 1 | **CDK Integration** | Kế thừa trực tiếp `HttpStream` chuẩn công nghiệp của Airbyte |
| 2 | **Token Authentication** | Dùng `TokenAuthenticator` chuẩn của CDK để tự gắn Bearer Token |
| 3 | **Auto Retry & Backoff** | CDK tự động xử lý Rate Limit (429) và Server Error (5xx) |
| 4 | **Incremental sync** | Tham số `--since`, tự động lưu cursor vào `state.json` để chỉ tải bản ghi mới ở lần chạy sau |
| 5 | **Data Filtering** | Lọc bỏ tự động Pull Requests ra khỏi luồng Issues (do API GitHub trộn lẫn) |
| 6 | **Unit tests** | 27 tests tự động kiểm thử toàn bộ logic phân tích URL, Stream và Writer |

---

## 3. Kết quả Kiểm thử (Verification)

### 3.1 Unit Tests

```
27 passed in 1.67s

test_streams.py        13 tests  — path overrides, PR filtering, since params, transformations
test_url_parser.py      8 tests  — valid/invalid URL parsing logic
test_writer.py          6 tests  — JSON output format, unicode handling, directory creation
```

### 3.2 E2E Tests (Kéo dữ liệu thật)

**Repo:** `kellyjonbrazil/jc` (Public Repo)

```
=======================================================
  EXTRACTION COMPLETE
=======================================================
  Stream                 Records  Output File
  --------------------  --------  -------------------------
  repository                   1  output/repository.json
  issues                     382  output/issues.json
  pull_requests              306  output/pull_requests.json
  commits                   3975  output/commits.json
  users                       30  output/users.json
  --------------------  --------  -------------------------
  TOTAL                     4694
=======================================================
  State : output/state.json
=======================================================
```

---

## 4. Cách chạy dự án

```bash
# 1. Cài đặt thư viện (Bao gồm airbyte-cdk)
pip install -r requirements.txt

# 2. Chạy Full Sync với Token
python main.py https://github.com/owner/repo --token ghp_xxxxx

# 3. Chạy Incremental Sync (Chỉ tải dữ liệu mới từ ngày chỉ định)
python main.py https://github.com/owner/repo --token ghp_xxxxx --since 2026-08-01

# 4. Chạy qua Config File
python main.py --config config.json

# 5. Chạy Unit Test
pytest tests/
```

---

## 5. Kết luận

**Chứng minh tính khả thi của việc Tái sử dụng (Reuse) thư viện mã nguồn mở**:
Bằng cách import thư viện `airbyte-cdk`, chúng ta không cần "phát minh lại bánh xe" đối với các bài toán chung chung như gọi mạng hay phân trang. Đồng thời, việc tự định nghĩa các lớp `Stream` giúp chúng ta hoàn toàn kiểm soát được Business 