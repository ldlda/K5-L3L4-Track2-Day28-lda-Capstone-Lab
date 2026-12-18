# Định nghĩa dữ liệu và chỉ số Gold (nhóm vin-day28)

Tài liệu này chốt định nghĩa các chỉ số tổng hợp ở tầng Gold và `serving.account_features` theo yêu cầu của [docs/DATA-SPEC.md](DATA-SPEC.md).

## Định nghĩa `gold/account_facts` và `serving.account_features`

- `confirmed_orders`: số lượng đơn hàng trong `silver/orders` thuộc `account_id` có `status IN ('confirmed', 'paid')`.
- `confirmed_total_vnd`: tổng `amount_vnd` của các đơn hàng trong `silver/orders` thuộc `account_id` có `status IN ('confirmed', 'paid')`.
- `open_credit_requests`: số lượng yêu cầu nâng hạn mức trong `silver/credit_requests` thuộc `account_id` có `status = 'submitted'`.
- `gold_version`: phiên bản Delta mới nhất của `gold/account_facts` đã được bước `publish` ghi vào `serving.account_features` và `manifests/latest.json`.

Định nghĩa này nhất quán 100% giữa:
1. Bảng Delta `gold/account_facts` và `gold/region_summary`
2. Bảng Postgres `serving.account_features`
3. Kết quả API `pipeline` (`/facts/{account_id}`, `/gold/region_summary`), công cụ MCP `query_gold`, và câu trả lời của `agent-api`.

## Trần hạn mức tín dụng theo phân khúc (Data Contract)

- `sme`: tối đa `400.000.000` VND (400 triệu VND)
- `mid`: tối đa `2.000.000.000` VND (2 tỷ VND)
- `enterprise`: tối đa `10.000.000.000` VND (10 tỷ VND)
