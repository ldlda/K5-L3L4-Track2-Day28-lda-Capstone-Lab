# Capstone Day 28 · Trợ lý dữ liệu nội bộ (`vin-day28`)

Nền tảng **Trợ lý dữ liệu nội bộ tiếng Việt** chạy hoàn chỉnh bằng Docker Compose (22 container chạy thường trực + 1 container `register-cdc` chạy một lần), kết nối dữ liệu thật Postgres (CRM/ERP) -> Debezium CDC -> Kafka -> Lakehouse Delta (Bronze/Silver/Contract/Gold/Publish trên RustFS/MinIO, điều phối bởi Airflow) -> Qdrant (embed offline 384 chiều qua LiteLLM) -> 3 MCP server -> Agent API (LangGraph + PostgresSaver + HITL + RBAC 2 lớp) -> Sandbox cứng hóa + Research Agent (A2A) -> Prometheus/Grafana/Langfuse.

![Tổng quan kiến trúc](assets/diagrams/overview.png)

## Chạy từ máy trống (<= 10 lệnh)

```bash
# 1. Clone repo và tạo .llm.env (chmod 600, KHÔNG commit) với API key của bạn
git clone https://github.com/ldlda/K5-L3L4-Track2-Day28-lda-Capstone-Lab.git && cd K5-L3L4-Track2-Day28-lda-Capstone-Lab
cat <<'EOF' > .llm.env
LLM_MODEL=openrouter/anthropic/claude-haiku-4.5
LLM_API_KEY=<YOUR_API_KEY>
LLM_API_BASE=
EOF
chmod 600 .llm.env

# 2. Dựng toàn bộ hệ thống (tự sinh .env, tải model embedding offline, build & khởi động 22 container, nạp dữ liệu & pipeline)
make up

# 3. Kiểm tra từng chặng CP1–CP6 và chạy bộ test chấp nhận 10 case
make verify
make test

# 4. Xem trạng thái / dừng / dọn sạch
make status
make stop
make down
```

## Bảng cổng (`127.0.0.1` only)

| Service | Cổng host (`127.0.0.1`) | Vai trò |
|---|---|---|
| `agent-api` | `28101` | FastAPI Agent (LangGraph, HITL, JWT, `/chat`, `/tools/call`) |
| `airflow-webserver` | `28102` | Airflow 2.11 (DAG `vin_cdc_lakehouse` & `vin_documents_qdrant`) |
| `minio` (RustFS S3) | `28103` / `28104` | S3 API / Console (`lake`, `artifacts`, `langfuse`) |
| `grafana` | `28105` | Dashboard 14 panel (`vin-day28-overview`) |
| `prometheus` | `28106` | 10/10 targets + SLO recording & alert rules |
| `qdrant` | `28107` | Vector DB `docs` (384-dim cosine, API key, lọc `min_role`) |
| `litellm` | `28108` | LLM Gateway (`llm`, `embed`, `/mcp`, `/metrics/`, virtual keys) |
| `langfuse-web` | `28109` | Trace LLM + Agent (nối trace bằng `traceparent`) |
| `research-agent` | `28111` | A2A Policy Research Agent (`/.well-known/agent-card.json`) |
| `mcp-data` | `28112` | MCP read-only CRM, ERP, Gold, Lineage |
| `mcp-knowledge` | `28113` | MCP semantic search & document lookup |
| `mcp-actions` | `28114` | MCP idempotent `create_credit_request` (analyst/admin) |
| `connect` | `28115` | Debezium PostgreSQL CDC Connect |
| `pipeline` | `28116` | FastAPI Lakehouse & Documents Pipeline |

## Thành viên và tài liệu nộp

- **Thành viên**: Lương Đức Anh (`2A202603931`, `@ldlda`) — xem [TEAM.md](TEAM.md).
- **Báo cáo chi tiết**: [submission/REPORT.md](submission/REPORT.md).
- **Định nghĩa chỉ số Gold**: [docs/DATA-DEFINITIONS.md](docs/DATA-DEFINITIONS.md).
- **Bằng chứng CP1–CP7**: thư mục [evidence/](evidence/).
