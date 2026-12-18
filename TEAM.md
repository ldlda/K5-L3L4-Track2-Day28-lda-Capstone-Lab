# TEAM

| Họ tên | MSSV | GitHub | Vai chính | Vai phụ |
|---|---|---|---|---|
| Lương Đức Anh | 2A202603931 | [@ldlda](https://github.com/ldlda) | Solo — toàn bộ 6 vai: Platform, Data, Gateway/Tools, Agent, Observability, Tích hợp/Báo cáo | — |

Phân công chi tiết (thực hiện cá nhân end-to-end):
- **Platform**: `docker-compose.yml` (22 container, 5 mạng, `mem_limit`, cổng `127.0.0.1:28101-28116`), `Makefile`, `scripts/init_env.py`, `scripts/wait_up.py`.
- **Data**: Postgres+pgvector (`init.sql`, roles tối thiểu quyền, `wal_level=logical`), bộ sinh dữ liệu xác định (`scripts/generate_data.py`), Debezium CDC + Kafka, Airflow (2 DAG), Pipeline 5 bước + 4 bước tài liệu (Delta trên MinIO, ODCS YAML contract, quarantine, OpenLineage), Qdrant `docs` + `vllm-embedding` (384 chiều, offline).
- **Gateway/Tools**: LiteLLM gateway (alias `llm` + `embed`, virtual keys có ngân sách, `/mcp` forwarding), JWT HS256 2 lớp, 3 MCP server (`mcp-data`, `mcp-knowledge`, `mcp-actions`), `research-agent` (A2A).
- **Agent**: `agent-api` (FastAPI + LangChain/LangGraph + Postgres checkpoint + HITL interrupt/resume + RBAC 2 lớp + prompt injection defense), `sandbox-runner` (container tạm cứng hóa, không mạng, FS chỉ đọc).
- **Observability**: Prometheus (10/10 targets), `slo.yaml` (recording + alert rules), Grafana provisioning (dashboard 14 panel), Langfuse v3 (+ ClickHouse, Redis, MinIO) với nối trace `traceparent`.
- **Tích hợp/Báo cáo**: Bộ test chấp nhận 10 case (`tests/run_acceptance.py`), kiểm tra CP1–CP7 (`scripts/verify_checkpoints.py`), bằng chứng `evidence/`, báo cáo `submission/REPORT.md`.
