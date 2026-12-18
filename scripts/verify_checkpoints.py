#!/usr/bin/env python3
"""Verify CP1 through CP6 checkpoints and write sanitized real evidence to evidence/."""
from __future__ import annotations

import base64
import json
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
EVIDENCE = ROOT / "evidence"
EVIDENCE.mkdir(parents=True, exist_ok=True)


def load_env(*paths: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    for p in paths:
        if not p.exists():
            continue
        for line in p.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    return env


def compose_exec(service: str, cmd: list[str]) -> str:
    res = subprocess.run(
        ["docker", "compose", "-p", "vin-day28", "--env-file", ".env", "--env-file", ".llm.env", "exec", "-T", service, *cmd],
        check=True, capture_output=True, text=True,
    )
    return res.stdout.strip()


def pg_sql(sql: str) -> str:
    return compose_exec("postgres", ["psql", "-U", "postgres", "-d", "capstone", "-At", "-c", sql])


def write_evidence(name: str, lines: list[str]) -> None:
    ts = datetime.now(timezone.utc).isoformat()
    out = f"# {name} (captured at {ts})\n\n" + "\n".join(lines) + "\n"
    (EVIDENCE / name).write_text(out, encoding="utf-8")
    print(f"  -> wrote evidence/{name}")


def main() -> None:
    env = load_env(ROOT / ".env", ROOT / ".llm.env")
    c = httpx.Client(timeout=60.0)
    pipe_hdr = {"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"}
    llm_hdr = {"Authorization": f"Bearer {env['LITELLM_MASTER_KEY']}"}

    # --- CP1: Core ---
    print("=== Verifying CP1: Core ===")
    pg_ready = compose_exec("postgres", ["pg_isready", "-U", "postgres", "-d", "capstone"])
    pg_ext = pg_sql("SELECT extname FROM pg_extension WHERE extname='vector'")
    assert pg_ext == "vector", f"pgvector missing: {pg_ext}"
    q_unauth = c.get("http://127.0.0.1:28107/collections")
    assert q_unauth.status_code in (401, 403), f"Qdrant should reject missing api-key, got {q_unauth.status_code}"
    q_auth = c.get("http://127.0.0.1:28107/collections", headers={"api-key": env["QDRANT_API_KEY"]})
    assert q_auth.status_code == 200
    l_live = c.get("http://127.0.0.1:28108/health/liveliness")
    assert l_live.status_code == 200
    l_bad = c.post("http://127.0.0.1:28108/v1/chat/completions", headers={"Authorization": "Bearer wrong-key"}, json={"model": "llm", "messages": [{"role": "user", "content": "hi"}]})
    assert l_bad.status_code == 401
    l_chat = c.post("http://127.0.0.1:28108/v1/chat/completions", headers=llm_hdr, json={"model": "llm", "messages": [{"role": "user", "content": "Trả lời OK"}], "max_tokens": 32})
    assert l_chat.status_code == 200
    l_emb = c.post("http://127.0.0.1:28108/v1/embeddings", headers=llm_hdr, json={"model": "embed", "input": ["Kiểm tra embedding tiếng Việt"]})
    assert l_emb.status_code == 200
    emb_dim = len(l_emb.json()["data"][0]["embedding"])
    assert emb_dim == 384, f"Expected 384-dim embedding, got {emb_dim}"
    l_met = c.get("http://127.0.0.1:28108/metrics/")
    assert l_met.status_code == 200 and "litellm_" in l_met.text
    write_evidence("cp1-core.txt", [
        f"pg_isready: {pg_ready}",
        f"pgvector extension: {pg_ext}",
        f"qdrant without api-key: HTTP {q_unauth.status_code}",
        f"qdrant with api-key: HTTP {q_auth.status_code} collections={q_auth.json()}",
        f"litellm /health/liveliness: HTTP {l_live.status_code}",
        f"litellm bad key: HTTP {l_bad.status_code}",
        f"litellm chat alias 'llm': HTTP {l_chat.status_code} reply={l_chat.json()['choices'][0]['message']['content']!r}",
        f"litellm embed alias 'embed': HTTP {l_emb.status_code} dim={emb_dim}",
        f"litellm /metrics/ has litellm_*: True (bytes={len(l_met.text)})",
    ])

    # --- CP2: Data & CDC ---
    print("=== Verifying CP2: Data & CDC ===")
    gen1 = subprocess.run(["python3", "scripts/generate_data.py", "--seed", "282026", "--out", "/tmp/gen_check_1"], check=True, capture_output=True, text=True).stdout.strip()
    gen2 = subprocess.run(["python3", "scripts/generate_data.py", "--seed", "282026", "--out", "/tmp/gen_check_2"], check=True, capture_output=True, text=True).stdout.strip()
    assert gen1 == gen2, f"Generator not deterministic:\n{gen1}\n{gen2}"
    cdc_status = c.get("http://127.0.0.1:28115/connectors/vin-pg-cdc/status").json()
    assert cdc_status["connector"]["state"] == "RUNNING"
    topics = compose_exec("kafka", ["/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--list"])
    for t in ("vin.crm.accounts", "vin.erp.orders", "vin.erp.credit_requests"):
        assert t in topics, f"Missing Kafka topic {t}"
    counts = pg_sql("SELECT (SELECT COUNT(*) FROM crm.accounts), (SELECT COUNT(*) FROM erp.orders), (SELECT COUNT(*) FROM erp.credit_requests)")
    write_evidence("cp2-cdc.txt", [
        f"deterministic run 1: {gen1}",
        f"deterministic run 2: {gen2}",
        f"pg counts (accounts|orders|credit_requests): {counts}",
        f"debezium status: {json.dumps(cdc_status)}",
        f"kafka vin.* topics: {[x for x in topics.splitlines() if x.startswith('vin.')]}",
    ])

    # --- CP3: Lakehouse (Update -> Gold version++, Contract 422 -> Gold unchanged -> Fix -> Green, Delete, Replay idempotency, Qdrant search) ---
    print("=== Verifying CP3: Lakehouse, Contract, Delete, Replay, Qdrant ===")
    pub_before = c.get("http://127.0.0.1:28116/publication", headers=pipe_hdr).json()
    v0 = pub_before["gold_version"]

    # 1. Replay bronze twice -> row count unchanged
    t_before = c.get("http://127.0.0.1:28116/tables", headers=pipe_hdr).json()["tables"]["bronze/cdc"]["rows"]
    rep1 = c.post("http://127.0.0.1:28116/steps/bronze", headers=pipe_hdr, json={"airflow_run_id": "cp3_replay1"}).json()
    rep2 = c.post("http://127.0.0.1:28116/steps/bronze", headers=pipe_hdr, json={"airflow_run_id": "cp3_replay2"}).json()
    t_after = c.get("http://127.0.0.1:28116/tables", headers=pipe_hdr).json()["tables"]["bronze/cdc"]["rows"]
    assert t_before == t_after, f"Replay duplicated bronze rows: {t_before} -> {t_after}"

    # 2. Mutate an account credit_vnd within cap -> Gold version increments & /facts updates
    acc_row = pg_sql("SELECT id, segment, credit_vnd FROM crm.accounts WHERE segment='sme' LIMIT 1").split("|")
    test_acc, test_seg, orig_credit = acc_row[0], acc_row[1], int(acc_row[2])
    new_credit = 350_000_000 if orig_credit != 350_000_000 else 360_000_000
    pg_sql(f"UPDATE crm.accounts SET credit_vnd = {new_credit}, updated_at = now() WHERE id = '{test_acc}'")
    time.sleep(3)
    for st in ("bronze", "silver", "contract", "gold", "publish"):
        r = c.post(f"http://127.0.0.1:28116/steps/{st}", headers=pipe_hdr, json={"airflow_run_id": "cp3_update"})
        assert r.status_code == 200, f"Step {st} failed: {r.text}"
    pub_after_upd = c.get("http://127.0.0.1:28116/publication", headers=pipe_hdr).json()
    facts_upd = c.get(f"http://127.0.0.1:28116/facts/{test_acc}", headers=pipe_hdr).json()
    assert pub_after_upd["gold_version"] > v0
    assert facts_upd["credit_vnd"] == new_credit
    v1 = pub_after_upd["gold_version"]

    # 3. Contract violation (sme > 400M) -> 422, Gold version UNCHANGED, then fix -> publishes new Gold!
    pg_sql(f"UPDATE crm.accounts SET credit_vnd = 999000000, updated_at = now() WHERE id = '{test_acc}'")
    time.sleep(3)
    c.post("http://127.0.0.1:28116/steps/bronze", headers=pipe_hdr, json={"airflow_run_id": "cp3_bad"}).raise_for_status()
    c.post("http://127.0.0.1:28116/steps/silver", headers=pipe_hdr, json={"airflow_run_id": "cp3_bad"}).raise_for_status()
    r_bad = c.post("http://127.0.0.1:28116/steps/contract", headers=pipe_hdr, json={"airflow_run_id": "cp3_bad"})
    assert r_bad.status_code == 422, f"Expected 422 on cap violation, got {r_bad.status_code}"
    pub_still = c.get("http://127.0.0.1:28116/publication", headers=pipe_hdr).json()
    assert pub_still["gold_version"] == v1, "Gold version changed despite contract 422!"

    # Restore original credit_vnd -> contract passes -> Gold publishes!
    pg_sql(f"UPDATE crm.accounts SET credit_vnd = {orig_credit}, updated_at = now() WHERE id = '{test_acc}'")
    time.sleep(3)
    for st in ("bronze", "silver", "contract", "gold", "publish"):
        r = c.post(f"http://127.0.0.1:28116/steps/{st}", headers=pipe_hdr, json={"airflow_run_id": "cp3_fix"})
        assert r.status_code == 200, f"Fix step {st} failed: {r.text}"
    pub_fixed = c.get("http://127.0.0.1:28116/publication", headers=pipe_hdr).json()
    assert pub_fixed["gold_version"] > v1

    # 4. Insert & Delete a temporary account -> disappears from Gold!
    tmp_id = "C-99999"
    pg_sql(f"INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd) VALUES ('{tmp_id}', 'Công ty Xóa Kiểm Thử', 'Hà Nội', 'sme', 'active', 100000000) ON CONFLICT (id) DO NOTHING")
    time.sleep(3)
    for st in ("bronze", "silver", "contract", "gold", "publish"):
        c.post(f"http://127.0.0.1:28116/steps/{st}", headers=pipe_hdr, json={"airflow_run_id": "cp3_ins"}).raise_for_status()
    assert c.get(f"http://127.0.0.1:28116/facts/{tmp_id}", headers=pipe_hdr).status_code == 200

    pg_sql(f"DELETE FROM crm.accounts WHERE id = '{tmp_id}'")
    time.sleep(3)
    for st in ("bronze", "silver", "contract", "gold", "publish"):
        c.post(f"http://127.0.0.1:28116/steps/{st}", headers=pipe_hdr, json={"airflow_run_id": "cp3_del"}).raise_for_status()
    r_del = c.get(f"http://127.0.0.1:28116/facts/{tmp_id}", headers=pipe_hdr)
    assert r_del.status_code == 404, f"Deleted account still in Gold: {r_del.status_code}"

    # 5. Semantic search in Qdrant via agent /tools/call
    analyst_tok = c.post("http://127.0.0.1:28101/auth/login", json={"username": "analyst", "password": env["ANALYST_PASSWORD"]}).json()["access_token"]
    viewer_tok = c.post("http://127.0.0.1:28101/auth/login", json={"username": "viewer", "password": env["VIEWER_PASSWORD"]}).json()["access_token"]
    s_res = c.post("http://127.0.0.1:28101/tools/call", headers={"Authorization": f"Bearer {analyst_tok}"}, json={"tool": "search_documents", "args": {"query": "Ai được phê duyệt hạn mức tín dụng?", "top_k": 3}}).json()["result"]
    top_ids = [d["doc_id"] for d in s_res["documents"]]
    assert any(d.startswith("DOC-CREDIT-") for d in top_ids), f"Unexpected search docs: {top_ids}"
    # Role filter check: viewer cannot see DOC-CREDIT-05 (min_role=analyst)
    v_doc = c.post("http://127.0.0.1:28101/tools/call", headers={"Authorization": f"Bearer {viewer_tok}"}, json={"tool": "get_document", "args": {"doc_id": "DOC-CREDIT-05"}}).json()["result"]
    assert "error" in v_doc, f"Viewer should NOT see analyst-only DOC-CREDIT-05: {v_doc}"
    a_doc = c.post("http://127.0.0.1:28101/tools/call", headers={"Authorization": f"Bearer {analyst_tok}"}, json={"tool": "get_document", "args": {"doc_id": "DOC-CREDIT-05"}}).json()["result"]
    assert a_doc.get("doc_id") == "DOC-CREDIT-05"

    write_evidence("cp3-lakehouse.txt", [
        f"replay idempotency: bronze rows before={t_before}, after={t_after}, rep1={rep1}, rep2={rep2}",
        f"CDC update {test_acc}: gold_version {v0} -> {v1}, credit_vnd={facts_upd['credit_vnd']}",
        f"contract violation (sme=999M): HTTP {r_bad.status_code}, gold_version stayed {pub_still['gold_version']}, detail={r_bad.text[:250]}",
        f"after fix: gold_version -> {pub_fixed['gold_version']}",
        f"CDC delete {tmp_id}: after delete /facts/{tmp_id} -> HTTP {r_del.status_code}",
        f"Qdrant semantic search 'Ai được phê duyệt hạn mức tín dụng?': top_ids={top_ids}",
        f"Qdrant min_role filter: viewer get DOC-CREDIT-05 -> {v_doc}; analyst -> OK",
    ])

    # --- CP4: Gateway, MCP, A2A ---
    print("=== Verifying CP4: Gateway, MCP, A2A ===")
    v_erp = c.post("http://127.0.0.1:28101/tools/call", headers={"Authorization": f"Bearer {viewer_tok}"}, json={"tool": "read_erp", "args": {"kind": "orders", "limit": 2}})
    assert v_erp.status_code == 403
    # Direct MCP call with viewer JWT -> denied!
    direct_mcp = c.post(
        "http://127.0.0.1:28112/mcp",
        headers={"Authorization": f"Bearer {viewer_tok}", "Content-Type": "application/json", "Accept": "application/json, text/event-stream"},
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "read_erp", "arguments": {"kind": "orders", "limit": 2}}},
    )
    assert "403" in direct_mcp.text or "Forbidden" in direct_mcp.text, f"Direct MCP viewer read_erp not denied: {direct_mcp.text[:200]}"
    # Idempotent create_credit_request called twice with same key
    idem_k = f"cp4-idem-{uuid.uuid4().hex[:12]}"
    cr1 = c.post("http://127.0.0.1:28101/tools/call", headers={"Authorization": f"Bearer {analyst_tok}"}, json={"tool": "create_credit_request", "args": {"account_id": test_acc, "requested_vnd": 110_000_000, "reason": "CP4 idempotency check", "idempotency_key": idem_k}}).json()["result"]
    cr2 = c.post("http://127.0.0.1:28101/tools/call", headers={"Authorization": f"Bearer {analyst_tok}"}, json={"tool": "create_credit_request", "args": {"account_id": test_acc, "requested_vnd": 110_000_000, "reason": "CP4 idempotency check", "idempotency_key": idem_k}}).json()["result"]
    assert cr1["request_id"] == cr2["request_id"] and cr1["created"] is True and cr2["idempotent_replay"] is True
    # A2A card public, POST requires A2A_TOKEN
    card = c.get("http://127.0.0.1:28111/.well-known/agent-card.json")
    assert card.status_code == 200
    a2a_unauth = c.post("http://127.0.0.1:28111/", json={"jsonrpc": "2.0", "id": 1, "method": "message/send", "params": {}})
    assert a2a_unauth.status_code == 401
    write_evidence("cp4-gateway-mcp-a2a.txt", [
        f"viewer /tools/call read_erp: HTTP {v_erp.status_code}",
        f"viewer direct mcp-data read_erp: {direct_mcp.text[:200]}",
        f"idempotent create_credit_request #1: {cr1}",
        f"idempotent create_credit_request #2: {cr2}",
        f"A2A agent card public: HTTP {card.status_code} name={card.json().get('name')}",
        f"A2A POST without token: HTTP {a2a_unauth.status_code}",
    ])

    # --- CP5: Sandbox probe & security ---
    print("=== Verifying CP5: Sandbox & Agent Health ===")
    probe = c.get("http://127.0.0.1:28101/sandbox/probe", headers={"Authorization": f"Bearer {analyst_tok}"}).json()
    sb_ok = c.post("http://127.0.0.1:28101/tools/call", headers={"Authorization": f"Bearer {analyst_tok}"}, json={"tool": "run_python", "args": {"code": "print(sum(range(1, 101)))"}}).json()["result"]
    assert sb_ok["exit_code"] == 0 and sb_ok["stdout"].strip() == "5050", f"Sandbox math failed: {sb_ok}"
    sb_net = c.post("http://127.0.0.1:28101/tools/call", headers={"Authorization": f"Bearer {analyst_tok}"}, json={"tool": "run_python", "args": {"code": "import urllib.request; urllib.request.urlopen('https://example.com', timeout=3)"}}).json()["result"]
    assert sb_net["exit_code"] != 0 and "Sandbox container error" not in sb_net["stderr"], f"Unexpected net error: {sb_net}"
    sb_ro = c.post("http://127.0.0.1:28101/tools/call", headers={"Authorization": f"Bearer {analyst_tok}"}, json={"tool": "run_python", "args": {"code": "open('/etc/test_ro', 'w').write('x')"}}).json()["result"]
    assert sb_ro["exit_code"] != 0 and "Sandbox container error" not in sb_ro["stderr"], f"Unexpected ro error: {sb_ro}"
    write_evidence("cp5-agent-sandbox.txt", [
        f"sandbox probe: {probe}",
        f"sandbox math test (sum 1..100): exit_code={sb_ok['exit_code']} stdout={sb_ok['stdout'].strip()!r} runtime={sb_ok['runtime']}",
        f"sandbox network test (must fail): exit_code={sb_net['exit_code']} stderr={sb_net['stderr'][:220]}",
        f"sandbox read-only rootfs test (must fail): exit_code={sb_ro['exit_code']} stderr={sb_ro['stderr'][:220]}",
    ])

    # --- CP6: Observability ---
    print("=== Verifying CP6: Observability (Prometheus 10/10, SLO, Grafana, Langfuse) ===")
    time.sleep(12)  # wait one scrape interval
    targets = c.get("http://127.0.0.1:28106/api/v1/targets").json()["data"]["activeTargets"]
    up_targets = [t["labels"]["job"] for t in targets if t["health"] == "up"]
    down_targets = [(t["labels"]["job"], t.get("lastError")) for t in targets if t["health"] != "up"]
    assert len(up_targets) == 10, f"Expected 10/10 Prometheus targets up, got {len(up_targets)}/10; down={down_targets}"
    rules = c.get("http://127.0.0.1:28106/api/v1/rules").json()["data"]["groups"]
    g_auth = ("admin", env["GRAFANA_ADMIN_PASSWORD"])
    g_dash = c.get("http://127.0.0.1:28105/api/dashboards/uid/vin-day28-overview", auth=g_auth).json()
    panel_count = len(g_dash.get("dashboard", {}).get("panels", []))
    assert panel_count >= 12, f"Expected >= 12 Grafana panels, got {panel_count}"
    lf_health = c.get("http://127.0.0.1:28109/api/public/health").json()
    write_evidence("cp6-observability.txt", [
        f"prometheus active targets UP ({len(up_targets)}/10): {sorted(up_targets)}",
        f"prometheus down targets: {down_targets}",
        f"prometheus rule groups loaded: {[g['name'] for g in rules]}",
        f"grafana dashboard uid=vin-day28-overview panels={panel_count}",
        f"langfuse health: {lf_health}",
    ])
    print("ALL CP1-CP6 CHECKS PASSED!")


if __name__ == "__main__":
    main()
