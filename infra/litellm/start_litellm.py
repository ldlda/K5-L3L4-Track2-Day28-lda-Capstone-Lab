#!/usr/bin/env python3
"""Generate LiteLLM runtime config from environment variables and start LiteLLM."""
from __future__ import annotations

import os
import sys
import yaml

llm_model = os.environ.get("LLM_MODEL", "").strip()
llm_api_key = os.environ.get("LLM_API_KEY", "").strip()
llm_api_base = os.environ.get("LLM_API_BASE", "").strip()

if not llm_model:
    print("ERROR: LLM_MODEL is not set (check .llm.env)", file=sys.stderr)
    sys.exit(1)

llm_params: dict = {
    "api_key": "os.environ/LLM_API_KEY",
}
if llm_api_base:
    # Custom OpenAI-compatible proxy/endpoint
    if "/" not in llm_model:
        llm_params["model"] = f"openai/{llm_model}"
    else:
        llm_params["model"] = llm_model
    llm_params["api_base"] = llm_api_base
else:
    llm_params["model"] = llm_model

llm_entry: dict = {
    "model_name": "llm",
    "litellm_params": llm_params,
    "model_info": {
        "input_cost_per_token": 0.0000008,
        "output_cost_per_token": 0.000004,
        "supports_function_calling": True,
    },
}

embed_entry: dict = {
    "model_name": "embed",
    "litellm_params": {
        "model": "openai/embed",
        "api_base": "http://vllm-embedding:8000/v1",
        "api_key": "local-offline-embed",
    },
    "model_info": {
        "mode": "embedding",
        "input_cost_per_token": 0.0,
        "output_cost_per_token": 0.0,
    },
}

callbacks = ["prometheus"]
if os.environ.get("LANGFUSE_PUBLIC_KEY") and os.environ.get("LANGFUSE_SECRET_KEY"):
    callbacks.append("langfuse")

config = {
    "model_list": [llm_entry, embed_entry],
    "general_settings": {
        "master_key": "os.environ/LITELLM_MASTER_KEY",
        "database_url": "os.environ/DATABASE_URL",
        "store_model_in_db": False,
        "disable_spend_logs": False,
    },
    "litellm_settings": {
        "drop_params": True,
        "callbacks": callbacks,
        "service_callback": ["prometheus_system"],
        "require_auth_for_metrics_endpoint": False,
        "request_timeout": 90,
        "num_retries": 2,
    },
    "mcp_servers": {
        "mcp_data": {
            "url": "http://mcp-data:8000/mcp",
            "transport": "http",
        },
        "mcp_knowledge": {
            "url": "http://mcp-knowledge:8000/mcp",
            "transport": "http",
        },
        "mcp_actions": {
            "url": "http://mcp-actions:8000/mcp",
            "transport": "http",
        },
    },
}

out_path = "/tmp/litellm_config.yaml"
with open(out_path, "w", encoding="utf-8") as f:
    yaml.safe_dump(config, f, sort_keys=False)

os.execvp("litellm", ["litellm", "--config", out_path, "--host", "0.0.0.0", "--port", "4000"])
