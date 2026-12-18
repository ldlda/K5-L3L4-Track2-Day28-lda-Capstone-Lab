"""OpenAI-compatible offline embedding server (384-dim, multilingual).

Runs on the internal `models` network with no Internet access, serving
`paraphrase-multilingual-MiniLM-L12-v2` mounted read-only from /models.
"""
from __future__ import annotations

import os
from typing import Union

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from sentence_transformers import SentenceTransformer

MODEL_DIR = os.environ.get("MODEL_DIR", "/models/paraphrase-multilingual-MiniLM-L12-v2")
SERVED_MODEL_NAME = os.environ.get("SERVED_MODEL_NAME", "embed")

app = FastAPI(title="vin-day28-embedding")
_model: SentenceTransformer | None = None


@app.on_event("startup")
def load_model() -> None:
    global _model
    _model = SentenceTransformer(MODEL_DIR, device="cpu", local_files_only=True)


class EmbeddingRequest(BaseModel):
    model: str = SERVED_MODEL_NAME
    input: Union[str, list[str]]


@app.get("/health")
def health() -> dict:
    if _model is None:
        raise HTTPException(status_code=503, detail="model not loaded")
    return {"status": "ok", "model": SERVED_MODEL_NAME, "dim": _model.get_sentence_embedding_dimension()}


@app.get("/v1/models")
def list_models() -> dict:
    return {
        "object": "list",
        "data": [{"id": SERVED_MODEL_NAME, "object": "model", "owned_by": "vin-day28"}],
    }


@app.post("/v1/embeddings")
def create_embeddings(req: EmbeddingRequest) -> dict:
    if _model is None:
        raise HTTPException(status_code=503, detail="model not loaded")
    texts = [req.input] if isinstance(req.input, str) else list(req.input)
    if not texts:
        raise HTTPException(status_code=400, detail="input must not be empty")
    vectors = _model.encode(texts, normalize_embeddings=True, convert_to_numpy=True)
    data = [
        {"object": "embedding", "index": i, "embedding": vec.tolist()}
        for i, vec in enumerate(vectors)
    ]
    total_tokens = sum(max(1, len(t.split())) for t in texts)
    return {
        "object": "list",
        "data": data,
        "model": SERVED_MODEL_NAME,
        "usage": {"prompt_tokens": total_tokens, "total_tokens": total_tokens},
    }
