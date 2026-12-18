#!/usr/bin/env python3
"""Download the 384-dim multilingual embedding model into ./models once for offline serving."""
from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TARGET = ROOT / "models" / "paraphrase-multilingual-MiniLM-L12-v2"
REPO_ID = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"


def main() -> None:
    if (TARGET / "config.json").exists() and any(TARGET.glob("*.safetensors")) or any(TARGET.glob("*.bin")):
        print(f"Embedding model already present at {TARGET}")
        return

    TARGET.mkdir(parents=True, exist_ok=True)
    try:
        from huggingface_hub import snapshot_download
    except ImportError:
        print("Installing huggingface_hub via pip/uv...", file=sys.stderr)
        raise SystemExit("Run with: uv run --with huggingface_hub python3 scripts/download_models.py")

    print(f"Downloading {REPO_ID} -> {TARGET} ...")
    snapshot_download(
        repo_id=REPO_ID,
        local_dir=str(TARGET),
        ignore_patterns=["*.onnx", "*.onnx_data", "openvino/*", "flax_model.msgpack", "tf_model.h5"],
    )
    print(f"Model ready at {TARGET}")


if __name__ == "__main__":
    main()
