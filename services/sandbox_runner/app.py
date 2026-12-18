"""Hardened ephemeral Python sandbox runner (sandbox-runner).

Spawns a locked-down ephemeral container per request:
- fixed image (caller cannot choose image/mounts/network)
- network_mode="none", read_only=True, cap_drop=["ALL"], no-new-privileges
- user 65534:65534, pids_limit=64, mem_limit=128m, tmpfs /tmp noexec
- runtime="runsc" if available, else default OCI runtime (runc/crun)
- timeout ~10s, always removed in finally
"""
from __future__ import annotations

import hmac
import os
import platform
import time

import docker
from docker.errors import APIError, DockerException
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

SANDBOX_TOKEN = os.environ["SANDBOX_TOKEN"]
SANDBOX_IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
SANDBOX_TIMEOUT = int(os.environ.get("SANDBOX_TIMEOUT", "10"))

RUNS_TOTAL = Counter("day28_sandbox_runs_total", "Sandbox execution outcomes", ["outcome"])

app = FastAPI(title="vin-day28-sandbox-runner")


def verify_token(authorization: str | None = Header(default=None)) -> None:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    if not hmac.compare_digest(authorization[7:].strip(), SANDBOX_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid sandbox token")


def _docker_client() -> docker.DockerClient:
    return docker.from_env()


_VERIFIED_RUNTIME: str | None = None
_SUPPORTS_CPU_QUOTA: bool = True


def _detect_runtime(client: docker.DockerClient) -> str:
    global _VERIFIED_RUNTIME, _SUPPORTS_CPU_QUOTA
    if _VERIFIED_RUNTIME is not None:
        return _VERIFIED_RUNTIME
    default_rt = "runc"
    runtimes: dict = {}
    try:
        info = client.info()
        runtimes = info.get("Runtimes") or {}
        default_rt = info.get("DefaultRuntime") or "runc"
    except Exception:
        _VERIFIED_RUNTIME = default_rt
        return _VERIFIED_RUNTIME

    candidates = (["runsc", default_rt] if "runsc" in runtimes and default_rt != "runsc" else [default_rt])
    for rt in candidates:
        for use_cpu in (True, False):
            c = None
            try:
                kw = {
                    "image": SANDBOX_IMAGE,
                    "command": ["python", "-I", "-c", "print(1)"],
                    "network_mode": "none",
                    "read_only": True,
                    "cap_drop": ["ALL"],
                    "security_opt": ["no-new-privileges:true"],
                    "user": "65534:65534",
                    "detach": True,
                }
                if rt == "runsc":
                    kw["runtime"] = "runsc"
                if use_cpu:
                    kw["nano_cpus"] = 500_000_000
                c = client.containers.create(**kw)
                c.start()
                res = c.wait(timeout=10)
                if int(res.get("StatusCode", 1)) == 0:
                    _VERIFIED_RUNTIME = rt
                    _SUPPORTS_CPU_QUOTA = use_cpu
                    return _VERIFIED_RUNTIME
            except Exception:
                pass
            finally:
                if c is not None:
                    try:
                        c.remove(force=True)
                    except Exception:
                        pass
    _VERIFIED_RUNTIME = default_rt
    _SUPPORTS_CPU_QUOTA = False
    return _VERIFIED_RUNTIME


class RunRequest(BaseModel):
    code: str = Field(..., min_length=1, max_length=8000)


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": "sandbox-runner"}


@app.get("/metrics")
def metrics() -> PlainTextResponse:
    return PlainTextResponse(generate_latest().decode("utf-8"), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe", dependencies=[Depends(verify_token)])
def probe() -> dict:
    client = _docker_client()
    rt = _detect_runtime(client)
    kernel = platform.release()
    try:
        kernel = client.info().get("KernelVersion") or kernel
    except Exception:
        pass
    return {"kernel": kernel, "runtime": rt, "image": SANDBOX_IMAGE}


@app.post("/run", dependencies=[Depends(verify_token)])
def run_code(req: RunRequest) -> dict:
    client = _docker_client()
    preferred_rt = _detect_runtime(client)
    start = time.monotonic()
    container = None
    timed_out = False
    exit_code = -1
    oom_killed = False
    stdout = ""
    stderr = ""
    actual_runtime = preferred_rt

    try:
        create_kwargs: dict = {
            "image": SANDBOX_IMAGE,
            "command": ["python", "-I", "-c", req.code],
            "network_mode": "none",
            "read_only": True,
            "cap_drop": ["ALL"],
            "security_opt": ["no-new-privileges:true"],
            "pids_limit": 64,
            "mem_limit": "128m",
            "memswap_limit": "128m",
            "user": "65534:65534",
            "tmpfs": {"/tmp": "rw,noexec,nosuid,size=16m"},
            "environment": {"PYTHONDONTWRITEBYTECODE": "1", "HOME": "/tmp"},
            "detach": True,
            "stdin_open": False,
            "tty": False,
        }
        if _SUPPORTS_CPU_QUOTA:
            create_kwargs["nano_cpus"] = 500_000_000
        if preferred_rt == "runsc":
            create_kwargs["runtime"] = "runsc"

        container = client.containers.create(**create_kwargs)
        container.start()
        try:
            res = container.wait(timeout=SANDBOX_TIMEOUT)
            exit_code = int(res.get("StatusCode", -1))
        except Exception:
            timed_out = True
            exit_code = 137
            try:
                container.kill()
            except Exception:
                pass

        container.reload()
        state = container.attrs.get("State") or {}
        oom_killed = bool(state.get("OOMKilled", False))
        host_cfg = container.attrs.get("HostConfig") or {}
        actual_runtime = host_cfg.get("Runtime") or preferred_rt

        raw_out = container.logs(stdout=True, stderr=False) or b""
        raw_err = container.logs(stdout=False, stderr=True) or b""
        stdout = raw_out.decode("utf-8", errors="replace")[:4000]
        stderr = raw_err.decode("utf-8", errors="replace")[:2000]

        if timed_out:
            RUNS_TOTAL.labels(outcome="timeout").inc()
        elif exit_code == 0:
            RUNS_TOTAL.labels(outcome="ok").inc()
        else:
            RUNS_TOTAL.labels(outcome="error").inc()
    except (DockerException, APIError) as exc:
        RUNS_TOTAL.labels(outcome="error").inc()
        stderr = f"Sandbox container error: {exc}"[:2000]
        exit_code = 1
    finally:
        if container is not None:
            try:
                container.remove(force=True)
            except Exception:
                pass

    elapsed = round(time.monotonic() - start, 3)
    return {
        "exit_code": exit_code,
        "timed_out": timed_out,
        "stdout": stdout,
        "stderr": stderr,
        "oom_killed": oom_killed,
        "runtime": actual_runtime,
        "seconds": elapsed,
    }
