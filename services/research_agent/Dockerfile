FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN pip install --no-cache-dir \
    fastapi==0.115.12 \
    uvicorn==0.34.0 \
    httpx==0.28.1 \
    PyJWT==2.10.1 \
    pydantic==2.11.7 \
    mcp==1.12.4 \
    prometheus-client==0.21.1

COPY common/auth.py /app/auth.py
COPY research_agent/app.py /app/app.py

EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
